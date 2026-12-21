"""Event-time stream processing core.

The layer underneath Flink / Beam / Kafka Streams, in dependency-free
Python with deterministic, injected time (no wall clock anywhere):

* bounded-out-of-orderness watermarks, per input partition, combined
  by ``min``; idle partitions can be marked so they stop holding the
  watermark back;
* tumbling, sliding and session window assigners (session windows
  merge when a late event bridges two of them);
* accumulating panes: an early count trigger, an on-time firing when
  the watermark passes the window end, and late firings for events
  that arrive within the allowed lateness; anything later goes to a
  late side output instead of being silently dropped;
* exactly-once-ish ingest via event-id deduplication (ids are pruned
  once the watermark makes a redelivery necessarily too late);
* window state garbage collection once ``watermark >= end + lateness``;
* JSON checkpoint / restore of the full operator state (watermarks,
  window aggregates, dedupe set, metrics) so a restarted operator
  neither re-emits on-time panes nor double-counts redeliveries;
* an interval stream-stream join with the same watermark discipline.

Honest limits: single process, in-memory state, aggregates are
count/sum/min/max/avg (all mergeable, which session merging needs),
no retractions (late panes are accumulating updates, Beam-style),
and dedupe is only as durable as the last checkpoint.
"""
from __future__ import annotations

import heapq
import json
import math
from dataclasses import dataclass, field

NEG_INF = float("-inf")
POS_INF = float("inf")


@dataclass(frozen=True)
class Event:
    key: str
    ts: float            # event time, seconds (any epoch)
    value: float = 1.0
    event_id: str | None = None


@dataclass(frozen=True)
class Pane:
    """One firing of one window. ``firing`` is EARLY, ON_TIME or LATE."""
    key: str
    start: float
    end: float
    count: int
    total: float
    minimum: float
    maximum: float
    firing: str
    watermark: float

    @property
    def avg(self) -> float:
        return self.total / self.count if self.count else float("nan")


# ---------------------------------------------------------------- windows
class Tumbling:
    def __init__(self, size: float):
        if size <= 0:
            raise ValueError("window size must be positive")
        self.size = float(size)

    def assign(self, ts: float) -> list[tuple[float, float]]:
        start = math.floor(ts / self.size) * self.size
        return [(start, start + self.size)]

    def spec(self) -> dict:
        return {"type": "tumbling", "size": self.size}


class Sliding:
    def __init__(self, size: float, slide: float):
        if size <= 0 or slide <= 0 or slide > size:
            raise ValueError("need 0 < slide <= size")
        self.size, self.slide = float(size), float(slide)

    def assign(self, ts: float) -> list[tuple[float, float]]:
        last_start = math.floor(ts / self.slide) * self.slide
        out, start = [], last_start
        while start + self.size > ts:
            out.append((start, start + self.size))
            start -= self.slide
        return sorted(out)

    def spec(self) -> dict:
        return {"type": "sliding", "size": self.size, "slide": self.slide}


class Session:
    """Each event opens [ts, ts+gap); overlapping sessions merge."""

    def __init__(self, gap: float):
        if gap <= 0:
            raise ValueError("gap must be positive")
        self.gap = float(gap)

    def assign(self, ts: float) -> list[tuple[float, float]]:
        return [(ts, ts + self.gap)]

    def spec(self) -> dict:
        return {"type": "session", "gap": self.gap}


def _window_from_spec(spec: dict):
    t = spec["type"]
    if t == "tumbling":
        return Tumbling(spec["size"])
    if t == "sliding":
        return Sliding(spec["size"], spec["slide"])
    if t == "session":
        return Session(spec["gap"])
    raise ValueError(f"unknown window type {t!r}")


# ------------------------------------------------------------------- state
@dataclass
class _Agg:
    count: int = 0
    total: float = 0.0
    minimum: float = POS_INF
    maximum: float = NEG_INF
    fired_on_time: bool = False
    since_early: int = 0

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        self.minimum = min(self.minimum, value)
        self.maximum = max(self.maximum, value)
        self.since_early += 1

    def merge(self, other: "_Agg") -> None:
        self.count += other.count
        self.total += other.total
        self.minimum = min(self.minimum, other.minimum)
        self.maximum = max(self.maximum, other.maximum)
        self.fired_on_time = self.fired_on_time or other.fired_on_time
        self.since_early += other.since_early

    def to_dict(self) -> dict:
        return {"count": self.count, "total": self.total,
                "minimum": self.minimum, "maximum": self.maximum,
                "fired_on_time": self.fired_on_time,
                "since_early": self.since_early}

    @classmethod
    def from_dict(cls, d: dict) -> "_Agg":
        return cls(**d)


class WindowProcessor:
    def __init__(self, window, *, out_of_orderness: float = 0.0,
                 allowed_lateness: float = 0.0, partitions: int = 1,
                 early_count: int | None = None):
        if out_of_orderness < 0 or allowed_lateness < 0:
            raise ValueError("bounds must be >= 0")
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        if early_count is not None and early_count < 1:
            raise ValueError("early_count must be >= 1")
        self.window = window
        self.out_of_orderness = float(out_of_orderness)
        self.allowed_lateness = float(allowed_lateness)
        self.partitions = partitions
        self.early_count = early_count
        self._part_max: list[float] = [NEG_INF] * partitions
        self._part_idle: list[bool] = [False] * partitions
        self.watermark: float = NEG_INF
        # (key, start, end) -> aggregate
        self._state: dict[tuple[str, float, float], _Agg] = {}
        self._by_key: dict[str, set[tuple[float, float]]] = {}
        # (end, key, start) heaps: firing and purging are O(log n) per
        # window instead of an O(state) scan per event. Entries for
        # windows merged away (sessions) are stale and skipped.
        self._fire_heap: list[tuple[float, str, float]] = []
        self._purge_heap: list[tuple[float, str, float]] = []
        self._dedupe_heap: list[tuple[float, str]] = []
        self._seen_ids: dict[str, float] = {}   # event_id -> event ts
        self.late_events: list[Event] = []
        self.metrics = {"ingested": 0, "duplicates": 0, "late_dropped": 0,
                        "panes_early": 0, "panes_on_time": 0,
                        "panes_late": 0, "windows_purged": 0}

    def _add_state(self, key, start, end, agg):
        self._state[(key, start, end)] = agg
        self._by_key.setdefault(key, set()).add((start, end))
        heapq.heappush(self._fire_heap, (end, key, start))
        heapq.heappush(self._purge_heap, (end, key, start))

    def _del_state(self, key, start, end):
        del self._state[(key, start, end)]
        windows = self._by_key.get(key)
        if windows is not None:
            windows.discard((start, end))
            if not windows:
                del self._by_key[key]

    # ------------------------------------------------------------ watermark
    def _recompute_watermark(self) -> None:
        candidates = []
        for i in range(self.partitions):
            if self._part_idle[i]:
                continue
            if self._part_max[i] == NEG_INF:
                return  # an unseen active partition holds everything back
            candidates.append(self._part_max[i] - self.out_of_orderness)
        if candidates:
            # monotonic: a watermark never retreats
            self.watermark = max(self.watermark, min(candidates))

    def mark_idle(self, partition: int) -> list[Pane]:
        """An idle partition stops holding the watermark back."""
        self._part_idle[partition] = True
        self._recompute_watermark()
        panes = self._fire_ready()
        self._purge()
        return panes

    def advance_watermark(self, ts: float) -> list[Pane]:
        """Manually raise the watermark (e.g. a source heartbeat)."""
        self.watermark = max(self.watermark, float(ts))
        panes = self._fire_ready()
        self._purge()
        return panes

    def end_of_input(self) -> list[Pane]:
        self.watermark = POS_INF
        panes = self._fire_ready()
        self._purge()
        return panes

    # --------------------------------------------------------------- ingest
    def ingest(self, event: Event, partition: int = 0) -> list[Pane]:
        if not 0 <= partition < self.partitions:
            raise ValueError("partition out of range")
        if event.event_id is not None:
            if event.event_id in self._seen_ids:
                self.metrics["duplicates"] += 1
                return []
            self._seen_ids[event.event_id] = event.ts
            span = getattr(self.window, "size", None)
            if span is not None:
                heapq.heappush(self._dedupe_heap, (
                    event.ts + span + self.allowed_lateness,
                    event.event_id))
        self.metrics["ingested"] += 1
        self._part_idle[partition] = False
        self._part_max[partition] = max(self._part_max[partition], event.ts)
        self._recompute_watermark()

        panes: list[Pane] = []
        accepted = False
        for start, end in self._assign(event):
            if self.watermark >= end + self.allowed_lateness:
                continue  # too late for this window
            accepted = True
            agg = self._state[(event.key, start, end)]
            was_fired = agg.fired_on_time
            agg.add(event.value)
            if was_fired:
                panes.append(self._pane(event.key, start, end, agg, "LATE"))
            elif (self.early_count is not None
                  and agg.since_early >= self.early_count
                  and self.watermark < end):
                agg.since_early = 0
                panes.append(self._pane(event.key, start, end, agg, "EARLY"))
        if not accepted:
            self.metrics["late_dropped"] += 1
            self.late_events.append(event)
        panes.extend(self._fire_ready())
        self._purge()
        return panes

    def _assign(self, event: Event) -> list[tuple[float, float]]:
        """Assign windows, creating/merging state. Returns final windows."""
        if not isinstance(self.window, Session):
            # Never create state for a window that is already too
            # late: it would fire as an empty pane.
            windows = [(s_, e) for s_, e in self.window.assign(event.ts)
                       if self.watermark < e + self.allowed_lateness]
            for start, end in windows:
                if (event.key, start, end) not in self._state:
                    self._add_state(event.key, start, end, _Agg())
            return windows
        # Session: merge every existing session overlapping [ts, ts+gap).
        start, end = event.ts, event.ts + self.window.gap
        # Prospective merged interval first: a too-late event must not
        # mutate (or resurrect) existing session state.
        p_start, p_end, changed = start, end, True
        while changed:
            changed = False
            for (s, e) in list(self._by_key.get(event.key, ())):
                if s < p_end and p_start < e:
                    if s < p_start or e > p_end:
                        p_start, p_end = min(p_start, s), max(p_end, e)
                        changed = True
        if self.watermark >= p_end + self.allowed_lateness:
            return []
        merged = _Agg()
        for (s, e) in list(self._by_key.get(event.key, ())):
            if s < end and start < e:
                start, end = min(start, s), max(end, e)
                merged.merge(self._state[(event.key, s, e)])
                self._del_state(event.key, s, e)
        # The merge may now overlap further sessions (bridging); repeat
        # until stable. Each pass removes at least one window or stops.
        changed = True
        while changed:
            changed = False
            for (s, e) in list(self._by_key.get(event.key, ())):
                if s < end and start < e:
                    start, end = min(start, s), max(end, e)
                    merged.merge(self._state[(event.key, s, e)])
                    self._del_state(event.key, s, e)
                    changed = True
        self._add_state(event.key, start, end, merged)
        return [(start, end)]

    # ---------------------------------------------------------------- firing
    def _pane(self, key, start, end, agg: _Agg, firing: str) -> Pane:
        self.metrics[f"panes_{firing.lower()}"] += 1
        return Pane(key, start, end, agg.count, agg.total,
                    agg.minimum, agg.maximum, firing, self.watermark)

    def _fire_ready(self) -> list[Pane]:
        panes = []
        while self._fire_heap and self._fire_heap[0][0] <= self.watermark:
            end, key, start = heapq.heappop(self._fire_heap)
            agg = self._state.get((key, start, end))
            if agg is None or agg.fired_on_time:
                continue  # merged away, purged, or already fired
            agg.fired_on_time = True
            agg.since_early = 0
            panes.append(self._pane(key, start, end, agg, "ON_TIME"))
        return panes

    def _purge(self) -> None:
        horizon = self.watermark - self.allowed_lateness
        while self._purge_heap and self._purge_heap[0][0] <= horizon:
            end, key, start = heapq.heappop(self._purge_heap)
            if (key, start, end) in self._state:
                self._del_state(key, start, end)
                self.metrics["windows_purged"] += 1
        # Prune dedupe ids only once every window the event could join
        # has closed: window end <= ts + span for tumbling/sliding.
        # Session windows can merge arbitrarily far, so ids are kept
        # (bounded by checkpoint retention, stated in the README).
        while (self._dedupe_heap
               and self._dedupe_heap[0][0] <= self.watermark):
            _, event_id = heapq.heappop(self._dedupe_heap)
            self._seen_ids.pop(event_id, None)

    @property
    def state_size(self) -> int:
        return len(self._state)

    # ------------------------------------------------------------ checkpoint
    def checkpoint(self) -> str:
        return json.dumps({
            "window": self.window.spec(),
            "out_of_orderness": self.out_of_orderness,
            "allowed_lateness": self.allowed_lateness,
            "partitions": self.partitions,
            "early_count": self.early_count,
            "part_max": [None if v == NEG_INF else v for v in self._part_max],
            "part_idle": self._part_idle,
            "watermark": None if self.watermark in (NEG_INF, POS_INF)
                         else self.watermark,
            "state": [[k, s, e, agg.to_dict()]
                      for (k, s, e), agg in sorted(self._state.items())],
            "seen_ids": self._seen_ids,
            "metrics": self.metrics,
        }, sort_keys=True)

    @classmethod
    def restore(cls, blob: str) -> "WindowProcessor":
        d = json.loads(blob)
        p = cls(_window_from_spec(d["window"]),
                out_of_orderness=d["out_of_orderness"],
                allowed_lateness=d["allowed_lateness"],
                partitions=d["partitions"], early_count=d["early_count"])
        p._part_max = [NEG_INF if v is None else v for v in d["part_max"]]
        p._part_idle = list(d["part_idle"])
        p.watermark = NEG_INF if d["watermark"] is None else d["watermark"]
        for k, s_, e, a in d["state"]:
            p._add_state(k, s_, e, _Agg.from_dict(a))
        p._seen_ids = dict(d["seen_ids"])
        span = getattr(p.window, "size", None)
        if span is not None:
            p._dedupe_heap = [(ts + span + p.allowed_lateness, i)
                              for i, ts in p._seen_ids.items()]
            heapq.heapify(p._dedupe_heap)
        p.metrics = dict(d["metrics"])
        return p


# --------------------------------------------------------------------- join
@dataclass(frozen=True)
class JoinMatch:
    key: str
    left: Event
    right: Event


class IntervalJoin:
    """Stream-stream interval join: left.ts in [right.ts-before,
    right.ts+after]. Both sides buffered per key; state is purged as
    the watermark (min of the two sides, bounded out-of-orderness)
    passes the point where no future event can match."""

    def __init__(self, *, before: float, after: float,
                 out_of_orderness: float = 0.0):
        if before < 0 or after < 0:
            raise ValueError("interval bounds must be >= 0")
        self.before, self.after = float(before), float(after)
        self.out_of_orderness = float(out_of_orderness)
        self._left: dict[str, list[Event]] = {}
        self._right: dict[str, list[Event]] = {}
        self._max = {"left": NEG_INF, "right": NEG_INF}
        self.watermark = NEG_INF
        self.metrics = {"matches": 0, "purged": 0}

    def _advance(self, side: str, ts: float) -> None:
        self._max[side] = max(self._max[side], ts)
        if NEG_INF not in self._max.values():
            self.watermark = max(
                self.watermark,
                min(self._max.values()) - self.out_of_orderness)
        # A left event can no longer match once watermark > ts + before
        # (any future right event has ts >= watermark, needing
        # left.ts >= right.ts - before); symmetric for right + after.
        for buf, slack in ((self._left, self.before),
                           (self._right, self.after)):
            for key in list(buf):
                kept = [e for e in buf[key]
                        if e.ts + slack >= self.watermark]
                self.metrics["purged"] += len(buf[key]) - len(kept)
                if kept:
                    buf[key] = kept
                else:
                    del buf[key]

    def ingest_left(self, event: Event) -> list[JoinMatch]:
        matches = [JoinMatch(event.key, event, r)
                   for r in self._right.get(event.key, [])
                   if r.ts - self.before <= event.ts <= r.ts + self.after]
        self._left.setdefault(event.key, []).append(event)
        self.metrics["matches"] += len(matches)
        self._advance("left", event.ts)
        return matches

    def ingest_right(self, event: Event) -> list[JoinMatch]:
        matches = [JoinMatch(event.key, l, event)
                   for l in self._left.get(event.key, [])
                   if event.ts - self.before <= l.ts <= event.ts + self.after]
        self._right.setdefault(event.key, []).append(event)
        self.metrics["matches"] += len(matches)
        self._advance("right", event.ts)
        return matches

    @property
    def state_size(self) -> int:
        return (sum(len(v) for v in self._left.values())
                + sum(len(v) for v in self._right.values()))
