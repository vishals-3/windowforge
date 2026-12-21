# windowforge architecture

## Model

Event time is the only clock. A watermark `W` is the operator's
claim that no future event with `ts < W` is expected on time; it is
`min` over active input partitions of `max_ts_seen - bound`, and it
never retreats. Everything else — firing, lateness, state cleanup,
dedupe pruning, join-buffer purge — is derived from that one number,
which is what makes the semantics testable without sleeping.

## Firing and cleanup

A window `[start, end)` fires ON_TIME when `W >= end`. It accepts
late events while `W < end + allowed_lateness`, firing an
accumulating LATE pane per late event, and its state is purged at
`W >= end + allowed_lateness`. An event whose every assigned window
is already past that horizon goes to the late side output.

Two implementation details matter:

- **No state for too-late windows.** Assignment filters out windows
  already past the horizon before creating state; otherwise a
  too-late event creates an empty aggregate that immediately fires
  as an empty pane. Session assignment likewise computes the
  prospective merged interval first and refuses to mutate existing
  sessions for a too-late event.
- **Heaps, not scans.** Firing and purging pop from end-time heaps
  (`(end, key, start)`), skipping stale entries left by session
  merges. The scan-per-event version was O(state) per event and
  hung on the 200k-event bench; heaps plus a per-key session index
  brought tumbling to ~192k events/s in pure Python.

## Sessions

Each event opens `[ts, ts + gap)`; overlapping sessions for the key
merge, repeatedly, since a merge can bridge further sessions.
Aggregates are restricted to mergeable ones (count/sum/min/max, avg
derived) precisely so merging is exact. A merged window inherits
`fired_on_time` if any part fired, so a late bridge produces a LATE
pane rather than a second ON_TIME pane.

## Deduplication

Event ids map to event timestamps. An id may be forgotten only when
every window the event could join has closed: for tumbling/sliding
that is `W >= ts + size + lateness` (window end ≤ ts + size),
tracked with an expiry heap. Pruning at `ts + lateness` would be
wrong — a redelivery into a still-open large window would
double-count, and there is a regression test for exactly that.
Session windows can merge arbitrarily far, so their ids are kept;
bounding them needs checkpoint retention, stated as a limit.

## Checkpointing

The checkpoint is plain JSON: config, per-partition maxima/idle
flags, watermark, window aggregates, dedupe ids, metrics. Heaps and
the per-key index are derived state and rebuilt on restore. The
contract tested is: restore, redeliver a pre-checkpoint event (it
is deduped), send a late event (one LATE pane with the full
accumulated aggregate), then end input (remaining windows fire
once, nothing re-emits).

## Interval join

Both sides buffer per key; a match is emitted when the second side
arrives. The watermark is `min(left_max, right_max) - bound`. A
buffered left event is purged once `W > ts + before` (any future
right event has `ts >= W` and would need `left.ts >= right.ts -
before`); symmetrically right events purge at `W > ts + after`.
