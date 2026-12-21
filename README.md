# windowforge

[![CI](https://github.com/vishals-3/windowforge/actions/workflows/ci.yml/badge.svg)](https://github.com/vishals-3/windowforge/actions/workflows/ci.yml)

An event-time stream-processing core in dependency-free Python 3.11+ —
the layer underneath Flink, Beam and Kafka Streams: watermarks,
window assignment, triggers, late data, and state cleanup, with
deterministic injected time (no wall clock anywhere).

## What it does

- **Watermarks**: bounded out-of-orderness per input partition,
  combined by `min`, monotonic; idle partitions can be marked so
  they stop holding the watermark back, and reactivate on their next
  event. An unseen active partition blocks progress, as it should.
- **Windows**: tumbling, sliding, and session windows. Session
  windows merge when an event bridges two of them — including a late
  event, as long as it is within the allowed lateness.
- **Triggers / panes**: accumulating panes with an optional early
  count trigger, an on-time firing when the watermark passes the
  window end, and late firings for events arriving within the
  allowed lateness. Events later than that go to a late side output
  (`late_events`) instead of being silently dropped.
- **Aggregates**: count / sum / min / max / avg per key per window —
  all mergeable, which is what session merging requires.
- **Deduplication**: event ids are remembered and redeliveries
  dropped; ids are pruned only once every window the event could
  join has closed (session ids are kept, since sessions can merge
  arbitrarily far — see limits).
- **State GC**: window state is purged once
  `watermark >= end + allowed_lateness`, via end-time heaps, so
  firing/purging is O(log n) per window rather than an O(state) scan
  per event.
- **Checkpoint / restore**: the full operator state (watermarks,
  window aggregates, dedupe set, metrics) serializes to JSON; a
  restored operator neither re-emits on-time panes nor double-counts
  redeliveries from before the checkpoint.
- **Interval join**: stream–stream join (`left.ts` within
  `[right.ts - before, right.ts + after]`) with the same watermark
  discipline purging buffered state.

```python
from windowforge import Event, Tumbling, WindowProcessor

p = WindowProcessor(Tumbling(60), out_of_orderness=5,
                    allowed_lateness=10)
for event in stream:
    for pane in p.ingest(event):        # EARLY / ON_TIME / LATE
        emit(pane.key, pane.start, pane.count, pane.avg)
for pane in p.end_of_input():
    emit(pane.key, pane.start, pane.count, pane.avg)
```

## Measured

Seeded bench (`python3 bench/bench.py 200000`, Python 3.12): 200k
events, 100 keys, up to 5s disorder against a 5s bound —

| assigner | throughput | panes | late dropped |
|---|---|---|---|
| tumbling 60s | ~192k events/s | 3,400 | 0 |
| session gap 30s | ~96k events/s | 100 | 0 |

Final state is 0 in both: every window fired and was purged. The
first version scanned all window state on every event to find
ready windows and effectively hung on this bench; the shipped
version uses end-time heaps plus a per-key session index.

## Tests

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v   # 15 tests
python3 bench/bench.py 200000
```

Covered: on-time firing and aggregates, out-of-order-within-bound,
late-within-lateness then side output, early accumulating trigger,
dedupe (including inside a still-open large window), multi-partition
watermarks and idle marking, watermark monotonicity, sliding
assignment, session merge/bridge, too-late session events not
mutating state, checkpoint/restore with no re-emission or
double-counting, interval join in both directions with key isolation
and watermark purge, and config validation.

## Honest limits

Single process, in-memory state, no retractions (late panes are
accumulating updates, Beam-style), no processing-time timers, no
custom aggregate functions, and dedupe is only as durable as the
last checkpoint. Session-window dedupe ids are not pruned (a session
can merge arbitrarily far into the future), so long-running session
jobs need checkpoint retention to bound that set. This is the
operator core, not a cluster: no partitioning/shuffle, no
exactly-once sink commits, no SQL.
