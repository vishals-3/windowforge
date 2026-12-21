import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from windowforge import (Event, IntervalJoin, Session, Sliding, Tumbling,
                         WindowProcessor)


def ev(key, ts, value=1.0, eid=None):
    return Event(key, float(ts), float(value), eid)


class TumblingTest(unittest.TestCase):
    def test_on_time_firing_and_aggregates(self):
        p = WindowProcessor(Tumbling(10), out_of_orderness=5)
        self.assertEqual(p.ingest(ev("a", 1, 2)), [])
        self.assertEqual(p.ingest(ev("a", 9, 4)), [])
        self.assertEqual(p.ingest(ev("b", 3, 10)), [])
        # max=14 -> watermark 9, window [0,10) not yet closed
        self.assertEqual(p.ingest(ev("a", 14, 1)), [])
        panes = p.ingest(ev("a", 16, 1))  # watermark 11 closes [0,10)
        by_key = {pane.key: pane for pane in panes}
        self.assertEqual(set(by_key), {"a", "b"})
        self.assertEqual((by_key["a"].count, by_key["a"].total,
                          by_key["a"].avg, by_key["a"].firing),
                         (2, 6.0, 3.0, "ON_TIME"))
        self.assertEqual(by_key["b"].maximum, 10.0)
        # state for closed windows purged (lateness 0)
        self.assertEqual(p.state_size, 1)

    def test_out_of_order_within_bound_is_on_time(self):
        p = WindowProcessor(Tumbling(10), out_of_orderness=5)
        p.ingest(ev("a", 14))
        panes = p.ingest(ev("a", 2))       # watermark 9 < end 10
        self.assertEqual(panes, [])
        panes = p.advance_watermark(10)
        self.assertEqual([(x.key, x.count, x.firing) for x in panes],
                         [("a", 1, "ON_TIME")])

    def test_late_within_lateness_then_side_output(self):
        p = WindowProcessor(Tumbling(10), allowed_lateness=5)
        p.ingest(ev("a", 1, 2))
        panes = p.advance_watermark(10)
        self.assertEqual(panes[0].firing, "ON_TIME")
        panes = p.ingest(ev("a", 3, 4))    # late but within lateness
        self.assertEqual([(x.count, x.total, x.firing) for x in panes],
                         [(2, 6.0, "LATE")])
        p.advance_watermark(15)             # end + lateness reached
        self.assertEqual(p.state_size, 0)
        self.assertEqual(p.ingest(ev("a", 4, 100)), [])
        self.assertEqual([e.value for e in p.late_events], [100.0])
        self.assertEqual(p.metrics["late_dropped"], 1)

    def test_early_count_trigger_accumulates(self):
        p = WindowProcessor(Tumbling(100), early_count=2)
        self.assertEqual(p.ingest(ev("a", 1)), [])
        panes = p.ingest(ev("a", 2))
        self.assertEqual([(x.count, x.firing) for x in panes],
                         [(2, "EARLY")])
        panes = p.ingest(ev("a", 3)) + p.ingest(ev("a", 4))
        self.assertEqual([(x.count, x.firing) for x in panes],
                         [(4, "EARLY")])
        panes = p.end_of_input()
        self.assertEqual([(x.count, x.firing) for x in panes],
                         [(4, "ON_TIME")])

    def test_dedupe_and_pruning(self):
        p = WindowProcessor(Tumbling(10))
        p.ingest(ev("a", 1, eid="e1"))
        self.assertEqual(p.ingest(ev("a", 1, eid="e1")), [])
        self.assertEqual(p.metrics["duplicates"], 1)
        # duplicate inside a still-open large window must not recount
        q = WindowProcessor(Tumbling(100))
        q.ingest(ev("a", 1, eid="x"))
        q.ingest(ev("a", 60, eid="y"))     # watermark 60, window open
        q.ingest(ev("a", 1, eid="x"))
        panes = q.end_of_input()
        self.assertEqual(panes[0].count, 2)

    def test_partitions_and_idle(self):
        p = WindowProcessor(Tumbling(10), partitions=2)
        p.ingest(ev("a", 1), partition=0)
        panes = p.ingest(ev("a", 50), partition=0)
        self.assertEqual(panes, [])        # partition 1 unseen, holds wm
        panes = p.mark_idle(1)
        self.assertEqual([(x.start, x.count) for x in panes], [(0.0, 1)])
        # a fresh event on the idle partition reactivates it
        p.ingest(ev("a", 55), partition=1)
        self.assertEqual(p.watermark, 50.0)  # min(50, 55), monotonic

    def test_watermark_never_retreats(self):
        p = WindowProcessor(Tumbling(10), out_of_orderness=100)
        p.advance_watermark(50)
        p.ingest(ev("a", 1))
        self.assertEqual(p.watermark, 50.0)


class SlidingSessionTest(unittest.TestCase):
    def test_sliding_assignment(self):
        self.assertEqual(Sliding(30, 10).assign(25.0),
                         [(0.0, 30.0), (10.0, 40.0), (20.0, 50.0)])
        p = WindowProcessor(Sliding(30, 10))
        p.ingest(ev("a", 25, 3))
        panes = p.end_of_input()
        self.assertEqual([(x.start, x.count, x.total) for x in panes],
                         [(0.0, 1, 3.0), (10.0, 1, 3.0), (20.0, 1, 3.0)])

    def test_session_merge_and_bridge(self):
        p = WindowProcessor(Session(10), out_of_orderness=100)
        p.ingest(ev("a", 0, 1))
        p.ingest(ev("a", 5, 2))            # extends session to [0,15)
        p.ingest(ev("a", 30, 4))           # separate [30,40)
        self.assertEqual(p.state_size, 2)
        p.ingest(ev("a", 14, 8))           # bridges: [0,24) still < 30
        self.assertEqual(p.state_size, 2)
        p.ingest(ev("a", 23, 16))          # [0,33) overlaps [30,40)
        self.assertEqual(p.state_size, 1)
        panes = p.end_of_input()
        self.assertEqual([(x.start, x.end, x.count, x.total) for x in panes],
                         [(0.0, 40.0, 5, 31.0)])

    def test_session_too_late_does_not_mutate(self):
        p = WindowProcessor(Session(10))
        p.ingest(ev("a", 0))
        p.advance_watermark(20)            # fires + purges [0,10)
        self.assertEqual(p.state_size, 0)
        self.assertEqual(p.ingest(ev("a", 1)), [])
        self.assertEqual(p.state_size, 0)  # not resurrected
        self.assertEqual(len(p.late_events), 1)


class CheckpointTest(unittest.TestCase):
    def test_restore_no_reemit_no_double_count(self):
        p = WindowProcessor(Tumbling(10), allowed_lateness=5,
                            out_of_orderness=2)
        p.ingest(ev("a", 1, 2, eid="e1"))
        p.ingest(ev("a", 12, 1, eid="e2"))  # watermark 10: fires [0,10)
        blob = p.checkpoint()
        q = WindowProcessor.restore(blob)
        self.assertEqual(q.watermark, p.watermark)
        self.assertEqual(q.ingest(ev("a", 1, 2, eid="e1")), [])  # dedupe
        panes = q.ingest(ev("a", 3, 4, eid="e3"))                  # late
        self.assertEqual([(x.count, x.total, x.firing) for x in panes],
                         [(2, 6.0, "LATE")])
        panes = q.end_of_input()
        self.assertEqual([(x.start, x.count) for x in panes], [(10.0, 1)])

    def test_checkpoint_is_json_and_round_trips_config(self):
        p = WindowProcessor(Session(7), partitions=3, early_count=4)
        q = WindowProcessor.restore(p.checkpoint())
        self.assertEqual(q.window.gap, 7.0)
        self.assertEqual((q.partitions, q.early_count), (3, 4))


class IntervalJoinTest(unittest.TestCase):
    def test_matches_both_directions_and_key_isolation(self):
        j = IntervalJoin(before=5, after=5)
        self.assertEqual(j.ingest_left(ev("a", 100)), [])
        matches = j.ingest_right(ev("a", 103))
        self.assertEqual(len(matches), 1)
        self.assertEqual(j.ingest_right(ev("b", 103)), [])   # other key
        self.assertEqual(j.ingest_left(ev("a", 120)), [])     # outside
        matches = j.ingest_right(ev("a", 118))
        self.assertEqual([(m.left.ts, m.right.ts) for m in matches],
                         [(120.0, 118.0)])

    def test_state_purged_by_watermark(self):
        j = IntervalJoin(before=5, after=5)
        for t in range(0, 200, 10):
            j.ingest_left(ev("a", t))
            j.ingest_right(ev("a", t))
        # only the tail within the interval of the watermark survives
        self.assertLessEqual(j.state_size, 4)
        self.assertGreater(j.metrics["purged"], 0)


class ValidationTest(unittest.TestCase):
    def test_bad_config(self):
        with self.assertRaises(ValueError):
            Tumbling(0)
        with self.assertRaises(ValueError):
            Sliding(10, 20)
        with self.assertRaises(ValueError):
            WindowProcessor(Tumbling(10), partitions=0)
        p = WindowProcessor(Tumbling(10))
        with self.assertRaises(ValueError):
            p.ingest(ev("a", 1), partition=3)


if __name__ == "__main__":
    unittest.main()
