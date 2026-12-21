"""Bench: keyed tumbling aggregation + session windows, seeded.

Usage: python bench/bench.py [events]
"""
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from windowforge import Event, Session, Tumbling, WindowProcessor


def main(n: int = 200_000) -> None:
    rng = random.Random(7)
    events = []
    ts = 0.0
    for i in range(n):
        ts += rng.expovariate(1 / 0.01)          # ~100 events/sec/key-space
        # bounded disorder: jitter back up to 5s
        events.append(Event(f"key-{rng.randrange(100)}",
                            max(0.0, ts - rng.uniform(0, 5)),
                            rng.random(), f"e{i}"))
    for name, window in (("tumbling-60s", Tumbling(60)),
                         ("session-gap-30s", Session(30))):
        p = WindowProcessor(window, out_of_orderness=5,
                            allowed_lateness=10)
        start = time.perf_counter()
        panes = 0
        for e in events:
            panes += len(p.ingest(e))
        panes += len(p.end_of_input())
        elapsed = time.perf_counter() - start
        print(f"{name}: {n:,} events in {elapsed:.3f}s "
              f"({n / elapsed:,.0f} events/s), {panes:,} panes, "
              f"late_dropped={p.metrics['late_dropped']}, "
              f"windows_purged={p.metrics['windows_purged']}, "
              f"final_state={p.state_size}")
        assert p.state_size == 0


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 200_000)
