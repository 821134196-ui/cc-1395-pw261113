#!/usr/bin/env python3
"""Benchmark: peak buffered state and read/write counts for the same data.

Compares three generation policies on identical input:

* ``edge-tight``    -- edge-triggered spill with a small budget (memory is
  pressured from the start; spills only when full);
* ``edge-late``     -- edge-triggered spill with a large budget, then a
  mid-stream memory-shrink notification forces the switch ("spill after
  memory got tight");
* ``pointwise-early`` -- fixed-interval spills sized to the *small* budget,
  i.e. "flush early" -- each segment is durable sooner and peak is lower even
  though the big budget would have allowed much more buffering.

The merge is identical in all three runs; only generation differs, and all
three produce the identical total-order output (verified).

Metrics:
* peak buffered records / bytes during generation (PeakMeter);
* generation I/O: write calls, records written, bytes written;
* total I/O across generation + merge (read + write + fsync calls);
* number of spill runs, and total files created/deleted.

Run from the project root:  python3 scripts/bench.py [--n 200000] [--keys 5000]
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from external_sort.meters import IOMeter, PeakMeter
from external_sort.record import Record, stable_key
from external_sort.runs import RunStore
from external_sort.rungenerator import RunGenerator
from external_sort.merge import MergeOperator, Control
from external_sort.state import Plan
from external_sort.sorter import SortJob


def build_input(n: int, keys: int, seed: int):
    """Keep input generation out of the measured region."""
    rnd = random.Random(seed)
    recs = [Record(key=rnd.randrange(keys), seq=i,
                   payload=rnd.randbytes(8)) for i in range(n)]
    return recs, [len(r.enc()) for r in recs]


def run_case(name: str, recs, sizes, *, budget: int, shrink_at=None,
             shrink_to=None, spill_every=None) -> dict:
    work = tempfile.mkdtemp(prefix=f"bench-{name}-")
    try:
        job = SortJob(work, mode="kway", fan_in=8, budget_records=budget)
        gen_start = time.perf_counter()
        if spill_every is not None:
            job.generate(recs, sizes, strategy="pointwise", spill_every=spill_every)
        elif shrink_at is not None:
            job.generate(recs, sizes, strategy="edge",
                         shrink_at=shrink_at, shrink_to=shrink_to)
        else:
            job.generate(recs, sizes, strategy="edge")
        gen_elapsed = time.perf_counter() - gen_start
        gen_io = job.io.snapshot()
        gen_peak = job.peak.snapshot()
        runs = len(job.plan.pending)

        merge_start = time.perf_counter()
        job.merge(Control())
        merge_elapsed = time.perf_counter() - merge_start
        total_io = job.io.snapshot()

        # Verify the ordering matches the reference exactly.
        out = [r for _, r in job.read_output()]
        expected = sorted(recs, key=stable_key)
        ok = [stable_key(r) for r in out] == [stable_key(r) for r in expected]
        return {
            "case": name,
            "budget": budget,
            "shrink_at": shrink_at,
            "shrink_to": shrink_to,
            "spill_every": spill_every,
            "runs": runs,
            "merge_passes": job.plan.pass_index + 1,
            "gen_peak_records": gen_peak["peak_records"],
            "gen_peak_bytes": gen_peak["peak_bytes"],
            "gen_writes": gen_io["writes"],
            "gen_records_written": gen_io["records_written"],
            "gen_bytes_written": gen_io["bytes_written"],
            "total_reads": total_io["reads"],
            "total_writes": total_io["writes"],
            "total_fsyncs": total_io["fsyncs"],
            "total_records_read": total_io["records_read"],
            "files_created": total_io["files_created"],
            "files_deleted": total_io["files_deleted"],
            "gen_seconds": round(gen_elapsed, 3),
            "merge_seconds": round(merge_elapsed, 3),
            "order_ok": ok,
        }
    finally:
        shutil.rmtree(work, ignore_errors=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=200_000)
    ap.add_argument("--keys", type=int, default=5_000)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--small-budget", type=int, default=2_000)
    ap.add_argument("--big-budget", type=int, default=20_000)
    ap.add_argument("--out", default=None)
    args = ap.parse_args(argv)

    print(f"input: n={args.n}, keys={args.keys}, seed={args.seed}", file=sys.stderr)
    recs, sizes = build_input(args.n, args.keys, args.seed)

    cases = [
        # tiny budget => continuous memory pressure, edge-triggered spills
        dict(name="edge-tight", budget=args.small_budget),
        # generous budget, but a notification mid-stream squeezes it down
        dict(name="shrink-midstream", budget=args.big_budget,
             shrink_at=args.n // 4, shrink_to=args.small_budget),
        # flush early at a fixed interval matching the small budget
        dict(name="flush-early", budget=args.big_budget,
             spill_every=args.small_budget),
    ]

    rows = []
    for c in cases:
        row = run_case(recs=recs, sizes=sizes, **c)
        rows.append(row)
        print(json.dumps(row, sort_keys=True))

    all_ok = all(r["order_ok"] for r in rows)
    print(f"\nall orders correct: {all_ok}", file=sys.stderr)

    if args.out:
        with open(args.out, "w") as fh:
            json.dump(rows, fh, indent=2)
        print(f"wrote {args.out}", file=sys.stderr)
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
