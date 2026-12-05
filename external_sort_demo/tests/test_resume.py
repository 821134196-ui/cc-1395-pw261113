"""Resumption: interrupts and downstream pauses never change the order.

The central invariant: for identical input, the emitted stream is the total
order ``(key, seq)`` regardless of where an interruption or pause fell.  A
resume must reproduce it exactly -- not merely "sorted with seq increasing
per key", but the *same* byte-for-byte sequence.
"""

from __future__ import annotations

import unittest

from external_sort.merge import Control, Interrupted, Paused
from external_sort.record import stable_key
from external_sort.sorter import SortJob
from tests.helpers import TempDirTest, assert_stable, make_records, sizes_of, read_all


def reference(recs):
    return sorted(recs, key=stable_key)


class TestResume(TempDirTest):
    def _job(self, recs, **kw):
        kw.setdefault("budget_records", 24)
        job = SortJob(self.tmp, **kw)
        job.generate(recs, sizes_of(recs), strategy=kw.pop("strategy", "edge"))
        return job

    def _drain_through_interrupts(self, job, interrupt_every, max_steps=10_000):
        """Repeatedly run merge, each call stopping after N records, until done."""
        steps = 0
        while not job.plan.done():
            ctrl = Control(interrupt_after=interrupt_every)
            try:
                job.merge(ctrl)
            except Interrupted:
                pass
            steps += 1
            if steps > max_steps:
                raise AssertionError("merge did not converge")

    def test_interrupt_after_every_n_records_matches_reference(self):
        recs = make_records(700, keys=12, seed=7)
        for n in (1, 3, 7, 50):
            job = self._job(recs, mode="kway", fan_in=6)
            self._drain_through_interrupts(job, n)
            out = [r for _, r in job.read_output()]
            assert_stable(self, out, reference(recs))

    def test_interrupt_in_each_mode(self):
        recs = make_records(400, keys=8, seed=8)
        ref = reference(recs)
        for mode, fan in [("two-way", 2), ("kway", 3), ("kway", 9)]:
            job = self._job(recs, mode=mode, fan_in=fan)
            self._drain_through_interrupts(job, 5)
            out = [r for _, r in job.read_output()]
            assert_stable(self, out, ref)

    def test_downstream_pause_and_offset_resume(self):
        """Read output in chunks keyed by byte offset; stop and resume."""
        recs = make_records(500, keys=10, seed=9)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=5)
        # Yield the merge itself in small bursts, then read the final output.
        while not job.plan.done():
            try:
                job.merge(Control(emit_budget=13))
            except Paused:
                pass
        out_all = []
        offset = 0
        while True:
            chunk = [r for off, r in list(_take_first(job.read_output(offset), 9))]
            if not chunk:
                break
            out_all.extend(chunk)
            # byte offset after the last record consumed in this chunk
            offset = _offset_after(job, offset, 9)
        assert_stable(self, out_all, ref)

    def test_pause_midway_then_external_load_resume(self):
        """Pause, drop the job object, reload the plan from its journal, resume."""
        recs = make_records(600, keys=14, seed=10)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=8)
        try:
            job.merge(Control(emit_budget=40))
        except Paused:
            pass
        plan = job.load()  # fresh from disk, simulating a new process
        job2 = SortJob(self.tmp, mode=plan.mode, fan_in=plan.fan_in)
        job2.plan = plan
        # Interleave resumed merge and remaining pauses.
        while not job2.plan.done():
            try:
                job2.merge(Control(emit_budget=40))
            except Paused:
                pass
        out = [r for _, r in job2.read_output()]
        assert_stable(self, out, ref)

    def test_output_prefix_is_stable_across_pause(self):
        """Bytes already read by downstream are never rewritten by a resume."""
        recs = make_records(300, keys=9, seed=11)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=4)
        prefix_off = 0
        prefix = []
        # Drive the merge in small bursts until the *final* group has produced
        # a durable prefix long enough for a downstream reader to consume.
        for _ in range(10_000):
            if job.plan.done():
                break
            try:
                job.merge(Control(emit_budget=25))
            except Paused:
                pass
            if job.plan.target is not None and job.plan.target.final \
                    and job.plan.target.bytes > 0:
                # Read the durable prefix fresh; do not accumulate across
                # iterations while the same file keeps growing.
                current = []
                cur_off = 0
                for off, rec in job.read_output(0):
                    current.append(rec)
                    cur_off = off
                    if len(current) >= 10:
                        break
                if current:
                    prefix, prefix_off = current, cur_off
                    break
        self.assertGreaterEqual(len(prefix), 10)
        # Resume to completion, then re-read strictly from prefix_off.
        while not job.plan.done():
            try:
                job.merge(Control(emit_budget=50))
            except Paused:
                pass
        rest = [rec for _, rec in job.read_output(prefix_off)]
        combined = prefix + rest
        assert_stable(self, combined, ref)


class _take_first:
    def __init__(self, it, n):
        self.it = it
        self.n = n

    def __iter__(self):
        for i, item in enumerate(self.it):
            if i >= self.n:
                return
            yield item


def _offset_after(job, start, n):
    """Byte offset after the n-th record yielded from start."""
    last = start
    for i, (off, _rec) in enumerate(job.read_output(start)):
        last = off
        if i + 1 >= n:
            return last
    return last


if __name__ == "__main__":
    unittest.main()
