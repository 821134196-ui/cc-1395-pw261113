"""Crash safety: a torn write is discarded and replay is exact.

These tests simulate the two crash windows the persistence model must survive:

* a stop *before* the plan is journaled -> the journal still names the older,
  smaller durable prefix; the extra bytes on disk are discarded on resume;
* a corrupted / truncated trailing record on a run file -> a complete run is
  always newline-terminated, so a torn tail reads as EOF and the record is
  simply re-read from the last good cursor.

Neither may lose or duplicate a record, and neither may disturb stability.
"""

from __future__ import annotations

import os
import unittest

from external_sort.merge import Control, Interrupted, Paused
from external_sort.record import Record, stable_key
from external_sort.sorter import SortJob
from tests.helpers import TempDirTest, assert_stable, make_records, sizes_of


def reference(recs):
    return sorted(recs, key=stable_key)


class TestCrashRecovery(TempDirTest):
    def test_torn_output_tail_is_discarded_on_resume(self):
        recs = make_records(300, keys=6, seed=31)
        ref = reference(recs)
        job = SortJob(self.tmp, mode="kway", fan_in=4, budget_records=24)
        job.generate(recs, sizes_of(recs), strategy="edge")
        # Drive until a non-final group has a durable prefix, then stop.
        for _ in range(10_000):
            try:
                job.merge(Control(interrupt_after=13))
            except Interrupted:
                if job.plan.target is not None and not job.plan.target.final \
                        and job.plan.target.bytes > 0:
                    break
            else:
                if job.plan.done():
                    break
        else:
            self.skipTest("never reached a partial non-final target")
        t = job.plan.target
        self.assertGreater(t.bytes, 0)
        # Simulate a crash mid-write: append garbage past the journaled prefix.
        with open(t.path, "ab") as fh:
            fh.write(b'{"k": 999, "s": 0, "p": "')   # torn, unterminated line
        # Reload from the journal (a fresh process would do exactly this).
        plan = job.load()
        job2 = SortJob(self.tmp, mode=plan.mode, fan_in=plan.fan_in)
        job2.plan = plan
        while not job2.plan.done():
            try:
                job2.merge(Control())
            except Paused:
                pass
        out = [r for _, r in job2.read_output()]
        assert_stable(self, out, ref)

    def test_truncated_run_record_reads_as_eof(self):
        """A run's torn trailing line must not raise; it reads as EOF."""
        import tempfile
        from external_sort.meters import IOMeter, PeakMeter
        from external_sort.runs import RunCursor, RunStore
        from external_sort.state import RunDescriptor
        io = IOMeter()
        peak = PeakMeter()
        store = RunStore(self.tmp, io)
        w = store.new_writer()
        for i in range(5):
            w.append(Record(key=i, seq=i, payload=b"p"))
        desc = w.finalize()
        # Corrupt: cut the last line in half.
        with open(desc.path, "rb") as fh:
            data = fh.read()
        cut = data.rfind(b"\n", 0, len(data) - 1) + 1
        with open(desc.path, "wb") as fh:
            fh.write(data[:cut + 3])
        cur = RunCursor(desc, store, peak)
        got = []
        while cur.peek() is not None:
            got.append(cur.advance())
        cur.close()
        self.assertLessEqual(len(got), 5)
        for i, r in enumerate(got):
            self.assertEqual((r.key, r.seq), (i, i))

    def test_resume_from_journal_reproduces_exact_stream(self):
        recs = make_records(200, keys=5, seed=32)
        ref = reference(recs)
        job = SortJob(self.tmp, mode="two-way", fan_in=2, budget_records=16)
        job.generate(recs, sizes_of(recs), strategy="edge")
        # A chain of interrupts each time the journal is reloaded from disk.
        while not job.plan.done():
            try:
                job.merge(Control(interrupt_after=9))
            except Interrupted:
                pass
            if not job.plan.done():
                plan = job.load()
                job = SortJob(self.tmp, mode=plan.mode, fan_in=plan.fan_in)
                job.plan = plan
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, ref)


if __name__ == "__main__":
    unittest.main()
