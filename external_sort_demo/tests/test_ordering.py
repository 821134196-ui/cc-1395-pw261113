"""Correctness: the produced order is the total order (key, seq), always."""

from __future__ import annotations

import unittest

from external_sort.record import Record, stable_key
from external_sort.sorter import SortJob
from tests.helpers import assert_stable, make_records, sizes_of


def reference_order(recs):
    return sorted(recs, key=stable_key)


class TestOrdering(unittest.TestCase):
    def _run(self, recs, **kw):
        import tempfile, shutil
        d = tempfile.mkdtemp()
        try:
            job = SortJob(d, **kw)
            job.generate(recs, sizes_of(recs), strategy=kw.pop("strategy", "edge"))
            job.merge()
            return [r for _, r in job.read_output()], job
        finally:
            shutil.rmtree(d, ignore_errors=True)

    def test_duplicate_keys_preserve_seq(self):
        recs = make_records(500, keys=5, seed=1)
        out, _ = self._run(recs, mode="kway", fan_in=8, budget_records=16)
        assert_stable(self, out, reference_order(recs))
        self.assertEqual(len(out), len(recs))

    def test_payload_never_breaks_order(self):
        # Same key, seq, but payload order reversed relative to seq, so if
        # payload leaked into comparison we would see a mismatch.
        recs = [Record(key=0, seq=i, payload=bytes([255 - i])) for i in range(50)]
        out, _ = self._run(recs, mode="kway", fan_in=4, budget_records=8)
        assert_stable(self, out, reference_order(recs))

    def test_mode_and_fan_in_do_not_change_result(self):
        recs = make_records(600, keys=20, seed=2)
        ref = reference_order(recs)
        for mode, fan in [("two-way", 2), ("kway", 3), ("kway", 7), ("kway", 16)]:
            out, _ = self._run(recs, mode=mode, fan_in=fan, budget_records=24)
            assert_stable(self, out, ref)

    def test_empty_input(self):
        out, _ = self._run([], mode="kway", fan_in=4, budget_records=8)
        self.assertEqual(out, [])

    def test_single_record(self):
        recs = [Record(key=9, seq=0, payload=b"z")]
        out, _ = self._run(recs, mode="kway", fan_in=4, budget_records=8)
        assert_stable(self, out, reference_order(recs))

    def test_single_run_promoted_without_merge(self):
        recs = make_records(10, keys=3, seed=3)
        out, job = self._run(recs, mode="kway", fan_in=8, budget_records=100)
        assert_stable(self, out, reference_order(recs))
        self.assertEqual(job.io.writes, len(recs))  # only the initial run writes


if __name__ == "__main__":
    unittest.main()
