"""Run generation: spill strategies and the memory-reduction notification."""

from __future__ import annotations

import unittest

from external_sort.merge import Control, Interrupted, Paused
from external_sort.record import stable_key
from external_sort.sorter import SortJob
from tests.helpers import TempDirTest, assert_stable, make_records, sizes_of


def reference(recs):
    return sorted(recs, key=stable_key)


class TestGenerator(TempDirTest):
    def _generate(self, recs, **kw):
        job = SortJob(self.tmp, **kw)
        strategy = kw.pop("strategy", "edge")
        return job, strategy

    def test_pointwise_spills_at_fixed_counts(self):
        recs = make_records(240, keys=8, seed=41)
        job, _ = self._generate(recs, budget_records=64)
        job.generate(recs, sizes_of(recs), strategy="pointwise", spill_every=20)
        self.assertEqual(len(job.plan.pending), 12)  # 240 / 20
        self.assertTrue(all(r.records == 20 for r in job.plan.pending))
        job.merge()
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, reference(recs))

    def test_edge_spills_on_budget(self):
        recs = make_records(240, keys=8, seed=42)
        job, _ = self._generate(recs, budget_records=16)
        job.generate(recs, sizes_of(recs), strategy="edge")
        self.assertEqual(len(job.plan.pending), 15)  # 240 / 16
        job.merge()
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, reference(recs))

    def test_shrink_notification_midstream(self):
        recs = make_records(300, keys=9, seed=43)
        job, _ = self._generate(recs, budget_records=50)
        job.generate(recs, sizes_of(recs), strategy="edge",
                     shrink_at=100, shrink_to=10)
        # First 100 records spilled under the old budget, the rest under 10.
        runs = job.plan.pending
        self.assertLessEqual(max(r.records for r in runs), 50)
        self.assertGreater(sum(1 for r in runs if r.records <= 10), 0)
        job.merge()
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, reference(recs))

    def test_pointwise_peak_never_exceeds_spill_every(self):
        recs = make_records(500, keys=5, seed=44)
        job, _ = self._generate(recs, budget_records=1000)
        job.generate(recs, sizes_of(recs), strategy="pointwise", spill_every=16)
        # Peak during generation is bounded by the spill interval, not the
        # (much larger) budget.
        self.assertLessEqual(job.peak.snapshot()["peak_records"], 16)

    def test_edge_peak_bounded_by_budget(self):
        recs = make_records(500, keys=5, seed=45)
        job, _ = self._generate(recs, budget_records=16)
        job.generate(recs, sizes_of(recs), strategy="edge")
        self.assertLessEqual(job.peak.snapshot()["peak_records"], 16)


if __name__ == "__main__":
    unittest.main()
