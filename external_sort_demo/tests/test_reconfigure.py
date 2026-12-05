"""Mid-merge reconfiguration: shrinking memory and switching merge mode.

An upstream memory notification (or an explicit operator request) can arrive
after a group has emitted only part of its stream.  The operator must:

1. make the emitted prefix durable as a complete sorted run;
2. put every remaining source tail back on the queue;
3. adopt the new mode/fan-in for future groups.

Because the prefix is exactly the head of the total-order stream, rejoining
it with the tails is the continuation -- so the final output is identical
whether the switch happened or not, and stable same-key ordering is intact.
"""

from __future__ import annotations

import unittest

from external_sort.merge import Control, Interrupted, Paused
from external_sort.record import stable_key
from external_sort.sorter import SortJob
from tests.helpers import TempDirTest, assert_stable, make_records, sizes_of


def reference(recs):
    return sorted(recs, key=stable_key)


class TestReconfigure(TempDirTest):
    def _job(self, recs, **kw):
        kw.setdefault("budget_records", 24)
        job = SortJob(self.tmp, **kw)
        job.generate(recs, sizes_of(recs), strategy="edge")
        return job

    def test_shrink_fan_in_mid_group(self):
        recs = make_records(600, keys=15, seed=21)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=12)
        # First group runs with fan-in 12; before it finishes, shrink to 3.
        ctrl = Control(emit_budget=40, shrink_fan_in_to=3)
        started = False
        for _ in range(10_000):
            if job.plan.done():
                break
            try:
                job.merge(ctrl)
            except Paused:
                # On the first pause mid-group, request the fan-in shrink.
                if not started and job.plan.target is not None \
                        and job.plan.target.final is False:
                    started = True
                    ctrl = Control(emit_budget=40,
                                   reconfigure_to=("kway", 3))
                else:
                    ctrl = Control(emit_budget=40)
                continue
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, ref)
        self.assertTrue(started, "shrink never fired mid-group")
        self.assertLessEqual(job.plan.fan_in, 3)

    def test_switch_mode_mid_group(self):
        recs = make_records(500, keys=10, seed=22)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=10)
        switched = False
        ctrl = Control(emit_budget=30)
        for _ in range(10_000):
            if job.plan.done():
                break
            try:
                job.merge(ctrl)
            except Paused:
                if not switched and job.plan.target is not None \
                        and not job.plan.target.final:
                    switched = True
                    ctrl = Control(emit_budget=30,
                                   reconfigure_to=("two-way", 2))
                else:
                    ctrl = Control(emit_budget=30)
                continue
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, ref)
        self.assertTrue(switched)
        self.assertEqual(job.plan.mode, "two-way")

    def test_shrink_during_final_group(self):
        """Shrinking while the final output is partial must still be exact."""
        recs = make_records(800, keys=6, seed=23)  # lots of duplicates
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=6)
        fired = False
        ctrl = Control(emit_budget=20)
        for _ in range(20_000):
            if job.plan.done():
                break
            try:
                job.merge(ctrl)
            except Paused:
                t = job.plan.target
                if not fired and t is not None and t.final and t.bytes > 0:
                    fired = True
                    ctrl = Control(emit_budget=20,
                                   reconfigure_to=("kway", 2))
                else:
                    ctrl = Control(emit_budget=20)
                continue
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, ref)
        self.assertTrue(fired, "shrink never fired inside the final group")

    def test_interrupt_immediately_after_shrink_request(self):
        """Shrink requested, then the host stops before any more output."""
        recs = make_records(400, keys=7, seed=24)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=8)
        # run until a partial non-final target exists
        while not job.plan.done():
            t = job.plan.target
            if t is not None and not t.final and t.bytes > 0:
                break
            try:
                job.merge(Control(emit_budget=30))
            except Paused:
                pass
        # Request shrink and an immediate stop in one control object.
        try:
            job.merge(Control(interrupt_after=0,
                              reconfigure_to=("kway", 2)))
        except Interrupted:
            pass
        # Resume normally to completion.
        while not job.plan.done():
            try:
                job.merge(Control(emit_budget=50))
            except Paused:
                pass
        out = [r for _, r in job.read_output()]
        assert_stable(self, out, ref)


    def test_byte_offset_survives_final_group_reconfigure(self):
        """A downstream reader's byte offset stays valid across a shrink.

        A final-group reconfiguration moves the partial output aside and re-runs
        the final merge from scratch.  Because the total order and the encoding
        are deterministic, the rewritten prefix is byte-identical, so a reader
        that had consumed bytes ``[0, off)`` can still resume from ``off``.
        """
        recs = make_records(140, keys=5, seed=25)
        ref = reference(recs)
        job = self._job(recs, mode="kway", fan_in=4)
        prefix, off = [], 0
        while True:
            t = job.plan.target
            if t is not None and t.final and t.bytes > 0:
                # Read the current durable prefix from scratch (never accumulate
                # across iterations -- the file is still growing).
                current = []
                cur_off = 0
                for o, r in job.read_output(0):
                    current.append(r)
                    cur_off = o
                    if len(current) >= 10:
                        break
                if len(current) >= 10:
                    prefix, off = current, cur_off
                    break
            if job.plan.done():
                break
            try:
                job.merge(Control(emit_budget=12))
            except Paused:
                pass
        self.assertGreaterEqual(len(prefix), 10)
        # Shrink inside the final group, then finish.
        try:
            job.merge(Control(emit_budget=12, reconfigure_to=("kway", 2)))
        except Paused:
            pass
        while not job.plan.done():
            try:
                job.merge(Control(emit_budget=30))
            except Paused:
                pass
        continuation = [r for _, r in job.read_output(off)]
        combined = prefix + continuation
        assert_stable(self, combined, ref)


if __name__ == "__main__":
    unittest.main()
