"""Shared helpers for the external-sort tests."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from external_sort.record import Record, stable_key, iter_records


def make_records(n: int, keys: int = 0, seed: int = 0) -> list[Record]:
    """Records with many duplicate keys and a payload that must NOT affect order."""
    import random
    rnd = random.Random(seed)
    if keys <= 0:
        keys = max(1, n // 10)
    recs = []
    for i in range(n):
        # Payload deliberately random so any accidental payload tie-break shows.
        recs.append(Record(key=rnd.randrange(keys), seq=i,
                           payload=rnd.randbytes(3)))
    return recs


def sizes_of(recs) -> list[int]:
    return [len(r.enc()) for r in recs]


def read_all(path: str) -> list[Record]:
    return list(iter_records(path))


def assert_stable(test: unittest.TestCase, out: list[Record],
                  expected_order=None) -> None:
    """Assert key ordering and stable same-key ordering, and optionally
    that the exact total order matches a reference."""
    for a, b in zip(out, out[1:]):
        test.assertLessEqual(stable_key(a), stable_key(b),
                             f"not sorted: {a!r} then {b!r}")
    seen = {}
    for r in out:
        seen.setdefault(r.key, []).append(r.seq)
    for key, seqs in seen.items():
        test.assertEqual(seqs, sorted(seqs),
                         f"key {key} lost stable seq order: {seqs}")
        test.assertEqual(seqs, sorted(set(seqs)),
                         f"key {key} has duplicate seqs: {seqs}")
    if expected_order is not None:
        test.assertEqual([stable_key(r) for r in out],
                         [stable_key(r) for r in expected_order])


class TempDirTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.mkdtemp(prefix="extsort-test-")
        self.tmp = self._tmp

    def tearDown(self) -> None:
        import shutil
        shutil.rmtree(self._tmp, ignore_errors=True)
