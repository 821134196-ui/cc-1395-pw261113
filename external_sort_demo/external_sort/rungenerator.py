"""Run generation -- the part that receives the memory-shrink notification.

Two spill strategies:

* ``edge_triggered`` -- buffer up to ``budget_records``; spill only when the
  next record would exceed the budget.  Fewest runs / least I/O for a fixed
  budget.
* ``pointwise``      -- spill at fixed record counts (``spill_every``),
  independent of the current budget.  This is "flush early": more, smaller
  runs, but each segment is durable sooner, so an interruption loses less
  re-work and peak memory is lower.

Both produce sorted, complete runs in the same format; the merge does not care
which strategy made them.

``on_memory_reduced(new_budget)`` models the upstream notification arriving
while records are still streaming.  The current buffer (if over the new
budget) is drained to a run first, then the smaller budget governs only
records not yet buffered -- so nothing buffered is dropped and no stable
ordering information is lost.
"""

from __future__ import annotations

from typing import Iterable

from .meters import IOMeter, PeakMeter
from .record import Record, stable_key
from .runs import RunStore


class RunGenerator:
    def __init__(self, store: RunStore, io: IOMeter, peak: PeakMeter,
                 budget_records: int = 1024) -> None:
        if budget_records < 1:
            raise ValueError("budget_records must be >= 1")
        self.store = store
        self.io = io
        self.peak = peak
        self.budget_records = budget_records
        self.buffer: list[Record] = []
        self.buffer_bytes = 0
        self.runs: list = []

    # -- buffer management --------------------------------------------------

    def _add(self, rec: Record, nbytes: int) -> None:
        self.buffer.append(rec)
        self.buffer_bytes += nbytes
        self.peak.hold(1, nbytes)

    def _spill(self) -> None:
        if not self.buffer:
            return
        self.buffer.sort(key=stable_key)
        writer = self.store.new_writer()
        for rec in self.buffer:
            writer.append(rec)   # one physical write per record
        self.runs.append(writer.finalize())
        n, b = len(self.buffer), self.buffer_bytes
        self.buffer = []
        self.buffer_bytes = 0
        self.peak.release(n, b)

    # -- strategies ---------------------------------------------------------

    def edge_triggered(self, records: Iterable[Record],
                       sizes: Iterable[int]) -> list:
        for rec, nbytes in zip(records, sizes):
            if len(self.buffer) >= self.budget_records:
                self._spill()
            self._add(rec, nbytes)
        self._spill()
        return self.runs

    def pointwise(self, records: Iterable[Record], sizes: Iterable[int],
                  spill_every: int) -> list:
        if spill_every < 1:
            raise ValueError("spill_every must be >= 1")
        n = 0
        for rec, nbytes in zip(records, sizes):
            if n >= spill_every:
                self._spill()
                n = 0
            self._add(rec, nbytes)
            n += 1
        self._spill()
        return self.runs

    # -- upstream notification ---------------------------------------------

    def on_memory_reduced(self, new_budget_records: int) -> None:
        if new_budget_records < 1:
            raise ValueError("new_budget_records must be >= 1")
        if len(self.buffer) > new_budget_records:
            self._spill()
        self.budget_records = new_budget_records
