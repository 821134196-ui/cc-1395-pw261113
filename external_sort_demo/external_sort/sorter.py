"""End-to-end external sort job with durable, resumable state.

A ``SortJob`` owns a work directory containing:

* ``runs/``         -- intermediate sorted runs (reclaimed as they die);
* ``state.json``    -- the journaled :class:`~external_sort.state.Plan`;
* ``output``        -- the final sorted stream (created by the last group).

Typical lifecycle::

    job = SortJob(workdir, mode="kway", fan_in=8, budget_records=64)
    job.generate(records, sizes, strategy="edge")
    while True:
        try:
            job.merge(control)
            break
        except (Paused, Interrupted):
            pass                      # state is durable; resume later

    for offset, rec in job.read_output(from_offset=0):
        ...                           # downstream can stop and resume by offset

A downstream reader that pauses mid-stream resumes by byte offset; the merge
that produced the output never rewrites the durable prefix a consumer already
read.
"""

from __future__ import annotations

import os

from .meters import IOMeter, PeakMeter
from .merge import Control, Interrupted, Journal, MergeOperator, Paused
from .record import Record, iter_records
from .runs import RunStore
from .rungenerator import RunGenerator
from .state import Plan


class SortJob:
    def __init__(self, workdir: str, mode: str = "kway", fan_in: int = 8,
                 budget_records: int = 1024) -> None:
        self.workdir = workdir
        os.makedirs(workdir, exist_ok=True)
        self.io = IOMeter()
        self.peak = PeakMeter()
        self.store = RunStore(workdir, self.io)
        self.output_path = os.path.join(workdir, "output")
        self.journal_path = os.path.join(workdir, "state.json")
        self.mode = mode
        self.fan_in = fan_in
        self.budget_records = budget_records
        self.merger = MergeOperator(self.store, self.io, self.peak,
                                    mode=mode, fan_in=fan_in,
                                    journal_path=self.journal_path)
        self.plan: Plan | None = None

    # -- input phase --------------------------------------------------------

    def generate(self, records, sizes, strategy: str = "edge",
                 spill_every: int | None = None,
                 shrink_at: int | None = None,
                 shrink_to: int | None = None) -> Plan:
        """Produce sorted runs from ``records`` and journal a fresh plan.

        ``shrink_at``/``shrink_to`` simulate the upstream memory notification
        arriving after ``shrink_at`` input records.
        """
        gen = RunGenerator(self.store, self.io, self.peak,
                           budget_records=self.budget_records)
        if strategy == "edge":
            if shrink_at is not None:
                # Feed in two segments and shrink the budget in between.
                head, rest = _take(records, sizes, shrink_at)
                gen.edge_triggered(*head)
                gen.on_memory_reduced(shrink_to)
                gen.edge_triggered(*rest)
            else:
                gen.edge_triggered(records, sizes)
        elif strategy == "pointwise":
            if spill_every is None:
                spill_every = max(1, self.budget_records // 2)
            gen.pointwise(records, sizes, spill_every)
        else:
            raise ValueError("strategy must be 'edge' or 'pointwise'")

        runs = gen.runs
        if not runs:  # empty input still needs a well-formed output
            runs = []
        self.plan = Plan(runs, output_path=self.output_path,
                         mode=self.mode, fan_in=self.fan_in,
                         input_exhausted=True)
        Journal(self.journal_path, self.io).save(self.plan)
        return self.plan

    # -- merge phase --------------------------------------------------------

    def merge(self, control: Control | None = None) -> Plan:
        """Merge to completion.  Raises Paused/Interrupted at safe points."""
        if self.plan is None:
            loaded = self.load()
            if loaded is None:
                raise RuntimeError("no plan to merge")
            self.plan = loaded
        # Re-read the journal each resume so mode/fan-in changes persisted by a
        # prior run are honoured.
        self.merger.mode = self.plan.mode
        self.merger.fan_in = self.plan.fan_in
        self.plan = self.merger.merge(self.plan, control)
        self.mode = self.plan.mode
        self.fan_in = self.plan.fan_in
        return self.plan

    def load(self) -> Plan | None:
        return Journal(self.journal_path, self.io).load()

    # -- output phase -------------------------------------------------------

    def read_output(self, from_offset: int = 0):
        """Yield ``(byte_offset, Record)`` so a downstream reader is resumable.

        The returned offset is the position *after* the yielded record; passing
        it back as ``from_offset`` on a later call (even in another process)
        continues exactly where the consumer stopped.
        """
        path = self.plan.output_path if self.plan else self.output_path
        if path is None or not os.path.exists(path):
            return
        with open(path, "rb") as fh:
            fh.seek(from_offset)
            while True:
                line = fh.readline()
                if not line:
                    break
                if not line.endswith(b"\n"):
                    break  # in-progress final group: stop at durable boundary
                yield fh.tell(), Record.dec(line)

    # -- accounting ---------------------------------------------------------

    def stats(self) -> dict:
        return {"io": self.io.snapshot(), "peak": self.peak.snapshot()}


def _take(records, sizes, n: int):
    """Split ``records``/``sizes`` into first ``n`` and the rest.

    Accepts plain iterators; returns two ``(records, sizes)`` pairs.
    """
    if not isinstance(records, list):
        records = list(records)
    if not isinstance(sizes, list):
        sizes = list(sizes)
    return (records[:n], sizes[:n]), (records[n:], sizes[n:])


def records_from_file(path: str):
    """Stream ``(Record, size)`` pairs from a newline-delimited source file."""
    for rec in iter_records(path):
        yield rec, len(rec.enc())
