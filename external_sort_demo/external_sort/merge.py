"""Switchable, resumable stable external merge.

Merge modes
-----------
The operator merges runs in groups:

* ``two-way`` -- pairwise merge (``fan_in`` forced to 2).
* ``kway``    -- up to ``fan_in`` runs merged at once.

Mode only changes *how runs are grouped*; the comparison is always the total
order ``(key, seq)``.  Regrouping sorted runs is associative, so the final
record stream is the same regardless of mode, fan-in, interruption points, or
downstream pauses.  That is the invariant the tests hammer at.

Resumption model
----------------
Progress is entirely captured by the plan:

* ``active`` run descriptors -- each ``cursor`` is the byte offset of its next
  unconsumed record (source runs are immutable, so this is exact);
* ``target`` -- the output file being appended to, plus the durable prefix
  ``(bytes, records)``.  On resume the file is truncated back to ``bytes``,
  discarding anything written after the last fsync that the journal never
  promised;
* ``pending`` / ``finished`` -- runs not yet / already merged this pass;
* ``output_path`` / ``output_records`` -- set when the whole sort is done.

The final group writes straight to ``output_path``.  That lets a downstream
consumer read the durable prefix while the merge is paused and continue from
the same byte after a resume -- the pause never rewrites what it already read.

Safe points and reconfiguration
-------------------------------
Interruptions and pauses are acted on only *between* emitted records; at that
point the target is fsynced and the plan is journaled atomically, then all
cursors are closed (dropping their heads, i.e. freeing memory) and the run
stops.  A memory-shrink or mode-switch notification that arrives mid-group is
handled at the same safe point: the not-yet-finished target prefix is closed
as a complete sorted run and the remaining tails are regrouped under the new
fan-in.  Because the emitted prefix is a prefix of the total order, prefix +
``merge(tails)`` is exactly the continuation, so stability cannot change.
"""

from __future__ import annotations

import heapq
import os

from .meters import IOMeter, PeakMeter
from .record import stable_key
from .runs import RunCursor, RunStore, RunWriter
from .state import Plan, RunDescriptor, TargetState, atomic_write_json


class Interrupted(Exception):
    """Raised at a safe point when the host asked to stop.  Resumable."""

    def __init__(self, plan: Plan, reason: str = "interrupted") -> None:
        super().__init__(f"{reason} at a safe point")
        self.plan = plan
        self.reason = reason


class Paused(Interrupted):
    """Downstream asked the operator to yield.  Resumes exactly like Interrupted."""

    def __init__(self, plan: Plan) -> None:
        super().__init__(plan, reason="paused by downstream")


class Control:
    """External signals, all evaluated only at safe points.

    * ``emit_budget``       -- yield (``Paused``) after this many records *per
      merge call*; a resume gets a fresh allowance, since long pauses are
      modelled as repeated yields.
    * ``interrupt_after``   -- stop (``Interrupted``) after this many records in
      the current call.
    * ``reconfigure_to``    -- ``(mode, fan_in)`` to adopt at the next point.
    * ``shrink_fan_in_to``  -- convenience shorthand for a kway fan-in shrink.
    """

    def __init__(self, emit_budget: int | None = None,
                 interrupt_after: int | None = None,
                 reconfigure_to: tuple[str, int] | None = None,
                 shrink_fan_in_to: int | None = None) -> None:
        self.emit_budget = emit_budget
        self.interrupt_after = interrupt_after
        self._reconfigure = reconfigure_to
        if shrink_fan_in_to is not None:
            self._reconfigure = ("kway", shrink_fan_in_to)
        self.emitted = 0

    def can_emit(self) -> bool:
        if self.interrupt_after is not None and self.emitted >= self.interrupt_after:
            return False
        if self.emit_budget is not None and self.emitted >= self.emit_budget:
            return False
        return True

    def begin_session(self) -> None:
        """Budgets apply per merge call; a resume starts a fresh allowance."""
        self.emitted = 0

    def note_emitted(self) -> None:
        self.emitted += 1

    def take_reconfigure(self):
        v = self._reconfigure
        self._reconfigure = None
        return v


class Journal:
    """Durable plan journal.  Optional: interruption still works in-memory."""

    def __init__(self, path: str | None, io: IOMeter) -> None:
        self.path = path
        self.io = io

    def save(self, plan: Plan) -> None:
        if self.path is None:
            return
        d = plan.to_dict()
        atomic_write_json(self.path, d)
        self.io.state_write()

    def load(self) -> Plan | None:
        if self.path is None or not os.path.exists(self.path):
            return None
        from .state import read_json
        return Plan.from_dict(read_json(self.path))


class MergeOperator:
    def __init__(self, store: RunStore, io: IOMeter, peak: PeakMeter,
                 mode: str = "kway", fan_in: int = 8,
                 journal_path: str | None = None) -> None:
        if mode not in ("two-way", "kway"):
            raise ValueError("mode must be 'two-way' or 'kway'")
        if fan_in < 2:
            raise ValueError("fan_in must be >= 2")
        self.store = store
        self.io = io
        self.peak = peak
        self.mode = mode
        self.fan_in = fan_in
        self.journal = Journal(journal_path, io)

    # -- group scheduling ---------------------------------------------------

    def merge(self, plan: Plan, control: Control | None = None,
              output_path: str | None = None) -> Plan:
        """Drive ``plan`` to completion, resuming any group in progress."""
        if output_path is not None and plan.output_path is None:
            plan.output_path = output_path
        if plan.output_path is None:
            raise ValueError("output_path is required")
        if control is None:
            control = Control()
        control.begin_session()

        while True:
            if plan.done():
                return plan

            if plan.active is not None:
                self._continue_group(plan, control)
                continue

            total = len(plan.pending) + len(plan.finished)
            if total == 0:
                self._finish_empty(plan)
                return plan

            if total == 1:
                only = (plan.pending or plan.finished)[0]
                self._finish_single(plan, only)
                return plan

            if not plan.pending:
                # Pass boundary: everything merged this pass becomes input to
                # the next one.  The run count strictly shrinks each pass.
                plan.pending = list(plan.finished)
                plan.finished = []
                plan.pass_index += 1
                self.journal.save(plan)
                continue

            fan = 2 if plan.mode == "two-way" else plan.fan_in
            if len(plan.pending) == 1:
                # Nothing to pair with this pass; carry it over unmerged.
                plan.finished.append(plan.pending.pop())
                self.journal.save(plan)
                continue

            remaining_total = len(plan.pending) + len(plan.finished)
            group = plan.pending[:fan]
            del plan.pending[:fan]
            is_final = remaining_total == len(group)
            self._start_group(plan, group, is_final)
            self.journal.save(plan)
            self._continue_group(plan, control)

    # -- group lifecycle ----------------------------------------------------

    def _start_group(self, plan: Plan, group: list[RunDescriptor], is_final: bool) -> None:
        plan.active = group
        if is_final:
            path = plan.output_path
            # Throw away any stale output from a previous attempt; the journal
            # for this group records bytes=0, so resume is consistent.
            self._create_empty(path)
        else:
            path = self.store.new_path()
            self._create_empty(path)
        plan.target = TargetState(path, records=0, nbytes=0, final=is_final)

    @staticmethod
    def _create_empty(path: str) -> None:
        d = os.path.dirname(os.path.abspath(path))
        os.makedirs(d, exist_ok=True)
        with open(path, "wb") as fh:
            fh.flush()
            os.fsync(fh.fileno())

    def _continue_group(self, plan: Plan, control: Control) -> None:
        """Run (or resume) the merge group stored in ``plan.active``."""
        assert plan.active is not None and plan.target is not None
        target = plan.target
        # Discard any tail written after the journal's durable prefix, then
        # append from exactly there.
        if os.path.exists(target.path):
            os.truncate(target.path, target.bytes)
        else:  # crash before the file was created: recreate empty
            self._create_empty(target.path)
            os.truncate(target.path, 0)
        writer = RunWriter(target.path, self.io, append=True,
                           base_records=target.records)
        cursors = [RunCursor(desc, self.store, self.peak) for desc in plan.active]

        try:
            emitted = self._merge_heads(plan, writer, cursors, control)
            if emitted is None:
                # Reconfiguration dismantled the group; nothing more here.
                return
            writer.sync()
            target.bytes = writer.tell()
            target.records = writer.records
            writer.close()

            records = target.records
            if target.final:
                plan.output_records = records
                plan.completed = True
                plan.active = None
                plan.target = None
                plan.pending = []
                plan.finished = []
            else:
                desc = RunDescriptor(target.path, cursor=0, complete=True,
                                     records=records)
                plan.active = None
                plan.target = None
                plan.finished.append(desc)
            self.journal.save(plan)
            self.store.gc(plan.live_paths())
        except BaseException:
            if writer.fh is not None:
                writer.close()
            for cur in cursors:
                cur.close()
            raise
        finally:
            for cur in cursors:
                cur.close()

    def _merge_heads(self, plan: Plan, writer: RunWriter,
                     cursors: list[RunCursor], control: Control) -> int | None:
        """Emit records from ``cursors`` into ``writer``.

        Returns the number emitted, or ``None`` when a mid-group reconfiguration
        dismantled the group (state already saved in the plan).
        """
        target = plan.target
        heap: list[tuple] = []
        for i, cur in enumerate(cursors):
            rec = cur.peek()
            if rec is not None:
                heapq.heappush(heap, (stable_key(rec), i))

        emitted = 0
        while heap:
            reconfigure = control.take_reconfigure()
            if reconfigure is not None:
                new_mode, new_fan = reconfigure
                if new_mode not in ("two-way", "kway") or new_fan < 2:
                    raise ValueError("bad reconfigure target")
                # A two-way operator always opens at most 2 heads regardless of
                # the requested fan-in, so compare the *effective* fan-in.
                effective_fan = 2 if new_mode == "two-way" else new_fan
                if effective_fan < len(cursors):
                    self._reconfigure(plan, new_mode, new_fan, writer, cursors)
                    return None
                plan.mode, plan.fan_in = new_mode, new_fan

            if not control.can_emit():
                self._checkpoint(plan, writer)
                for cur in cursors:
                    cur.close()
                if control.interrupt_after is not None and \
                        control.emitted >= control.interrupt_after:
                    raise Interrupted(plan.copy())
                raise Paused(plan.copy())

            _, i = heap[0]
            cur = cursors[i]
            rec = cur.peek()
            # ``(key, seq)`` is a total order: equal keys are ordered by seq and
            # seq is unique, so no two live heads tie.  Stability is therefore
            # decided by data, not by which cursor happened to be first.
            cur.advance()
            writer.append(rec)
            emitted += 1
            control.note_emitted()

            nxt = cur.peek()
            if nxt is None:
                heapq.heappop(heap)
            else:
                heapq.heapreplace(heap, (stable_key(nxt), i))

        return emitted

    # -- safe-point state ---------------------------------------------------

    def _checkpoint(self, plan: Plan, writer: RunWriter) -> None:
        """Make the target prefix and every cursor offset durable."""
        writer.sync()
        plan.target.bytes = writer.tell()
        plan.target.records = writer.records
        self.journal.save(plan)

    def _reconfigure(self, plan: Plan, new_mode: str, new_fan: int,
                     writer: RunWriter, cursors: list[RunCursor]) -> None:
        """Switch mode/fan-in mid-group when memory shrank below current heads.

        Close the emitted prefix as a complete run and put every remaining
        source tail plus that prefix back on the pending queue.  The prefix
        holds records smaller than every tail record (it is the start of the
        total-order stream), so merging it with the tails yields exactly the
        continuation.  Nothing is dropped and no key's relative seq order can
        change.
        """
        target = plan.target
        writer.sync()
        target.bytes = writer.tell()
        records = writer.records
        writer.close()
        for cur in cursors:
            cur.close()

        tails = list(plan.active)
        if target.final:
            # The partial output cannot double as a source and a sink: move it
            # aside as a run.  A later final group recreates output_path.
            prefix_path = self.store.new_path()
            os.replace(target.path, prefix_path)
            prefix = RunDescriptor(prefix_path, cursor=0, complete=True,
                                   records=records)
        else:
            prefix = RunDescriptor(target.path, cursor=0, complete=True,
                                   records=records)

        # Runs never yet assigned to a group must stay in the queue; only the
        # tails of the dismantled group (and its emitted prefix) are new.
        plan.pending = list(plan.pending) + tails + [prefix]
        plan.active = None
        plan.target = None
        plan.mode = new_mode
        plan.fan_in = new_fan
        self.journal.save(plan)

    # -- finishing ----------------------------------------------------------

    def _finish_empty(self, plan: Plan) -> None:
        self._create_empty(plan.output_path)
        plan.output_records = 0
        plan.completed = True
        plan.pending = []
        plan.finished = []
        plan.active = None
        plan.target = None
        self.journal.save(plan)

    def _finish_single(self, plan: Plan, run: RunDescriptor) -> None:
        """A single run needs no merging; promote it to the output."""
        out = plan.output_path
        if os.path.exists(run.path):
            os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
            os.replace(run.path, out)
        elif not os.path.exists(out):
            raise FileNotFoundError(f"neither run nor output present: {run.path}")
        plan.output_records = run.records
        plan.completed = True
        plan.pending = []
        plan.finished = []
        plan.active = None
        plan.target = None
        self.journal.save(plan)
