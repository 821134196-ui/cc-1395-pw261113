"""Persisted progress state, plan, and crash-safe persistence.

Progress model (everything needed to resume is here):

* ``pending``  -- complete runs not yet assigned to a group in the current pass.
* ``active``   -- the source runs of the group *currently* being merged; their
  ``cursor`` is the byte offset of the next unconsumed record.
* ``target``   -- the file the active group is being merged into, plus how
  many records are already durable in it.
* ``finished`` -- complete outputs of groups finished in this pass.
* ``output_path`` / ``output_records`` -- set once the whole sort is done.

Nothing else is derived from the mode or the fan-in, so switching mode
mid-way cannot change the *result*; it only changes how runs are grouped.

Persistence
-----------
``atomic_write_json`` replaces the journal atomically (temp file + fsync +
rename + directory fsync).  A crash leaves the old or the new journal, never
a torn one.  The journal is only advanced *after* the target file has been
fsynced to the byte count it records, so replaying a journal never reads
records the target did not durably receive.
"""

from __future__ import annotations

import json
import os
import tempfile


class RunDescriptor:
    __slots__ = ("path", "cursor", "complete", "generation", "records")

    def __init__(self, path: str, cursor: int = 0, complete: bool = True,
                 generation: int = 0, records: int = 0) -> None:
        self.path = path
        self.cursor = cursor          # byte offset of the next unread line
        self.complete = complete      # cannot grow further
        self.generation = generation  # bumped whenever the cursor advances
        self.records = records        # total records in the file once complete

    def to_dict(self) -> dict:
        return {
            "path": self.path,
            "cursor": self.cursor,
            "complete": self.complete,
            "generation": self.generation,
            "records": self.records,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "RunDescriptor":
        return cls(d["path"], int(d["cursor"]), bool(d["complete"]),
                   int(d["generation"]), int(d.get("records", 0)))

    def advance(self, cursor: int) -> None:
        if cursor < self.cursor:
            raise ValueError("cursor moved backwards")
        self.cursor = cursor
        self.generation += 1

    def copy(self) -> "RunDescriptor":
        return RunDescriptor(self.path, self.cursor, self.complete,
                             self.generation, self.records)

    def __repr__(self) -> str:
        return (f"Run({os.path.basename(self.path)}, cursor={self.cursor}, "
                f"complete={self.complete}, records={self.records}, gen={self.generation})")


class TargetState:
    """A partially-merged file being appended to by the active group.

    ``bytes`` is the durable byte length of the file when the plan was last
    journaled.  On resume the file is truncated to it, discarding any tail
    written after the last fsync (which the journal therefore never promised).
    """

    __slots__ = ("path", "records", "bytes", "final")

    def __init__(self, path: str, records: int = 0, nbytes: int = 0,
                 final: bool = False) -> None:
        self.path = path
        self.records = records
        self.bytes = nbytes
        self.final = final   # True when this target is the caller's output file

    def to_dict(self) -> dict:
        return {"path": self.path, "records": self.records,
                "bytes": self.bytes, "final": self.final}

    @classmethod
    def from_dict(cls, d: dict) -> "TargetState":
        return cls(d["path"], int(d["records"]), int(d.get("bytes", 0)),
                   bool(d["final"]))

    def copy(self) -> "TargetState":
        return TargetState(self.path, self.records, self.bytes, self.final)


class Plan:
    def __init__(self, pending=None, active=None, target=None, finished=None,
                 output_path: str | None = None, output_records: int = 0,
                 mode: str = "kway", fan_in: int = 8, pass_index: int = 0,
                 input_exhausted: bool = False, completed: bool = False) -> None:
        self.pending: list[RunDescriptor] = list(pending or [])
        self.active: list[RunDescriptor] | None = (
            list(active) if active is not None else None)
        self.target: TargetState | None = target
        self.finished: list[RunDescriptor] = list(finished or [])
        self.output_path = output_path       # the sink location (set up front)
        self.output_records = output_records
        self.mode = mode
        self.fan_in = fan_in
        self.pass_index = pass_index
        self.input_exhausted = input_exhausted
        self.completed = completed           # whole sort finished

    # -- serialisation ------------------------------------------------------

    def to_dict(self) -> dict:
        return {
            "pending": [r.to_dict() for r in self.pending],
            "active": [r.to_dict() for r in self.active] if self.active is not None else None,
            "target": self.target.to_dict() if self.target is not None else None,
            "finished": [r.to_dict() for r in self.finished],
            "output_path": self.output_path,
            "output_records": self.output_records,
            "mode": self.mode,
            "fan_in": self.fan_in,
            "pass_index": self.pass_index,
            "input_exhausted": self.input_exhausted,
            "completed": self.completed,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Plan":
        active = d.get("active")
        return cls(
            pending=[RunDescriptor.from_dict(r) for r in d.get("pending", [])],
            active=[RunDescriptor.from_dict(r) for r in active] if active is not None else None,
            target=TargetState.from_dict(d["target"]) if d.get("target") else None,
            finished=[RunDescriptor.from_dict(r) for r in d.get("finished", [])],
            output_path=d.get("output_path"),
            output_records=int(d.get("output_records", 0)),
            mode=d.get("mode", "kway"),
            fan_in=int(d.get("fan_in", 8)),
            pass_index=int(d.get("pass_index", 0)),
            input_exhausted=bool(d.get("input_exhausted", False)),
            completed=bool(d.get("completed", False)),
        )

    def copy(self) -> "Plan":
        return Plan.from_dict(self.to_dict())

    def live_paths(self) -> set[str]:
        """Every run/target path the plan still references."""
        paths = {r.path for r in self.pending}
        if self.active is not None:
            paths |= {r.path for r in self.active}
        paths |= {r.path for r in self.finished}
        if self.target is not None:
            paths.add(self.target.path)
        if self.output_path:
            paths.add(self.output_path)
        return paths

    def done(self) -> bool:
        return self.completed


def atomic_write_json(path: str, obj, mode: int = 0o600) -> None:
    """Durably replace ``path`` with ``obj`` serialised as JSON."""
    d = os.path.dirname(os.path.abspath(path)) or "."
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".state-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(obj, fh, separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
        dir_fd = os.open(d, os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def read_json(path: str):
    with open(path, "r") as fh:
        return json.load(fh)
