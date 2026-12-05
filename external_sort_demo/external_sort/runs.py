"""Sorted runs on disk and resumable cursors over them.

A *run* is an append-only file of newline-delimited records.  It is either
complete (closed, frozen, newline-terminated) or an in-progress *target* of
the merge, whose durable prefix is recorded in the plan as ``(bytes, records)``.

Cursors are resumable by construction: ``RunDescriptor.cursor`` is a byte offset
that always sits on a line boundary, because each record is appended in one
write and a target is only ever journaled at fsynced offsets.  Closing a
cursor discards nothing -- that is what lets us drop merge heads when memory
shrinks and re-open them later exactly where we left off.
"""

from __future__ import annotations

import os
import uuid

from .record import Record
from .state import RunDescriptor


RUN_SUFFIX = ".run"
RUN_PREFIX = "run-"


class RunStore:
    """Owns the run directory and reclamation of intermediate files."""

    def __init__(self, root: str, io) -> None:
        self.root = root
        self.dir = os.path.join(root, "runs")
        os.makedirs(self.dir, exist_ok=True)
        self.io = io

    def new_path(self) -> str:
        return os.path.join(self.dir, RUN_PREFIX + uuid.uuid4().hex[:12] + RUN_SUFFIX)

    def new_writer(self, path: str | None = None) -> "RunWriter":
        return RunWriter(path or self.new_path(), self.io, self)

    def delete(self, path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            return
        self.io.deleted()

    def gc(self, keep_paths) -> list[str]:
        """Delete every run file not in ``keep_paths``.

        Only called *after* the plan listing ``keep_paths`` is durable, so a
        crash can never strand a live run or keep a dead one.
        """
        keep = set(keep_paths)
        removed = []
        for name in os.listdir(self.dir):
            path = os.path.join(self.dir, name)
            if path in keep:
                continue
            if name.endswith(RUN_SUFFIX) or name.startswith(".state-"):
                self.delete(path)
                removed.append(path)
        return removed

    def list_runs(self) -> list[str]:
        return [os.path.join(self.dir, n) for n in os.listdir(self.dir)
                if n.endswith(RUN_SUFFIX)]


class RunWriter:
    """Append-only writer.  Records are appended one line per physical write.

    When appending to a target that already has a durable prefix, pass
    ``base_records`` so ``records`` reflects the file total, not just this
    session.
    """

    def __init__(self, path: str, io, store: RunStore | None = None,
                 append: bool = False, base_records: int = 0) -> None:
        self.path = path
        self.io = io
        self.store = store
        self.fh = open(path, "ab" if append else "wb")
        self.base_records = base_records
        self.session_records = 0
        self.bytes_written = 0
        if store is not None and not append:
            store.io.created()

    @property
    def records(self) -> int:
        return self.base_records + self.session_records

    def append(self, rec: Record) -> int:
        b = rec.enc()
        self.fh.write(b)
        self.bytes_written += len(b)
        self.session_records += 1
        self.io.write_op(1, len(b))
        return len(b)

    def tell(self) -> int:
        """Byte offset just past the last appended (but maybe unflushed) record."""
        return self.fh.tell()

    def flush(self) -> None:
        self.fh.flush()

    def sync(self) -> None:
        self.fh.flush()
        os.fsync(self.fh.fileno())
        self.io.fsync()

    def close(self) -> None:
        if self.fh is not None:
            self.fh.close()
            self.fh = None

    def finalize(self) -> RunDescriptor:
        self.sync()
        self.close()
        return RunDescriptor(self.path, cursor=0, complete=True,
                             records=self.records)


class RunCursor:
    """Resumable reader over one run.

    Invariant: ``desc.cursor`` is the byte offset of the next *unconsumed*
    record.  A record may be loaded into ``head`` without consuming it; the
    cursor still points at it.  Consuming (``advance``) moves the cursor to
    the end of that line.  Therefore persisting the descriptor at any moment
    is exact.
    """

    __slots__ = ("desc", "store", "peak", "fh", "head", "head_end", "head_bytes",
                 "closed", "eof")

    def __init__(self, desc: RunDescriptor, store: RunStore, peak) -> None:
        self.desc = desc
        self.store = store
        self.peak = peak
        self.fh = open(desc.path, "rb")
        self.fh.seek(desc.cursor)
        self.head: Record | None = None
        self.head_end: int = desc.cursor
        self.head_bytes: int = 0
        self.closed = False
        self.eof = False

    def _load(self) -> None:
        if self.head is not None or self.eof or self.closed:
            return
        pos = self.fh.tell()
        line = self.fh.readline()
        if not line:
            self.eof = True
            return
        if not line.endswith(b"\n"):
            # A complete run is newline-terminated.  A partial line means an
            # in-progress target that grew past its journaled prefix (only
            # possible if the journal is stale, never with this writer); rewind
            # and treat as EOF so a retry after recovery is exact.
            self.fh.seek(pos)
            self.eof = True
            return
        self.head = Record.dec(line)
        self.head_end = pos + len(line)
        self.head_bytes = len(line)
        self.store.io.read_op(len(line))
        self.store.io.record_read()
        self.peak.hold(1, len(line))

    def peek(self) -> Record | None:
        if self.closed:
            return None
        self._load()
        return self.head

    def advance(self) -> Record:
        if self.head is None:
            raise RuntimeError("advance() on empty cursor")
        rec = self.head
        self.desc.advance(self.head_end)
        self.head = None
        self.head_end = self.desc.cursor
        self.peak.release(1, self.head_bytes)
        self.head_bytes = 0
        return rec

    def close(self) -> None:
        if self.closed:
            return
        if self.head is not None:
            self.peak.release(1, self.head_bytes)
        self.head = None
        self.head_bytes = 0
        self.closed = True
        if self.fh is not None:
            self.fh.close()
            self.fh = None
