"""Accounting for physical reads/writes and for peak resident sort state.

Two distinct things are tracked, because the user asked for both:

* ``IOMeter`` -- physical data-file I/O: number of read/write/fsync calls,
  records and bytes crossing them, and file create/delete counts.  Journal
  writes are counted separately so data movement stays visible.
* ``PeakMeter`` -- the largest number of records (and payload bytes) held in
  the sort's own buffers: the input buffer, merge heads, and the pending
  output batch.

The meters are plain objects the sort mutates; tests assert on them.  Nothing
here touches the OS, so the numbers are deterministic for identical data and
identical scheduling.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class IOMeter:
    reads: int = 0                # physical read calls
    writes: int = 0               # physical data-file write calls
    fsyncs: int = 0
    records_read: int = 0
    records_written: int = 0
    bytes_read: int = 0
    bytes_written: int = 0
    files_created: int = 0
    files_deleted: int = 0
    state_writes: int = 0         # durable journal/plan replacements

    def read_op(self, n_bytes: int) -> None:
        self.reads += 1
        self.bytes_read += n_bytes

    def record_read(self, n: int = 1) -> None:
        self.records_read += n

    def write_op(self, n_records: int, n_bytes: int) -> None:
        self.writes += 1
        self.records_written += n_records
        self.bytes_written += n_bytes

    def fsync(self) -> None:
        self.fsyncs += 1

    def created(self) -> None:
        self.files_created += 1

    def deleted(self) -> None:
        self.files_deleted += 1

    def state_write(self) -> None:
        self.state_writes += 1

    def snapshot(self) -> dict:
        return {
            "reads": self.reads,
            "writes": self.writes,
            "fsyncs": self.fsyncs,
            "records_read": self.records_read,
            "records_written": self.records_written,
            "bytes_read": self.bytes_read,
            "bytes_written": self.bytes_written,
            "files_created": self.files_created,
            "files_deleted": self.files_deleted,
            "state_writes": self.state_writes,
        }

    def merge_in(self, other_snap: dict) -> None:
        """Accumulate another (sub)process's snapshot."""
        for k, v in other_snap.items():
            setattr(self, k, getattr(self, k) + v)


@dataclass
class PeakMeter:
    """Tracks max simultaneously-held records and their bytes."""

    peak_records: int = 0
    peak_bytes: int = 0
    current_records: int = 0
    current_bytes: int = 0

    def hold(self, n_records: int, n_bytes: int) -> None:
        self.current_records += n_records
        self.current_bytes += n_bytes
        if self.current_records > self.peak_records:
            self.peak_records = self.current_records
        if self.current_bytes > self.peak_bytes:
            self.peak_bytes = self.current_bytes

    def release(self, n_records: int, n_bytes: int) -> None:
        self.current_records -= n_records
        self.current_bytes -= n_bytes
        if self.current_records < 0 or self.current_bytes < 0:
            raise AssertionError("peak meter underflow: released more than held")

    def snapshot(self) -> dict:
        return {
            "peak_records": self.peak_records,
            "peak_bytes": self.peak_bytes,
        }


def peak_of(snaps: list[dict]) -> dict:
    """Combine per-process peak snapshots by taking the maxima."""
    return {
        "peak_records": max((s["peak_records"] for s in snaps), default=0),
        "peak_bytes": max((s["peak_bytes"] for s in snaps), default=0),
    }
