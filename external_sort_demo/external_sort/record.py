"""Record encoding and stable ordering.

Data model
----------
A record is ``(key, seq, payload)``.  ``key`` is the sort key the user cares
about, ``seq`` is the original arrival order (monotonic and unique), and
``payload`` is opaque bytes carried along.

Stability is defined *only* on ``(key, seq)``: two records with equal keys keep
``seq`` ascending.  The payload is never part of the ordering, so writers must
not depend on it for tie-breaking -- that would make the order depend on
buffering, which is exactly the thing this project guarantees it does not.
"""

from __future__ import annotations

import json
from typing import Iterator


class Record:
    __slots__ = ("key", "seq", "payload")

    def __init__(self, key, seq: int, payload: bytes = b"") -> None:
        self.key = key
        self.seq = seq
        self.payload = payload

    def enc(self) -> bytes:
        obj = {"k": self.key, "s": self.seq, "p": self.payload.hex()}
        return (json.dumps(obj, separators=(",", ":")) + "\n").encode()

    @classmethod
    def dec(cls, line: bytes) -> "Record":
        obj = json.loads(line)
        return cls(obj["k"], int(obj["s"]), bytes.fromhex(obj["p"]))

    def __repr__(self) -> str:  # debug only
        return f"Record(key={self.key!r}, seq={self.seq}, payload={self.payload!r})"

    def __eq__(self, other) -> bool:
        if not isinstance(other, Record):
            return NotImplemented
        return (self.key, self.seq, self.payload) == (other.key, other.seq, other.payload)

    def __hash__(self) -> int:
        return hash((self.key, self.seq, self.payload))


def stable_key(rec: Record):
    """Total order used everywhere: key first, then original seq."""
    return (rec.key, rec.seq)


def identity_key(rec: Record):
    """Uniquely identifies a record's *origin* (stable across re-writes)."""
    return (rec.key, rec.seq)


def iter_records(path: str) -> Iterator[Record]:
    with open(path, "rb") as fh:
        for line in fh:
            if line.strip():
                yield Record.dec(line)
