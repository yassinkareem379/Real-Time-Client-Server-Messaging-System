"""
store.py: message store used by the reliability layer (Member 2).

Why a store at all?  "No message loss" means a message must be *durable on the
server before* we try to push it, and stay there until the recipient confirms
it. That is what makes offline sync work: the backlog is simply "stored but not
yet acknowledged".

The Messenger only talks to the abstract `MessageStore`, so Member 3 can plug in
the SQLite implementation without touching any protocol code:

    messenger.set_store(SqliteMessageStore(...))

Contract for implementers (all methods are synchronous and called from the
asyncio loop thread):
  * add() is atomic: the dedup check and the insert happen together.
  * seq is a strictly increasing integer, unique across ALL records.
  * One record per (message, recipient). A group message yields one record per member.
  * instance_id identifies the store's lifetime. Clients reset their duplicate
    filter when it changes, so it MUST change if seq numbers can restart
    (in-memory store) and MAY stay constant if seq numbers persist (database).
"""
from __future__ import annotations

import bisect
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple

from .schema import now_ms


@dataclass
class StoredMessage:
    seq: int
    msg_id: str                      # client-generated id (idempotency key together with sender)
    sender: str
    recipient: str                   # the user this copy is addressed to
    target: str                      # what the sender wrote in "recipient" (user or group name)
    is_group: bool
    body: str
    server_ts: int                   # epoch ms, assigned by the server
    client_ts: Optional[float] = None
    received_at: Optional[int] = None  # epoch ms when the recipient acknowledged it (None = pending)


class MessageStore(ABC):
    instance_id: str

    @abstractmethod
    def find(self, sender: str, msg_id: str) -> Optional[List[StoredMessage]]:
        """Records already stored for (sender, msg_id), or None."""

    @abstractmethod
    def add(self, *, sender: str, msg_id: str, target: str, is_group: bool,
            recipients: List[str], body: str, client_ts: Optional[float]
            ) -> Tuple[List[StoredMessage], bool]:
        """Atomically store one record per recipient. If (sender, msg_id) already
        exists nothing is inserted and (existing_records, True) is returned."""

    @abstractmethod
    def pending_for(self, user: str) -> List[StoredMessage]:
        """Records addressed to `user` that were not acknowledged yet, ascending seq."""

    @abstractmethod
    def since(self, user: str, after_seq: int, limit: int) -> List[StoredMessage]:
        """Records addressed to `user` with seq > after_seq (acknowledged or not), ascending."""

    @abstractmethod
    def mark_received(self, user: str, seqs: Iterable[int]) -> List[StoredMessage]:
        """Mark records addressed to `user` as acknowledged. Returns ONLY the records
        that changed state now (so repeated acks are harmless and produce no receipts)."""

    @abstractmethod
    def stats(self) -> dict:
        """Small dict for the monitoring endpoint."""


class InMemoryStore(MessageStore):
    """Default store: fast, no dependencies, lost on restart. Good for the demo
    until the database store (Member 3) is plugged in."""

    def __init__(self) -> None:
        self.instance_id = uuid.uuid4().hex[:12]
        self._seq = 0
        self._by_seq: Dict[int, StoredMessage] = {}
        self._inbox: Dict[str, List[int]] = {}               # user -> all seqs, ascending
        self._unacked: Dict[str, Dict[int, None]] = {}       # user -> ordered set of pending seqs
        self._dedup: Dict[Tuple[str, str], List[int]] = {}   # (sender, msg_id) -> seqs

    def find(self, sender, msg_id):
        seqs = self._dedup.get((sender, msg_id))
        return [self._by_seq[s] for s in seqs] if seqs else None

    def add(self, *, sender, msg_id, target, is_group, recipients, body, client_ts):
        existing = self.find(sender, msg_id)
        if existing is not None:
            return existing, True
        ts = now_ms()
        records: List[StoredMessage] = []
        for user in recipients:
            self._seq += 1
            rec = StoredMessage(seq=self._seq, msg_id=msg_id, sender=sender, recipient=user,
                                target=target, is_group=is_group, body=body,
                                server_ts=ts, client_ts=client_ts)
            self._by_seq[rec.seq] = rec
            self._inbox.setdefault(user, []).append(rec.seq)
            self._unacked.setdefault(user, {})[rec.seq] = None
            records.append(rec)
        self._dedup[(sender, msg_id)] = [r.seq for r in records]
        return records, False

    def pending_for(self, user):
        return [self._by_seq[s] for s in self._unacked.get(user, ())]

    def since(self, user, after_seq, limit):
        inbox = self._inbox.get(user, [])
        start = bisect.bisect_right(inbox, after_seq)
        return [self._by_seq[s] for s in inbox[start:start + limit]]

    def mark_received(self, user, seqs):
        changed: List[StoredMessage] = []
        pending = self._unacked.get(user)
        for seq in seqs:
            rec = self._by_seq.get(seq)
            if rec is None or rec.recipient != user or rec.received_at is not None:
                continue  # unknown seq, someone else's message, or already acknowledged
            rec.received_at = now_ms()
            if pending is not None:
                pending.pop(seq, None)
            changed.append(rec)
        return changed

    def stats(self):
        return {
            "store": "memory",
            "store_id": self.instance_id,
            "records_total": len(self._by_seq),
            "pending_unacked": sum(len(p) for p in self._unacked.values()),
        }
