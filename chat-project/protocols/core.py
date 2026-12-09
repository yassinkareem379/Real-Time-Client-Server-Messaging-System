"""
core.py: protocol-independent messaging + reliability logic (Member 2).

Delivery model = "at-least-once delivery + idempotent receiver":

  1. STORE FIRST.  A chat message is written to the store *before* any push, so a
     crash, a dead socket or an offline recipient can never lose it.
  2. DEDUP BY (sender, id).  The sender may retry the same id after a timeout or
     reconnect; the store recognises it, nothing is stored or routed twice, and
     the ORIGINAL ack is returned again (duplicate=true).
  3. PUSH to every live connection of each recipient (any protocol, any device).
  4. RECIPIENT ACK.  The client confirms with {"type":"received","seqs":[..]}.
     Until then the record stays "pending".
  5. REPLAY.  When a user (re)connects, the pending records are sent again
     (replayed=true). The client drops anything whose seq it already has, so the
     UI shows each message exactly once.

Why the backlog is read synchronously right after the connection registers:
  every message stored BEFORE that instant was not pushed to the new connection
  (it was not registered yet) -> it is in the backlog. Every message stored AFTER
  it is pushed live to the new connection. No await sits between "register" and
  "read backlog", so nothing falls into the gap and (almost) nothing is sent twice.
  The tiny remaining overlap (multi-recipient fan-out) is harmless because of (5).
"""
from __future__ import annotations

import asyncio
import inspect
import logging
from collections import Counter
from typing import Awaitable, Callable, List, Optional, Tuple, Union

from .schema import (
    MAX_BODY_CHARS, ProtocolError, ack_frame, chat_envelope, dumps, parse_chat,
    parse_received, receipt_frame, welcome_frame,
)
from .store import InMemoryStore, MessageStore, StoredMessage

log = logging.getLogger("protocols")

MAX_SYNC_RECORDS = 5000  # cap for one backlog / sync batch

# resolver(sender, target) -> (recipients, group_name_or_None); may be async.
# Raise ProtocolError("unknown_recipient", ..., http_status=404) to reject a target.
ResolverResult = Tuple[List[str], Optional[str]]
Resolver = Callable[[str, str], Union[ResolverResult, Awaitable[ResolverResult]]]


def default_resolver(sender: str, target: str) -> ResolverResult:
    """1-to-1 chat: the target is the recipient. Member 3 replaces this to support
    registered-user checks and group chat (return the member list and the group name)."""
    return [target], None


class Messenger:
    def __init__(self, manager, metrics, store: Optional[MessageStore] = None,
                 resolver: Optional[Resolver] = None) -> None:
        self.manager = manager
        self.metrics = metrics
        self.store: MessageStore = store or InMemoryStore()
        self._resolver: Resolver = resolver or default_resolver
        self.counters: Counter = Counter()
        self.chat_in_by_protocol: Counter = Counter()

    # ---- plug-in points (Member 3) ---------------------------------------------
    def set_store(self, store: MessageStore) -> None:
        self.store = store

    def set_resolver(self, resolver: Resolver) -> None:
        self._resolver = resolver

    # ---- inbound: chat -----------------------------------------------------------
    async def handle_chat(self, sender: str, msg: dict, via: str = "websocket") -> dict:
        """Validate -> dedup -> resolve -> store -> push. Returns the ack dict.
        Raises ProtocolError for client mistakes."""
        req = parse_chat(msg)
        self.counters["chat_in"] += 1
        self.chat_in_by_protocol[via] += 1

        # Retry of something we already have? Answer from the store, do not route again.
        existing = self.store.find(sender, req.id)
        if existing is not None:
            return self._duplicate_ack(req, existing)

        recipients, group = await self._resolve(sender, req.recipient, req.id)
        if group is not None:  # group message: the sender already has their own copy
            recipients = [u for u in recipients if u != sender]
        recipients = list(dict.fromkeys(recipients))
        if not recipients:
            raise ProtocolError("no_recipients", "message has no recipients", msg_id=req.id)

        records, duplicate = self.store.add(
            sender=sender, msg_id=req.id, target=req.recipient, is_group=group is not None,
            recipients=recipients, body=req.body, client_ts=req.client_ts)
        if duplicate:  # lost a race with an identical concurrent retry
            return self._duplicate_ack(req, records)

        self.counters["stored"] += len(records)
        delivered = await self._push(records)
        queued = len(records) - delivered
        self.counters["delivered_live"] += delivered
        self.counters["queued_offline"] += queued
        return ack_frame(req.id, min(r.seq for r in records), delivered, queued, False)

    async def _resolve(self, sender: str, target: str, msg_id: str) -> ResolverResult:
        result = self._resolver(sender, target)
        if inspect.isawaitable(result):
            result = await result
        try:
            recipients, group = result
            return list(recipients), group
        except (TypeError, ValueError):
            raise ProtocolError("bad_resolver", "recipient resolver returned an invalid value",
                                msg_id=msg_id, http_status=500)

    def _duplicate_ack(self, req, existing: List[StoredMessage]) -> dict:
        first = existing[0]
        if first.body != req.body or first.target != req.recipient:
            # Same id, different content: a client bug (or an attack). Never silently
            # drop a *different* message just because its id was reused.
            raise ProtocolError("id_conflict", "message id was already used with different content",
                                msg_id=req.id, http_status=409)
        self.counters["duplicates_suppressed"] += 1
        delivered = sum(1 for r in existing if r.received_at is not None)
        return ack_frame(req.id, min(r.seq for r in existing), delivered,
                         len(existing) - delivered, True)

    async def _push(self, records: List[StoredMessage]) -> int:
        """Push each record to its recipient's live connections. Returns how many
        recipients got at least one live delivery."""
        async def one(rec: StoredMessage) -> int:
            return await self.manager.send_to_user(rec.recipient, dumps(chat_envelope(rec)))

        if len(records) == 1:
            results = [await one(records[0])]
        else:
            results = await asyncio.gather(*(one(r) for r in records))
        return sum(1 for n in results if n > 0)

    # ---- inbound: recipient acknowledgements -------------------------------------
    async def handle_received(self, user: str, msg: dict) -> int:
        """Mark messages as received and tell the original senders (receipts).
        Idempotent: repeated acks change nothing. Returns how many were newly acked."""
        seqs = parse_received(msg)
        newly = self.store.mark_received(user, seqs)
        self.counters["received_acks"] += len(newly)
        receipts = [r for r in newly if r.sender != r.recipient]
        if receipts:
            await asyncio.gather(*(
                self.manager.send_to_user(r.sender, dumps(receipt_frame(r))) for r in receipts))
        return len(newly)

    # ---- offline sync ------------------------------------------------------------
    def collect_backlog(self, user: str, last_seq: Optional[int] = None) -> List[StoredMessage]:
        """Everything the user may be missing, ascending by seq: all pending records,
        plus (if the client says what it has) everything newer than last_seq.
        SYNCHRONOUS on purpose - see the module docstring."""
        merged = {m.seq: m for m in self.store.pending_for(user)}
        if last_seq is not None:
            for m in self.store.since(user, last_seq, MAX_SYNC_RECORDS):
                merged.setdefault(m.seq, m)
        return [merged[s] for s in sorted(merged)]

    async def send_backlog(self, conn, records: List[StoredMessage]) -> None:
        """Replay records to one connection, oldest first; stop if it dies."""
        for rec in records:
            ok = await self.manager.send_to_conn(conn, dumps(chat_envelope(rec, replayed=True)))
            if not ok:
                return
            self.counters["replayed"] += 1

    async def greet(self, conn, backlog: List[StoredMessage]) -> None:
        """Welcome frame + backlog replay for a freshly connected WebSocket client."""
        ok = await self.manager.send_to_conn(
            conn, dumps(welcome_frame(conn.user, conn.protocol, self.store.instance_id, len(backlog))))
        if ok:
            await self.send_backlog(conn, backlog)

    # ---- monitoring --------------------------------------------------------------
    def stats(self) -> dict:
        return {
            "store": self.store.stats(),
            "counters": dict(self.counters),
            "chat_in_by_protocol": dict(self.chat_in_by_protocol),
            "limits": {"max_body_chars": MAX_BODY_CHARS, "max_sync_records": MAX_SYNC_RECORDS},
        }
