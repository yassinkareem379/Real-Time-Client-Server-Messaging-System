"""
schema.py: message schema, validation and encapsulation (Member 2).

One JSON schema is shared by BOTH application-layer protocols (JSON over
WebSocket and REST + SSE), so the routing/reliability code never cares which
transport a message arrived on.

Client -> server
  chat      {"type":"chat","id":"<uuid>","recipient":"bob","body":"hi","ts":<client ms, optional>}
  received  {"type":"received","seqs":[12,13]}          (or "seq": 12)  "I stored these"
  sync      {"type":"sync","last_seq":40}               "send me what I may have missed"

Server -> client
  welcome   {"type":"welcome","user":..,"protocol":..,"store_id":..,"server_ts":..,"pending":N}
  chat      {"type":"chat","seq":12,"id":..,"sender":"alice","recipient":"bob","body":..,"ts":..}
            (+ "group", "client_ts", "replayed": true when applicable)
  ack       {"type":"ack","id":..,"status":"stored","seq":12,"delivered":1,"queued":0,"duplicate":false}
  receipt   {"type":"receipt","id":..,"status":"delivered","to":"bob","seq":12,"ts":..}
  error     {"type":"error","code":"bad_field","error":"human readable text","id":..}

Encapsulation rules (what makes a message "correct"):
  * The server builds every outgoing envelope itself from VALIDATED fields only.
  * `sender` is always taken from the authenticated connection, never from the
    payload, so a client cannot impersonate another user.
  * Unknown fields in a client message are ignored (never forwarded).
  * Text is plain text; clients must render it with textContent (not innerHTML).
"""
from __future__ import annotations

import json
import math
import re
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

# ---- limits -----------------------------------------------------------------
MAX_ID_LEN = 64
MAX_NAME_LEN = 64
MAX_BODY_CHARS = 4000
MAX_ACK_SEQS = 500                 # seqs per "received" message
MAX_HTTP_BODY_BYTES = 32 * 1024    # REST request body cap

_ID_RE = re.compile(r"[A-Za-z0-9_.:\-]{1,64}")


# ---- errors -----------------------------------------------------------------
class ProtocolError(Exception):
    """A client-side mistake. Carries a machine code, a human message and the HTTP
    status the REST adapter should use. The WebSocket adapter turns it into an
    {"type":"error"} frame and keeps the connection open."""

    def __init__(self, code: str, message: str, *, msg_id: Optional[str] = None,
                 http_status: int = 400) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.msg_id = msg_id
        self.http_status = http_status


# ---- helpers ----------------------------------------------------------------
def now_ms() -> int:
    return int(time.time() * 1000)


def dumps(obj: Any) -> str:
    """Compact JSON. ensure_ascii=False keeps Arabic/emoji small on the wire; text
    is validated to be UTF-8 encodable first (see _utf8_ok)."""
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def _utf8_ok(value: str) -> bool:
    """False for strings holding lone surrogates (e.g. JSON "\\ud800"). Those would
    crash .encode('utf-8') later and get the RECIPIENT's connection dropped."""
    try:
        value.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def extract_id(msg: Any) -> Optional[str]:
    """Best-effort message id for error replies (so a client can match the error)."""
    if isinstance(msg, dict):
        mid = msg.get("id")
        if isinstance(mid, str) and _ID_RE.fullmatch(mid):
            return mid
    return None


def validate_username(user: Any) -> str:
    """Names used by REST/SSE endpoints. Exact string is the identity (no stripping)."""
    if not isinstance(user, str) or not user.strip():
        raise ProtocolError("bad_user", "'user' is required")
    if user != user.strip():
        raise ProtocolError("bad_user", "'user' must not start or end with whitespace")
    if len(user) > MAX_NAME_LEN:
        raise ProtocolError("bad_user", f"'user' is longer than {MAX_NAME_LEN} characters")
    if any(ord(c) < 32 or ord(c) == 127 for c in user) or not _utf8_ok(user):
        raise ProtocolError("bad_user", "'user' contains invalid characters")
    return user


def _name(value: Any, field: str, msg_id: Optional[str]) -> str:
    if not isinstance(value, str):
        raise ProtocolError("bad_field", f"'{field}' must be a string", msg_id=msg_id)
    value = value.strip()
    if not value:
        raise ProtocolError("bad_field", f"'{field}' must not be empty", msg_id=msg_id)
    if len(value) > MAX_NAME_LEN:
        raise ProtocolError("too_long", f"'{field}' is longer than {MAX_NAME_LEN} characters", msg_id=msg_id)
    if any(ord(c) < 32 or ord(c) == 127 for c in value) or not _utf8_ok(value):
        raise ProtocolError("bad_field", f"'{field}' contains invalid characters", msg_id=msg_id)
    return value


def _int_ge(value: Any, minimum: int, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ProtocolError("bad_field", f"'{field}' must be an integer >= {minimum}")
    return value


# ---- parsed requests --------------------------------------------------------
@dataclass(frozen=True)
class ChatRequest:
    id: str
    recipient: str            # a username, or a group name (resolved by the Messenger)
    body: str
    client_ts: Optional[float]


def parse_chat(msg: Dict[str, Any]) -> ChatRequest:
    hint = extract_id(msg)

    raw_id = msg.get("id")
    if not isinstance(raw_id, str) or not _ID_RE.fullmatch(raw_id):
        raise ProtocolError(
            "bad_id", "'id' must be a string of 1-64 characters from [A-Za-z0-9_.:-]", msg_id=hint)

    recipient = _name(msg.get("recipient"), "recipient", hint)

    body = msg.get("body")
    if not isinstance(body, str):
        raise ProtocolError("bad_field", "'body' must be a string", msg_id=hint)
    if not body.strip():
        raise ProtocolError("bad_field", "'body' must not be empty", msg_id=hint)
    if len(body) > MAX_BODY_CHARS:
        raise ProtocolError("too_long", f"'body' is longer than {MAX_BODY_CHARS} characters", msg_id=hint)
    if not _utf8_ok(body):
        raise ProtocolError("bad_field", "'body' contains invalid characters", msg_id=hint)

    client_ts = msg.get("ts")
    if client_ts is not None:
        if isinstance(client_ts, bool) or not isinstance(client_ts, (int, float)) or not math.isfinite(client_ts):
            raise ProtocolError("bad_field", "'ts' must be a number", msg_id=hint)

    return ChatRequest(id=raw_id, recipient=recipient, body=body, client_ts=client_ts)


def parse_received(msg: Dict[str, Any]) -> List[int]:
    items: List[Any] = []
    if msg.get("seq") is not None:
        items.append(msg["seq"])
    if msg.get("seqs") is not None:
        if not isinstance(msg["seqs"], list):
            raise ProtocolError("bad_field", "'seqs' must be a list of integers")
        items.extend(msg["seqs"])
    if not items:
        raise ProtocolError("bad_field", "'seq' or 'seqs' is required")
    if len(items) > MAX_ACK_SEQS:
        raise ProtocolError("too_many", f"at most {MAX_ACK_SEQS} seqs per 'received'")
    return list(dict.fromkeys(_int_ge(s, 1, "seqs[]") for s in items))


def parse_sync(msg: Dict[str, Any]) -> Optional[int]:
    last = msg.get("last_seq")
    return None if last is None else _int_ge(last, 0, "last_seq")


# ---- outgoing envelopes -----------------------------------------------------
def chat_envelope(rec: Any, *, replayed: bool = False) -> Dict[str, Any]:
    """Build the server -> client chat message from a StoredMessage."""
    env: Dict[str, Any] = {
        "type": "chat",
        "seq": rec.seq,
        "id": rec.msg_id,
        "sender": rec.sender,
        "recipient": rec.recipient,
        "body": rec.body,
        "ts": rec.server_ts,
    }
    if rec.is_group:
        env["group"] = rec.target
    if rec.client_ts is not None:
        env["client_ts"] = rec.client_ts
    if replayed:
        env["replayed"] = True
    return env


def ack_frame(msg_id: str, seq: int, delivered: int, queued: int, duplicate: bool) -> Dict[str, Any]:
    return {"type": "ack", "id": msg_id, "status": "stored", "seq": seq,
            "delivered": delivered, "queued": queued, "duplicate": duplicate, "ts": now_ms()}


def receipt_frame(rec: Any) -> Dict[str, Any]:
    return {"type": "receipt", "id": rec.msg_id, "status": "delivered",
            "to": rec.recipient, "seq": rec.seq, "ts": now_ms()}


def error_frame(code: str, message: str, msg_id: Optional[str] = None) -> Dict[str, Any]:
    frame: Dict[str, Any] = {"type": "error", "code": code, "error": message}
    if msg_id is not None:
        frame["id"] = msg_id
    return frame


def welcome_frame(user: str, protocol: str, store_id: str, pending: int) -> Dict[str, Any]:
    return {"type": "welcome", "user": user, "protocol": protocol,
            "store_id": store_id, "server_ts": now_ms(), "pending": pending}


def presence_frame(user: str, online: bool) -> Dict[str, Any]:
    return {"type": "presence", "user": user, "online": online}
