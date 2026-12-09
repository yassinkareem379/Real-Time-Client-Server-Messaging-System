"""
sse_adapter.py: Protocol B = REST (HTTP POST/GET) + Server-Sent Events (Member 2).

Where Protocol A keeps ONE duplex socket, Protocol B splits the two directions:

  server -> client   GET  /sse?user=bob              long-lived text/event-stream (push)
  client -> server   POST /api/messages?user=alice   one HTTP request per chat message
                     POST /api/received?user=bob     acknowledgements
                     GET  /api/sync?user=bob&after=N pull-based history / catch-up

It carries the SAME JSON schema as Protocol A (see schema.py), so a WebSocket
client and an SSE client can chat with each other through the same Messenger.

SSE specifics
  * Each chat event has `id: <seq>`. A browser's EventSource reconnects by itself and
    sends the `Last-Event-ID` header, which the server uses as a "what I have" hint.
  * Reliability does not depend on that hint: unacknowledged messages are always
    replayed (see core.py).
  * A comment line (": keepalive") every 15 s keeps proxies from closing the stream
    and lets the server notice dead clients.
  * Each stream has a bounded queue. A client that cannot keep up is dropped; it
    loses nothing because everything is in the store and is replayed on reconnect.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Callable, Optional, Set

from fastapi import APIRouter, Query, Request
from fastapi.responses import Response, StreamingResponse

from connection_manager import Connection  # Member 1's class (server/ is on sys.path)

from .core import Messenger
from .schema import (
    MAX_HTTP_BODY_BYTES, ProtocolError, chat_envelope, dumps, error_frame, presence_frame,
    validate_username, welcome_frame,
)

log = logging.getLogger("protocols.sse")

SSE_KEEPALIVE_S = 15.0
SSE_QUEUE_MAX = 1000
DEFAULT_SYNC_LIMIT = 200
MAX_SYNC_LIMIT = 1000

_background: Set[asyncio.Task] = set()


def _spawn(coro) -> None:
    """Run a coroutine in the background, keeping a reference so it is not garbage
    collected. Used for work that must outlive a cancelled SSE stream."""
    task = asyncio.ensure_future(coro)
    _background.add(task)
    task.add_done_callback(_background.discard)


def _sse_format(data: str, event_id: Optional[int] = None) -> str:
    """Encode one JSON text as an SSE event (the type lives inside the JSON, exactly
    like on the WebSocket, so clients use a single parser for both protocols)."""
    lines = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    for line in data.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        lines.append(f"data: {line}")
    return "\n".join(lines) + "\n\n"


def _event_id_of(data: str) -> Optional[int]:
    """Only chat messages carry an SSE id (their seq); presence/receipts must not
    move the client's Last-Event-ID."""
    try:
        obj = json.loads(data)
    except ValueError:
        return None
    if isinstance(obj, dict) and obj.get("type") == "chat" and isinstance(obj.get("seq"), int):
        return obj["seq"]
    return None


def _json_response(obj: dict, status: int = 200) -> Response:
    return Response(content=dumps(obj), status_code=status, media_type="application/json")


def _error_response(err: ProtocolError) -> Response:
    return _json_response(error_frame(err.code, err.message, err.msg_id), err.http_status)


def build_router(messenger: Messenger, manager, metrics,
                 authenticate: Callable[[str, Optional[str]], bool]) -> APIRouter:
    router = APIRouter()

    def _check_user(user: Optional[str], token: Optional[str]) -> str:
        user = validate_username(user)
        if not authenticate(user, token):
            raise ProtocolError("unauthorized", "unknown user or bad token", http_status=401)
        return user

    # ---- client -> server: send a chat message ----------------------------------
    @router.post("/api/messages")
    async def post_message(request: Request, user: Optional[str] = Query(None),
                           token: Optional[str] = Query(None)):
        t0 = time.perf_counter()
        try:
            user = _check_user(user, token)
            raw = await _read_body(request)
            metrics.record_in(len(raw))
            msg = _parse_object(raw)
            ack = await messenger.handle_chat(user, msg, via="rest")
        except ProtocolError as err:
            metrics.record_error()
            return _error_response(err)
        resp = _json_response(ack, 200 if ack["duplicate"] else 201)  # 201 = newly stored
        metrics.record_out(len(resp.body))
        metrics.record_processing((time.perf_counter() - t0) * 1000)
        return resp

    # ---- client -> server: acknowledge received messages -------------------------
    @router.post("/api/received")
    async def post_received(request: Request, user: Optional[str] = Query(None),
                            token: Optional[str] = Query(None)):
        try:
            user = _check_user(user, token)
            raw = await _read_body(request)
            metrics.record_in(len(raw))
            count = await messenger.handle_received(user, _parse_object(raw))
        except ProtocolError as err:
            metrics.record_error()
            return _error_response(err)
        return _json_response({"type": "received_ok", "count": count})

    # ---- pull-based catch-up ----------------------------------------------------
    @router.get("/api/sync")
    async def get_sync(user: Optional[str] = Query(None), token: Optional[str] = Query(None),
                       after: int = Query(0, ge=0), limit: int = Query(DEFAULT_SYNC_LIMIT, ge=1)):
        """Messages addressed to `user` with seq > after (cursor paging, no side effects)."""
        try:
            user = _check_user(user, token)
        except ProtocolError as err:
            metrics.record_error()
            return _error_response(err)
        limit = min(limit, MAX_SYNC_LIMIT)
        rows = messenger.store.since(user, after, limit + 1)
        has_more = len(rows) > limit
        rows = rows[:limit]
        return _json_response({
            "type": "sync", "store_id": messenger.store.instance_id,
            "messages": [chat_envelope(r) for r in rows],
            "has_more": has_more,
            "next_after": rows[-1].seq if rows else after,
        })

    # ---- server -> client: the event stream -------------------------------------
    @router.get("/sse")
    async def sse(request: Request, user: Optional[str] = Query(None),
                  token: Optional[str] = Query(None), last_seq: Optional[int] = Query(None, ge=0)):
        try:
            user = _check_user(user, token)
        except ProtocolError as err:
            metrics.record_error()
            return _error_response(err)

        # EventSource sends Last-Event-ID automatically when it reconnects.
        header = request.headers.get("last-event-id")
        if header is not None and header.strip().isdigit():
            last_seq = int(header.strip())

        queue: asyncio.Queue = asyncio.Queue(maxsize=SSE_QUEUE_MAX)
        state = {"dead": False}

        async def send_fn(data: str) -> None:
            try:
                queue.put_nowait(data)
            except asyncio.QueueFull:
                state["dead"] = True  # too slow: ConnectionManager drops us, client reconnects + replays
                raise ConnectionError("SSE client too slow")

        remote = f"{request.client.host}:{request.client.port}" if request.client else "?"
        conn = Connection(user=user, protocol="sse", send_fn=send_fn, remote=remote)

        async def event_stream():
            try:
                # Register and read the backlog with NO await in between (see core.py).
                manager.connect(conn)
                backlog = messenger.collect_backlog(user, last_seq)
                yield "retry: 3000\n\n"  # EventSource reconnect delay hint (ms)
                yield _sse_format(dumps(welcome_frame(user, "sse", messenger.store.instance_id, len(backlog))))
                _spawn(manager.broadcast(dumps(presence_frame(user, True)), exclude=conn))

                for rec in backlog:
                    if state["dead"]:
                        return
                    yield _sse_format(dumps(chat_envelope(rec, replayed=True)), rec.seq)
                    messenger.counters["replayed"] += 1

                while not state["dead"]:
                    try:
                        data = await asyncio.wait_for(queue.get(), timeout=SSE_KEEPALIVE_S)
                    except asyncio.TimeoutError:
                        if await request.is_disconnected():
                            return
                        yield ": keepalive\n\n"
                        continue
                    yield _sse_format(data, _event_id_of(data))
            finally:
                # Runs when the client leaves, errors, or the stream is cancelled.
                # Only synchronous work + a detached task: awaiting inside a cancelled
                # scope would be cancelled again immediately.
                manager.disconnect(conn)
                if not manager.is_online(user):
                    _spawn(manager.broadcast(dumps(presence_frame(user, False))))

        return StreamingResponse(
            event_stream(), media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    return router


# ---- request helpers ----------------------------------------------------------
async def _read_body(request: Request) -> bytes:
    """Read the body but never more than MAX_HTTP_BODY_BYTES."""
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > MAX_HTTP_BODY_BYTES:
        raise ProtocolError("too_large", f"request body larger than {MAX_HTTP_BODY_BYTES} bytes",
                            http_status=413)
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_HTTP_BODY_BYTES:
            raise ProtocolError("too_large", f"request body larger than {MAX_HTTP_BODY_BYTES} bytes",
                                http_status=413)
        chunks.append(chunk)
    return b"".join(chunks)


def _parse_object(raw: bytes) -> dict:
    try:
        obj = json.loads(raw)
    except ValueError as exc:  # includes UnicodeDecodeError
        raise ProtocolError("bad_json", f"body is not valid JSON: {exc}")
    if not isinstance(obj, dict):
        raise ProtocolError("bad_json", "body must be a JSON object")
    return obj
