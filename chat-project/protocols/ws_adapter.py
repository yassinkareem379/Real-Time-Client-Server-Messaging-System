"""
ws_adapter.py: Protocol A = JSON messages over a WebSocket (Member 2).

Member 1's /ws endpoint already owns the socket, auth, ping/pong and metrics.
This adapter plugs into it through two hooks:

  * message handler  -> routes {"type": chat | received | sync} frames
  * connect handler  -> sends the welcome frame and replays the offline backlog

Properties of this protocol: one persistent full-duplex TCP connection, tiny
per-message overhead (2-6 byte frame header), server push without polling, and
acknowledgements travel on the same connection as the messages.
"""
from __future__ import annotations

import logging
from typing import Awaitable, Callable, Tuple

from .core import Messenger
from .schema import ProtocolError, dumps, error_frame, parse_sync

log = logging.getLogger("protocols.ws")


def build_ws_handlers(messenger: Messenger, manager, metrics
                      ) -> Tuple[Callable[..., Awaitable[None]], Callable[..., Awaitable[None]]]:

    async def _send_error(conn, err: ProtocolError) -> None:
        metrics.record_error()
        await manager.send_to_conn(conn, dumps(error_frame(err.code, err.message, err.msg_id)))

    async def handle(conn, msg: dict) -> None:
        """Replacement for Member 1's default_handler. A bad frame yields an error
        frame; the connection stays open."""
        mtype = msg.get("type")
        try:
            if mtype == "chat":
                ack = await messenger.handle_chat(conn.user, msg, via="websocket")
                await manager.send_to_conn(conn, dumps(ack))
            elif mtype == "received":
                await messenger.handle_received(conn.user, msg)   # fire-and-forget: no reply
            elif mtype == "sync":
                backlog = messenger.collect_backlog(conn.user, parse_sync(msg))
                await messenger.send_backlog(conn, backlog)
            else:
                raise ProtocolError("unknown_type", f"unsupported message type: {str(mtype)[:40]!r}")
        except ProtocolError as err:
            await _send_error(conn, err)

    async def on_connect(conn) -> None:
        """Called by /ws right after the connection is registered. Never raises."""
        try:
            backlog = messenger.collect_backlog(conn.user)  # first statement: no await before it
            await messenger.greet(conn, backlog)
        except Exception:
            log.exception("welcome/backlog failed for user=%s", conn.user)

    return handle, on_connect
