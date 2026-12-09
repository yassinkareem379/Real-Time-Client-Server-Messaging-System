"""
protocols: application-layer protocols + reliability (Member 2).

    Protocol A  JSON over WebSocket         ws_adapter.py   (endpoint /ws, owned by server/main.py)
    Protocol B  REST + Server-Sent Events   sse_adapter.py  (/sse, /api/messages, /api/received, /api/sync)
    Shared      schema.py (message format), store.py (durable queue + dedup index),
                core.py   (store-first routing, ACK, dedup, offline replay)

Wiring (done once in server/main.py):

    from protocols import install_protocols
    messenger = install_protocols(app, manager, metrics, authenticate=...,
                                  set_message_handler=..., set_connect_handler=...)

`messenger` exposes set_store() / set_resolver() for Member 3 (database + groups).
Wire format: see PROTOCOL.md.
"""
import os
from typing import Callable, Optional

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from .core import Messenger
from .schema import ProtocolError
from .store import InMemoryStore, MessageStore, StoredMessage
from .sse_adapter import build_router
from .ws_adapter import build_ws_handlers

__all__ = ["install_protocols", "Messenger", "MessageStore", "InMemoryStore",
           "StoredMessage", "ProtocolError"]

JS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "js")


def install_protocols(app: FastAPI, manager, metrics, *,
                      authenticate: Callable[[str, Optional[str]], bool],
                      set_message_handler: Callable,
                      set_connect_handler: Callable,
                      store: Optional[MessageStore] = None,
                      resolver: Optional[Callable] = None) -> Messenger:
    """Register both protocols on `app`.

    MUST be called BEFORE server/main.py mounts the static client at "/", because
    Starlette matches routes in registration order and that mount matches everything.
    """
    messenger = Messenger(manager, metrics, store=store, resolver=resolver)

    # Protocol A: replace the default handler and add the connect hook on /ws
    handle, on_connect = build_ws_handlers(messenger, manager, metrics)
    set_message_handler(handle)
    set_connect_handler(on_connect)

    # Protocol B: REST + SSE routes
    app.include_router(build_router(messenger, manager, metrics, authenticate))

    # Monitoring for the reliability layer (dedup / ack / replay counters)
    @app.get("/stats/protocols")
    async def protocol_stats():
        return messenger.stats()

    # Browser client library, served so phones can load it:  /protocol-js/chat-transport.js
    if os.path.isdir(JS_DIR):
        app.mount("/protocol-js", StaticFiles(directory=JS_DIR), name="protocol-js")

    return messenger
