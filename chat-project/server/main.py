"""
main.py: server entry point (Member 1).

Run:   python main.py          (listens on 0.0.0.0:8000 so phones can connect)

Endpoints
  WS   /ws?user=<name>   real-time channel (Protocol A, JSON over WebSocket)
  GET  /stats            JSON metrics snapshot
  GET  /stats/ui         live monitoring dashboard (auto-refreshes every second)
  GET  /online           who is connected right now
  GET  /health           liveness check
  GET  /sse?user=<name>  real-time channel (Protocol B, Server-Sent Events)      [Member 2]
  POST /api/messages     send a chat message over plain HTTP (Protocol B)        [Member 2]
  POST /api/received     acknowledge received messages (Protocol B)              [Member 2]
  GET  /api/sync         pull-based catch-up / history (Protocol B)              [Member 2]
  GET  /stats/protocols  dedup / ack / replay counters                           [Member 2]
  GET  /                 serves ../client/ (Member 4's UI) when the folder exists

Integration points for teammates
  * Member 2: call `set_message_handler(fn)` with  async fn(conn, msg: dict) -> None
              to replace the default router (dedup / ACK / offline sync live there).
              Also register SSE connections with `manager.connect(Connection(..., protocol="sse"))`.
  * Member 3: replace `authenticate()` with real token/JWT validation.
"""
import json
import logging
import os
import sys
import time
from typing import Awaitable, Callable, Optional

import uvicorn
from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from connection_manager import Connection, ConnectionManager
from metrics import metrics
from network_utils import print_access_info

# Member 2's package lives in ../protocols: make the project root importable.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from protocols import install_protocols  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
log = logging.getLogger("server")

PORT = int(os.environ.get("PORT", 8000))

app = FastAPI(title="Real-Time Messaging Server")
manager = ConnectionManager(metrics)

# --------------------------------------------------------------------------
# Plug-in points
# --------------------------------------------------------------------------
MessageHandler = Callable[[Connection, dict], Awaitable[None]]


def authenticate(user: str, token: Optional[str]) -> bool:
    """PLACEHOLDER: Member 3 replaces this with real login/JWT validation."""
    return bool(user and user.strip())


async def default_handler(conn: Connection, msg: dict) -> None:
    """Minimal 1-to-1 router so the server works stand-alone.
    Member 2 replaces it with the full pipeline (validate -> dedup -> store -> route -> ACK)."""
    recipient = msg.get("recipient")
    if not recipient:
        await manager.send_to_conn(conn, json.dumps({"type": "error", "error": "missing 'recipient'"}))
        return
    delivered = await manager.send_to_user(recipient, json.dumps(msg))
    await manager.send_to_conn(
        conn, json.dumps({"type": "ack", "id": msg.get("id"), "delivered": delivered})
    )


_handler: MessageHandler = default_handler


def set_message_handler(fn: MessageHandler) -> None:
    global _handler
    _handler = fn


ConnectHandler = Callable[[Connection], Awaitable[None]]
_on_connect: Optional[ConnectHandler] = None


def set_connect_handler(fn: Optional[ConnectHandler]) -> None:
    """Member 2: called right after a WebSocket client is registered
    (sends the welcome frame and replays the offline backlog)."""
    global _on_connect
    _on_connect = fn


# --------------------------------------------------------------------------
# WebSocket endpoint (Protocol A)
# --------------------------------------------------------------------------
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket, user: str = Query(...), token: Optional[str] = Query(None)):
    if not authenticate(user, token):
        await ws.close(code=4401)  # custom "unauthorized" close code
        return

    await ws.accept()
    remote = f"{ws.client.host}:{ws.client.port}" if ws.client else "?"
    conn = Connection(user=user, protocol="websocket", send_fn=ws.send_text, remote=remote)
    manager.connect(conn)
    if _on_connect is not None:
        try:
            await _on_connect(conn)  # Member 2: welcome + offline backlog (must run before any await)
        except Exception:
            log.exception("connect handler error for user=%s", user)
    await manager.broadcast(json.dumps({"type": "presence", "user": user, "online": True}), exclude=conn)

    try:
        while True:
            raw = await ws.receive_text()
            t0 = time.perf_counter()
            metrics.record_in(len(raw.encode("utf-8")))

            # One bad message must never kill the connection
            try:
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    raise ValueError("message must be a JSON object")
            except ValueError as exc:
                metrics.record_error()
                await manager.send_to_conn(conn, json.dumps({"type": "error", "error": f"bad JSON: {exc}"}))
                continue

            mtype = msg.get("type")
            if mtype == "ping":
                # Client sends {"type":"ping","ts":<its clock>}; echoing ts lets it measure RTT.
                await manager.send_to_conn(conn, json.dumps({"type": "pong", "ts": msg.get("ts")}))
                continue
            if mtype == "latency_report":
                rtt = msg.get("rtt_ms")
                if isinstance(rtt, (int, float)) and 0 <= rtt < 60_000:
                    metrics.record_rtt(float(rtt))
                continue

            try:
                await _handler(conn, msg)
            except Exception:
                log.exception("handler error for user=%s", user)
                metrics.record_error()
                await manager.send_to_conn(conn, json.dumps({"type": "error", "error": "internal error"}))
            metrics.record_processing((time.perf_counter() - t0) * 1000)

    except WebSocketDisconnect:
        pass  # normal close (or phone left Wi-Fi / locked screen)
    except Exception:
        log.exception("websocket error user=%s", user)
        metrics.record_error()
    finally:
        # Always runs: cleans up this client only; others are unaffected.
        manager.disconnect(conn)
        if not manager.is_online(user):
            await manager.broadcast(json.dumps({"type": "presence", "user": user, "online": False}))


# --------------------------------------------------------------------------
# Monitoring endpoints
# --------------------------------------------------------------------------
@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/stats")
async def stats():
    data = metrics.snapshot()
    data["online_users"] = manager.online_users()
    data["connection_list"] = manager.connections()
    return data


@app.get("/online")
async def online():
    return {"online": manager.online_users()}


STATS_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Server Stats</title>
<style>
 body{font-family:system-ui,sans-serif;margin:20px;background:#111;color:#eee}
 h1{font-size:20px} .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}
 .card{background:#1e1e1e;border-radius:10px;padding:12px}
 .k{font-size:12px;color:#999} .v{font-size:24px;font-weight:600}
 table{border-collapse:collapse;margin-top:16px;width:100%} td,th{padding:6px 10px;text-align:left;border-bottom:1px solid #333;font-size:13px}
</style></head><body>
<h1>Real-time server metrics</h1><div class="grid" id="g"></div>
<h1>Connections</h1><table id="t"></table>
<script>
const fmt=(n)=>n==null?'-':n;
async function tick(){
 try{
  const s=await (await fetch('/stats')).json();
  const cards=[
   ['Active connections',s.connections.active],['Peak',s.connections.peak],
   ['Total ever',s.connections.total_ever],['Disconnects',s.connections.disconnects],
   ['In msgs/s',s.traffic.in_msgs_per_s],['Out msgs/s',s.traffic.out_msgs_per_s],
   ['In bytes/s',s.traffic.in_bytes_per_s],['Out bytes/s',s.traffic.out_bytes_per_s],
   ['Msgs in',s.traffic.messages_in],['Msgs out',s.traffic.messages_out],
   ['Avg RTT (ms)',fmt(s.latency.client_rtt.avg_ms)],['p95 RTT (ms)',fmt(s.latency.client_rtt.p95_ms)],
   ['Avg server proc (ms)',fmt(s.latency.server_processing.avg_ms)],['Errors',s.errors],
   ['Uptime (s)',s.uptime_s]];
  document.getElementById('g').innerHTML=cards.map(c=>`<div class=card><div class=k>${c[0]}</div><div class=v>${c[1]}</div></div>`).join('');
  document.getElementById('t').innerHTML='<tr><th>ID</th><th>User</th><th>Protocol</th><th>Remote</th><th>Up (s)</th></tr>'+
   s.connection_list.map(c=>`<tr><td>${c.id}</td><td>${c.user}</td><td>${c.protocol}</td><td>${c.remote}</td><td>${c.connected_for_s}</td></tr>`).join('');
 }catch(e){}
}
tick();setInterval(tick,1000);
</script></body></html>"""


@app.get("/stats/ui", response_class=HTMLResponse)
async def stats_ui():
    return STATS_PAGE


# --------------------------------------------------------------------------
# Application-layer protocols + reliability (Member 2).
# Must be installed BEFORE the static mount below: that mount matches every path.
# --------------------------------------------------------------------------
messenger = install_protocols(
    app, manager, metrics,
    authenticate=lambda user, token: authenticate(user, token),  # late-bound: Member 3 may replace authenticate()
    set_message_handler=set_message_handler,
    set_connect_handler=set_connect_handler,
)


# --------------------------------------------------------------------------
# Static client (Member 4). Mounted last so it doesn't shadow API routes.
# --------------------------------------------------------------------------
CLIENT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "client")
if os.path.isdir(CLIENT_DIR):
    app.mount("/", StaticFiles(directory=CLIENT_DIR, html=True), name="client")


if __name__ == "__main__":
    print_access_info(PORT)
    # ws_ping_* makes uvicorn send WebSocket pings: dead phones (Wi-Fi dropped,
    # battery died) are detected within ~40 s and cleaned up automatically.
    uvicorn.run(app, host="0.0.0.0", port=PORT, ws_ping_interval=20, ws_ping_timeout=20)
