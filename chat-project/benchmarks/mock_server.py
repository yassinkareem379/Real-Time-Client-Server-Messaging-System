import asyncio
import json
import os
import secrets
import time

import uvicorn
from fastapi import FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles

app = FastAPI()

users: dict[str, str] = {}
tokens: dict[str, str] = {}
groups: dict[str, dict] = {}
messages: list[dict] = []
seen_ids: dict[str, dict] = {}
queues: dict[str, set] = {}


def user_from_token(token: str | None) -> str:
    user = tokens.get(token or "")
    if not user:
        raise HTTPException(status_code=401, detail="bad token")
    return user


def bearer(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="missing token")
    return user_from_token(authorization[7:])


def recipients(msg: dict) -> set[str]:
    if msg.get("group"):
        g = groups.get(msg["group"])
        return set(g["members"]) if g else set()
    return {msg["to"]} if msg.get("to") else set()


def visible_to(user: str, msg: dict) -> bool:
    return msg["from"] == user or user in recipients(msg)


def store_and_deliver(user: str, data: dict) -> dict:
    mid = data.get("id")
    if not mid:
        raise HTTPException(status_code=400, detail="id required")
    if mid in seen_ids:
        m = seen_ids[mid]
        return {"type": "ack", "id": mid, "seq": m["seq"], "ts": m["ts"]}
    msg = {
        "type": "message", "id": mid, "seq": len(messages) + 1, "from": user,
        "to": data.get("to"), "group": data.get("group"),
        "text": str(data.get("text", "")), "ts": int(time.time() * 1000),
    }
    messages.append(msg)
    seen_ids[mid] = msg
    for r in recipients(msg) - {user}:
        for q in queues.get(r, ()):
            q.put_nowait(msg)
    return {"type": "ack", "id": mid, "seq": msg["seq"], "ts": msg["ts"]}


def history(user: str, since: int) -> list[dict]:
    return [m for m in messages[since:] if visible_to(user, m)]


@app.post("/api/register")
async def register(body: dict):
    name, pw = body.get("username", "").strip(), body.get("password", "")
    if not name or not pw:
        raise HTTPException(400, "username and password required")
    if name in users:
        raise HTTPException(409, "exists")
    users[name] = pw
    return {"ok": True}


@app.post("/api/login")
async def login(body: dict):
    name = body.get("username", "")
    if users.get(name) != body.get("password"):
        raise HTTPException(401, "bad credentials")
    token = secrets.token_hex(16)
    tokens[token] = name
    return {"token": token, "username": name}


@app.get("/api/users")
async def list_users(authorization: str | None = Header(None)):
    bearer(authorization)
    return {"users": sorted(users)}


@app.get("/api/groups")
async def list_groups(authorization: str | None = Header(None)):
    me = bearer(authorization)
    return {"groups": [g for g in groups.values() if me in g["members"]]}


@app.post("/api/groups")
async def create_group(body: dict, authorization: str | None = Header(None)):
    me = bearer(authorization)
    gid = f"g{len(groups) + 1}"
    members = sorted(set(body.get("members", [])) | {me})
    groups[gid] = {"id": gid, "name": body.get("name") or gid, "members": members}
    return groups[gid]


@app.post("/api/send")
async def rest_send(body: dict, authorization: str | None = Header(None)):
    return store_and_deliver(bearer(authorization), body)


@app.get("/api/history")
async def rest_history(since: int = 0, authorization: str | None = Header(None)):
    return {"messages": history(bearer(authorization), since)}


@app.get("/sse")
async def sse(token: str = ""):
    user = user_from_token(token)
    q: asyncio.Queue = asyncio.Queue()
    queues.setdefault(user, set()).add(q)

    async def gen():
        try:
            yield 'data: {"type":"ready"}\n\n'
            while True:
                try:
                    obj = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {json.dumps(obj)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        finally:
            queues[user].discard(q)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache"})


@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket, token: str = ""):
    user = tokens.get(token)
    if not user:
        await websocket.close(code=4401)
        return
    await websocket.accept()
    q: asyncio.Queue = asyncio.Queue()
    queues.setdefault(user, set()).add(q)

    async def writer():
        while True:
            await websocket.send_json(await q.get())

    wtask = asyncio.create_task(writer())
    try:
        while True:
            data = json.loads(await websocket.receive_text())
            if data.get("type") == "send":
                q.put_nowait(store_and_deliver(user, data))
            elif data.get("type") == "sync":
                q.put_nowait({"type": "history", "messages": history(user, int(data.get("since", 0)))})
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        wtask.cancel()
        queues[user].discard(q)


CLIENT_DIR = os.path.join(os.path.dirname(__file__), "..", "client")
if os.path.isdir(CLIENT_DIR):
    app.mount("/", StaticFiles(directory=CLIENT_DIR, html=True), name="client")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), log_level="warning")
