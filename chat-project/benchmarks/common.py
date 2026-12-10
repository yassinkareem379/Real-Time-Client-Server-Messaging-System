"""Shared real-server clients for the Member 4 benchmark scripts."""
import asyncio
import json
import statistics
import time
import uuid
from contextlib import suppress
from urllib.parse import urlencode

import httpx
import websockets


def summarize(values_ms: list[float]) -> dict:
    if not values_ms:
        return {k: float("nan") for k in ("n", "mean", "median", "p95", "p99", "min", "max")}
    ordered = sorted(values_ms)
    pct = lambda p: ordered[min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))]
    return {"n": len(ordered), "mean": statistics.fmean(ordered), "median": statistics.median(ordered),
            "p95": pct(95), "p99": pct(99), "min": ordered[0], "max": ordered[-1]}


async def wait_until(predicate, timeout: float, poll: float = 0.02) -> bool:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if predicate(): return True
        await asyncio.sleep(poll)
    return predicate()


class BenchClient:
    """A protocol client that follows PROTOCOL.md and supports optional Member 3 auth."""
    def __init__(self, base: str, name: str, proto: str):
        if proto not in ("ws", "sse"): raise ValueError("proto must be 'ws' or 'sse'")
        self.base, self.name, self.proto = base.rstrip("/"), name, proto
        self.http = httpx.AsyncClient(base_url=self.base, timeout=30)
        self.token = None
        self.sent_at: dict[str, float] = {}
        self.ack_at: dict[str, float] = {}
        self.recv_at: dict[str, float] = {}
        self.duplicates = 0
        self.recv_from: dict[str, str] = {}
        self._ws = None
        self._reader: asyncio.Task | None = None
        self._ready = asyncio.Event()
        self._stream_response = None

    async def _authenticate_if_available(self):
        password = "bench-password"
        for prefix in ("", "/api"):
            register = await self.http.post(prefix + "/register", json={"username": self.name, "password": password})
            if register.status_code == 404:
                continue
            if register.status_code in (200, 201):
                self.token = register.json().get("token")
                return
            if register.status_code == 409:
                login = await self.http.post(prefix + "/login", json={"username": self.name, "password": password})
                if login.is_success:
                    self.token = login.json().get("token")
                    return
                login.raise_for_status()
            register.raise_for_status()
        # Member 1/2 standalone mode uses username identity while Member 3's API is pending.

    def _params(self):
        values = {"user": self.name}
        if self.token: values["token"] = self.token
        return urlencode(values)

    async def start(self):
        await self._authenticate_if_available()
        if self.proto == "ws":
            ws_base = self.base.replace("https://", "wss://", 1).replace("http://", "ws://", 1)
            self._ws = await websockets.connect(f"{ws_base}/ws?{self._params()}", max_queue=None, open_timeout=10)
            self._reader = asyncio.create_task(self._ws_loop())
        else:
            self._reader = asyncio.create_task(self._sse_loop())
            await asyncio.wait_for(self._ready.wait(), timeout=10)

    async def stop(self):
        if self._reader:
            self._reader.cancel()
            with suppress(asyncio.CancelledError, Exception): await self._reader
        if self._ws:
            with suppress(Exception): await self._ws.close()
        if self._stream_response:
            with suppress(Exception): await self._stream_response.aclose()
        await self.http.aclose()

    async def _dispatch(self, obj: dict):
        now = time.perf_counter()
        kind = obj.get("type")
        if kind == "welcome": self._ready.set()
        elif kind == "ack": self.ack_at.setdefault(obj.get("id"), now)
        elif kind == "chat":
            msg_id = obj.get("id")
            if msg_id in self.recv_at: self.duplicates += 1
            else:
                self.recv_at[msg_id] = now
                self.recv_from[msg_id] = obj.get("sender", "")
            seq = obj.get("seq")
            # A benchmark client follows the protocol and tells the server it stored the message.
            if isinstance(seq, int):
                if self.proto == "ws":
                    await self._ws.send(json.dumps({"type": "received", "seqs": [seq]}))
                else:
                    await self.http.post("/api/received?" + self._params(), json={"seqs": [seq]})

    async def _ws_loop(self):
        async for raw in self._ws:
            try: await self._dispatch(json.loads(raw))
            except (ValueError, TypeError): continue

    async def _sse_loop(self):
        async with self.http.stream("GET", "/sse", params={"user": self.name, **({"token": self.token} if self.token else {})}, timeout=None) as response:
            self._stream_response = response
            response.raise_for_status()
            async for line in response.aiter_lines():
                if line.startswith("data:"):
                    try: await self._dispatch(json.loads(line[5:].strip()))
                    except (ValueError, TypeError): continue

    async def send(self, recipient: str, body: str = "x") -> str:
        msg_id = str(uuid.uuid4())
        message = {"type": "chat", "id": msg_id, "recipient": recipient,
                   "body": body, "ts": int(time.time() * 1000)}
        self.sent_at[msg_id] = time.perf_counter()
        if self.proto == "ws":
            await self._ws.send(json.dumps(message))
        else:
            response = await self.http.post("/api/messages", params={"user": self.name, **({"token": self.token} if self.token else {})}, json=message)
            response.raise_for_status()
            await self._dispatch(response.json())
        return msg_id
