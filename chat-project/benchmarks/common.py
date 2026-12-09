import asyncio
import json
import statistics
import time
import uuid

import httpx
import websockets


def summarize(values_ms: list[float]) -> dict:
    if not values_ms:
        return {k: float("nan") for k in ("n", "mean", "median", "p95", "p99", "min", "max")}
    s = sorted(values_ms)
    pct = lambda p: s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]
    return {
        "n": len(s), "mean": statistics.fmean(s), "median": statistics.median(s),
        "p95": pct(95), "p99": pct(99), "min": s[0], "max": s[-1],
    }


class BenchClient:
    def __init__(self, base: str, name: str, proto: str):
        assert proto in ("ws", "sse")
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

    async def start(self):
        pw = "bench-pw"
        r = await self.http.post("/api/register", json={"username": self.name, "password": pw})
        if r.status_code not in (200, 409):
            r.raise_for_status()
        r = await self.http.post("/api/login", json={"username": self.name, "password": pw})
        r.raise_for_status()
        self.token = r.json()["token"]
        self.http.headers["Authorization"] = "Bearer " + self.token
        if self.proto == "ws":
            ws_base = self.base.replace("http://", "ws://").replace("https://", "wss://")
            self._ws = await websockets.connect(f"{ws_base}/ws?token={self.token}", max_queue=None)
            self._reader = asyncio.create_task(self._ws_loop())
        else:
            self._reader = asyncio.create_task(self._sse_loop())
            await asyncio.wait_for(self._ready.wait(), timeout=10)

    async def stop(self):
        if self._reader:
            self._reader.cancel()
        if self._ws:
            await self._ws.close()
        await self.http.aclose()

    def _dispatch(self, obj: dict):
        now = time.perf_counter()
        t = obj.get("type")
        if t == "ack":
            self.ack_at.setdefault(obj["id"], now)
        elif t == "message":
            if obj["id"] in self.recv_at:
                self.duplicates += 1
            else:
                self.recv_at[obj["id"]] = now
                self.recv_from[obj["id"]] = obj.get("from", "")
        elif t == "ready":
            self._ready.set()

    async def _ws_loop(self):
        async for raw in self._ws:
            self._dispatch(json.loads(raw))

    async def _sse_loop(self):
        async with self.http.stream("GET", "/sse", params={"token": self.token}, timeout=None) as r:
            async for line in r.aiter_lines():
                if line.startswith("data:"):
                    self._dispatch(json.loads(line[5:].strip()))

    async def send(self, to: str, text: str = "x") -> str:
        mid = str(uuid.uuid4())
        msg = {"type": "send", "id": mid, "to": to, "group": None, "text": text, "ts": int(time.time() * 1000)}
        self.sent_at[mid] = time.perf_counter()
        if self.proto == "ws":
            await self._ws.send(json.dumps(msg))
        else:
            r = await self.http.post("/api/send", json=msg)
            self._dispatch(r.json())
        return mid


async def wait_until(predicate, timeout: float, poll: float = 0.02) -> bool:
    end = time.perf_counter() + timeout
    while time.perf_counter() < end:
        if predicate():
            return True
        await asyncio.sleep(poll)
    return predicate()
