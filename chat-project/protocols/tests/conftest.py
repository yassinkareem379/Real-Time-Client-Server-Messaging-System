"""
Test harness: boots the REAL server (server/main.py, with protocols installed) on a
random local port in a background thread and offers tiny WebSocket / SSE test clients.

Run from the project root:
    pip install -r protocols/tests/requirements-test.txt
    pytest protocols/tests -v
"""
import json
import os
import queue
import socket
import sys
import threading
import time
import uuid

import httpx
import pytest
import uvicorn
from websockets.sync.client import connect

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
for _p in (os.path.join(ROOT, "server"), ROOT):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def uname(prefix: str = "u") -> str:
    """Unique user name so tests never see each other's messages."""
    return f"{prefix}_{uuid.uuid4().hex[:6]}"


def mid() -> str:
    return uuid.uuid4().hex


class Server:
    def __init__(self, main_module, port: int) -> None:
        self.main = main_module
        self.port = port
        self.http = f"http://127.0.0.1:{port}"

    def ws(self, user: str) -> "WS":
        return WS(self.port, user)

    def sse(self, user: str, **kw) -> "SSE":
        return SSE(self.http, user, **kw)

    def post(self, user: str, body, path: str = "/api/messages", raw: bytes = None) -> httpx.Response:
        content = raw if raw is not None else json.dumps(body).encode()
        return httpx.post(f"{self.http}{path}", params={"user": user}, content=content, timeout=5)

    def get(self, path: str, **params) -> httpx.Response:
        return httpx.get(f"{self.http}{path}", params=params, timeout=5)

    def protocol_stats(self) -> dict:
        return self.get("/stats/protocols").json()


@pytest.fixture(scope="session")
def server():
    import main  # the real application

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    config = uvicorn.Config(main.app, host="127.0.0.1", port=port, log_level="warning",
                            ws_ping_interval=20, ws_ping_timeout=20)
    srv = uvicorn.Server(config)
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    for _ in range(200):
        if srv.started:
            break
        time.sleep(0.05)
    assert srv.started, "server did not start"
    yield Server(main, port)
    srv.should_exit = True
    thread.join(timeout=5)


class WS:
    """Blocking WebSocket test client (Protocol A)."""

    def __init__(self, port: int, user: str) -> None:
        self.user = user
        self._cm = connect(f"ws://127.0.0.1:{port}/ws?user={user}", open_timeout=5)
        self.sock = self._cm.__enter__()

    def send(self, obj) -> None:
        self.sock.send(obj if isinstance(obj, str) else json.dumps(obj))

    def chat(self, recipient: str, body: str, msg_id: str = None, **extra) -> str:
        msg_id = msg_id or mid()
        self.send({"type": "chat", "id": msg_id, "recipient": recipient, "body": body, **extra})
        return msg_id

    def recv(self, timeout: float = 3.0) -> dict:
        return json.loads(self.sock.recv(timeout=timeout))

    def recv_type(self, mtype: str, timeout: float = 3.0) -> dict:
        """Next frame of the given type (other types, e.g. presence, are skipped)."""
        deadline = time.time() + timeout
        while True:
            left = deadline - time.time()
            if left <= 0:
                raise TimeoutError(f"no '{mtype}' frame within {timeout}s")
            frame = self.recv(left)
            if frame.get("type") == mtype:
                return frame

    def expect_silence(self, mtype: str, timeout: float = 0.6) -> None:
        try:
            frame = self.recv_type(mtype, timeout)
        except TimeoutError:
            return
        raise AssertionError(f"unexpected '{mtype}' frame: {frame}")

    def ack(self, *seqs: int) -> None:
        self.send({"type": "received", "seqs": list(seqs)})

    def kill(self) -> None:
        """Drop the TCP connection without a WebSocket close handshake (phone loses Wi-Fi)."""
        try:
            self.sock.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.socket.close()

    def close(self) -> None:
        try:
            self._cm.__exit__(None, None, None)
        except Exception:
            pass


class SSE:
    """Blocking Server-Sent-Events test client (Protocol B, server -> client direction)."""

    def __init__(self, http_base: str, user: str, last_event_id: int = None, last_seq: int = None) -> None:
        self.events: "queue.Queue[tuple]" = queue.Queue()   # (event_id, parsed_json)
        self.comments: list = []
        self.status = None
        self._resp = None
        self._ready = threading.Event()
        headers = {"Last-Event-ID": str(last_event_id)} if last_event_id is not None else {}
        params = {"user": user}
        if last_seq is not None:
            params["last_seq"] = last_seq
        self._thread = threading.Thread(target=self._run, args=(http_base, params, headers), daemon=True)
        self._thread.start()
        assert self._ready.wait(5), "SSE response headers not received"

    def _run(self, base, params, headers):
        try:
            with httpx.stream("GET", f"{base}/sse", params=params, headers=headers,
                              timeout=httpx.Timeout(10.0, read=None)) as resp:
                self._resp = resp
                self.status = resp.status_code
                self._ready.set()
                if resp.status_code != 200:
                    self.events.put((None, json.loads(resp.read())))
                    return
                event_id, data = None, []
                for line in resp.iter_lines():
                    if line == "":
                        if data:
                            self.events.put((event_id, json.loads("\n".join(data))))
                        event_id, data = None, []
                    elif line.startswith(":"):
                        self.comments.append(line)
                    elif line.startswith("id:"):
                        event_id = int(line[3:].strip())
                    elif line.startswith("data:"):
                        data.append(line[5:].lstrip())
        except Exception:
            pass
        finally:
            self._ready.set()

    def next(self, mtype: str = None, timeout: float = 3.0):
        """Next (event_id, json) optionally filtered by message type."""
        deadline = time.time() + timeout
        while True:
            left = deadline - time.time()
            if left <= 0:
                raise TimeoutError(f"no SSE event of type {mtype!r} within {timeout}s")
            try:
                event_id, obj = self.events.get(timeout=left)
            except queue.Empty:
                raise TimeoutError(f"no SSE event of type {mtype!r} within {timeout}s")
            if mtype is None or obj.get("type") == mtype:
                return event_id, obj

    def expect_silence(self, mtype: str, timeout: float = 0.6) -> None:
        try:
            got = self.next(mtype, timeout)
        except TimeoutError:
            return
        raise AssertionError(f"unexpected SSE '{mtype}' event: {got}")

    def close(self) -> None:
        """Close the TCP connection for real (what a phone leaving Wi-Fi looks like)."""
        try:
            if self._resp is not None:
                stream = self._resp.extensions.get("network_stream")
                sock = stream.get_extra_info("socket") if stream is not None else None
                if sock is not None:
                    sock.shutdown(socket.SHUT_RDWR)
                self._resp.close()
        except Exception:
            pass
