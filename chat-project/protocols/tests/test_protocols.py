"""
Integration tests for Member 2's work. They exercise the real server over real
sockets, and map directly onto the grading checklist:

  * simultaneous clients / bi-directional exchange      -> TestWebSocketProtocol, TestCrossProtocol
  * instant sync when a client reconnects               -> TestOfflineSync
  * no message loss, no duplication                     -> TestReliability
  * correct message encapsulation                       -> TestEncapsulation
  * server survives a closed socket                     -> TestFaultIsolation
  * two application-layer protocols                     -> TestRestAndSse, TestCrossProtocol
"""
import json
import threading
import time

import httpx
import pytest

from conftest import mid, uname


# ==============================================================================
# Protocol A: JSON over WebSocket
# ==============================================================================
class TestWebSocketProtocol:
    def test_chat_roundtrip_with_ack(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            assert a.recv_type("welcome")["pending"] == 0
            assert b.recv_type("welcome")["protocol"] == "websocket"

            msg_id = a.chat(bob, "hello bob")
            ack = a.recv_type("ack")
            assert ack["id"] == msg_id and ack["status"] == "stored"
            assert ack["delivered"] == 1 and ack["queued"] == 0 and ack["duplicate"] is False

            got = b.recv_type("chat")
            assert got["id"] == msg_id and got["seq"] == ack["seq"]
            assert got["sender"] == alice and got["recipient"] == bob and got["body"] == "hello bob"
            assert "replayed" not in got
        finally:
            a.close(); b.close()

    def test_bidirectional(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            a.chat(bob, "ping"); assert b.recv_type("chat")["body"] == "ping"
            b.chat(alice, "pong"); assert a.recv_type("chat")["body"] == "pong"
        finally:
            a.close(); b.close()

    def test_many_simultaneous_clients(self, server):
        users = [uname("c") for _ in range(10)]
        socks = [server.ws(u) for u in users]
        try:
            hub = socks[0]
            for u in users[1:]:
                hub.chat(u, f"hi {u}")
            for s in socks[1:]:
                assert s.recv_type("chat")["body"] == f"hi {s.user}"
        finally:
            for s in socks:
                s.close()

    def test_unicode_roundtrip(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            text = "مرحبا يا صديقي 👋 — naïve café\nسطر ثاني"
            a.chat(bob, text)
            assert b.recv_type("chat")["body"] == text
        finally:
            a.close(); b.close()


# ==============================================================================
# Encapsulation / validation
# ==============================================================================
class TestEncapsulation:
    def test_sender_cannot_be_spoofed_and_unknown_fields_are_dropped(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            a.chat(bob, "hi", sender="mallory", seq=999, evil="<script>", received_at=1)
            got = b.recv_type("chat")
            assert got["sender"] == alice and got["seq"] != 999
            assert "evil" not in got and "received_at" not in got
        finally:
            a.close(); b.close()

    @pytest.mark.parametrize("frame, code", [
        ({"type": "chat", "recipient": "x", "body": "hi"}, "bad_id"),                       # no id
        ({"type": "chat", "id": "bad id!", "recipient": "x", "body": "hi"}, "bad_id"),
        ({"type": "chat", "id": 7, "recipient": "x", "body": "hi"}, "bad_id"),
        ({"type": "chat", "id": "a1", "body": "hi"}, "bad_field"),                          # no recipient
        ({"type": "chat", "id": "a2", "recipient": "  ", "body": "hi"}, "bad_field"),
        ({"type": "chat", "id": "a3", "recipient": "x"}, "bad_field"),                      # no body
        ({"type": "chat", "id": "a4", "recipient": "x", "body": "   \n"}, "bad_field"),     # blank body
        ({"type": "chat", "id": "a5", "recipient": "x", "body": 5}, "bad_field"),
        ({"type": "chat", "id": "a6", "recipient": "x", "body": "y" * 4001}, "too_long"),
        ({"type": "chat", "id": "a7", "recipient": "r" * 65, "body": "hi"}, "too_long"),
        ({"type": "chat", "id": "a8", "recipient": "x", "body": "hi", "ts": "yesterday"}, "bad_field"),
        ({"type": "received"}, "bad_field"),
        ({"type": "received", "seqs": "1,2"}, "bad_field"),
        ({"type": "received", "seqs": [0]}, "bad_field"),
        ({"type": "received", "seqs": [True]}, "bad_field"),
        ({"type": "sync", "last_seq": -1}, "bad_field"),
        ({"type": "teleport"}, "unknown_type"),
        ({"hello": "world"}, "unknown_type"),
    ])
    def test_invalid_frames_get_an_error_and_keep_the_connection(self, server, frame, code):
        a = server.ws(uname("alice"))
        try:
            a.recv_type("welcome")
            a.send(frame)
            err = a.recv_type("error")
            assert err["code"] == code and err["error"]
            # the connection is still usable
            a.send({"type": "ping", "ts": 1})
            assert a.recv_type("pong")["ts"] == 1
        finally:
            a.close()

    def test_error_frame_echoes_message_id(self, server):
        a = server.ws(uname("alice"))
        try:
            a.recv_type("welcome")
            a.send({"type": "chat", "id": "my-id-1", "recipient": "x", "body": ""})
            assert a.recv_type("error")["id"] == "my-id-1"
        finally:
            a.close()

    def test_lone_surrogate_is_rejected_and_does_not_hurt_recipient(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            a.recv_type("welcome")
            # raw JSON text containing the escape \ud800 (a lone surrogate)
            a.send('{"type":"chat","id":"s1","recipient":"%s","body":"bad \\ud800 text"}' % bob)
            assert a.recv_type("error")["code"] == "bad_field"
            a.chat(bob, "still fine")
            assert b.recv_type("chat")["body"] == "still fine"    # bob's connection survived
        finally:
            a.close(); b.close()

    def test_garbage_text_does_not_close_the_socket(self, server):
        a = server.ws(uname("alice"))
        try:
            a.recv_type("welcome")
            a.send("this is { not json")
            assert a.recv_type("error")
            a.send("[1,2,3]")
            assert a.recv_type("error")
            a.send({"type": "ping", "ts": 5})
            assert a.recv_type("pong")
        finally:
            a.close()


# ==============================================================================
# Offline synchronisation
# ==============================================================================
class TestOfflineSync:
    def test_messages_for_offline_user_arrive_when_they_connect(self, server):
        alice, bob = uname("alice"), uname("bob")
        a = server.ws(alice)
        try:
            a.recv_type("welcome")
            ids = [a.chat(bob, f"msg {i}") for i in range(3)]
            for _ in range(3):
                ack = a.recv_type("ack")
                assert ack["delivered"] == 0 and ack["queued"] == 1      # stored for later

            b = server.ws(bob)                                           # bob comes online
            try:
                assert b.recv_type("welcome")["pending"] == 3
                got = [b.recv_type("chat") for _ in range(3)]
                assert [g["id"] for g in got] == ids                     # nothing lost, in order
                assert all(g["replayed"] is True for g in got)
                assert [g["seq"] for g in got] == sorted(g["seq"] for g in got)

                b.ack(*[g["seq"] for g in got])
                receipts = [a.recv_type("receipt") for _ in range(3)]    # alice is told they arrived
                assert {r["id"] for r in receipts} == set(ids) and all(r["to"] == bob for r in receipts)
            finally:
                b.close()

            # reconnect after acking: backlog is empty, nothing is delivered twice
            b2 = server.ws(bob)
            try:
                assert b2.recv_type("welcome")["pending"] == 0
                b2.expect_silence("chat")
            finally:
                b2.close()
        finally:
            a.close()

    def test_sender_offline_then_back_sees_nothing_lost(self, server):
        """Bob is offline, alice sends, then alice disconnects too. Bob still gets it."""
        alice, bob = uname("alice"), uname("bob")
        a = server.ws(alice)
        a.recv_type("welcome")
        msg_id = a.chat(bob, "while you were out")
        a.recv_type("ack")
        a.close()
        b = server.ws(bob)
        try:
            assert b.recv_type("welcome")["pending"] == 1
            assert b.recv_type("chat")["id"] == msg_id
        finally:
            b.close()

    def test_explicit_sync_request_replays_what_the_client_may_have_missed(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            a.chat(bob, "one"); first = b.recv_type("chat"); b.ack(first["seq"])
            a.chat(bob, "two"); second = b.recv_type("chat"); b.ack(second["seq"])
            time.sleep(0.2)
            b.send({"type": "sync", "last_seq": first["seq"]})     # "I only have up to 'one'"
            again = b.recv_type("chat")
            assert again["body"] == "two" and again["replayed"] is True
            b.expect_silence("chat")                                # 'one' is not repeated
        finally:
            a.close(); b.close()


# ==============================================================================
# Reliability: no loss, no duplication
# ==============================================================================
class TestReliability:
    def test_retry_with_same_id_is_deduplicated(self, server):
        alice, bob = uname("alice"), uname("bob")
        a, b = server.ws(alice), server.ws(bob)
        try:
            before = server.protocol_stats()["counters"].get("duplicates_suppressed", 0)
            msg_id = mid()
            a.chat(bob, "only once please", msg_id=msg_id)
            first = a.recv_type("ack")
            a.chat(bob, "only once please", msg_id=msg_id)           # client retried (lost ack, reconnect...)
            a.chat(bob, "only once please", msg_id=msg_id)
            second, third = a.recv_type("ack"), a.recv_type("ack")

            assert first["duplicate"] is False
            assert second["duplicate"] is True and third["duplicate"] is True
            assert second["seq"] == third["seq"] == first["seq"]     # same original ack

            assert b.recv_type("chat")["id"] == msg_id
            b.expect_silence("chat")                                 # bob got exactly one copy
            after = server.protocol_stats()["counters"]["duplicates_suppressed"]
            assert after - before == 2
        finally:
            a.close(); b.close()

    def test_reused_id_with_different_content_is_rejected_not_swallowed(self, server):
        alice, bob = uname("alice"), uname("bob")
        a = server.ws(alice)
        try:
            msg_id = mid()
            a.chat(bob, "original", msg_id=msg_id); a.recv_type("ack")
            a.chat(bob, "DIFFERENT", msg_id=msg_id)
            err = a.recv_type("error")
            assert err["code"] == "id_conflict" and err["id"] == msg_id
        finally:
            a.close()

    def test_unacknowledged_message_is_redelivered_then_stops_after_ack(self, server):
        alice, bob = uname("alice"), uname("bob")
        a = server.ws(alice)
        a.recv_type("welcome")
        msg_id = a.chat(bob, "important")
        a.recv_type("ack")

        # delivery 1: bob receives it but "crashes" before acknowledging
        b1 = server.ws(bob)
        assert b1.recv_type("chat")["id"] == msg_id
        b1.close()
        # delivery 2: replayed because it was never acknowledged
        b2 = server.ws(bob)
        again = b2.recv_type("chat")
        assert again["id"] == msg_id and again["replayed"] is True
        b2.ack(again["seq"])
        b2.ack(again["seq"])                                         # acking twice is harmless
        time.sleep(0.2)
        b2.close()
        # delivery 3: none
        b3 = server.ws(bob)
        try:
            assert b3.recv_type("welcome")["pending"] == 0
            b3.expect_silence("chat")
            a.recv_type("receipt")
            a.expect_silence("receipt")                              # only ONE receipt, not two
        finally:
            b3.close(); a.close()

    def test_user_cannot_acknowledge_someone_elses_message(self, server):
        alice, bob, eve = uname("alice"), uname("bob"), uname("eve")
        a = server.ws(alice)
        a.chat(bob, "for bob only"); ack = a.recv_type("ack")
        e = server.ws(eve)
        try:
            e.ack(ack["seq"])                                        # eve tries to clear bob's backlog
            time.sleep(0.2)
            b = server.ws(bob)
            try:
                assert b.recv_type("welcome")["pending"] == 1
            finally:
                b.close()
        finally:
            a.close(); e.close()

    def test_concurrent_senders_no_loss_no_duplicates(self, server):
        """4 senders x 40 messages (each sent TWICE with the same id, like retries)
        to one receiver: exactly 160 distinct messages must arrive."""
        receiver = uname("recv")
        r = server.ws(receiver)
        r.recv_type("welcome")
        senders = [uname("s") for _ in range(4)]
        per_sender = 40
        errors = []

        def run(name):
            try:
                c = server.ws(name)
                c.recv_type("welcome")
                for i in range(per_sender):
                    msg_id = f"{name}-{i}"
                    c.chat(receiver, f"{name} #{i}", msg_id=msg_id)
                    c.chat(receiver, f"{name} #{i}", msg_id=msg_id)   # duplicate retry
                acks = [c.recv_type("ack", timeout=10) for _ in range(per_sender * 2)]
                if sum(1 for a in acks if not a["duplicate"]) != per_sender:
                    errors.append(f"{name}: wrong number of fresh acks")
                c.close()
            except Exception as exc:                                  # pragma: no cover
                errors.append(f"{name}: {exc!r}")

        threads = [threading.Thread(target=run, args=(s,)) for s in senders]
        [t.start() for t in threads]
        [t.join(30) for t in threads]
        assert not errors, errors

        received = [r.recv_type("chat", timeout=5) for _ in range(len(senders) * per_sender)]
        r.expect_silence("chat", timeout=1.0)                         # nothing extra
        assert len({m["id"] for m in received}) == len(received)      # no duplicates
        assert len({m["seq"] for m in received}) == len(received)
        expected = {f"{s}-{i}" for s in senders for i in range(per_sender)}
        assert {m["id"] for m in received} == expected                # no loss
        # per-sender order is preserved
        for s in senders:
            seqs = [m["seq"] for m in received if m["sender"] == s]
            assert seqs == sorted(seqs)
        r.close()


# ==============================================================================
# Fault isolation (one dead socket must not disturb anyone else)
# ==============================================================================
class TestFaultIsolation:
    def test_abrupt_disconnect_loses_nothing_and_does_not_affect_others(self, server):
        alice, bob, carol = uname("alice"), uname("bob"), uname("carol")
        a, b, c = server.ws(alice), server.ws(bob), server.ws(carol)
        try:
            a.recv_type("welcome")
            b.kill()                                                  # bob's phone loses Wi-Fi (no close handshake)
            time.sleep(0.2)

            before = a.chat(bob, "are you there?")
            a.recv_type("ack")                                        # server did not crash or hang
            a.chat(carol, "carol still works")
            assert c.recv_type("chat")["body"] == "carol still works"

            b2 = server.ws(bob)                                       # bob reconnects
            try:
                assert b2.recv_type("chat")["id"] == before           # the message was not lost
            finally:
                b2.close()
        finally:
            a.close(); c.close()

    def test_sse_client_closing_does_not_disturb_websocket_clients(self, server):
        alice, bob, sam = uname("alice"), uname("bob"), uname("sam")
        a, b = server.ws(alice), server.ws(bob)
        s = server.sse(sam)
        try:
            s.next("welcome")
            s.close()
            time.sleep(0.3)
            a.chat(bob, "unaffected")
            assert b.recv_type("chat")["body"] == "unaffected"
        finally:
            a.close(); b.close()

    def test_connection_is_cleaned_up_after_sse_client_leaves(self, server):
        sam = uname("sam")
        s = server.sse(sam)
        s.next("welcome")
        assert sam in server.get("/online").json()["online"]
        s.close()
        for _ in range(30):
            if sam not in server.get("/online").json()["online"]:
                break
            time.sleep(0.1)
        assert sam not in server.get("/online").json()["online"]


# ==============================================================================
# Protocol B: REST + SSE
# ==============================================================================
class TestRestAndSse:
    def test_rest_send_sse_receive(self, server):
        alice, bob = uname("alice"), uname("bob")
        s = server.sse(bob)
        try:
            welcome = s.next("welcome")[1]
            assert welcome["protocol"] == "sse" and welcome["pending"] == 0
            msg_id = mid()
            r = server.post(alice, {"id": msg_id, "recipient": bob, "body": "over HTTP"})
            assert r.status_code == 201
            ack = r.json()
            assert ack["type"] == "ack" and ack["delivered"] == 1 and ack["duplicate"] is False

            event_id, got = s.next("chat")
            assert got["id"] == msg_id and got["body"] == "over HTTP" and got["sender"] == alice
            assert event_id == got["seq"] == ack["seq"]               # SSE 'id:' is the seq
        finally:
            s.close()

    def test_rest_retry_returns_200_duplicate(self, server):
        alice, bob = uname("alice"), uname("bob")
        body = {"id": mid(), "recipient": bob, "body": "retry me"}
        first, second = server.post(alice, body), server.post(alice, body)
        assert (first.status_code, second.status_code) == (201, 200)
        assert second.json()["duplicate"] is True and second.json()["seq"] == first.json()["seq"]
        assert len(server.get("/api/sync", user=bob, after=0).json()["messages"]) == 1

    @pytest.mark.parametrize("body, raw, status, code", [
        ({"id": "x1", "recipient": "b", "body": ""}, None, 400, "bad_field"),
        ({"id": "bad id", "recipient": "b", "body": "hi"}, None, 400, "bad_id"),
        (None, b"not json", 400, "bad_json"),
        (None, b"[1,2]", 400, "bad_json"),
        (None, b"\xff\xfe", 400, "bad_json"),
        (None, b'{"id":"x2","recipient":"b","body":"' + b"y" * 40000 + b'"}', 413, "too_large"),
    ])
    def test_rest_errors_have_proper_status_and_code(self, server, body, raw, status, code):
        r = server.post(uname("alice"), body, raw=raw)
        assert r.status_code == status
        assert r.json()["type"] == "error" and r.json()["code"] == code

    def test_rest_rejects_missing_or_invalid_user(self, server):
        for params in ({}, {"user": ""}, {"user": " bob"}, {"user": "x" * 65}):
            r = httpx.post(f"{server.http}/api/messages", params=params,
                           json={"id": "q1", "recipient": "b", "body": "hi"}, timeout=5)
            assert r.status_code == 400 and r.json()["code"] == "bad_user"
        assert httpx.get(f"{server.http}/sse", timeout=5).status_code == 400

    def test_authentication_hook_is_honoured(self, server, monkeypatch):
        """Member 3 replaces authenticate(); REST/SSE must call the replacement."""
        monkeypatch.setattr(server.main, "authenticate", lambda user, token: token == "secret")
        r = httpx.post(f"{server.http}/api/messages", params={"user": "zed"},
                       json={"id": "t1", "recipient": "b", "body": "hi"}, timeout=5)
        assert r.status_code == 401 and r.json()["code"] == "unauthorized"
        assert httpx.get(f"{server.http}/sse", params={"user": "zed"}, timeout=5).status_code == 401
        ok = httpx.post(f"{server.http}/api/messages", params={"user": "zed", "token": "secret"},
                        json={"id": "t2", "recipient": "b", "body": "hi"}, timeout=5)
        assert ok.status_code == 201

    def test_sse_offline_replay_ack_and_receipt(self, server):
        alice, bob = uname("alice"), uname("bob")
        a = server.ws(alice)
        a.recv_type("welcome")
        ids = [mid(), mid()]
        for i, msg_id in enumerate(ids):
            server.post(alice, {"id": msg_id, "recipient": bob, "body": f"m{i}"})

        s1 = server.sse(bob)                                           # bob connects over SSE
        welcome = s1.next("welcome")[1]
        assert welcome["pending"] == 2
        got = [s1.next("chat")[1] for _ in range(2)]
        assert [g["id"] for g in got] == ids and all(g["replayed"] for g in got)
        s1.close()                                                     # drops WITHOUT acking

        s2 = server.sse(bob)                                           # replayed again: not acked yet
        again = [s2.next("chat")[1] for _ in range(2)]
        assert [g["seq"] for g in again] == [g["seq"] for g in got]

        r = httpx.post(f"{server.http}/api/received", params={"user": bob},
                       json={"seqs": [g["seq"] for g in again]}, timeout=5)
        assert r.status_code == 200 and r.json()["count"] == 2
        assert {a.recv_type("receipt")["id"] for _ in range(2)} == set(ids)
        s2.close()

        s3 = server.sse(bob)
        try:
            assert s3.next("welcome")[1]["pending"] == 0
            s3.expect_silence("chat")
        finally:
            s3.close(); a.close()

    def test_last_event_id_header_and_last_seq_param_are_sync_hints(self, server):
        alice, bob = uname("alice"), uname("bob")
        seqs = []
        for i in range(3):
            r = server.post(alice, {"id": mid(), "recipient": bob, "body": f"m{i}"})
            seqs.append(r.json()["seq"])
        httpx.post(f"{server.http}/api/received", params={"user": bob}, json={"seqs": seqs}, timeout=5)

        s = server.sse(bob)                                           # everything acked, no hint
        try:
            assert s.next("welcome")[1]["pending"] == 0
        finally:
            s.close()

        s = server.sse(bob, last_event_id=seqs[0])                    # header, like EventSource sends
        try:
            s.next("welcome")
            assert [s.next("chat")[0] for _ in range(2)] == seqs[1:]
        finally:
            s.close()

        s = server.sse(bob, last_seq=seqs[1])                         # query-string variant
        try:
            s.next("welcome")
            assert s.next("chat")[0] == seqs[2]
        finally:
            s.close()

    def test_sync_endpoint_pages_with_cursor(self, server):
        alice, bob = uname("alice"), uname("bob")
        sent = [server.post(alice, {"id": mid(), "recipient": bob, "body": f"m{i}"}).json()["seq"]
                for i in range(5)]
        page1 = server.get("/api/sync", user=bob, after=0, limit=2).json()
        assert [m["seq"] for m in page1["messages"]] == sent[:2] and page1["has_more"] is True
        page2 = server.get("/api/sync", user=bob, after=page1["next_after"], limit=2).json()
        assert [m["seq"] for m in page2["messages"]] == sent[2:4] and page2["has_more"] is True
        page3 = server.get("/api/sync", user=bob, after=page2["next_after"], limit=2).json()
        assert [m["seq"] for m in page3["messages"]] == sent[4:] and page3["has_more"] is False

    def test_sse_keepalive_is_sent(self, server, monkeypatch):
        from protocols import sse_adapter
        monkeypatch.setattr(sse_adapter, "SSE_KEEPALIVE_S", 0.2)
        s = server.sse(uname("sam"))
        try:
            s.next("welcome")
            deadline = time.time() + 3
            while not s.comments and time.time() < deadline:
                time.sleep(0.05)
            assert any("keepalive" in c for c in s.comments)
        finally:
            s.close()


# ==============================================================================
# Both protocols talk to each other through the same core
# ==============================================================================
class TestCrossProtocol:
    def test_websocket_to_sse_and_back(self, server):
        wsu, ssu = uname("ws"), uname("sse")
        w = server.ws(wsu)
        s = server.sse(ssu)
        try:
            s.next("welcome")
            w.chat(ssu, "from websocket")
            assert s.next("chat")[1]["body"] == "from websocket"
            server.post(ssu, {"id": mid(), "recipient": wsu, "body": "from rest"})
            assert w.recv_type("chat")["body"] == "from rest"
        finally:
            w.close(); s.close()

    def test_same_user_on_two_devices_gets_the_message_on_both(self, server):
        alice, bob = uname("alice"), uname("bob")
        a = server.ws(alice)
        b_phone, b_laptop = server.ws(bob), server.sse(bob)
        try:
            b_laptop.next("welcome")
            msg_id = a.chat(bob, "to all your devices")
            assert b_phone.recv_type("chat")["id"] == msg_id
            assert b_laptop.next("chat")[1]["id"] == msg_id
        finally:
            a.close(); b_phone.close(); b_laptop.close()

    def test_presence_is_broadcast_over_both_protocols(self, server):
        watcher_ws, watcher_sse, newcomer = uname("w"), uname("s"), uname("new")
        w, s = server.ws(watcher_ws), server.sse(watcher_sse)
        try:
            s.next("welcome")

            def presence_of(client_next, user, online):
                """Wait for the presence event about `user` (others' events are skipped)."""
                for _ in range(20):
                    ev = client_next()
                    if ev["user"] == user and ev["online"] is online:
                        return ev
                raise AssertionError(f"no presence event for {user} online={online}")

            n = server.ws(newcomer)
            presence_of(lambda: w.recv_type("presence"), newcomer, True)
            ev = presence_of(lambda: s.next("presence")[1], newcomer, True)
            assert ev == {"type": "presence", "user": newcomer, "online": True}
            n.close()
            presence_of(lambda: s.next("presence")[1], newcomer, False)
            presence_of(lambda: w.recv_type("presence"), newcomer, False)
        finally:
            w.close(); s.close()


# ==============================================================================
# Hooks used by Member 3 (groups, user validation) and monitoring
# ==============================================================================
class TestHooks:
    def test_group_fanout_through_resolver(self, server):
        from protocols import ProtocolError
        from protocols.core import default_resolver
        alice, bob, carol = uname("alice"), uname("bob"), uname("carol")
        members = {"team": [alice, bob, carol]}

        def resolver(sender, target):
            if target in members:
                return members[target], target
            if target.startswith("nobody"):
                raise ProtocolError("unknown_recipient", f"no such user: {target}", http_status=404)
            return [target], None

        server.main.messenger.set_resolver(resolver)
        a, b, c = server.ws(alice), server.ws(bob), server.ws(carol)
        try:
            a.chat("team", "hello team")
            ack = a.recv_type("ack")
            assert ack["delivered"] == 2 and ack["queued"] == 0         # sender excluded
            gb, gc = b.recv_type("chat"), c.recv_type("chat")
            assert gb["group"] == gc["group"] == "team" and gb["sender"] == alice
            assert gb["recipient"] == bob and gc["recipient"] == carol
            assert gb["seq"] != gc["seq"]
            a.expect_silence("chat")                                      # no echo to the sender

            a.chat("nobody_home", "hi")
            assert a.recv_type("error")["code"] == "unknown_recipient"
            r = server.post(alice, {"id": mid(), "recipient": "nobody_home", "body": "hi"})
            assert r.status_code == 404
        finally:
            server.main.messenger.set_resolver(default_resolver)
            a.close(); b.close(); c.close()

    def test_async_resolver_is_supported(self, server):
        from protocols.core import default_resolver

        async def resolver(sender, target):
            return [target], None

        server.main.messenger.set_resolver(resolver)
        a, b = server.ws(uname("alice")), None
        try:
            bob = uname("bob")
            b = server.ws(bob)
            a.chat(bob, "async resolver")
            assert b.recv_type("chat")["body"] == "async resolver"
        finally:
            server.main.messenger.set_resolver(default_resolver)
            a.close()
            if b:
                b.close()

    def test_custom_store_can_be_plugged_in(self, server):
        from protocols import InMemoryStore
        original = server.main.messenger.store
        fresh = InMemoryStore()
        server.main.messenger.set_store(fresh)
        a = server.ws(uname("alice"))
        try:
            welcome = a.recv_type("welcome")
            assert welcome["store_id"] == fresh.instance_id != original.instance_id
        finally:
            server.main.messenger.set_store(original)
            a.close()

    def test_monitoring_endpoints(self, server):
        sam, wes = uname("sam"), uname("wes")
        s, w = server.sse(sam), server.ws(wes)
        try:
            s.next("welcome")
            stats = server.get("/stats").json()
            by_proto = stats["connections"]["by_protocol"]
            assert by_proto.get("sse", 0) >= 1 and by_proto.get("websocket", 0) >= 1
            ps = server.protocol_stats()
            assert {"store", "counters", "chat_in_by_protocol"} <= set(ps)
            assert ps["store"]["store"] == "memory"
        finally:
            s.close(); w.close()

    def test_existing_routes_and_static_files_still_work(self, server):
        assert server.get("/health").json() == {"status": "ok"}
        assert server.get("/stats/ui").status_code == 200
        js = server.get("/protocol-js/chat-transport.js")
        assert js.status_code == 200 and "ChatTransport" in js.text
