# Wire protocol specification (Member 2)

Two application-layer protocols, **one JSON schema**. A WebSocket client and an SSE client can chat with each other.

| | Protocol A: JSON over WebSocket | Protocol B: REST + Server-Sent Events |
|---|---|---|
| Transport | one full-duplex TCP connection (HTTP/1.1 upgrade) | HTTP/1.1: one long-lived `GET` stream + one `POST` per message |
| Client -> server | frames on the socket | `POST /api/messages`, `POST /api/received` |
| Server -> client | frames on the socket | `GET /sse` (`text/event-stream`) |
| Ack of a sent message | `ack` frame on the same socket | HTTP response body (201 new / 200 duplicate) |
| Reconnect | client code (`chat-transport.js`) | browser `EventSource` (auto) + `Last-Event-ID` |
| Catch-up | automatic on connect, or `{"type":"sync"}` | automatic on connect, or `GET /api/sync?after=N` |
| Overhead per message | 2-6 byte frame header | full HTTP request headers |

## Client -> server messages

```jsonc
{"type":"chat","id":"3f2c...","recipient":"bob","body":"hi","ts":1700000000000}   // ts optional (client clock, ms)
{"type":"received","seqs":[12,13]}     // "I have stored these" (also accepts "seq": 12). Idempotent, no reply on WS
{"type":"sync","last_seq":40}          // WS only: replay pending + everything with seq > 40
{"type":"ping","ts":1700000000000}     // handled by server/main.py -> {"type":"pong","ts":...}
{"type":"latency_report","rtt_ms":12}  // handled by server/main.py (feeds /stats)
```

| Field | Rule |
|---|---|
| `id` | required, string, 1-64 chars of `[A-Za-z0-9_.:-]` (a UUID). **Idempotency key** together with the sender |
| `recipient` | required, 1-64 chars, no control characters. A user name (or a group name once Member 3 adds groups) |
| `body` | required, 1-4000 characters, not blank, valid Unicode text |
| `ts` | optional number; echoed back as `client_ts` |
| anything else | ignored, never forwarded |

REST: same JSON body (`"type"` not needed), user in the query string: `POST /api/messages?user=alice[&token=...]`. Body limit 32 KB.

## Server -> client messages

```jsonc
{"type":"welcome","user":"bob","protocol":"websocket","store_id":"a1b2c3","server_ts":1700000000000,"pending":2}
{"type":"chat","seq":12,"id":"3f2c...","sender":"alice","recipient":"bob","body":"hi","ts":1700000000123}
      // + "replayed":true   if this is a re-send (offline backlog / sync)
      // + "group":"team"    if sent to a group
      // + "client_ts":...   if the sender supplied ts
{"type":"ack","id":"3f2c...","status":"stored","seq":12,"delivered":1,"queued":0,"duplicate":false,"ts":...}
{"type":"receipt","id":"3f2c...","status":"delivered","to":"bob","seq":12,"ts":...}
{"type":"presence","user":"bob","online":true}
{"type":"error","code":"bad_field","error":"'body' must not be empty","id":"3f2c..."}
```

* `sender` is set by the server from the authenticated connection. It can never be spoofed.
* `seq` is unique and strictly increasing across the server. One record per (message, recipient). **Do not assume seqs are contiguous per user.**
* `ack.delivered` = recipients that got a live push, `ack.queued` = recipients stored for later. `status:"stored"` means the message is durable on the server.
* `receipt` is a best-effort UI nicety (sent only if the sender is online when the recipient acknowledges).
* `welcome.store_id` identifies the server's message store. If it changes, clients must forget their remembered seqs.

## REST + SSE endpoints

| Endpoint | Purpose | Success | Errors |
|---|---|---|---|
| `GET /sse?user=U[&token=T][&last_seq=N]` | event stream; `Last-Event-ID` header also accepted | `200 text/event-stream` | 400 `bad_user`, 401 `unauthorized` |
| `POST /api/messages?user=U` | send a chat message | `201` ack (new) / `200` ack (`duplicate:true`) | 400 `bad_json` `bad_id` `bad_field` `too_long` · 404 `unknown_recipient` · 409 `id_conflict` · 413 `too_large` |
| `POST /api/received?user=U` `{"seqs":[..]}` | acknowledge messages | `200 {"type":"received_ok","count":n}` | 400 |
| `GET /api/sync?user=U&after=N&limit=200` | cursor-paged history (no side effects) | `200 {"messages":[...],"has_more":..,"next_after":..}` | 400/401 |
| `GET /stats/protocols` | dedup/ack/replay counters | `200` | |

SSE events carry only `data: <json>`; chat events also carry `id: <seq>`. A `: keepalive` comment is sent every 15 s.

## Reliability rules (the guarantees)

1. **Store first.** A chat message is stored before any push. Crashes, dead sockets and offline users cannot lose it.
2. **Dedup by (sender, id).** A retry returns the original ack with `duplicate:true`; nothing is stored or routed twice. Same id with different content -> `409 id_conflict`.
3. **At-least-once delivery.** A message stays *pending* until the recipient sends `received`. Pending messages are re-sent (`replayed:true`) on every (re)connect.
4. **Idempotent receiver.** The client ignores any `seq` it has already shown, but still acknowledges it. Result: **no loss, no duplicates visible to the user.**
5. **Sender retries.** The client keeps a message in its outbox until the `ack` arrives and re-sends it with the *same id* after reconnects or reloads.
6. **Isolation.** A bad frame yields an `error` frame and the connection stays open. A dead or slow connection is dropped alone.

## Error codes

`bad_json` `bad_user` `unauthorized` `bad_id` `bad_field` `too_long` `too_large` `too_many` `unknown_type` `unknown_recipient` `no_recipients` `id_conflict`

## Flows

```
Offline delivery                                   Retry after a lost ack
alice            server              bob           alice            server
  | chat id=m1 ->  |                  (offline)      | chat id=m1 ->   | store seq=7
  | <- ack queued  | store seq=7                     |   (ack lost)    |
  |                | <- connect ---- |               | chat id=m1 ->   | find(m1): already stored
  |                | welcome pending=1               | <- ack seq=7 duplicate:true
  |                | chat seq=7 replayed ->          |                 | (nothing routed again)
  |                | <- received [7] |
  | <- receipt     |
```
