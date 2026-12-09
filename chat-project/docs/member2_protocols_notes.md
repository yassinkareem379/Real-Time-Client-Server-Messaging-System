# Application-Layer Protocols & Reliability (Member 2)

Code: `protocols/` · wire spec: `protocols/PROTOCOL.md` · tests: `protocols/tests/`

## Setup / tests
```bash
pip install -r requirements.txt          # no new runtime dependencies
cd server && python main.py              # both protocols start with the server

pip install -r protocols/tests/requirements-test.txt
pytest protocols/tests -v                # 59 tests against the real server (~20 s)
npm install --no-save eventsource        # optional, for the SSE part of the JS test
node protocols/tests/js_client_test.mjs  # 13 tests of the browser library (Node 22+)
```

## Design points (for the PDF)
- **Two application-layer protocols, one schema.** Protocol A = JSON over WebSocket (full-duplex, one TCP connection).
  Protocol B = REST `POST` (client -> server) + Server-Sent Events (server -> client), plain HTTP.
  Both carry the same JSON messages, so a WebSocket phone and an SSE phone can chat with each other.
- **Why these two:** WebSocket = lowest overhead and one connection for both directions; REST+SSE = stateless sends,
  works through proxies, browser reconnects by itself (`Last-Event-ID`), and is easy to inspect with `curl`. Good contrast for the protocol comparison.
- **Message encapsulation:** strict validation (types, lengths, id format, UTF-8), server builds every outgoing envelope,
  `sender` comes from the connection (no spoofing), unknown fields dropped, errors returned as typed `error` frames / HTTP status codes.
- **No message loss:** *store first, push second*. A message stays *pending* until the recipient sends `received`.
- **No duplication:** server dedups on `(sender, id)` and answers a retry with the original ack (`duplicate:true`);
  client remembers shown `seq`s (persisted in `localStorage`) and ignores repeats. Delivery is at-least-once, display is exactly-once.
- **Offline sync:** on connect the server sends `welcome{pending:N}` and replays all pending messages (`replayed:true`),
  without any manual refresh. The backlog is read in the same event-loop step that registers the connection, so nothing falls into a gap.
- **Sender-side reliability:** the client outbox (persisted) re-sends with the same id until acked; survives reconnects and page reloads.
- **Fault isolation:** a malformed frame -> `error` frame, socket stays open; SSE stream has a bounded queue (slow client dropped alone,
  loses nothing because it is replayed); `finally` always unregisters the connection.
- **Delivery receipts:** `ack` (server stored it) and `receipt` (recipient's device got it) give the UI two ticks.
- **Monitoring:** `/stats/protocols` -> messages stored, pending, duplicates suppressed, replayed, acks, chat-in per protocol;
  `/stats` -> connections per protocol (`websocket` / `sse`).
- **Gotcha handled:** phones open `http://192.168.x.x` (not a secure context) so `crypto.randomUUID()` is unavailable;
  the client builds UUIDs from `getRandomValues`.

## Integration (what changed outside `protocols/`)
Only `server/main.py`, **additive** (no existing line changed):
1. `from protocols import install_protocols` (+ project root on `sys.path`)
2. `set_connect_handler()` hook, called by `/ws` right after `manager.connect()` (welcome + backlog)
3. one `install_protocols(...)` call placed **before** the static mount (the `/` mount matches every path, so later routes would be shadowed)

## Contract with teammates
| Teammate | What to use |
|---|---|
| Member 3 (DB) | implement `protocols.MessageStore` (7 small methods, see `store.py`) with SQLite, then `main.messenger.set_store(MySqliteStore())`. Keep `UNIQUE(sender,msg_id,recipient)`; `instance_id` may be a constant stored in the DB |
| Member 3 (groups / users) | `main.messenger.set_resolver(fn)`, `fn(sender, target) -> (recipients, group_name_or_None)`; raise `ProtocolError("unknown_recipient", ..., http_status=404)` for bad targets. Replacing `authenticate()` in `main.py` also protects REST/SSE (late-bound) |
| Member 4 (UI) | `<script src="/protocol-js/chat-transport.js">`; `new ChatTransport({user, protocol:"ws"|"sse"})`; events `message ack receipt status presence sendFailed latency`. Render `body` with `textContent`. `setProtocol()` switches live for benchmarks |
| Member 4 (benchmarks) | per-protocol latency: time `send()` -> `ack` event; `/stats/protocols` -> `chat_in_by_protocol`; `/stats` -> `connections.by_protocol` |

## Known limits (be ready to explain)
- Default store is in memory: restart loses history until Member 3's database store is plugged in (clients detect the restart via `store_id`).
- Dedup index and inbox grow with traffic (fine for a demo; the DB store removes this).
- `receipt` is best-effort; the *guarantees* rest on `ack` + `received`, not on receipts.
- WebSocket `sync` and SSE catch-up cap one batch at 5000 records (`/api/sync` pages beyond that).
