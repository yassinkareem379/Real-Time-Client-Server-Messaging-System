/*
 * End-to-end test of protocols/js/chat-transport.js against the REAL Python server.
 *
 *   node protocols/tests/js_client_test.mjs
 *
 * Needs Node 22+ (built-in WebSocket and fetch) and `python` on PATH with the project's
 * requirements installed. The SSE part also needs the `eventsource` npm package
 * (browsers have EventSource built in; Node does not):
 *
 *   npm install --no-save eventsource        # run from the project root
 *
 * Without it the SSE tests are skipped (the WebSocket tests still run).
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const serverDir = path.resolve(here, "..", "..", "server");
const require = createRequire(import.meta.url);
const ChatTransport = require("../js/chat-transport.js");

const PORT = 18000 + Math.floor(Math.random() * 1000);
const BASE = `http://127.0.0.1:${PORT}`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let EventSourceImpl = null;

async function waitFor(pred, what, ms = 4000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await pred()) return;
    await sleep(20);
  }
  throw new Error("timeout waiting for: " + what);
}

const uname = (p) => `${p}_${Math.random().toString(36).slice(2, 8)}`;
const memStorage = () => {
  const m = new Map();
  return { getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)), removeItem: (k) => m.delete(k) };
};
const stats = async () => (await fetch(`${BASE}/stats/protocols`)).json();

function make(user, protocol = "ws", storage = memStorage()) {
  const chat = new ChatTransport({
    user, protocol, baseUrl: BASE, storage, EventSourceImpl,
    minBackoffMs: 50, maxBackoffMs: 200,
  });
  const log = { messages: [], acks: [], receipts: [], failed: [], presence: [], latency: [] };
  chat.on("message", (m) => log.messages.push(m)).on("ack", (a) => log.acks.push(a))
    .on("receipt", (r) => log.receipts.push(r)).on("sendFailed", (f) => log.failed.push(f))
    .on("presence", (p) => log.presence.push(p)).on("latency", (l) => log.latency.push(l));
  return { chat, log, storage };
}
const online = (...clients) => waitFor(() => clients.every((c) => c.chat.status === "online"), "online");

const results = [];
async function test(name, fn, { needsSse = false } = {}) {
  if (needsSse && !EventSourceImpl) { console.log(`  SKIP  ${name} (npm package 'eventsource' not installed)`); return; }
  try { await fn(); results.push(true); console.log(`  PASS  ${name}`); }
  catch (e) { results.push(false); console.log(`  FAIL  ${name}\n        ${e.stack || e}`); }
}

// ---------------------------------------------------------------------------------------
const python = process.env.PYTHON || (process.platform === "win32" ? "python" : "python3");
const server = spawn(python, ["main.py"], { cwd: serverDir, env: { ...process.env, PORT: String(PORT) }, stdio: "ignore" });
server.on("error", (e) => { console.error("cannot start server:", e.message); process.exit(2); });
const opened = [];
async function finish() {
  opened.forEach((c) => c.chat.close());
  server.kill();
  const failed = results.filter((r) => !r).length;
  console.log(failed ? `\n${failed} FAILED` : `\nall ${results.length} passed`);
  process.exit(failed ? 1 : 0);
}
const open = (c) => { opened.push(c); c.chat.connect(); return c; };

try {
  await waitFor(async () => { try { return (await fetch(`${BASE}/health`)).ok; } catch { return false; } }, "server start", 15000);
  try { const mod = await import("eventsource"); EventSourceImpl = mod.EventSource || mod.default; } catch { /* optional */ }
} catch (e) { console.error(e.message); server.kill(); process.exit(2); }

console.log(`chat-transport.js against ${BASE}`);

await test("uuid() works without crypto.randomUUID (plain-http phones)", () => {
  const ids = new Set(Array.from({ length: 200 }, () => ChatTransport.uuid()));
  assert.equal(ids.size, 200);
  for (const id of ids) assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});

await test("ws: send -> ack -> delivered once -> receipt", async () => {
  const bob = uname("bob");
  const a = open(make(uname("alice"))), b = open(make(bob));
  await online(a, b);
  const id = a.chat.send(bob, "hello bob");
  await waitFor(() => b.log.messages.length === 1 && a.log.acks.length === 1 && a.log.receipts.length === 1, "delivery");
  assert.equal(b.log.messages[0].body, "hello bob");
  assert.equal(b.log.messages[0].id, id);
  assert.equal(a.log.acks[0].id, id);
  assert.equal(a.log.receipts[0].id, id);
  assert.equal(a.chat.pendingOutbox().length, 0);
});

await test("ws: server replays / client re-syncs -> UI still sees each message once", async () => {
  const bob = uname("bob");
  const a = open(make(uname("alice"))), b = open(make(bob));
  await online(a, b);
  a.chat.send(bob, "one");
  await waitFor(() => b.log.messages.length === 1, "first");
  const before = (await stats()).counters.replayed || 0;
  b.chat._conn.send(JSON.stringify({ type: "sync", last_seq: 0 }));   // force the server to resend seq 1 (already acked)
  await waitFor(async () => ((await stats()).counters.replayed || 0) > before, "server replayed the message");
  await sleep(300);
  assert.equal(b.log.messages.length, 1, "client must filter the replayed copy");
});

await test("ws: offline recipient gets the message on connect, exactly once, even after reconnects", async () => {
  const bob = uname("bob");
  const bobStorage = memStorage();
  const a = open(make(uname("alice")));
  await online(a);
  a.chat.send(bob, "while you were away");
  await waitFor(() => a.log.acks.length === 1, "ack");
  assert.equal(a.log.acks[0].queued, 1);
  const b1 = open(make(bob, "ws", bobStorage));
  await waitFor(() => b1.log.messages.length === 1, "replay");
  assert.equal(b1.log.messages[0].replayed, true);
  await waitFor(() => a.log.receipts.length === 1, "receipt");
  b1.chat.close();
  const b2 = open(make(bob, "ws", bobStorage));         // "page reload": same storage
  await online(b2);
  await sleep(300);
  assert.equal(b2.log.messages.length, 0, "already delivered + acknowledged: nothing again");
});

await test("ws: message sent while offline waits in the outbox and survives a page reload", async () => {
  const bob = uname("bob");
  const b = open(make(bob));
  const senderStorage = memStorage();
  const c1 = make(uname("carol"), "ws", senderStorage);
  const sender = c1.chat.user;
  const id = c1.chat.send(bob, "sent before I had signal");
  assert.equal(c1.chat.pendingOutbox().length, 1);
  const c2 = make(sender, "ws", senderStorage);         // reload: new object, same storage
  assert.equal(c2.chat.pendingOutbox().length, 1);
  open(c2);
  await waitFor(() => c2.log.acks.length === 1 && b.log.messages.length === 1, "flush");
  assert.equal(b.log.messages[0].id, id);
  assert.equal(c2.chat.pendingOutbox().length, 0);
  await sleep(300);
  assert.equal(b.log.messages.length, 1);
});

await test("client resets its duplicate filter when the server's store_id changes", async () => {
  const x = make(uname("x"));
  const chatFrame = (seq) => JSON.stringify({ type: "chat", seq, id: "i" + seq, sender: "s", recipient: "x", body: "b", ts: 1 });
  x.chat._onFrame(JSON.stringify({ type: "welcome", store_id: "A", pending: 0 }));
  x.chat._onFrame(chatFrame(1)); x.chat._onFrame(chatFrame(1));
  assert.equal(x.log.messages.length, 1);
  x.chat._onFrame(JSON.stringify({ type: "welcome", store_id: "B", pending: 0 }));   // server restarted
  x.chat._onFrame(chatFrame(1));
  assert.equal(x.log.messages.length, 2, "seq 1 of the NEW server must not be dropped");
});

await test("ws: server-side rejection surfaces as sendFailed and leaves the outbox", async () => {
  const a = open(make(uname("alice")));
  await online(a);
  a.chat.send("bob", "x".repeat(5000));
  await waitFor(() => a.log.failed.length === 1, "sendFailed");
  assert.equal(a.log.failed[0].code, "too_long");
  assert.equal(a.chat.pendingOutbox().length, 0);
});

await test("ws: latency reports reach the server's metrics", async () => {
  const a = open(make(uname("alice")));
  await online(a);
  a.chat.startLatencyReports(100);
  await waitFor(() => a.log.latency.length >= 2, "latency events");
  const s = await (await fetch(`${BASE}/stats`)).json();
  assert.ok(s.latency.client_rtt.count >= 1);
});

await test("sse: send (REST) and receive (SSE), ack + receipt, interop with websocket", async () => {
  const sseUser = uname("sse"), wsUser = uname("ws");
  const s = open(make(sseUser, "sse")), w = open(make(wsUser, "ws"));
  await online(s, w);
  const id1 = s.chat.send(wsUser, "sse -> ws");
  await waitFor(() => w.log.messages.length === 1 && s.log.acks.length === 1 && s.log.receipts.length === 1, "sse->ws");
  assert.equal(w.log.messages[0].id, id1);
  w.chat.send(sseUser, "ws -> sse");
  await waitFor(() => s.log.messages.length === 1 && w.log.receipts.length === 1, "ws->sse");
  assert.equal(s.log.messages[0].body, "ws -> sse");
  await sleep(200);
  assert.equal(s.chat.pendingOutbox().length, 0);
}, { needsSse: true });

await test("sse: offline replay, acks over POST, nothing repeated on the next connect", async () => {
  const sseUser = uname("sse");
  const storage = memStorage();
  const w = open(make(uname("ws"), "ws"));
  await online(w);
  w.chat.send(sseUser, "m1"); w.chat.send(sseUser, "m2");
  await waitFor(() => w.log.acks.length === 2, "acks");
  const s1 = open(make(sseUser, "sse", storage));
  await waitFor(() => s1.log.messages.length === 2, "replay");
  assert.deepEqual(s1.log.messages.map((m) => m.body), ["m1", "m2"]);
  await waitFor(() => w.log.receipts.length === 2, "receipts");
  s1.chat.close();
  const s2 = open(make(sseUser, "sse", storage));
  await online(s2);
  await sleep(300);
  assert.equal(s2.log.messages.length, 0);
}, { needsSse: true });

await test("sse: rejected message (HTTP 400) surfaces as sendFailed", async () => {
  const s = open(make(uname("sse"), "sse"));
  await online(s);
  s.chat.send("bob", "y".repeat(5000));
  await waitFor(() => s.log.failed.length === 1, "sendFailed");
  assert.equal(s.log.failed[0].code, "too_long");
}, { needsSse: true });

await test("setProtocol('sse' <-> 'ws') keeps working and keeps the outbox", async () => {
  const bob = uname("bob");
  const b = open(make(bob, "ws"));
  const a = open(make(uname("alice"), "ws"));
  await online(a, b);
  a.chat.send(bob, "via ws");
  await waitFor(() => b.log.messages.length === 1, "ws message");
  a.chat.setProtocol("sse");
  await online(a);
  a.chat.send(bob, "via sse");
  await waitFor(() => b.log.messages.length === 2, "sse message");
  a.chat.setProtocol("ws");
  await online(a);
  a.chat.send(bob, "via ws again");
  await waitFor(() => b.log.messages.length === 3, "ws again");
  assert.deepEqual(b.log.messages.map((m) => m.body), ["via ws", "via sse", "via ws again"]);
}, { needsSse: true });

await test("auto-reconnect after the server drops a connection", async () => {
  const bob = uname("bob");
  const a = open(make(uname("alice"))), b = open(make(bob));
  await online(a, b);
  b.chat._conn.close();                                  // simulate the network dropping
  await waitFor(() => b.chat.status !== "online", "offline");
  a.chat.send(bob, "after your reconnect");
  await waitFor(() => b.chat.status === "online" && b.log.messages.length === 1, "auto reconnect + delivery", 6000);
});

await finish();
