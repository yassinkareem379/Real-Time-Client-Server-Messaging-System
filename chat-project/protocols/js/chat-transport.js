/*
 * chat-transport.js - browser client for the chat protocols (Member 2).
 *
 * One small class that speaks BOTH application-layer protocols and implements the
 * client half of the reliability rules, so the UI (Member 4) only deals with events:
 *
 *   Protocol A  "ws"   JSON over WebSocket         (default)
 *   Protocol B  "sse"  REST POST + Server-Sent Events
 *
 * What it guarantees to the UI
 *   - each chat message is delivered to the "message" event EXACTLY ONCE (duplicates, replays
 *     after a reconnect and server retransmissions are filtered by `seq`; the filter survives
 *     page reloads)
 *   - a message passed to send() is retried with the SAME id until the server acks it, so it is
 *     neither lost nor duplicated even if the phone goes offline or the page is reloaded
 *   - automatic reconnect with back-off; reconnects immediately when the tab becomes visible
 *   - every received message is acknowledged, which stops the server from replaying it
 *
 * Usage
 *   <script src="/protocol-js/chat-transport.js"></script>
 *   const chat = new ChatTransport({ user: "alice", protocol: "ws" });   // or "sse"
 *   chat.on("message", m => addBubble(m.sender, m.body, m.ts))   // m = {seq,id,sender,recipient,body,ts,...}
 *       .on("ack",     a => markSent(a.id))                      // server stored it
 *       .on("receipt", r => markDelivered(r.id))                 // recipient's device got it
 *       .on("status",  s => showStatus(s))                       // "connecting" | "online" | "offline"
 *       .on("presence",p => ...)  .on("sendFailed", f => showError(f.id, f.error));
 *   chat.connect();
 *   const id = chat.send("bob", "hello");       // returns the message id immediately
 *
 * Render m.body with textContent (never innerHTML): it is user-supplied text.
 * Wire format: see PROTOCOL.md.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.ChatTransport = factory();
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  var SEEN_LIMIT = 5000;     // remembered seq numbers (per user)
  var ACK_DELAY_MS = 20;     // batch acknowledgements that arrive together

  // crypto.randomUUID() only exists in secure contexts (https / localhost). Phones open the
  // page over plain http://192.168.x.x, so build a v4 UUID from getRandomValues instead.
  function uuid() {
    var c = (typeof crypto !== "undefined") ? crypto : null;
    var b = new Uint8Array(16);
    if (c && c.getRandomValues) c.getRandomValues(b);
    else for (var i = 0; i < 16; i++) b[i] = Math.floor(Math.random() * 256);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    var h = Array.prototype.map.call(b, function (x) { return (x + 256).toString(16).slice(1); }).join("");
    return h.slice(0, 8) + "-" + h.slice(8, 12) + "-" + h.slice(12, 16) + "-" + h.slice(16, 20) + "-" + h.slice(20);
  }

  function MemoryStorage() { this.m = {}; }
  MemoryStorage.prototype.getItem = function (k) { return Object.prototype.hasOwnProperty.call(this.m, k) ? this.m[k] : null; };
  MemoryStorage.prototype.setItem = function (k, v) { this.m[k] = String(v); };
  MemoryStorage.prototype.removeItem = function (k) { delete this.m[k]; };

  function defaultStorage() {
    try {
      if (typeof localStorage !== "undefined") {
        localStorage.setItem("__chatproto", "1");
        localStorage.removeItem("__chatproto");
        return localStorage;
      }
    } catch (e) { /* private mode / disabled: fall through */ }
    return new MemoryStorage();
  }

  function ChatTransport(opts) {
    opts = opts || {};
    if (!opts.user) throw new Error("ChatTransport: 'user' is required");
    this.user = String(opts.user);
    this.token = opts.token || null;
    this.protocol = opts.protocol === "sse" ? "sse" : "ws";
    this.baseUrl = String(opts.baseUrl || (typeof location !== "undefined" ? location.origin : "")).replace(/\/+$/, "");
    this.storage = opts.storage || defaultStorage();
    this.WebSocketImpl = opts.WebSocketImpl || (typeof WebSocket !== "undefined" ? WebSocket : null);
    this.EventSourceImpl = opts.EventSourceImpl || (typeof EventSource !== "undefined" ? EventSource : null);
    this.fetchImpl = opts.fetchImpl || (typeof fetch !== "undefined" ? fetch.bind(globalThis) : null);
    this.minBackoffMs = opts.minBackoffMs || 500;
    this.maxBackoffMs = opts.maxBackoffMs || 8000;

    this.status = "offline";
    this._handlers = {};
    this._conn = null;            // WebSocket or EventSource
    this._wantOnline = false;
    this._timer = null;           // reconnect timer
    this._attempt = 0;
    this._inflight = {};          // outbox ids sent on the current connection, waiting for an ack
    this._retryTimer = null;
    this._chain = Promise.resolve();   // serialises REST POSTs so messages keep their order
    this._ackSet = {};
    this._ackTimer = null;
    this._pingTimer = null;

    this._outbox = this._load("outbox", []);
    var seen = this._load("seen", { storeId: null, seqs: [] });
    this._seenStore = seen.storeId || null;
    this._seenList = Array.isArray(seen.seqs) ? seen.seqs.slice(-SEEN_LIMIT) : [];
    this._seenSet = {};
    for (var i = 0; i < this._seenList.length; i++) this._seenSet[this._seenList[i]] = true;

    var self = this;
    if (typeof document !== "undefined" && document.addEventListener) {
      document.addEventListener("visibilitychange", function () {
        if (document.visibilityState === "visible") self._reconnectNow();
      });
    }
    if (typeof window !== "undefined" && window.addEventListener) {
      window.addEventListener("online", function () { self._reconnectNow(); });
    }
  }

  ChatTransport.uuid = uuid;

  // ---- events -----------------------------------------------------------------
  ChatTransport.prototype.on = function (event, fn) {
    (this._handlers[event] = this._handlers[event] || []).push(fn);
    return this;
  };

  ChatTransport.prototype._emit = function (event, data) {
    var list = this._handlers[event] || [];
    for (var i = 0; i < list.length; i++) {
      try { list[i](data); } catch (e) { if (typeof console !== "undefined") console.error("ChatTransport handler error", e); }
    }
  };

  ChatTransport.prototype._setStatus = function (s) {
    if (this.status === s) return;
    this.status = s;
    this._emit("status", s);
  };

  // ---- persistence ------------------------------------------------------------
  ChatTransport.prototype._key = function (name) { return "chatproto.v1." + this.user + "." + name; };

  ChatTransport.prototype._load = function (name, dflt) {
    try {
      var raw = this.storage.getItem(this._key(name));
      return raw ? JSON.parse(raw) : dflt;
    } catch (e) { return dflt; }
  };

  ChatTransport.prototype._save = function (name, value) {
    try { this.storage.setItem(this._key(name), JSON.stringify(value)); } catch (e) { /* quota: ignore */ }
  };

  ChatTransport.prototype._saveSeen = function () {
    this._save("seen", { storeId: this._seenStore, seqs: this._seenList });
  };

  ChatTransport.prototype._remember = function (seq) {
    this._seenSet[seq] = true;
    this._seenList.push(seq);
    while (this._seenList.length > SEEN_LIMIT) delete this._seenSet[this._seenList.shift()];
    this._saveSeen();
  };

  ChatTransport.prototype._maxSeq = function () {
    var max = 0;
    for (var i = 0; i < this._seenList.length; i++) if (this._seenList[i] > max) max = this._seenList[i];
    return max;
  };

  // ---- connection lifecycle ---------------------------------------------------
  ChatTransport.prototype.connect = function () {
    this._wantOnline = true;
    if (!this._conn) this._open();
  };

  ChatTransport.prototype.close = function () {
    this._wantOnline = false;
    clearTimeout(this._timer); this._timer = null;
    clearTimeout(this._retryTimer); this._retryTimer = null;
    clearTimeout(this._ackTimer); this._ackTimer = null;
    this.stopLatencyReports();
    var conn = this._conn;
    this._conn = null;
    this._inflight = {};
    if (conn) { try { conn.close(); } catch (e) { /* ignore */ } }
    this._setStatus("offline");
  };

  /** Switch between "ws" and "sse" while running (handy for demos and benchmarks). */
  ChatTransport.prototype.setProtocol = function (protocol) {
    var wasOn = this._wantOnline;
    this.close();
    this.protocol = protocol === "sse" ? "sse" : "ws";
    if (wasOn) this.connect();
  };

  ChatTransport.prototype._query = function () {
    return "user=" + encodeURIComponent(this.user) + (this.token ? "&token=" + encodeURIComponent(this.token) : "");
  };

  ChatTransport.prototype._open = function () {
    this._setStatus("connecting");
    if (this.protocol === "sse") this._openSse(); else this._openWs();
  };

  ChatTransport.prototype._openWs = function () {
    var self = this;
    if (!this.WebSocketImpl) throw new Error("ChatTransport: WebSocket is not available");
    var wsBase = this.baseUrl.replace(/^http/, "ws");   // http->ws, https->wss
    var ws = new this.WebSocketImpl(wsBase + "/ws?" + this._query());
    this._conn = ws;
    ws.onopen = function () {
      if (self._conn !== ws) return;
      self._attempt = 0;
      self._inflight = {};
      self._setStatus("online");
      self._flushOutbox();
    };
    ws.onmessage = function (ev) { if (self._conn === ws) self._onFrame(ev.data); };
    ws.onclose = function () { if (self._conn === ws) { self._conn = null; self._connectionLost(); } };
    ws.onerror = function () { /* onclose follows */ };
  };

  ChatTransport.prototype._openSse = function () {
    var self = this;
    if (!this.EventSourceImpl) throw new Error("ChatTransport: EventSource is not available");
    var es = new this.EventSourceImpl(this.baseUrl + "/sse?" + this._query());
    this._conn = es;
    es.onopen = function () {
      if (self._conn !== es) return;
      self._attempt = 0;
      self._inflight = {};
      self._setStatus("online");
      self._flushOutbox();
    };
    es.onmessage = function (ev) { if (self._conn === es) self._onFrame(ev.data); };
    es.onerror = function () {
      if (self._conn !== es) return;
      if (es.readyState === 2) {            // CLOSED: the browser gave up (e.g. HTTP error) -> we retry
        self._conn = null;
        try { es.close(); } catch (e) { /* ignore */ }
        self._connectionLost();
      } else {
        self._setStatus("connecting");      // the browser is already retrying by itself
      }
    };
  };

  ChatTransport.prototype._connectionLost = function () {
    this._inflight = {};
    this.stopLatencyReports();
    this._setStatus("offline");
    if (!this._wantOnline || this._timer) return;
    var base = Math.min(this.maxBackoffMs, this.minBackoffMs * Math.pow(2, this._attempt++));
    var delay = Math.round(base * (0.5 + Math.random() / 2));   // jitter
    var self = this;
    this._timer = setTimeout(function () {
      self._timer = null;
      if (self._wantOnline && !self._conn) self._open();
    }, delay);
  };

  ChatTransport.prototype._reconnectNow = function () {
    if (!this._wantOnline || this._conn) return;
    clearTimeout(this._timer); this._timer = null;
    this._attempt = 0;
    this._open();
  };

  // ---- sending ----------------------------------------------------------------
  /** Queue a chat message. Returns its id (or null if the text is empty). */
  ChatTransport.prototype.send = function (recipient, body) {
    if (typeof body !== "string" || !body.trim() || !recipient) return null;
    var entry = { id: uuid(), recipient: String(recipient), body: body, ts: Date.now() };
    this._outbox.push(entry);
    this._save("outbox", this._outbox);
    this._flushOutbox();
    return entry.id;
  };

  ChatTransport.prototype.pendingOutbox = function () { return this._outbox.slice(); };

  ChatTransport.prototype._removeFromOutbox = function (id) {
    var before = this._outbox.length;
    this._outbox = this._outbox.filter(function (e) { return e.id !== id; });
    delete this._inflight[id];
    if (this._outbox.length !== before) this._save("outbox", this._outbox);
    return this._outbox.length !== before;
  };

  ChatTransport.prototype._flushOutbox = function () {
    if (this.status !== "online" || !this._conn) return;
    for (var i = 0; i < this._outbox.length; i++) {
      var e = this._outbox[i];
      if (this._inflight[e.id]) continue;
      this._inflight[e.id] = true;
      if (this.protocol === "sse") this._postChat(e); else this._wsSendChat(e);
    }
  };

  ChatTransport.prototype._wsSendChat = function (e) {
    try {
      this._conn.send(JSON.stringify({ type: "chat", id: e.id, recipient: e.recipient, body: e.body, ts: e.ts }));
    } catch (err) {
      delete this._inflight[e.id];   // socket was closing: it will be re-sent after reconnect
    }
  };

  ChatTransport.prototype._postChat = function (e) {
    var self = this;
    this._chain = this._chain.then(function () { return self._doPost(e); });
  };

  ChatTransport.prototype._doPost = async function (e) {
    var self = this;
    var retry = function () {
      delete self._inflight[e.id];
      clearTimeout(self._retryTimer);
      self._retryTimer = setTimeout(function () { self._retryTimer = null; self._flushOutbox(); }, 2000);
    };
    if (!this._inOutbox(e.id)) return;               // already acked/failed meanwhile
    try {
      var res = await this.fetchImpl(this.baseUrl + "/api/messages?" + this._query(), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: e.id, recipient: e.recipient, body: e.body, ts: e.ts }),
      });
      var data = null;
      try { data = await res.json(); } catch (err) { /* non-JSON error page */ }
      if (res.ok && data && data.type === "ack") {
        this._onAck(data);
      } else if (res.status >= 400 && res.status < 500 && [401, 408, 429].indexOf(res.status) < 0) {
        this._failSend(e.id, (data && data.code) || "http_" + res.status, (data && data.error) || "request rejected");
      } else {
        retry();                                     // 5xx / 401 / 408 / 429: try again later
      }
    } catch (err) {
      retry();                                       // network error: try again later
    }
  };

  ChatTransport.prototype._inOutbox = function (id) {
    return this._outbox.some(function (e) { return e.id === id; });
  };

  ChatTransport.prototype._failSend = function (id, code, message) {
    if (this._removeFromOutbox(id)) this._emit("sendFailed", { id: id, code: code, error: message });
  };

  // ---- receiving --------------------------------------------------------------
  ChatTransport.prototype._onFrame = function (text) {
    var m;
    try { m = JSON.parse(text); } catch (e) { return; }
    if (!m || typeof m !== "object") return;
    switch (m.type) {
      case "welcome": return this._onWelcome(m);
      case "chat": return this._onChat(m);
      case "ack": return this._onAck(m);
      case "receipt": return this._emit("receipt", m);
      case "presence": return this._emit("presence", m);
      case "pong": return this._onPong(m);
      case "error": return this._onErrorFrame(m);
      default: return;
    }
  };

  ChatTransport.prototype._onWelcome = function (m) {
    // A different store_id means the server's seq counter may have restarted: forget old seqs,
    // otherwise brand-new messages numbered 1,2,3... would be mistaken for duplicates.
    if (this._seenStore !== m.store_id) {
      this._seenStore = m.store_id || null;
      this._seenSet = {};
      this._seenList = [];
      this._saveSeen();
    }
    this._emit("welcome", m);
  };

  ChatTransport.prototype._onChat = function (m) {
    if (typeof m.seq !== "number") return;
    if (!this._seenSet[m.seq]) {
      this._remember(m.seq);
      this._emit("message", m);
    }
    this._queueAck(m.seq);     // ack duplicates too: it is what makes the server stop replaying them
  };

  ChatTransport.prototype._onAck = function (a) {
    this._removeFromOutbox(a.id);
    this._emit("ack", a);
  };

  ChatTransport.prototype._onErrorFrame = function (m) {
    if (m.id) this._failSend(m.id, m.code || "error", m.error || "rejected");
    this._emit("error", m);
  };

  ChatTransport.prototype._queueAck = function (seq) {
    this._ackSet[seq] = true;
    if (this._ackTimer) return;
    var self = this;
    this._ackTimer = setTimeout(function () { self._ackTimer = null; self._flushAcks(); }, ACK_DELAY_MS);
  };

  ChatTransport.prototype._flushAcks = function () {
    var seqs = Object.keys(this._ackSet).map(Number);
    this._ackSet = {};
    if (!seqs.length || this.status !== "online" || !this._conn) return;   // lost acks are fine: replay + dedup
    for (var i = 0; i < seqs.length; i += 500) {
      var chunk = seqs.slice(i, i + 500);
      if (this.protocol === "sse") {
        this.fetchImpl(this.baseUrl + "/api/received?" + this._query(), {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ seqs: chunk }),
        }).catch(function () { /* ignore */ });
      } else {
        try { this._conn.send(JSON.stringify({ type: "received", seqs: chunk })); } catch (e) { /* ignore */ }
      }
    }
  };

  // ---- catch-up ----------------------------------------------------------------
  /** Ask the server for anything newer than what we have (normally automatic on connect). */
  ChatTransport.prototype.sync = async function () {
    if (this.status !== "online" || !this._conn) return;
    var after = this._maxSeq();
    if (this.protocol === "ws") {
      this._conn.send(JSON.stringify({ type: "sync", last_seq: after }));
      return;
    }
    for (;;) {
      var res = await this.fetchImpl(this.baseUrl + "/api/sync?" + this._query() + "&after=" + after + "&limit=200");
      if (!res.ok) return;
      var page = await res.json();
      for (var i = 0; i < page.messages.length; i++) {
        var msg = page.messages[i]; msg.replayed = true;
        this._onChat(msg);
      }
      if (!page.has_more) return;
      after = page.next_after;
    }
  };

  // ---- latency (feeds the server's /stats RTT numbers; WebSocket only) ---------
  ChatTransport.prototype.startLatencyReports = function (everyMs) {
    var self = this;
    this.stopLatencyReports();
    if (this.protocol !== "ws") return;
    this._pingTimer = setInterval(function () {
      if (self.status !== "online" || !self._conn) return;
      try { self._conn.send(JSON.stringify({ type: "ping", ts: Date.now() })); } catch (e) { /* ignore */ }
    }, everyMs || 5000);
  };

  ChatTransport.prototype.stopLatencyReports = function () {
    clearInterval(this._pingTimer); this._pingTimer = null;
  };

  ChatTransport.prototype._onPong = function (m) {
    if (typeof m.ts !== "number") return;
    var rtt = Date.now() - m.ts;
    this._emit("latency", rtt);
    try { this._conn.send(JSON.stringify({ type: "latency_report", rtt_ms: rtt })); } catch (e) { /* ignore */ }
  };

  return ChatTransport;
});
