"use strict";

const $ = (id) => document.getElementById(id);
const uuid = () =>
  (crypto.randomUUID ? crypto.randomUUID()
    : "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
        const r = (Math.random() * 16) | 0;
        return (c === "x" ? r : (r & 3) | 8).toString(16);
      }));
const fmtTime = (ts) => new Date(ts).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });

const state = {
  token: null, me: null,
  proto: localStorage.getItem("proto") || "ws",
  transport: null,
  users: [], groups: [],
  convs: new Map(),
  seen: new Set(),
  lastSeq: 0,
  outbox: [],
  active: null,
  backoff: 1000,
};

const convKeyFor = (m) =>
  m.group ? "g:" + m.group : "u:" + (m.from === state.me ? m.to : m.from);

const store = {
  key: (k) => `chat:${state.me}:${k}`,
  save() {
    try {
      const all = [];
      state.convs.forEach((c) => all.push(...c.messages));
      localStorage.setItem(this.key("msgs"), JSON.stringify(all));
      localStorage.setItem(this.key("seq"), String(state.lastSeq));
      localStorage.setItem(this.key("outbox"), JSON.stringify(state.outbox));
    } catch (e) {  }
  },
  load() {
    try {
      const msgs = JSON.parse(localStorage.getItem(this.key("msgs")) || "[]");
      msgs.forEach((m) => addMessage(m, { silent: true }));
      state.lastSeq = parseInt(localStorage.getItem(this.key("seq")) || "0", 10);
      state.outbox = JSON.parse(localStorage.getItem(this.key("outbox")) || "[]");
    } catch (e) {  }
  },
};

async function api(path, { method = "GET", body } = {}) {
  const headers = { "Content-Type": "application/json" };
  if (state.token) headers.Authorization = "Bearer " + state.token;
  const res = await fetch(path, { method, headers, body: body ? JSON.stringify(body) : undefined });
  if (!res.ok) {
    let detail = res.statusText;
    try { detail = (await res.json()).detail || detail; } catch (e) {}
    const err = new Error(detail); err.status = res.status; throw err;
  }
  return res.json();
}

class WSTransport {
  constructor(h) { this.h = h; this.ws = null; this.closedByUs = false; }
  connect() {
    const scheme = location.protocol === "https:" ? "wss" : "ws";
    this.ws = new WebSocket(`${scheme}://${location.host}/ws?token=${encodeURIComponent(state.token)}`);
    this.ws.onopen = () => { this.ws.send(JSON.stringify({ type: "sync", since: state.lastSeq })); this.h.onOpen(); };
    this.ws.onmessage = (e) => this.h.onMessage(JSON.parse(e.data));
    this.ws.onclose = () => { if (!this.closedByUs) this.h.onClose(); };
    this.ws.onerror = () => { try { this.ws.close(); } catch (e) {} };
  }
  isOpen() { return this.ws && this.ws.readyState === WebSocket.OPEN; }
  send(msg) { if (this.isOpen()) this.ws.send(JSON.stringify(msg)); }
  close() { this.closedByUs = true; if (this.ws) this.ws.close(); }
}

class SSETransport {
  constructor(h) { this.h = h; this.es = null; this.open = false; this.closedByUs = false; }
  connect() {
    this.es = new EventSource("/sse?token=" + encodeURIComponent(state.token));
    this.es.onmessage = async (e) => {
      const obj = JSON.parse(e.data);
      if (obj.type === "ready") {
        this.open = true;
        try {
          const r = await api("/api/history?since=" + state.lastSeq);
          this.h.onMessage({ type: "history", messages: r.messages });
        } catch (err) {  }
        this.h.onOpen();
      } else this.h.onMessage(obj);
    };

    this.es.onerror = () => { this.open = false; this.es.close(); if (!this.closedByUs) this.h.onClose(); };
  }
  isOpen() { return this.open; }
  async send(msg) {
    try { this.h.onMessage(await api("/api/send", { method: "POST", body: msg })); }
    catch (e) {  }
  }
  close() { this.closedByUs = true; if (this.es) this.es.close(); this.open = false; }
}

function setStatus(kind) {
  const el = $("status");
  el.className = "status " + kind;
  el.textContent = kind;
}

function startTransport() {
  stopTransport();
  setStatus("connecting");
  const handlers = {
    onOpen() { state.backoff = 1000; setStatus("online"); flushOutbox(); },
    onMessage: handleServerObject,
    onClose() {
      setStatus("offline");
      setTimeout(() => { if (state.token) startTransport(); }, state.backoff);
      state.backoff = Math.min(state.backoff * 2, 15000);
    },
  };
  state.transport = state.proto === "ws" ? new WSTransport(handlers) : new SSETransport(handlers);
  state.transport.connect();
}

function stopTransport() {
  if (state.transport) { state.transport.close(); state.transport = null; }
}

function flushOutbox() {
  if (!state.transport || !state.transport.isOpen()) return;
  state.outbox.forEach((m) => state.transport.send(m));
}

function handleServerObject(obj) {
  switch (obj.type) {
    case "ack": handleAck(obj); break;
    case "message": addMessage(obj); break;
    case "history": obj.messages.forEach((m) => addMessage(m, { silent: true })); render(); break;
    default: break;
  }
  store.save();
}

function handleAck(ack) {
  state.outbox = state.outbox.filter((m) => m.id !== ack.id);

  state.convs.forEach((c) => c.messages.forEach((m) => {
    if (m.id === ack.id) { m.pending = false; m.seq = ack.seq; m.ts = ack.ts || m.ts; }
  }));
  state.lastSeq = Math.max(state.lastSeq, ack.seq || 0);
  render();
}

function addMessage(m, { silent = false } = {}) {
  if (state.seen.has(m.id)) {

    if (m.seq) {
      state.convs.forEach((c) => c.messages.forEach((x) => { if (x.id === m.id && !x.seq) { x.seq = m.seq; x.pending = false; } }));
    }
    return false;
  }
  state.seen.add(m.id);
  const key = convKeyFor(m);
  if (!state.convs.has(key)) state.convs.set(key, { messages: [], unread: 0 });
  const conv = state.convs.get(key);
  conv.messages.push(m);
  conv.messages.sort((a, b) => (a.ts || 0) - (b.ts || 0));
  if (m.seq) state.lastSeq = Math.max(state.lastSeq, m.seq);
  if (m.from !== state.me && state.active !== key) conv.unread++;
  if (!silent) render();
  return true;
}

function sendMessage(text) {
  if (!state.active || !text.trim()) return;
  const isGroup = state.active.startsWith("g:");
  const target = state.active.slice(2);
  const msg = {
    type: "send", id: uuid(), from: state.me,
    to: isGroup ? null : target, group: isGroup ? target : null,
    text: text.trim(), ts: Date.now(),
  };
  msg.pending = true;
  addMessage({ ...msg, type: "message" });
  state.outbox.push({ type: "send", id: msg.id, to: msg.to, group: msg.group, text: msg.text, ts: msg.ts });
  store.save();
  if (state.transport && state.transport.isOpen()) state.transport.send(state.outbox[state.outbox.length - 1]);
}

function render() {
  renderLists();
  renderMessages();
}

function renderLists() {
  const mk = (key, label) => {
    const c = state.convs.get(key);
    const li = document.createElement("li");
    if (state.active === key) li.className = "active";
    li.innerHTML = `<span></span>${c && c.unread ? `<span class="badge">${c.unread}</span>` : ""}`;
    li.firstChild.textContent = label;
    li.onclick = () => openConversation(key);
    return li;
  };
  const ul = $("user-list"); ul.replaceChildren();
  state.users.filter((u) => u !== state.me).forEach((u) => ul.appendChild(mk("u:" + u, u)));
  const gl = $("group-list"); gl.replaceChildren();
  state.groups.forEach((g) => gl.appendChild(mk("g:" + g.id, g.name)));
}

function renderMessages() {
  const box = $("messages");
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 80;
  box.replaceChildren();
  const conv = state.convs.get(state.active);
  if (conv) conv.messages.forEach((m) => {
    const div = document.createElement("div");
    div.className = "msg" + (m.from === state.me ? " mine" : "") + (m.pending ? " pending" : "");
    if (m.group && m.from !== state.me) {
      const who = document.createElement("div"); who.className = "who"; who.textContent = m.from; div.appendChild(who);
    }
    const body = document.createElement("div"); body.textContent = m.text; div.appendChild(body);
    const meta = document.createElement("div"); meta.className = "meta";
    meta.textContent = fmtTime(m.ts) + (m.from === state.me ? (m.pending ? " ⏳" : " ✓") : "");
    div.appendChild(meta);
    box.appendChild(div);
  });
  if (nearBottom || !conv) box.scrollTop = box.scrollHeight;
}

function openConversation(key) {
  state.active = key;
  if (!state.convs.has(key)) state.convs.set(key, { messages: [], unread: 0 });
  state.convs.get(key).unread = 0;
  const isGroup = key.startsWith("g:");
  const id = key.slice(2);
  $("chat-title").textContent = isGroup ? (state.groups.find((g) => g.id === id) || {}).name || id : id;
  $("text").disabled = false; $("btn-send").disabled = false;
  $("chat-screen").classList.add("in-chat");
  render();
  $("messages").scrollTop = $("messages").scrollHeight;
}

async function refreshDirectory() {
  try {
    state.users = (await api("/api/users")).users;
    state.groups = (await api("/api/groups")).groups;
    renderLists();
  } catch (e) {  }
}

async function enterApp(token, username) {
  state.token = token; state.me = username;
  sessionStorage.setItem("session", JSON.stringify({ token, username }));
  store.load();
  $("me-label").textContent = username;
  $("proto").value = state.proto;
  $("login-screen").classList.add("hidden");
  $("chat-screen").classList.remove("hidden");
  $("chat-screen").classList.remove("in-chat");
  await refreshDirectory();
  render();
  startTransport();
  state.dirTimer = setInterval(refreshDirectory, 10000);
}

function logout() {
  stopTransport();
  clearInterval(state.dirTimer);
  sessionStorage.removeItem("session");
  Object.assign(state, { token: null, me: null, convs: new Map(), seen: new Set(), lastSeq: 0, outbox: [], active: null });
  $("chat-screen").classList.add("hidden");
  $("login-screen").classList.remove("hidden");
  $("password").value = "";
}

async function doAuth(isRegister) {
  const username = $("username").value.trim(), password = $("password").value;
  $("login-error").textContent = "";
  try {
    if (isRegister) await api("/api/register", { method: "POST", body: { username, password } });
    const r = await api("/api/login", { method: "POST", body: { username, password } });
    await enterApp(r.token, r.username);
  } catch (e) {
    $("login-error").textContent = e.status === 409 ? "Username already taken"
      : e.status === 401 ? "Wrong username or password" : "Cannot reach the server: " + e.message;
  }
}

$("login-form").addEventListener("submit", (e) => { e.preventDefault(); doAuth(false); });
$("btn-register").addEventListener("click", () => doAuth(true));
$("btn-logout").addEventListener("click", logout);
$("btn-back").addEventListener("click", () => $("chat-screen").classList.remove("in-chat"));
$("send-form").addEventListener("submit", (e) => {
  e.preventDefault();
  sendMessage($("text").value);
  $("text").value = "";
  $("text").focus();
});
$("proto").addEventListener("change", (e) => {
  state.proto = e.target.value;
  localStorage.setItem("proto", state.proto);
  startTransport();
});
$("btn-new-group").addEventListener("click", async () => {
  const name = prompt("Group name?"); if (!name) return;
  const members = prompt("Members (comma separated usernames)?", "") || "";
  try {
    await api("/api/groups", { method: "POST", body: { name, members: members.split(",").map((s) => s.trim()).filter(Boolean) } });
    await refreshDirectory();
  } catch (e) { alert("Could not create group: " + e.message); }
});

window.addEventListener("online", () => { if (state.token) { state.backoff = 1000; startTransport(); } });
window.addEventListener("offline", () => setStatus("offline"));

try {
  const s = JSON.parse(sessionStorage.getItem("session") || "null");
  if (s) enterApp(s.token, s.username).catch(() => logout());
} catch (e) {}
