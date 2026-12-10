"use strict";

const $ = (id) => document.getElementById(id);
const API_ROOTS = ["", "/api"]; // Member 3's router docs use root paths; tolerate an /api mount too.
const state = {
  token: null, me: null, protocol: localStorage.getItem("proto") || "ws", transport: null,
  users: [], groups: [], active: null, messages: new Map(), statuses: new Map(),
  unread: new Map(), presence: new Map(), directoryTimer: null,
};

function errorText(err) { return err && err.message ? err.message : "Request failed"; }
async function api(path, options = {}) {
  let last;
  for (const root of API_ROOTS) {
    const url = root + path;
    try {
      const headers = { "Content-Type": "application/json", ...(options.headers || {}) };
      if (state.token) headers.Authorization = "Bearer " + state.token;
      const response = await fetch(url, { method: options.method || "GET", headers,
        body: options.body === undefined ? undefined : JSON.stringify(options.body) });
      const data = await response.json().catch(() => ({}));
      if (response.status === 404 && root === "") { last = new Error("Not found"); continue; }
      if (!response.ok) {
        const err = new Error(data.detail || data.error || response.statusText || "Request failed");
        err.status = response.status; throw err;
      }
      return data;
    } catch (err) {
      if (err.status === 404 && root === "") { last = err; continue; }
      throw err;
    }
  }
  throw last || new Error("API endpoint not found");
}

function saveLocal() {
  if (!state.me) return;
  try {
    const data = [...state.messages.entries()].map(([key, msgs]) => [key, msgs.slice(-2000)]);
    localStorage.setItem(`chat-ui:${state.me}`, JSON.stringify(data));
  } catch (_) { /* storage can be full or disabled */ }
}
function loadLocal() {
  try {
    const raw = JSON.parse(localStorage.getItem(`chat-ui:${state.me}`) || "[]");
    state.messages = new Map(raw);
  } catch (_) { state.messages = new Map(); }
}
function keyForMessage(m) {
  if (m.group != null) return "g:" + m.group;
  const peer = m.sender === state.me ? m.recipient : m.sender;
  return "u:" + peer;
}
function normalize(m) {
  return { ...m, ts: Number(m.ts || Date.now()), body: String(m.body ?? ""),
    sender: m.sender || state.me, recipient: m.recipient || null };
}
function addMessage(raw, { silent = false, pending = false } = {}) {
  const m = normalize(raw);
  if (!m.id) return;
  const key = keyForMessage(m);
  const list = state.messages.get(key) || [];
  const old = list.findIndex((x) => x.id === m.id);
  if (old >= 0) list[old] = { ...list[old], ...m, pending: pending || list[old].pending };
  else {
    list.push({ ...m, pending });
    list.sort((a, b) => a.ts - b.ts || (a.seq || 0) - (b.seq || 0));
    if (!silent && m.sender !== state.me && key !== state.active)
      state.unread.set(key, (state.unread.get(key) || 0) + 1);
  }
  state.messages.set(key, list);
  saveLocal();
  if (!silent) { renderDirectory(); if (key === state.active) renderMessages(); }
}

function showAuthError(err) { $("login-error").textContent = errorText(err); }
async function authenticate(register) {
  const username = $("username").value.trim();
  const password = $("password").value;
  if (!username || !password) return;
  $("login-error").textContent = "";
  try {
    let result;
    if (register) {
      try { result = await api("/register", { method: "POST", body: { username, password } }); }
      catch (err) {
        if (err.status !== 409) throw err;
        result = await api("/login", { method: "POST", body: { username, password } });
      }
    } else result = await api("/login", { method: "POST", body: { username, password } });
    await enterApp(result.token, result.username || username);
  } catch (err) { showAuthError(err); }
}

async function enterApp(token, username) {
  state.token = token || null;
  state.me = username;
  sessionStorage.setItem("session", JSON.stringify({ token: state.token, username }));
  loadLocal();
  $("me-label").textContent = username;
  $("login-screen").classList.add("hidden");
  $("chat-screen").classList.remove("hidden", "in-chat");
  $("protocol").value = state.protocol;
  await refreshDirectory();
  connectTransport();
  renderDirectory();
  clearInterval(state.directoryTimer);
  state.directoryTimer = setInterval(refreshDirectory, 15000);
}

function connectTransport() {
  if (state.transport) state.transport.close();
  const chat = new ChatTransport({ user: state.me, token: state.token, protocol: state.protocol });
  state.transport = chat;
  chat.on("status", (status) => {
    $("status").textContent = status;
    $("status").className = "status " + status;
  });
  chat.on("welcome", () => { chat.sync(); });
  chat.on("message", (m) => addMessage(m));
  chat.on("ack", (ack) => {
    for (const [key, list] of state.messages) {
      const found = list.find((m) => m.id === ack.id);
      if (found) { found.pending = false; found.seq = ack.seq; found.ack = true; state.messages.set(key, list); }
    }
    saveLocal(); renderMessages(); renderDirectory();
  });
  chat.on("receipt", (receipt) => {
    for (const list of state.messages.values()) {
      const found = list.find((m) => m.id === receipt.id);
      if (found) found.delivered = true;
    }
    saveLocal(); renderMessages();
  });
  chat.on("presence", (p) => { state.presence.set(p.user, p.online); renderDirectory(); });
  chat.on("error", (e) => toast(e.error || "Message error"));
  chat.on("sendFailed", (e) => {
    for (const list of state.messages.values()) {
      const found = list.find((m) => m.id === e.id);
      if (found) { found.pending = false; found.failed = true; }
    }
    saveLocal(); renderMessages(); toast(e.error || "Message could not be sent");
  });
  chat.connect();
}

async function refreshDirectory() {
  if (!state.me) return;
  try {
    const [users, groups] = await Promise.all([api("/users"), api("/groups")]);
    state.users = (users.users || []).map((u) => typeof u === "string" ? { username: u } : u);
    state.groups = groups.groups || [];
    renderDirectory();
  } catch (err) { $("directory-error").textContent = "Directory unavailable: " + errorText(err); }
}

function renderDirectory() {
  const makeItem = (key, title, online = null) => {
    const li = document.createElement("li");
    li.className = state.active === key ? "active" : "";
    const label = document.createElement("span"); label.textContent = title; li.appendChild(label);
    const count = state.unread.get(key) || 0;
    if (count) { const badge = document.createElement("span"); badge.className = "badge"; badge.textContent = String(count); li.appendChild(badge); }
    if (online !== null) { const dot = document.createElement("span"); dot.className = "presence-dot" + (online ? " online" : ""); dot.title = online ? "Online" : "Offline"; li.appendChild(dot); }
    li.addEventListener("click", () => openConversation(key, title));
    return li;
  };
  const users = $("user-list"); users.replaceChildren();
  state.users.filter((u) => u.username !== state.me).forEach((u) => {
    const online = state.presence.has(u.username) ? state.presence.get(u.username) : u.online;
    users.appendChild(makeItem("u:" + u.username, u.username, online));
  });
  const groups = $("group-list"); groups.replaceChildren();
  state.groups.forEach((g) => groups.appendChild(makeItem("g:" + g.id, g.name)));
}

async function loadHistory(key) {
  try {
    const result = await api("/history?since=0&limit=5000");
    for (const message of result.messages || []) {
      if (keyForMessage(message) === key) addMessage(message, { silent: true });
    }
    renderMessages();
  } catch (_) { /* protocol replay remains available when persistent history is not wired */ }
}
function openConversation(key, title) {
  state.active = key;
  state.unread.delete(key);
  $("chat-title").textContent = title;
  $("chat-screen").classList.add("in-chat");
  $("message-input").disabled = false; $("send-button").disabled = false;
  renderDirectory(); renderMessages();
  loadHistory(key);
}
function renderMessages() {
  const box = $("messages");
  const list = state.messages.get(state.active) || [];
  box.replaceChildren();
  for (const m of list) {
    const bubble = document.createElement("article");
    bubble.className = "msg" + (m.sender === state.me ? " mine" : "") + (m.pending ? " pending" : "");
    if (m.group != null && m.sender !== state.me) {
      const who = document.createElement("div"); who.className = "who"; who.textContent = m.sender; bubble.appendChild(who);
    }
    const body = document.createElement("div"); body.textContent = m.body; bubble.appendChild(body);
    const meta = document.createElement("div"); meta.className = "meta";
    meta.textContent = new Date(m.ts).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) +
      (m.sender === state.me ? (m.failed ? " · failed" : m.delivered ? " · delivered" : m.pending ? " · sending" : " · sent") : "");
    bubble.appendChild(meta); box.appendChild(bubble);
  }
  box.scrollTop = box.scrollHeight;
}
function sendMessage(text) {
  const body = text.trim();
  if (!body || !state.active || !state.transport) return;
  const isGroup = state.active.startsWith("g:");
  const recipient = state.active.slice(2); // group id is resolved by the server's group resolver
  const id = state.transport.send(recipient, body);
  if (id) addMessage({ id, sender: state.me, recipient: isGroup ? null : recipient,
    group: isGroup ? Number(recipient) : null, body, ts: Date.now() }, { pending: true });
}

async function createGroup() {
  const name = prompt("Group name?"); if (!name || !name.trim()) return;
  const members = (prompt("Other members (comma-separated usernames)", "") || "")
    .split(",").map((x) => x.trim()).filter(Boolean);
  try {
    await api("/groups", { method: "POST", body: { name: name.trim(), members } });
    await refreshDirectory();
  } catch (err) { toast("Could not create group: " + errorText(err)); }
}
function toast(message) {
  const box = $("notice"); box.textContent = message; box.classList.add("show");
  clearTimeout(toast.timer); toast.timer = setTimeout(() => box.classList.remove("show"), 3500);
}
async function logout() {
  const token = state.token;
  if (state.transport) state.transport.close();
  clearInterval(state.directoryTimer);
  if (token) api("/logout", { method: "POST" }).catch(() => {});
  sessionStorage.removeItem("session");
  Object.assign(state, { token: null, me: null, active: null, transport: null, messages: new Map(), users: [], groups: [] });
  $("chat-screen").classList.add("hidden"); $("login-screen").classList.remove("hidden");
  $("password").value = "";
}

function startDirectChat() {
  const peer = prompt("Username to chat with?");
  if (!peer || !peer.trim() || peer.trim() === state.me) return;
  const username = peer.trim();
  if (!state.users.some((u) => u.username === username)) state.users.push({ username, online: null });
  openConversation("u:" + username, username);
}

$("login-form").addEventListener("submit", (e) => { e.preventDefault(); authenticate(false); });
$("register-button").addEventListener("click", () => authenticate(true));
$("demo-button").addEventListener("click", () => {
  const username = $("username").value.trim();
  if (!username) { $("login-error").textContent = "Enter a username for demo mode."; return; }
  enterApp(null, username).catch(showAuthError);
});
$("logout-button").addEventListener("click", logout);
$("new-group-button").addEventListener("click", createGroup);
$("new-chat-button").addEventListener("click", startDirectChat);
$("back-button").addEventListener("click", () => $("chat-screen").classList.remove("in-chat"));
$("send-form").addEventListener("submit", (e) => {
  e.preventDefault(); sendMessage($("message-input").value); $("message-input").value = "";
});
$("protocol").addEventListener("change", (e) => {
  state.protocol = e.target.value; localStorage.setItem("proto", state.protocol);
  if (state.transport) state.transport.setProtocol(state.protocol);
});
window.addEventListener("online", () => { if (state.transport) state.transport.sync(); });
try {
  const session = JSON.parse(sessionStorage.getItem("session") || "null");
  if (session) enterApp(session.token, session.username).catch(() => logout());
} catch (_) { /* ignore invalid stored session */ }
