"use strict";

/* SmartSplit web client.
 *
 * Talks to the gateway over one WebSocket. Every message is wrapped as
 *   { proto: "tcp" | "udp", msg: {...} }
 * and the gateway forwards it to the ledger (TCP) or presence server (UDP).
 *
 * TCP path: every request has a request_id and is re-sent (same id) until it is
 *           ACKed, so a flaky connection can never lose or duplicate an item.
 * UDP path: fire-and-forget (heartbeat, typing, hover pulses, emoji).
 */

const CURRENCY = "₩";                // Korean won: whole numbers only, no cents
const RETRY_MS = 3000;
const MAX_TRIES = 8;

const $ = (id) => document.getElementById(id);

/* ---------- tiny helpers ---------- */
function h(tag, attrs = {}, ...kids) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (key === "class") el.className = value;
    else if (key.startsWith("on")) el.addEventListener(key.slice(2), value);
    else if (value === true) el.setAttribute(key, "");
    else if (value !== false && value != null) el.setAttribute(key, value);
  }
  for (const kid of kids.flat()) {
    if (kid == null || kid === false) continue;
    el.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return el;
}

function uid() {                      // crypto.randomUUID() needs HTTPS; this works on plain LAN http too
  const bytes = new Uint8Array(12);
  crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function fmt(won) {                   // whole won, e.g. ₩24,000
  return CURRENCY + Math.round(won).toLocaleString("ko-KR");
}

function parsePrice(text) {           // "24000" or "24,000" -> 24000, or null
  const clean = text.trim().replace(/,/g, "");
  if (!/^\d{1,9}$/.test(clean)) return null;
  const won = parseInt(clean, 10);
  return won > 0 ? won : null;
}

function hue(name) {
  let x = 0;
  for (const ch of name) x = (x * 31 + ch.charCodeAt(0)) % 360;
  return x;
}

function toast(text) {
  const el = $("toast");
  el.textContent = text;
  el.classList.add("show");
  clearTimeout(toast.t);
  toast.t = setTimeout(() => el.classList.remove("show"), 3500);
}

/* ---------- state ---------- */
let ws = null;
let me = "";
let room = "";
let state = null;                     // latest snapshot from the ledger
let joined = false;
let editingId = null;
let selectedSharers = new Set();
let knownMembers = new Set();
let online = new Set();               // from UDP PRESENCE
const pending = new Map();            // request_id -> {msg, tries, t0, timer}
const typingUntil = new Map();        // user -> timestamp
const watching = new Map();           // option_id -> Map(user -> timestamp)
const counters = { tcpOut: 0, tcpIn: 0, udpOut: 0, udpIn: 0, retries: 0 };
const lastRender = {};
let heartbeatTimer = null;
let lastTypingSent = 0;
const lastPulseSent = {};

/* ---------- landing ---------- */
const params = new URLSearchParams(location.search);
$("name").value = localStorage.getItem("smartsplit_name") || "";
$("roomCode").value = (params.get("room") || "").toUpperCase();

function randomCode() {
  const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  const bytes = new Uint8Array(6);
  crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => alphabet[b % alphabet.length]).join("");
}

function enter(code) {
  const name = $("name").value.trim();
  const err = $("landingError");
  if (!name || name.length > 20) { err.textContent = "Enter a name (up to 20 characters)."; return; }
  if (!/^[A-Z0-9]{3,12}$/.test(code)) { err.textContent = "Room codes are 3-12 letters or digits."; return; }
  err.textContent = "";
  localStorage.setItem("smartsplit_name", name);
  me = name;
  room = code;
  history.replaceState(null, "", "?room=" + code);
  $("landing").hidden = true;
  $("app").hidden = false;
  $("roomLabel").textContent = code;
  connect();
}

$("btnJoin").onclick = () => enter($("roomCode").value.trim().toUpperCase());
$("btnCreate").onclick = () => enter(randomCode());
$("roomCode").addEventListener("keydown", (e) => { if (e.key === "Enter") $("btnJoin").click(); });
$("copyLink").onclick = async () => {
  const link = location.origin + "/?room=" + room;
  try { await navigator.clipboard.writeText(link); toast("Invite link copied"); }
  catch { prompt("Copy this invite link:", link); }
};

/* ---------- transport ---------- */
function setConn(status) {
  const el = $("conn");
  el.textContent = status;
  el.className = "conn " + (status === "online" ? "online" : status === "offline" ? "offline" : "");
}

function connect() {
  setConn("connecting");
  ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws");
  ws.onopen = () => {
    setConn("online");
    sendTcp({ type: "JOIN_ROOM", room, user: me }, false);
    startHeartbeat();
  };
  ws.onmessage = (event) => handleEnvelope(JSON.parse(event.data));
  ws.onclose = () => {
    joined = false;
    online = new Set();
    stopHeartbeat();
    setConn("offline");
    renderPresence();
    setTimeout(connect, 1500);          // pending requests are re-sent after we re-join
  };
}

function wsSend(proto, msg, note) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  ws.send(JSON.stringify({ proto, msg }));
  counters[proto === "tcp" ? "tcpOut" : "udpOut"]++;
  logLine("up", proto, msg, note);
  return true;
}

function sendTcp(msg, track = true) {
  msg.request_id = uid();
  wsSend("tcp", msg);
  if (track) {
    const p = { msg, tries: 1, t0: performance.now(), timer: null };
    pending.set(msg.request_id, p);
    armRetry(p);
    renderStats();
  }
  return msg.request_id;
}

function armRetry(p) { p.timer = setTimeout(() => retry(p), RETRY_MS); }

function retry(p) {
  if (!pending.has(p.msg.request_id)) return;
  if (!ws || ws.readyState !== WebSocket.OPEN || !joined) { armRetry(p); return; }
  if (p.tries >= MAX_TRIES) {
    pending.delete(p.msg.request_id);
    toast("Gave up on " + p.msg.type + ". Check your connection.");
    renderStats();
    return;
  }
  p.tries++;
  counters.retries++;
  wsSend("tcp", p.msg, "RETRY #" + p.tries + " (same request_id)");
  armRetry(p);
}

function sendUdp(msg) {
  msg.room = room;
  msg.user = me;
  wsSend("udp", msg);
}

function startHeartbeat() {
  stopHeartbeat();
  sendUdp({ type: "HEARTBEAT" });
  heartbeatTimer = setInterval(() => sendUdp({ type: "HEARTBEAT" }), 1000);
}
function stopHeartbeat() { clearInterval(heartbeatTimer); heartbeatTimer = null; }
window.addEventListener("beforeunload", () => { if (ws && ws.readyState === 1) sendUdp({ type: "LEAVE" }); });

/* ---------- incoming ---------- */
function handleEnvelope(env) {
  if (env.proto === "tcp") { counters.tcpIn++; handleTcp(env.msg); }
  else if (env.proto === "udp") { counters.udpIn++; handleUdp(env.msg); }
  else if (env.proto === "sys") {
    logLine("down", "sys", { type: env.event });
    if (env.event === "ledger_unavailable") toast("Ledger server is not reachable. Retrying...");
  }
  renderStats();
}

function handleTcp(m) {
  let note = "";
  const p = pending.get(m.request_id);
  if ((m.type === "ACK" || m.type === "ERROR") && p) {
    clearTimeout(p.timer);
    pending.delete(m.request_id);
    note = Math.round(performance.now() - p.t0) + " ms";
  }
  if (m.type === "ACK") note = "seq " + m.seq + (note ? ", " + note : "") + (m.duplicate ? ", DUPLICATE replayed, not re-applied" : "");
  if (m.type === "ERROR") { note = m.code; toast(m.message); }
  if (m.type === "STATE_UPDATE" || m.type === "JOINED") note = "seq " + m.seq;
  logLine("down", "tcp", m, note);

  if (m.type === "JOINED") {
    joined = true;
    applyState(m.state, true);
    for (const pendingReq of pending.values()) {     // re-send anything not yet ACKed
      pendingReq.tries++;
      counters.retries++;
      wsSend("tcp", pendingReq.msg, "RESEND after reconnect (same request_id)");
    }
  } else if (m.type === "STATE_UPDATE") {
    applyState(m.state);
  }
}

function handleUdp(m) {
  if (m.type === "HEARTBEAT") return;
  if (m.type === "PRESENCE") { online = new Set(m.users); renderPresence(); }
  else if (m.type === "TYPING") typingUntil.set(m.user, Date.now() + 2500);
  else if (m.type === "PULSE") {
    if (m.kind === "hover" && m.target) {
      if (!watching.has(m.target)) watching.set(m.target, new Map());
      watching.get(m.target).set(m.user, Date.now() + 1500);
    } else if (m.kind === "emoji" && m.emoji) bubble(m.user, m.emoji);
  }
  logLine("down", "udp", m);
}

function applyState(next, force = false) {
  if (!force && state && next.seq < state.seq) return;     // ignore stale snapshots
  state = next;
  for (const name of state.members) {
    if (!knownMembers.has(name)) { knownMembers.add(name); selectedSharers.add(name); }
  }
  renderAll();
}

/* ---------- inspector ---------- */
function logLine(dir, proto, msg, note = "") {
  if (msg.type === "HEARTBEAT" && !$("showHb").checked) return;
  if (msg.type === "PRESENCE" && !$("showHb").checked) return;
  const list = $("log");
  const retryNote = /RETRY|RESEND/.test(note);
  list.prepend(h("li", {},
    h("span", { class: "time" }, new Date().toISOString().slice(11, 23)),
    h("span", { class: "tag " + proto }, proto.toUpperCase()),
    h("span", {}, dir === "up" ? "↑" : "↓"),
    h("span", {}, msg.type || "?", note ? h("span", { class: retryNote ? "note retry" : "note" }, "  " + note) : null)));
  while (list.children.length > 150) list.lastChild.remove();
}

function renderStats() {
  $("stats").replaceChildren(
    h("span", {}, h("b", { class: "tcp" }, "TCP"), ` ↑${counters.tcpOut} ↓${counters.tcpIn}`),
    h("span", {}, h("b", { class: "udp" }, "UDP"), ` ↑${counters.udpOut} ↓${counters.udpIn}`),
    h("span", {}, `unconfirmed ${pending.size}`),
    h("span", {}, `retries ${counters.retries}`));
}

/* ---------- rendering ---------- */
function once(key, data, fn) {            // re-render a section only when its data changed
  const json = JSON.stringify(data);
  if (lastRender[key] === json) return;
  lastRender[key] = json;
  fn();
}

function renderAll() {
  once("items", [state.items, state.locked], renderItems);
  once("sharers", [state.members, [...selectedSharers]], renderSharers);
  once("totals", [state.split, state.locked, state.tax_bps, state.tip_bps], renderTotals);
  once("poll", state.poll, renderPoll);
  renderPresence();
  document.body.classList.toggle("locked", state.locked);
  for (const id of ["itemName", "itemPrice", "btnSave", "taxPct", "tipPct", "lockBtn", "btnCancel"]) $(id).disabled = state.locked;
  $("lockedBanner").hidden = !state.locked;
  $("lockBtn").hidden = state.locked;
  if (document.activeElement !== $("taxPct")) $("taxPct").value = state.tax_bps / 100;
  if (document.activeElement !== $("tipPct")) $("tipPct").value = state.tip_bps / 100;
}

function renderItems() {
  const body = $("itemsBody");
  body.replaceChildren();
  if (!state.items.length) {
    body.append(h("tr", {}, h("td", { colspan: 5, class: "empty" }, "No dishes yet. Add the first one below.")));
    return;
  }
  for (const item of state.items) {
    body.append(h("tr", {},
      h("td", {}, item.name),
      h("td", { class: "num" }, fmt(item.price_cents)),
      h("td", {}, item.shared_by.join(", ")),
      h("td", {}, item.added_by),
      h("td", { class: "actions" },
        h("button", { onclick: () => startEdit(item), disabled: state.locked }, "Edit"), " ",
        h("button", { onclick: () => sendTcp({ type: "DELETE_ITEM", item_id: item.id }), disabled: state.locked }, "Delete"))));
  }
}

function renderSharers() {
  const box = $("sharers");
  box.replaceChildren();
  for (const name of state.members) {
    const input = h("input", { type: "checkbox", checked: selectedSharers.has(name), disabled: state.locked,
      onchange: (e) => { e.target.checked ? selectedSharers.add(name) : selectedSharers.delete(name); lastRender.sharers = null; } });
    box.append(h("label", {}, input, h("span", {}, name)));
  }
}

function renderTotals() {
  const s = state.split;
  const box = $("totals");
  box.replaceChildren();
  const names = Object.keys(s.per_person);
  if (!names.length) { box.append(h("p", { class: "t-empty" }, "Nothing to split yet.")); return; }
  // Whoever added a dish paid for it, so each person pays the dish-adders back.
  for (const name of names) {
    const p = s.per_person[name];
    const debts = Object.entries(p.owes || {});
    box.append(h("div", { class: "t-person" },
      h("div", { class: "t-row" }, h("span", { class: "name" }, name),
        h("span", {}, debts.length ? "pays " + fmt(p.owes_total_cents) : "pays " + fmt(0))),
      debts.map(([payer, cents]) =>
        h("div", { class: "t-row owe" }, h("span", {}, "→ to " + payer), h("span", {}, fmt(cents)))),
      p.gets_back_cents ? h("div", { class: "t-row back" }, h("span", {}, "← gets back"), h("span", {}, fmt(p.gets_back_cents))) : null,
      h("div", { class: "detail" }, `share of meal ${fmt(p.total_cents)} (food ${fmt(p.items_cents)}, tax ${fmt(p.tax_cents)}, tip ${fmt(p.tip_cents)})` +
        (debts.length ? "" : p.total_cents ? ", all from dishes they added" : ""))));
  }
  box.append(
    h("div", { class: "t-row sub" }, h("span", {}, "Subtotal"), h("span", {}, fmt(s.subtotal_cents))),
    h("div", { class: "t-row sub" }, h("span", {}, "Tax"), h("span", {}, fmt(s.tax_cents))),
    h("div", { class: "t-row sub" }, h("span", {}, "Tip"), h("span", {}, fmt(s.tip_cents))),
    h("div", { class: "t-row grand" }, h("span", {}, "Total"), h("span", {}, fmt(s.total_cents))));
  const shareSum = names.reduce((acc, n) => acc + s.per_person[n].total_cents, 0);
  const owed = names.reduce((acc, n) => acc + (s.per_person[n].owes_total_cents || 0), 0);
  const back = names.reduce((acc, n) => acc + (s.per_person[n].gets_back_cents || 0), 0);
  const ok = shareSum === s.total_cents && owed === back;
  box.append(h("p", { class: "t-check" }, ok ? "Shares add up to the total, and every payment owed is received, to the won." : "Mismatch: the numbers do not add up!"));
}

function renderPoll() {
  const box = $("pollOptions");
  box.replaceChildren();
  const options = state.poll.options;
  if (!options.length) { box.append(h("p", { class: "hint" }, "No options yet. Add a place or activity to start voting.")); return; }
  const most = Math.max(1, ...options.map((o) => o.votes.length));
  for (const o of options) {
    const mine = o.votes.includes(me);
    box.append(h("div", { class: "opt", "data-opt": o.id, onmouseenter: () => pulseHover(o.id), onfocusin: () => pulseHover(o.id) },
      h("div", { class: "bar", style: `width:${(o.votes.length / most) * 100}%` }),
      h("div", {}, h("div", { class: "label" }, o.label), h("div", { class: "who" }, o.votes.length ? o.votes.join(", ") : "no votes yet")),
      h("button", { class: mine ? "mine" : "", onclick: () => sendTcp({ type: "VOTE", option_id: o.id }) }, mine ? `Voted (${o.votes.length})` : `Vote (${o.votes.length})`),
      h("div", { class: "watchers" })));
  }
}

function renderPresence() {
  const box = $("presence");
  box.replaceChildren();
  const members = state ? state.members : [me];
  for (const name of members) {
    const on = online.has(name);
    box.append(h("span", { class: "avatar" + (on ? " on" : ""), style: `--h:${hue(name)}`,
      title: name + (on ? " is online" : " is offline") }, name.slice(0, 1).toUpperCase()));
  }
}

/* transient UDP effects (typing text, hover glow) refresh on a timer and expire by themselves */
setInterval(() => {
  const now = Date.now();
  const typers = [...typingUntil].filter(([u, t]) => t > now && u !== me).map(([u]) => u);
  $("typing").textContent = typers.length === 0 ? "" : typers.length === 1 ? `${typers[0]} is typing...` : `${typers.join(" and ")} are typing...`;
  for (const el of document.querySelectorAll(".opt")) {
    const map = watching.get(el.dataset.opt);
    const names = map ? [...map].filter(([, t]) => t > now).map(([u]) => u) : [];
    el.classList.toggle("glow", names.length > 0);
    el.querySelector(".watchers").textContent = names.length ? names.join(", ") + (names.length === 1 ? " is looking at this" : " are looking at this") : "";
  }
}, 250);

function bubble(user, emoji) {
  const feed = $("feed");
  const el = h("span", { class: "bubble", style: `left:${Math.floor(Math.random() * 70)}%` }, `${user} ${emoji}`);
  feed.append(el);
  setTimeout(() => el.remove(), 3000);
}

/* ---------- user actions ---------- */
function pulseHover(optionId) {
  const now = Date.now();
  if (now - (lastPulseSent[optionId] || 0) < 600) return;
  lastPulseSent[optionId] = now;
  sendUdp({ type: "PULSE", kind: "hover", target: optionId });
}

document.querySelectorAll(".emoji").forEach((btn) => {
  btn.onclick = () => { sendUdp({ type: "PULSE", kind: "emoji", emoji: btn.dataset.emoji }); bubble(me, btn.dataset.emoji); };
});

function noteTyping() {
  const now = Date.now();
  if (now - lastTypingSent > 800) { lastTypingSent = now; sendUdp({ type: "TYPING" }); }
}
$("itemName").addEventListener("input", noteTyping);
$("itemPrice").addEventListener("input", noteTyping);

function resetForm() {
  editingId = null;
  $("itemName").value = "";
  $("itemPrice").value = "";
  $("btnSave").textContent = "Add dish";
  $("btnCancel").hidden = true;
  $("formError").textContent = "";
  selectedSharers = new Set(state ? state.members : []);
  lastRender.sharers = null;
  if (state) renderAll();
}

function startEdit(item) {
  editingId = item.id;
  $("itemName").value = item.name;
  $("itemPrice").value = String(item.price_cents);
  selectedSharers = new Set(item.shared_by);
  lastRender.sharers = null;
  $("btnSave").textContent = "Save changes";
  $("btnCancel").hidden = false;
  renderAll();
  $("itemName").focus();
}

$("btnCancel").onclick = resetForm;

$("itemForm").addEventListener("submit", (e) => {
  e.preventDefault();
  const err = $("formError");
  const name = $("itemName").value.trim();
  const price = parsePrice($("itemPrice").value);
  const sharers = state ? state.members.filter((n) => selectedSharers.has(n)) : [];
  if (!name) { err.textContent = "Give the dish a name."; return; }
  if (price === null) { err.textContent = "Enter a price in won, like 15000 or 15,000."; return; }
  if (!sharers.length) { err.textContent = "Pick at least one person who shares this dish."; return; }
  if (editingId) sendTcp({ type: "EDIT_ITEM", item_id: editingId, name, price_cents: price, shared_by: sharers });
  else sendTcp({ type: "ADD_ITEM", name, price_cents: price, shared_by: sharers });
  resetForm();
});

function sendRates() {
  const bps = (el) => Math.min(10000, Math.max(0, Math.round(parseFloat(el.value || "0") * 100)));
  sendTcp({ type: "SET_TIP_TAX", tax_bps: bps($("taxPct")), tip_bps: bps($("tipPct")) });
}
$("taxPct").addEventListener("change", sendRates);
$("tipPct").addEventListener("change", sendRates);

$("lockBtn").onclick = () => {
  if (confirm("Lock the total? Nobody can add, edit or delete dishes afterwards.")) sendTcp({ type: "LOCK_TOTAL" });
};

function addOption() {
  const label = $("optLabel").value.trim();
  if (!label) return;
  sendTcp({ type: "ADD_OPTION", label });
  $("optLabel").value = "";
}
$("btnAddOpt").onclick = addOption;
$("optLabel").addEventListener("keydown", (e) => { if (e.key === "Enter") addOption(); });

renderStats();
if (params.get("room") && localStorage.getItem("smartsplit_name")) $("btnJoin").focus();