/*
 * Jacob's Goblin Mine: 1v1 matchmaking + relay server
 *
 * - One arena: at most 2 active players at a time (the "match lock").
 * - Everyone else waits in a FIFO queue and sees their position.
 * - A match ends when a player defeats Calderak (first boss_slain wins),
 *   or a player disconnects / leaves / goes idle (the other wins by forfeit).
 * - After a short results window both players are sent back to the main menu
 *   and the next 2 queued players are pulled in automatically.
 *
 * Single port: the same HTTP server serves the game (jacobs-goblin-mine-1v1.html at /),
 * any static assets next to it, a /health check, and the WebSocket endpoint.
 *
 * Protocol: see PROTOCOL.md. Run: `npm install && npm start`, then open http://localhost:3000
 */
"use strict";

const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = parseInt(process.env.PORT, 10) || 3000;
const RESULTS_MS = parseInt(process.env.RESULTS_MS, 10) || 8000;        // results screen time before rotation
const IDLE_MS = parseInt(process.env.IDLE_MS, 10) || 45000;             // active player silent this long = forfeit
const HEARTBEAT_MS = parseInt(process.env.HEARTBEAT_MS, 10) || 15000;   // ws ping interval (dead socket detection)
const MAX_CLIENTS = parseInt(process.env.MAX_CLIENTS, 10) || 300;
const QUEUE_TICK_MS = 1000;
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || "").split(",").map(s => s.trim()).filter(Boolean);
const PUBLIC_DIR = __dirname;
const CLIENT_FILE = path.join(PUBLIC_DIR, "jacobs-goblin-mine-1v1.html");
const MIME = {
  ".html": "text/html; charset=utf-8", ".css": "text/css; charset=utf-8", ".js": "text/javascript; charset=utf-8",
  ".json": "application/json", ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
  ".webp": "image/webp", ".svg": "image/svg+xml", ".ico": "image/x-icon", ".mp3": "audio/mpeg", ".ogg": "audio/ogg",
  ".wav": "audio/wav", ".glb": "model/gltf-binary", ".gltf": "model/gltf+json", ".woff": "font/woff", ".woff2": "font/woff2", ".txt": "text/plain; charset=utf-8",
};
// Never served, even though they sit in the same folder
const PRIVATE_FILES = new Set(["server.js", "package.json", "package-lock.json"]);
const RELAYED = new Set(["sync", "ore_depleted", "chat"]);

/* ---------------- state ---------------- */
let nextClientId = 1;
let nextMatchId = 1;
const clients = new Set();   // all connected sockets
const queue = [];            // FIFO of sockets waiting (helloed, not in a match)
let match = null;            // { id, players: [ws, ws], startedAt, ended, endTimer }

/* ---------------- helpers ---------------- */
const num = (v, lo, hi, d = 0) => (typeof v === "number" && isFinite(v) ? Math.min(hi, Math.max(lo, v)) : d);
const str = (v, max) => (typeof v === "string" ? v.replace(/[\u0000-\u001f\u007f]/g, "").trim().slice(0, max) : "");

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch (_) { /* socket closing */ }
  }
}
function log(...a) { console.log(new Date().toISOString(), ...a); }

function removeFromQueue(ws) {
  const i = queue.indexOf(ws);
  if (i >= 0) queue.splice(i, 1);
}

function matchSummary() {
  if (!match) return null;
  return {
    elapsed: Math.round((Date.now() - match.startedAt) / 100) / 10,
    ended: match.ended,
    players: match.players.map(p => ({ name: p.meta.name, kills: p.meta.kills, ores: p.meta.ores, bh: p.meta.bh })),
  };
}

function broadcastQueue() {
  const summary = matchSummary();
  queue.forEach((ws, i) => send(ws, { type: "queue", position: i + 1, queueLength: queue.length, match: summary }));
}

/* ---------------- match lifecycle ---------------- */
function tryStartMatch() {
  if (match) return;
  // drop anything that died while waiting
  for (let i = queue.length - 1; i >= 0; i--) if (queue[i].readyState !== WebSocket.OPEN) queue.splice(i, 1);
  if (queue.length < 2) { broadcastQueue(); return; }

  const a = queue.shift(), b = queue.shift();
  const id = nextMatchId++;
  match = { id, players: [a, b], startedAt: Date.now(), ended: false, endTimer: null };
  [a, b].forEach((ws, slot) => {
    Object.assign(ws.meta, { state: "active", slot, kills: 0, ores: 0, bh: 1, lastSeen: Date.now() });
  });
  send(a, { type: "match_start", matchId: id, slot: 0, opponent: { name: b.meta.name } });
  send(b, { type: "match_start", matchId: id, slot: 1, opponent: { name: a.meta.name } });
  log(`match ${id} start: #${a.meta.id} (${a.meta.name}) vs #${b.meta.id} (${b.meta.name}); ${queue.length} waiting`);
  broadcastQueue();
}

function endMatch(winnerSlot, reason) {
  if (!match || match.ended) return;
  const m = match;
  m.ended = true;
  const elapsed = Math.round((Date.now() - m.startedAt) / 100) / 10;
  m.players.forEach((ws, slot) => {
    const opp = m.players[1 - slot];
    ws.meta.state = "results";
    send(ws, {
      type: "match_end", matchId: m.id, reason, winnerSlot, elapsed,
      you: { kills: ws.meta.kills, ores: ws.meta.ores },
      opp: { kills: opp.meta.kills, ores: opp.meta.ores },
      returnInMs: RESULTS_MS,
    });
  });
  log(`match ${m.id} end: reason=${reason} winnerSlot=${winnerSlot} elapsed=${elapsed}s`);
  broadcastQueue();
  m.endTimer = setTimeout(() => rotate(m), RESULTS_MS);
}

function rotate(m) {
  if (match !== m) return;
  m.players.forEach(ws => {
    ws.meta.state = "done";
    if (ws.readyState === WebSocket.OPEN) {
      send(ws, { type: "return_to_menu", reason: "match_over" });
      try { ws.close(1000, "match over"); } catch (_) {}
    }
  });
  match = null;
  tryStartMatch();
}

/* An active player dropped / left / went idle: the other one wins by forfeit. */
function forfeit(ws, reason) {
  if (!match || match.ended || !match.players.includes(ws)) return;
  const slot = match.players.indexOf(ws);
  endMatch(1 - slot, reason);
}

/* ---------------- message handling ---------------- */
function onMessage(ws, raw) {
  const meta = ws.meta;
  // simple flood guard: 80 messages per rolling second
  const now = Date.now();
  if (now - meta.rateStart > 1000) { meta.rateStart = now; meta.rateCount = 0; }
  if (++meta.rateCount > 80) return;

  let msg;
  try { msg = JSON.parse(raw); } catch (_) { return; }
  if (!msg || typeof msg !== "object" || typeof msg.type !== "string") return;

  if (msg.type === "hello") {
    if (meta.state !== "new") return;
    meta.name = str(msg.name, 24) || `Player ${meta.id}`;
    meta.state = "queued";
    queue.push(ws);
    send(ws, { type: "welcome", id: meta.id, position: queue.length, queueLength: queue.length, matchActive: !!match });
    log(`#${meta.id} (${meta.name}) queued at ${queue.length}`);
    tryStartMatch();
    if (meta.state === "queued") broadcastQueue();
    return;
  }

  if (msg.type === "leave") {
    if (meta.state === "queued") { removeFromQueue(ws); broadcastQueue(); try { ws.close(1000, "left queue"); } catch (_) {} }
    else if (meta.state === "active") forfeit(ws, "opponent_left");
    return;
  }

  // Everything below only matters inside a live match.
  if (meta.state !== "active" || !match || match.ended || !match.players.includes(ws)) return;
  meta.lastSeen = now;
  const opp = match.players[1 - meta.slot];
  const round = match.id;

  if (msg.type === "sync") {
    meta.kills = Math.floor(num(msg.kills, 0, 1e6));
    meta.ores = Math.floor(num(msg.ores, 0, 1e6));
    meta.bh = num(msg.bh, 0, 1, meta.bh);
    send(opp, {
      type: "sync", round,
      x: num(msg.x, -1e4, 1e4), z: num(msg.z, -1e4, 1e4), ry: num(msg.ry, -100, 100),
      kills: meta.kills, ores: meta.ores, bh: meta.bh,
      act: Math.floor(num(msg.act, 0, 1e9)), ak: Math.floor(num(msg.ak, 0, 16)),
    });
  } else if (msg.type === "ore_depleted") {
    send(opp, { type: "ore_depleted", round, id: Math.floor(num(msg.id, 0, 10000)), respawn: num(msg.respawn, 1, 20, 8) });
  } else if (msg.type === "chat") {
    const text = str(msg.text, 160);
    if (text) send(opp, { type: "chat", name: meta.name, text });
  } else if (msg.type === "boss_slain") {
    meta.kills = Math.floor(num(msg.kills, 0, 1e6, meta.kills));
    meta.ores = Math.floor(num(msg.ores, 0, 1e6, meta.ores));
    meta.bh = 0;
    endMatch(meta.slot, "boss"); // first accepted boss_slain wins; a later one from the other side is ignored
  }
}

function onClose(ws) {
  clients.delete(ws);
  const meta = ws.meta;
  log(`#${meta.id} (${meta.name || "?"}) disconnected (state=${meta.state})`);
  if (meta.state === "queued") { removeFromQueue(ws); broadcastQueue(); }
  else if (meta.state === "active") forfeit(ws, "opponent_left");
  else if (meta.state === "results" && match && match.players.includes(ws)) {
    // Both finished players gone early? Rotate right away instead of waiting out the results timer.
    if (match.players.every(p => p.readyState !== WebSocket.OPEN)) { clearTimeout(match.endTimer); rotate(match); }
  }
}

/* ---------------- HTTP: game page, static assets, health check (same port as WebSocket) ---------------- */
function sendFile(res, file, req) {
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404, { "Content-Type": "text/plain" }); res.end("Not found\n"); return; }
    const type = MIME[path.extname(file).toLowerCase()] || "application/octet-stream";
    res.writeHead(200, { "Content-Type": type, "Content-Length": st.size, "Cache-Control": type.startsWith("text/html") ? "no-cache" : "public, max-age=3600" });
    if (req.method === "HEAD") { res.end(); return; }
    fs.createReadStream(file).on("error", () => res.destroy()).pipe(res);
  });
}

const server = http.createServer((req, res) => {
  if (req.method !== "GET" && req.method !== "HEAD") { res.writeHead(405, { Allow: "GET, HEAD" }); res.end(); return; }
  let url;
  try { url = decodeURIComponent((req.url || "/").split("?")[0]); } catch (_) { res.writeHead(400); res.end(); return; }

  if (url === "/health" || url === "/healthz") {
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    res.end(JSON.stringify({ ok: true, clients: clients.size, queued: queue.length, matchActive: !!match, uptime: Math.round(process.uptime()) }));
    return;
  }
  if (url === "/" || url === "/index.html") return sendFile(res, CLIENT_FILE, req);

  // Static assets from this folder only: known file types, no dotfiles, no node_modules, no server source.
  const rel = path.normalize(url).replace(/^([/\\])+/, "");
  const parts = rel.split(/[/\\]/);
  const full = path.join(PUBLIC_DIR, rel);
  const blocked = !rel || !full.startsWith(PUBLIC_DIR + path.sep) || parts.some(p => p.startsWith(".") || p === "node_modules")
    || PRIVATE_FILES.has(rel) || !MIME[path.extname(rel).toLowerCase()];
  if (blocked) { res.writeHead(404, { "Content-Type": "text/plain" }); res.end("Not found\n"); return; }
  sendFile(res, full, req);
});

const wss = new WebSocketServer({
  server,
  maxPayload: 4 * 1024,
  verifyClient: (info, cb) => {
    if (ALLOWED_ORIGINS.length && !ALLOWED_ORIGINS.includes(info.origin)) return cb(false, 403, "Origin not allowed");
    cb(true);
  },
});

wss.on("connection", (ws) => {
  if (clients.size >= MAX_CLIENTS) {
    send(ws, { type: "error", message: "Server is full. Try again in a minute." });
    ws.close(1013, "server full");
    return;
  }
  ws.meta = { id: nextClientId++, name: "", state: "new", slot: -1, kills: 0, ores: 0, bh: 1, lastSeen: Date.now(), rateStart: Date.now(), rateCount: 0, alive: true };
  clients.add(ws);
  ws.on("pong", () => { ws.meta.alive = true; });
  ws.on("message", (data, isBinary) => { if (!isBinary) onMessage(ws, data.toString()); });
  ws.on("close", () => onClose(ws));
  ws.on("error", () => { /* close follows */ });
});

// Heartbeat: terminate sockets that stop answering pings (phone locked, wifi dropped...)
const heartbeat = setInterval(() => {
  clients.forEach(ws => {
    if (!ws.meta.alive) { ws.terminate(); return; }
    ws.meta.alive = false;
    try { ws.ping(); } catch (_) {}
  });
}, HEARTBEAT_MS);

// Queue position updates + idle check for the two active players
const ticker = setInterval(() => {
  if (match && !match.ended) {
    const now = Date.now();
    const idle = match.players.find(p => now - p.meta.lastSeen > IDLE_MS);
    if (idle) forfeit(idle, "opponent_idle");
  }
  if (queue.length) broadcastQueue();
}, QUEUE_TICK_MS);

function shutdown() {
  log("shutting down");
  clearInterval(heartbeat); clearInterval(ticker);
  clients.forEach(ws => { try { ws.close(1001, "server restarting"); } catch (_) {} });
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

server.listen(PORT, () => {
  log(`Goblin Mine 1v1 server listening on :${PORT} (results ${RESULTS_MS}ms, idle ${IDLE_MS}ms)`);
  log(fs.existsSync(CLIENT_FILE) ? `Open http://localhost:${PORT} in two browser tabs to play 1v1.` : `Note: ${path.basename(CLIENT_FILE)} not found next to server.js, so / will 404.`);
});

module.exports = { server, wss };
