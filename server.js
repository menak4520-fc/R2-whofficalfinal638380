const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

// Production-oriented defaults. Tune these with the host size.
const MAX_CONNECTIONS = Number(process.env.MAX_CONNECTIONS || 60000);
const MAX_ROOMS = Number(process.env.MAX_ROOMS || 30000);
const MAX_MSG_BYTES = 64 * 1024;
const HEARTBEAT_MS = 25000;
const ROOM_TTL_MS = 6 * 60 * 60 * 1000;

const PORT = Number(process.env.PORT || 8080);
const ROOT = path.resolve(__dirname, '..');
const rooms = new Map();
const users = new Map();
let totalConnections = 0;
let totalMessages = 0;

function json(res, code, body) {
  res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  res.end(JSON.stringify(body));
}
function makeId() { return crypto.randomBytes(8).toString('hex'); }
function makeRoomCode() {
  let c;
  do c = String(Math.floor(100000 + Math.random() * 900000)); while (rooms.has(c));
  return c;
}
function roomInfo(r) {
  return { code: r.code, game: r.game, players: [...r.players.values()].map(u => ({ id: u.id, name: u.name, host: u.host })), createdAt: r.createdAt, lastActivity: r.lastActivity };
}
function broadcast(room, msg, except) {
  const data = JSON.stringify(msg);
  for (const u of room.players.values()) {
    if (u.ws !== except && u.ws.readyState === 1) u.ws.send(data);
  }
}
function sendRoomState(room) { broadcast(room, { type: 'roomState', room: roomInfo(room) }); }
function createRoom(ownerName) {
  const code = makeRoomCode();
  const room = { code, players: new Map(), createdAt: Date.now(), lastActivity: Date.now(), game: null, seq: 0 };
  rooms.set(code, room);
  return room;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname === '/health') {
    return json(res, 200, {
      ok: true,
      service: 'R2 GAMES Multiplayer Server',
      rooms: rooms.size,
      online: [...users.values()].filter(u => u.ws?.readyState === 1).length,
      connectionsAccepted: totalConnections,
      messages: totalMessages
    });
  }
  if (url.pathname === '/api/room/create' && req.method === 'POST') {
    let body = '';
    req.on('data', c => { body += c; if (body.length > 4096) req.destroy(); });
    req.on('end', () => {
      let data = {}; try { data = JSON.parse(body || '{}'); } catch {}
      if (rooms.size >= MAX_ROOMS) return json(res, 503, { ok: false, error: 'الخادم ممتلئ مؤقتًا، حاول لاحقًا.' });
      const room = createRoom(String(data.name || 'Player').slice(0, 24));
      json(res, 200, { ok: true, code: room.code });
    });
    return;
  }
  if (url.pathname.startsWith('/api/room/') && req.method === 'GET') {
    const code = url.pathname.split('/').pop();
    const r = rooms.get(code);
    return r ? json(res, 200, { ok: true, room: roomInfo(r), game: r.game }) : json(res, 404, { ok: false, error: 'Room not found' });
  }
  if (url.pathname === '/api/stats') {
    return json(res, 200, { ok: true, online: users.size, rooms: rooms.size, activeRooms: [...rooms.values()].filter(r => r.players.size).length, connectionsAccepted: totalConnections, messages: totalMessages });
  }
  // Serve the game itself from the same server, so phones use one public address.
  const requested = url.pathname === '/' ? '/index.html' : url.pathname;
  const file = path.normalize(path.join(ROOT, requested));
  if (!file.startsWith(ROOT) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) return json(res, 404, { ok: false, error: 'Not found' });
  const ext = path.extname(file).toLowerCase();
  const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8' };
  res.writeHead(200, { 'content-type': types[ext] || 'application/octet-stream' });
  fs.createReadStream(file).pipe(res);
});

const wss = new WebSocketServer({ server, clientTracking: false, maxPayload: MAX_MSG_BYTES, perMessageDeflate: false });

wss.on('connection', (ws, req) => {
  if (users.size >= MAX_CONNECTIONS) { ws.close(1013, 'Server busy'); return; }
  totalConnections++;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const user = { id: makeId(), ws, room: null, name: 'Player', host: false, rateWindow: Date.now(), rateCount: 0 };
  users.set(user.id, user);
  ws.send(JSON.stringify({ type: 'connected', userId: user.id }));

  ws.on('message', raw => {
    totalMessages++;
    if (Buffer.byteLength(raw) > MAX_MSG_BYTES) return ws.close(1009, 'Message too large');
    const now = Date.now();
    if (now - user.rateWindow > 1000) { user.rateWindow = now; user.rateCount = 0; }
    if (++user.rateCount > 40) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.type !== 'string' || m.type.length > 40) return;
    if (m.type === 'joinRoom') {
      const code = String(m.code || '').replace(/\D/g, '').slice(0, 6);
      const room = rooms.get(code);
      if (!room) return ws.send(JSON.stringify({ type: 'error', message: 'الغرفة غير موجودة. أنشئ غرفة جديدة أولًا.' }));
      if (room.players.size >= 2 && !room.players.has(user.id)) return ws.send(JSON.stringify({ type: 'error', message: 'الغرفة ممتلئة.' }));
      if (user.room && user.room !== code) leaveRoom(user);
      user.room = code;
      user.name = String(m.name || 'Player').slice(0, 24);
      user.host = room.players.size === 0;
      room.players.set(user.id, user);
      room.lastActivity = Date.now();
      ws.send(JSON.stringify({ type: 'roomJoined', code, you: { id: user.id, name: user.name, host: user.host }, room: roomInfo(room) }));
      sendRoomState(room);
      return;
    }
    if (m.type === 'leaveRoom' && user.room) { leaveRoom(user); return; }
    if (m.type === 'setGame' && user.room) {
      const room = rooms.get(user.room); if (!room) return;
      if (room.players.get(user.id)?.host !== true) return ws.send(JSON.stringify({ type: 'error', message: 'فقط منشئ الغرفة يختار اللعبة.' }));
      room.game = String(m.game || '').slice(0, 40);
      room.lastActivity = Date.now();
      broadcast(room, { type: 'gameSelected', game: room.game, by: user.id });
      return;
    }
    if (m.type === 'gameEvent' && user.room) {
      const room = rooms.get(user.room); if (!room) return;
      if (!m.event || typeof m.event !== 'object') return;
      room.lastActivity = Date.now();
      const seq = ++room.seq;
      broadcast(room, { type: 'gameEvent', from: user.id, seq, event: m.event }, ws);
      return;
    }
    if (m.type === 'ping') ws.send(JSON.stringify({ type: 'pong', t: Date.now() }));
  });

  ws.on('close', () => { leaveRoom(user); users.delete(user.id); });
});

function leaveRoom(user) {
  if (!user.room) return;
  const room = rooms.get(user.room);
  if (room) {
    room.players.delete(user.id);
    if (room.players.size) {
      const next = [...room.players.values()][0]; next.host = true;
      sendRoomState(room);
      broadcast(room, { type: 'playerLeft', playerId: user.id, players: room.players.size });
    } else rooms.delete(room.code);
  }
  user.room = null;
}

const heartbeat = setInterval(() => {
  const now = Date.now();
  for (const [id, u] of users) {
    if (u.ws.readyState !== 1) continue;
    if (u.ws.isAlive === false) { u.ws.terminate(); continue; }
    u.ws.isAlive = false;
    u.ws.ping();
  }
  for (const [code, room] of rooms) {
    if (!room.players.size && now - room.lastActivity > ROOM_TTL_MS) rooms.delete(code);
  }
}, HEARTBEAT_MS);

function shutdown(signal) {
  console.log(`R2 GAMES: ${signal}`);
  clearInterval(heartbeat);
  for (const u of users.values()) u.ws.close(1001, 'Server shutting down');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 8000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;
server.listen(PORT, '0.0.0.0', () => console.log(`R2 GAMES Multiplayer Server listening on ${PORT}`));
