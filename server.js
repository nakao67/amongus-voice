// Servidor: sinalizacao WebRTC + chat de texto + estado do jogo (posicoes)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const HOST_KEY = process.env.HOST_KEY || ''; // opcional: chave que o plugin do host envia
const PUBLIC = path.join(__dirname, 'public');
const rooms = new Map(); // codigo -> { clients: Map(id, ws), state: null }

const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };
const getRoom = (code) => {
  if (!rooms.has(code)) rooms.set(code, { clients: new Map(), state: null });
  return rooms.get(code);
};
const send = (ws, obj) => ws.readyState === 1 && ws.send(JSON.stringify(obj));
const broadcast = (room, obj, exceptId) => {
  for (const [id, ws] of room.clients) if (id !== exceptId) send(ws, obj);
};

const server = http.createServer((req, res) => {
  // O plugin do host envia o estado do jogo aqui:
  // POST /api/state/CODIGO  { meeting: bool, players: [{ color: 0-17, x, y, dead }] }
  const m = req.method === 'POST' && req.url.match(/^\/api\/state\/([A-Za-z0-9_-]{1,16})$/);
  if (m) {
    if (HOST_KEY && req.headers['x-key'] !== HOST_KEY) { res.writeHead(401); return res.end(); }
    let body = '';
    req.on('data', (c) => { body += c; if (body.length > 20000) req.destroy(); });
    req.on('end', () => {
      try {
        const s = JSON.parse(body);
        const room = getRoom(m[1].toUpperCase());
        room.state = { meeting: !!s.meeting, players: Array.isArray(s.players) ? s.players : [], t: Date.now() };
        broadcast(room, { type: 'state', state: room.state });
        res.writeHead(200); res.end('ok');
      } catch { res.writeHead(400); res.end('json invalido'); }
    });
    return;
  }
  let file = req.url.split('?')[0];
  if (file === '/') file = '/index.html';
  const full = path.join(PUBLIC, path.normalize(file));
  if (!full.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Nao encontrado'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server });
wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    if (msg.type === 'join') {
      const code = String(msg.room || '').toUpperCase().slice(0, 16);
      if (!code) return;
      ws.roomCode = code;
      ws.id = Math.random().toString(36).slice(2, 10);
      ws.info = { name: String(msg.name || 'Jogador').slice(0, 16), color: Number(msg.color) || 0, muted: false };
      const room = getRoom(code);
      const peers = [...room.clients].map(([id, c]) => ({ id, ...c.info }));
      room.clients.set(ws.id, ws);
      send(ws, { type: 'welcome', id: ws.id, peers, state: room.state });
      broadcast(room, { type: 'peer-join', id: ws.id, ...ws.info }, ws.id);
      return;
    }
    if (!ws.roomCode) return;
    const room = getRoom(ws.roomCode);
    if (msg.type === 'signal') {
      const target = room.clients.get(msg.to);
      if (target) send(target, { type: 'signal', from: ws.id, data: msg.data });
    } else if (msg.type === 'chat') {
      const text = String(msg.text || '').slice(0, 300).trim();
      if (text) broadcast(room, { type: 'chat', from: ws.id, name: ws.info.name, color: ws.info.color, text });
    } else if (msg.type === 'mute') {
      ws.info.muted = !!msg.muted;
      broadcast(room, { type: 'mute', id: ws.id, muted: ws.info.muted }, ws.id);
    } else if (msg.type === 'profile') {
      ws.info.name = String(msg.name || ws.info.name).slice(0, 16);
      ws.info.color = Number(msg.color) || 0;
      broadcast(room, { type: 'profile', id: ws.id, name: ws.info.name, color: ws.info.color }, ws.id);
    }
  });
  ws.on('close', () => {
    if (!ws.roomCode) return;
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    room.clients.delete(ws.id);
    broadcast(room, { type: 'peer-leave', id: ws.id });
    if (room.clients.size === 0) rooms.delete(ws.roomCode);
  });
});

server.listen(PORT, () => console.log(`Among Us Voice rodando em http://localhost:${PORT}`));
