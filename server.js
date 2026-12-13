// Portcanvas Voice - server di inoltro per voce, cosmetici ed emote.
// Nessuna dipendenza: serve solo Node.js 18 o piu' recente.
// Il server NON registra ne' salva l'audio: lo inoltra agli altri giocatori della stessa stanza.
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const MAX_PER_ROOM = 32;
const MAX_PAYLOAD = 4096;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const rooms = new Map();   // nome stanza -> Set di client
let nextId = 1;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Portcanvas Voice server attivo\n');
});

// ---- WebSocket minimale (RFC 6455)
function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}

function sendText(c, obj) { if (!c.dead) c.socket.write(frame(0x1, Buffer.from(JSON.stringify(obj)))); }
function sendBin(c, buf) { if (!c.dead) c.socket.write(frame(0x2, buf)); }

function clean(s, max) {
  return String(s || '').replace(/[^\p{L}\p{N}_\-]/gu, '').slice(0, max);
}

function roomList(room) {
  return [...room].map(c => ({ id: c.id, name: c.name, cos: c.cos }));
}

function broadcastList(room) {
  const list = roomList(room);
  for (const c of room) sendText(c, { t: 'players', list });
}

server.on('upgrade', (req, socket) => {
  const url = new URL(req.url, 'http://x');
  const key = req.headers['sec-websocket-key'];
  if (url.pathname !== '/ws' || !key) { socket.destroy(); return; }

  const roomName = clean(url.searchParams.get('room'), 24) || 'portcanvas';
  const name = clean(url.searchParams.get('name'), 16) || 'Giocatore';
  let room = rooms.get(roomName);
  if (!room) { room = new Set(); rooms.set(roomName, room); }
  if (room.size >= MAX_PER_ROOM) {
    socket.write('HTTP/1.1 503 Service Unavailable\r\n\r\n');
    socket.destroy();
    return;
  }

  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);

  const c = { id: nextId++ & 0xffff || 1, name, cos: 'none', socket, dead: false, buf: Buffer.alloc(0),
              alive: true, audioCount: 0, textCount: 0, tick: Date.now() };
  room.add(c);
  sendText(c, { t: 'welcome', id: c.id, room: roomName });
  broadcastList(room);

  const close = () => {
    if (c.dead) return;
    c.dead = true;
    room.delete(c);
    if (room.size === 0) rooms.delete(roomName); else broadcastList(room);
    socket.destroy();
  };

  function handle(opcode, payload) {
    if (opcode === 0x8) { close(); return; }
    if (opcode === 0x9) { socket.write(frame(0xA, payload)); return; }
    if (opcode === 0xA) { c.alive = true; return; }
    const now = Date.now();
    if (now - c.tick > 1000) { c.tick = now; c.audioCount = 0; c.textCount = 0; }

    if (opcode === 0x2) {                          // audio: [1][dati...]
      if (payload.length < 2 || payload.length > 1 + 1280 || payload[0] !== 1) return;
      if (++c.audioCount > 80) return;             // limite: circa 50 pacchetti al secondo
      const out = Buffer.alloc(3 + payload.length - 1);
      out[0] = 1; out.writeUInt16LE(c.id, 1); payload.copy(out, 3, 1);
      for (const o of room) if (o !== c) sendBin(o, out);
    } else if (opcode === 0x1) {                   // comandi in JSON
      if (++c.textCount > 20) return;
      let m; try { m = JSON.parse(payload.toString()); } catch { return; }
      if (m.t === 'cos') { c.cos = clean(m.c, 16) || 'none'; broadcastList(room); }
      else if (m.t === 'emote') { const e = clean(m.e, 16); if (e) for (const o of room) sendText(o, { t: 'emote', id: c.id, e }); }
    }
  }

  socket.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    for (;;) {
      const b = c.buf;
      if (b.length < 2) return;
      const opcode = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > BigInt(MAX_PAYLOAD)) { close(); return; } len = Number(big); off = 10; }
      if (len > MAX_PAYLOAD || !masked) { close(); return; }
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4);
      const payload = Buffer.alloc(len);
      for (let i = 0; i < len; i++) payload[i] = b[off + 4 + i] ^ mask[i & 3];
      c.buf = b.subarray(off + 4 + len);
      handle(opcode, payload);
      if (c.dead) return;
    }
  });
  socket.on('close', close);
  socket.on('error', close);
  c.close = close;
});

// Controllo periodico: chi non risponde viene scollegato.
setInterval(() => {
  for (const room of rooms.values())
    for (const c of [...room]) {
      if (!c.alive) { c.close(); continue; }
      c.alive = false;
      if (!c.dead) c.socket.write(frame(0x9, Buffer.alloc(0)));
    }
}, 30000);

server.listen(PORT, () => console.log('Portcanvas Voice in ascolto sulla porta ' + PORT));
