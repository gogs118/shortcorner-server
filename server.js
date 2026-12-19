// ShortCorner relay server: no dependencies, just Node 18 or newer.
// Players connect with a WebSocket, join a room by name, and the server passes each player's state on to everyone else in the room.
// It also counts how many players are connected ("Players Online") and keeps the shared lobby room used by the server browser.
const http = require('http'), crypto = require('crypto');
const PORT = process.env.PORT || 8080, MAX_ROOM = 8, MAX_LOBBY = 300;
const rooms = new Map();      // room name -> Map(pid -> {c, d})
const clients = new Set();

const server = http.createServer((q, r) => {
  r.writeHead(200, { 'content-type': 'text/plain', 'access-control-allow-origin': '*' });
  r.end('ShortCorner server is running. Players online: ' + clients.size + '. Rooms: ' + rooms.size + '\n');
});

function frame(s, op = 1) {
  const p = Buffer.isBuffer(s) ? s : Buffer.from(s), n = p.length; let h;
  if (n < 126) h = Buffer.from([128 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 128 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 128 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
function send(c, o) { if (c.sock.writable) { try { c.sock.write(frame(JSON.stringify(o))); } catch (e) {} } }
function online() { const m = { t: 'online', n: clients.size }; for (const c of clients) send(c, m); }

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, buf: Buffer.alloc(0), pid: null, rooms: new Set(), frag: null, closed: false };
  clients.add(c); online();
  sock.on('data', b => { c.buf = Buffer.concat([c.buf, b]); parse(c); });
  sock.on('close', () => drop(c)); sock.on('error', () => drop(c));
});

function parse(c) {
  for (;;) {
    const b = c.buf; if (b.length < 2) return;
    const fin = b[0] & 128, op = b[0] & 15, masked = b[1] & 128; let len = b[1] & 127, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > 1e6) { c.sock.destroy(); return; }
    if (masked) off += 4;
    if (b.length < off + len) return;
    const data = Buffer.from(b.subarray(off, off + len));
    if (masked) { const m = b.subarray(off - 4, off); for (let i = 0; i < len; i++) data[i] ^= m[i & 3]; }
    c.buf = b.subarray(off + len);
    if (op === 8) { try { c.sock.end(frame(Buffer.alloc(0), 8)); } catch (e) {} return; }
    if (op === 9) { try { c.sock.write(frame(data, 10)); } catch (e) {} continue; }
    if (op === 10) continue;
    if (op === 1 || op === 0) {
      if (op === 1) c.frag = [data]; else if (c.frag) c.frag.push(data);
      if (fin && c.frag) { const t = Buffer.concat(c.frag).toString(); c.frag = null; handle(c, t); }
    }
  }
}

function handle(c, t) {
  let m; try { m = JSON.parse(t); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  const room = String(m.room || '').slice(0, 40);
  if (m.t === 'join') {
    const pid = String(m.pid || '').slice(0, 40); if (!room || !pid) return;
    if (c.pid && c.pid !== pid) return;
    c.pid = pid;
    let r = rooms.get(room); if (!r) { r = new Map(); rooms.set(room, r); }
    const old = r.get(pid);
    if (!old && r.size >= (room === 'sc-lobby' ? MAX_LOBBY : MAX_ROOM)) { send(c, { t: 'full', room }); return; }
    const d = m.d && typeof m.d === 'object' ? m.d : {};
    r.set(pid, { c, d }); c.rooms.add(room);
    const peers = []; for (const [id, e] of r) if (id !== pid) peers.push({ pid: id, d: e.d });
    send(c, { t: 'joined', room, peers });
    for (const [id, e] of r) if (id !== pid) send(e.c, { t: 'p', room, pid, d });
  } else if (m.t === 'p') {
    const r = rooms.get(room), e = r && c.pid && r.get(c.pid); if (!e || e.c !== c) return;
    const d = m.d && typeof m.d === 'object' ? m.d : {}; e.d = d;
    const out = JSON.stringify({ t: 'p', room, pid: c.pid, d }), fr = frame(out);
    for (const [id, o] of r) if (o.c !== c && o.c.sock.writable) { try { o.c.sock.write(fr); } catch (x) {} }
  } else if (m.t === 'leave') { leaveRoom(c, room); }
}

function leaveRoom(c, room) {
  const r = rooms.get(room); if (!r || !c.pid) return;
  const e = r.get(c.pid); if (!e || e.c !== c) return;
  r.delete(c.pid); c.rooms.delete(room);
  for (const o of r.values()) send(o.c, { t: 'left', room, pid: c.pid });
  if (!r.size) rooms.delete(room);
}
function drop(c) {
  if (c.closed) return; c.closed = true;
  for (const room of [...c.rooms]) leaveRoom(c, room);
  clients.delete(c); online();
}
setInterval(() => { for (const c of clients) { try { c.sock.write(frame(Buffer.alloc(0), 9)); } catch (e) {} } }, 25000);
server.listen(PORT, () => console.log('ShortCorner server listening on port ' + PORT));
