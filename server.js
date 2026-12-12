// Room-code relay server for the Godot game (terrain.gd).
// Host makes a room -> gets a 6 letter code. Friends join with the code.
// All game packets are just forwarded between the players.
const { WebSocketServer } = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 12;
const CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O/1/I confusion

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('room relay ok');
});
const wss = new WebSocketServer({ server });

// code -> { members: Map(peerId -> ws), next: number }   (host is always peerId 1)
const rooms = new Map();

function makeCode() {
  let c;
  do {
    c = '';
    for (let i = 0; i < 6; i++) c += CHARS[Math.floor(Math.random() * CHARS.length)];
  } while (rooms.has(c));
  return c;
}

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

wss.on('connection', (ws) => {
  ws.alive = true;
  ws.room = null;
  ws.pid = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch (e) { return; }

    if (m.t === 'create') {
      if (ws.room) return;
      const code = makeCode();
      rooms.set(code, { members: new Map([[1, ws]]), next: 2 });
      ws.room = code;
      ws.pid = 1;
      send(ws, { t: 'created', code: code, id: 1 });

    } else if (m.t === 'join') {
      if (ws.room) return;
      const code = String(m.code || '').toUpperCase().trim();
      const r = rooms.get(code);
      if (!r) { send(ws, { t: 'error', msg: 'Room not found' }); return; }
      if (r.members.size >= MAX_PLAYERS) { send(ws, { t: 'error', msg: 'Room full' }); return; }
      const id = r.next++;
      ws.room = code;
      ws.pid = id;
      send(ws, { t: 'joined', code: code, id: id });
      // tell everyone already inside about the new player,
      // and tell the new player about the other friends (host is announced by 'joined')
      for (const [pid, peer] of r.members) {
        send(peer, { t: 'peer_in', id: id });
        if (pid !== 1) send(ws, { t: 'peer_in', id: pid });
      }
      r.members.set(id, ws);

    } else if (m.t === 'data') {
      const r = rooms.get(ws.room);
      if (!r) return;
      // to = 0 : everyone else, to > 0 : only that player, to < 0 : everyone except that player
      const to = Number(m.to) || 0;
      const pkt = JSON.stringify({ t: 'data', from: ws.pid, d: m.d, c: m.c, m: m.m });
      for (const [pid, peer] of r.members) {
        if (pid === ws.pid) continue;
        if (to > 0 && pid !== to) continue;
        if (to < 0 && pid === -to) continue;
        if (peer.readyState === 1) peer.send(pkt);
      }
    }
  });

  ws.on('close', () => {
    const r = rooms.get(ws.room);
    if (!r) return;
    if (ws.pid === 1) {
      // host left: room is over
      for (const [pid, peer] of r.members) {
        if (pid !== 1) send(peer, { t: 'host_left' });
      }
      rooms.delete(ws.room);
    } else {
      r.members.delete(ws.pid);
      for (const peer of r.members.values()) send(peer, { t: 'peer_out', id: ws.pid });
    }
  });
});

// drop dead connections + keep the connection alive through the proxy
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.alive) return ws.terminate();
    ws.alive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => console.log('relay listening on ' + PORT));
