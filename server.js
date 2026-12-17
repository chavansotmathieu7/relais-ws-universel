const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;
const HEARTBEAT_MS = 25_000;      // Garde les connexions JDR actives
const HOST_GRACE_MS = 45_000;     // 45 s de tolérance si l'hôte quitte l'écran (mobile)
const MAX_PAYLOAD = 2 * 1024 * 1024; // 2 Mo max par message (protège la RAM gratuite)
const MAX_ROOMS = 500;

// Stockage en mémoire vive : Map<roomId, Room>
const rooms = new Map();

function sanitizeRoomId(raw) {
  return String(raw || '')
    .trim()
    .replace(/[^a-zA-Z0-9_-]/g, '')
    .slice(0, 48);
}

function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function broadcast(room, obj, excludeId = null) {
  const serialized = JSON.stringify(obj);
  for (const [id, client] of room.clients.entries()) {
    if (id !== excludeId && client.readyState === WebSocket.OPEN) {
      client.send(serialized);
    }
  }
}

function closeRoom(room, reasonType) {
  if (room.hostGraceTimer) {
    clearTimeout(room.hostGraceTimer);
    room.hostGraceTimer = null;
  }
  if (reasonType) {
    broadcast(room, { type: reasonType });
  }
  for (const client of room.clients.values()) {
    client.roomId = null;
  }
  room.clients.clear();
  rooms.delete(room.id);
}

function leaveRoom(ws, explicit = false) {
  if (!ws.roomId) return;
  const roomId = ws.roomId;
  ws.roomId = null;

  const room = rooms.get(roomId);
  if (!room) return;

  const wasHost = room.hostId === ws.clientId;
  room.clients.delete(ws.clientId);

  if (wasHost) {
    if (explicit) {
      closeRoom(room, 'host-left');
    } else {
      // Déconnexion réseau ou changement d'app sur téléphone : on laisse 45 s
      room.hostId = null;
      broadcast(room, { type: 'host-disconnected', graceMs: HOST_GRACE_MS });
      if (room.hostGraceTimer) clearTimeout(room.hostGraceTimer);
      room.hostGraceTimer = setTimeout(() => {
        if (rooms.get(roomId) === room && room.hostId === null) {
          closeRoom(room, 'host-left');
        }
      }, HOST_GRACE_MS);
    }
    return;
  }

  broadcast(room, { type: 'peer-left', peerId: ws.clientId });

  if (room.clients.size === 0 && room.hostId === null && !room.hostGraceTimer) {
    rooms.delete(roomId);
  }
}

// Serveur HTTP minimal (requis par Render + permet de réveiller le serveur via fetch)
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const pathname = (req.url || '/').split('?')[0];
  if (pathname === '/' || pathname === '/health') {
    let totalClients = 0;
    for (const room of rooms.values()) {
      totalClients += room.clients.size;
    }
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({
      ok: true,
      status: 'online',
      rooms: rooms.size,
      clients: totalClients,
      uptimeSec: Math.floor(process.uptime())
    }));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'not-found' }));
});

// perMessageDeflate: false pour réduire la latence sur les petits paquets (Pong) et la RAM
const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD,
  perMessageDeflate: false
});

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.clientId = crypto.randomBytes(6).toString('hex');
  ws.roomId = null;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg !== 'object') return;

    // 1) Ping applicatif pour mesurer la vraie latence (RTT)
    if (msg.type === 'ping') {
      safeSend(ws, { type: 'pong', t: msg.t });
      return;
    }

    // 2) Création (ou reprise par l'hôte) d'un salon
    if (msg.type === 'create') {
      const roomId = sanitizeRoomId(msg.room);
      if (!roomId) {
        safeSend(ws, { type: 'error', code: 'invalid-room', message: 'Code de salon invalide.' });
        return;
      }

      const existing = rooms.get(roomId);
      if (existing) {
        // Reprise de session si l'hôte revient avec la bonne clé secrète
        if (typeof msg.hostKey === 'string' && msg.hostKey === existing.hostKey) {
          leaveRoom(ws, true);
          if (existing.hostGraceTimer) {
            clearTimeout(existing.hostGraceTimer);
            existing.hostGraceTimer = null;
          }
          existing.hostId = ws.clientId;
          existing.clients.set(ws.clientId, ws);
          ws.roomId = roomId;

          const peers = [...existing.clients.keys()].filter((id) => id !== ws.clientId);
          safeSend(ws, {
            type: 'created',
            room: roomId,
            clientId: ws.clientId,
            hostKey: existing.hostKey,
            resumed: true,
            peers
          });
          broadcast(existing, { type: 'host-resumed', hostId: ws.clientId }, ws.clientId);
          return;
        }

        safeSend(ws, { type: 'error', code: 'room-exists', message: 'Ce code de salon est déjà pris.' });
        return;
      }

      if (rooms.size >= MAX_ROOMS) {
        safeSend(ws, { type: 'error', code: 'server-busy', message: 'Limite de salons atteinte.' });
        return;
      }

      leaveRoom(ws, true);
      const parsedMax = parseInt(msg.maxPlayers, 10);
      const maxPlayers = Number.isFinite(parsedMax) ? Math.min(Math.max(parsedMax, 2), 32) : 16;
      const hostKey = crypto.randomBytes(8).toString('hex');

      const room = {
        id: roomId,
        hostId: ws.clientId,
        hostKey,
        hostGraceTimer: null,
        maxPlayers,
        clients: new Map([[ws.clientId, ws]]),
        createdAt: Date.now()
      };

      rooms.set(roomId, room);
      ws.roomId = roomId;

      safeSend(ws, {
        type: 'created',
        room: roomId,
        clientId: ws.clientId,
        hostKey,
        resumed: false,
        peers: []
      });
      return;
    }

    // 3) Rejoindre un salon existant
    if (msg.type === 'join') {
      const roomId = sanitizeRoomId(msg.room);
      const room = rooms.get(roomId);
      if (!room) {
        safeSend(ws, { type: 'error', code: 'room-not-found', message: 'Salon introuvable ou fermé.' });
        return;
      }

      const reservedForHost = room.hostId === null ? 1 : 0;
      if (room.clients.size + reservedForHost >= room.maxPlayers) {
        safeSend(ws, { type: 'error', code: 'room-full', message: 'Ce salon est complet.' });
        return;
      }

      leaveRoom(ws, true);
      ws.roomId = roomId;
      room.clients.set(ws.clientId, ws);

      const peers = [...room.clients.keys()].filter((id) => id !== ws.clientId);
      safeSend(ws, {
        type: 'joined',
        room: roomId,
        clientId: ws.clientId,
        hostId: room.hostId,
        hostOnline: room.hostId !== null,
        peers
      });

      const name = typeof msg.name === 'string' ? msg.name.slice(0, 24) : '';
      broadcast(room, { type: 'peer-joined', peerId: ws.clientId, name }, ws.clientId);
      return;
    }

    // 4) Relais de données (ciblé vers "host" / un peerId, ou diffusé à tout le salon)
    if (msg.type === 'data') {
      const room = rooms.get(ws.roomId);
      if (!room) return;

      const packet = {
        type: 'data',
        from: ws.clientId,
        payload: msg.payload
      };

      if (msg.to) {
        const targetId = msg.to === 'host' ? room.hostId : String(msg.to);
        const target = room.clients.get(targetId);
        safeSend(target, packet);
      } else {
        broadcast(room, packet, ws.clientId);
      }
      return;
    }

    // 5) Quitter proprement le salon
    if (msg.type === 'leave') {
      leaveRoom(ws, true);
    }
  });

  ws.on('close', () => leaveRoom(ws, false));
  ws.on('error', () => leaveRoom(ws, false));
});

// Vérification périodique des connexions fantômes
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_MS);

wss.on('close', () => {
  clearInterval(heartbeat);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Relais WebSocket universel actif sur le port ${PORT}`);
});

// Arrêt propre lors d'un redémarrage Render
process.on('SIGTERM', () => {
  clearInterval(heartbeat);
  wss.close();
  server.close(() => process.exit(0));
});
