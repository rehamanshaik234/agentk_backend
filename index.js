const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;

// In-memory store of latest seeder locations keyed by sessionId (default: 'default')
const sessions = new Map();

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(
      JSON.stringify({
        status: 'ok',
        activeSessions: sessions.size,
        clients: wss.clients.size,
        timestamp: Date.now(),
      })
    );
    return;
  }

  if (req.url?.startsWith('/api/session')) {
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const sessionId = url.searchParams.get('sessionId') || 'default';
    const data = sessions.get(sessionId) || null;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ sessionId, data }));
    return;
  }

  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('AgentK Live Tracking WebSocket Server is running.\n');
});

const wss = new WebSocketServer({ server });

function broadcastToViewers(sessionId, payload) {
  const message = JSON.stringify(payload);
  for (const client of wss.clients) {
    if (
      client.readyState === WebSocket.OPEN &&
      client.role === 'viewer' &&
      (client.sessionId === sessionId || !client.sessionId)
    ) {
      client.send(message);
    }
  }
}

wss.on('connection', (ws, req) => {
  const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const role = reqUrl.searchParams.get('role') || 'viewer';
  const sessionId = reqUrl.searchParams.get('sessionId') || 'default';

  ws.role = role;
  ws.sessionId = sessionId;
  ws.isAlive = true;

  console.log(`[WS] Connected: role=${role}, sessionId=${sessionId}`);

  // Send latest cached seeder position immediately to newly connected viewers
  if (role === 'viewer' && sessions.has(sessionId)) {
    ws.send(
      JSON.stringify({
        type: 'location_update',
        sessionId,
        ...sessions.get(sessionId),
      })
    );
  }

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      ws.send(JSON.stringify({ type: 'error', message: 'Invalid JSON payload' }));
      return;
    }

    const msgSessionId = msg.sessionId || ws.sessionId || 'default';

    if (msg.type === 'register') {
      ws.role = msg.role || ws.role;
      ws.sessionId = msgSessionId;
      if (ws.role === 'viewer' && sessions.has(msgSessionId)) {
        ws.send(
          JSON.stringify({
            type: 'location_update',
            sessionId: msgSessionId,
            ...sessions.get(msgSessionId),
          })
        );
      }
      return;
    }

    if (msg.type === 'location_update') {
      const lat = Number(msg.lat);
      const lng = Number(msg.lng);
      if (!Number.isFinite(lat) || !Number.isFinite(lng)) {
        ws.send(JSON.stringify({ type: 'error', message: 'Invalid lat/lng coordinates' }));
        return;
      }

      const locationData = {
        lat,
        lng,
        accuracy: Number.isFinite(Number(msg.accuracy)) ? Number(msg.accuracy) : null,
        speed: Number.isFinite(Number(msg.speed)) ? Number(msg.speed) : null,
        heading: Number.isFinite(Number(msg.heading)) ? Number(msg.heading) : null,
        isTracking: msg.isTracking !== false,
        seederName: msg.seederName || 'AgentK Seeder',
        updatedAt: msg.updatedAt || Date.now(),
      };

      sessions.set(msgSessionId, locationData);
      broadcastToViewers(msgSessionId, {
        type: 'location_update',
        sessionId: msgSessionId,
        ...locationData,
      });
      return;
    }

    if (msg.type === 'tracking_stopped') {
      const prev = sessions.get(msgSessionId) || {};
      const stoppedData = {
        ...prev,
        isTracking: false,
        updatedAt: Date.now(),
      };
      sessions.set(msgSessionId, stoppedData);
      broadcastToViewers(msgSessionId, {
        type: 'tracking_stopped',
        sessionId: msgSessionId,
        ...stoppedData,
      });
    }
  });

  ws.on('close', () => {
    console.log(`[WS] Disconnected: role=${ws.role}, sessionId=${ws.sessionId}`);
  });
});

// Heartbeat interval to clean up dead connections
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

if (typeof heartbeat.unref === 'function') {
  heartbeat.unref();
}

wss.on('close', () => {
  clearInterval(heartbeat);
});

if (require.main === module) {
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`AgentK WebSocket Backend listening on http://0.0.0.0:${PORT}`);
  });
}

module.exports = server;
