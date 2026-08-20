const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(cors());
app.use(express.json({ limit: '50kb' }));
app.use(express.static('public'));

// Estado — último pacote de telemetria recebido por cada piloto
const drivers = new Map();
const RECONNECT_TIMEOUT_MS = 5000;

// ESP8266 envia telemetria aqui
app.post('/api/esp-telemetry', (req, res) => {
  const data = req.body;
  
  if (!data || !data.driverId) {
    return res.status(400).json({ error: 'driverId obrigatorio' });
  }

  const enriched = {
    ...data,
    serverReceivedAt: Date.now(),
    gt7Connected: data.gt7Connected !== false,
  };

  drivers.set(data.driverId, {
    data: enriched,
    lastSeen: Date.now(),
  });

  const message = JSON.stringify({
    type: 'telemetry',
    driverId: data.driverId,
    data: enriched,
  });

  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });

  res.json({ ok: true, received: Date.now() });
});

// Lista de pilotos ativos
app.get('/api/drivers', (req, res) => {
  const now = Date.now();
  const active = [];
  
  drivers.forEach((info, id) => {
    const age = now - info.lastSeen;
    active.push({
      driverId: id,
      driverName: info.data.driverName || id,
      carCode: info.data.carCode,
      trackId: info.data.trackId,
      gt7Connected: info.data.gt7Connected && age < RECONNECT_TIMEOUT_MS,
      lastSeenMs: age,
    });
  });

  res.json({ drivers: active });
});

// Telemetria de um piloto especifico (polling fallback)
app.get('/api/telemetry/:driverId', (req, res) => {
  const info = drivers.get(req.params.driverId);
  if (!info) {
    return res.status(404).json({ error: 'Driver not found' });
  }
  const age = Date.now() - info.lastSeen;
  res.json({
    ...info.data,
    gt7Connected: info.data.gt7Connected && age < RECONNECT_TIMEOUT_MS,
    staleMs: age,
  });
});

// WebSocket: conexao de browsers
wss.on('connection', (ws, req) => {
  console.log('[WS] Client conectado:', req.socket.remoteAddress);

  const now = Date.now();
  const snapshot = [];
  drivers.forEach((info, id) => {
    snapshot.push({
      driverId: id,
      data: {
        ...info.data,
        gt7Connected: info.data.gt7Connected && (now - info.lastSeen) < RECONNECT_TIMEOUT_MS,
      },
    });
  });

  ws.send(JSON.stringify({ type: 'snapshot', drivers: snapshot }));

  ws.on('close', () => {
    console.log('[WS] Client desconectado');
  });

  ws.on('error', (err) => {
    console.log('[WS] Erro:', err.message);
  });
});

// Limpa pilotos inativos
setInterval(() => {
  const now = Date.now();
  let removed = 0;
  drivers.forEach((info, id) => {
    if (now - info.lastSeen > 60000) {
      drivers.delete(id);
      removed++;
    }
  });
  if (removed > 0) {
    console.log(`[CLEANUP] Removidos ${removed} pilotos inativos`);
  }
}, 30000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`GT7 Telemetry Server rodando na porta ${PORT}`);
  console.log(`ESP endpoint: POST http://localhost:${PORT}/api/esp-telemetry`);
  console.log(`Dashboard:    http://localhost:${PORT}/`);
});
