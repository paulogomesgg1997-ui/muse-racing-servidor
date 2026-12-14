'use strict';

/**
 * Muse Racing - servidor de corrida rápida multiplayer
 *
 * Um único processo HTTP + WebSocket, pronto para o Render.
 * O Render informa a porta em process.env.PORT; localmente usa 10000.
 *
 * Fluxo:
 * 1. O jogo conecta em wss://SEU-SERVICO.onrender.com
 * 2. O jogo envia: { "type": "join", "name": "Jota Games", "carId": "uno" }
 * 3. O servidor junta de 2 a 6 jogadores e inicia uma contagem de 5 segundos.
 * 4. Durante a corrida, o jogo envia o estado do carro com "type": "state".
 * 5. Ao cruzar a linha de chegada, o jogo envia { "type": "finish", "timeMs": 123456 }.
 */

const http = require('node:http');
const { randomUUID } = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 10000;
const HOST = '0.0.0.0';

const MIN_PLAYERS = 2;
const MAX_PLAYERS = 6;
const COUNTDOWN_MS = 5000;
const MAX_PAYLOAD_BYTES = 16 * 1024;
const MAX_MESSAGES_PER_SECOND = 60;
const HEARTBEAT_MS = 30000;

const players = new Map(); // playerId -> player
const queue = []; // jogadores aguardando uma corrida
const rooms = new Map(); // roomId -> room
let nextRoomNumber = 1;

function now() {
  return Date.now();
}

function cleanText(value, fallback, maxLength) {
  if (typeof value !== 'string') return fallback;
  const cleaned = value.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, maxLength);
  return cleaned || fallback;
}

function cleanNumber(value, fallback = 0) {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

function publicPlayer(player) {
  return {
    id: player.id,
    name: player.name,
    carId: player.carId,
    carName: player.carName,
    color: player.color,
  };
}

function send(player, message) {
  if (!player || player.ws.readyState !== WebSocket.OPEN) return;
  player.ws.send(JSON.stringify(message));
}

function broadcast(room, message, exceptPlayerId = null) {
  for (const player of room.players.values()) {
    if (player.id !== exceptPlayerId) send(player, message);
  }
}

function roomPlayers(room) {
  return [...room.players.values()].map(publicPlayer);
}

function sendQueueStatus() {
  const message = {
    type: 'queue',
    playersWaiting: queue.length,
    minPlayers: MIN_PLAYERS,
    maxPlayers: MAX_PLAYERS,
    serverTime: now(),
  };
  for (const player of queue) send(player, message);
}

function removeFromQueue(player) {
  const index = queue.indexOf(player);
  if (index !== -1) queue.splice(index, 1);
}

function createRoom() {
  const room = {
    id: `corrida-${nextRoomNumber++}`,
    players: new Map(),
    state: 'waiting', // waiting | countdown | racing | finished
    trackId: 1 + Math.floor(Math.random() * 30),
    seed: Math.floor(Math.random() * 2147483647),
    countdownTimer: null,
    startsAt: null,
    results: [],
    finishedIds: new Set(),
    createdAt: now(),
  };
  rooms.set(room.id, room);
  return room;
}

function destroyRoom(room) {
  if (room.countdownTimer) clearTimeout(room.countdownTimer);
  rooms.delete(room.id);
  for (const player of room.players.values()) {
    if (player.roomId === room.id) player.roomId = null;
  }
  room.players.clear();
}

function maybeStartCountdown(room) {
  if (room.state !== 'waiting' || room.players.size < MIN_PLAYERS) return;

  room.state = 'countdown';
  room.startsAt = now() + COUNTDOWN_MS;

  broadcast(room, {
    type: 'countdown',
    roomId: room.id,
    trackId: room.trackId,
    seed: room.seed,
    startsAt: room.startsAt,
    countdownMs: COUNTDOWN_MS,
    players: roomPlayers(room),
    serverTime: now(),
  });

  room.countdownTimer = setTimeout(() => startRace(room), COUNTDOWN_MS);
}

function startRace(room) {
  room.countdownTimer = null;

  // Se alguém saiu durante a contagem e sobrou só um jogador, volta a esperar.
  if (room.players.size < MIN_PLAYERS) {
    room.state = 'waiting';
    room.startsAt = null;
    broadcast(room, {
      type: 'countdown_cancelled',
      roomId: room.id,
      players: roomPlayers(room),
      serverTime: now(),
    });
    fillRoomFromQueue(room);
    return;
  }

  room.state = 'racing';
  broadcast(room, {
    type: 'race_start',
    roomId: room.id,
    trackId: room.trackId,
    seed: room.seed,
    startsAt: room.startsAt,
    players: roomPlayers(room),
    serverTime: now(),
  });
}

function fillRoomFromQueue(room) {
  while (room.state === 'waiting' && room.players.size < MAX_PLAYERS && queue.length > 0) {
    const player = queue.shift();
    if (player.ws.readyState !== WebSocket.OPEN || player.roomId) continue;
    addPlayerToRoom(player, room, false);
  }
  sendQueueStatus();
  maybeStartCountdown(room);
}

function addPlayerToRoom(player, room, announce = true) {
  player.roomId = room.id;
  room.players.set(player.id, player);

  send(player, {
    type: 'joined_room',
    playerId: player.id,
    roomId: room.id,
    trackId: room.trackId,
    seed: room.seed,
    players: roomPlayers(room),
    serverTime: now(),
  });

  if (announce) {
    broadcast(room, {
      type: 'player_joined',
      roomId: room.id,
      player: publicPlayer(player),
      players: roomPlayers(room),
      serverTime: now(),
    }, player.id);
  }

  // Quem entra durante a contagem recebe o horário da largada também.
  if (room.state === 'countdown') {
    send(player, {
      type: 'countdown',
      roomId: room.id,
      trackId: room.trackId,
      seed: room.seed,
      startsAt: room.startsAt,
      countdownMs: Math.max(0, room.startsAt - now()),
      players: roomPlayers(room),
      serverTime: now(),
    });
  }
}

function joinQuickRace(player, message) {
  if (player.roomId || queue.includes(player)) {
    send(player, { type: 'error', code: 'already_joined', message: 'Você já está na corrida rápida.' });
    return;
  }

  player.name = cleanText(message.name, 'Jogador', 24);
  player.carId = cleanText(message.carId, '', 64);
  player.carName = cleanText(message.carName, '', 64);
  player.color = cleanText(message.color, '', 32);

  // Primeiro tenta completar uma sala esperando ou em contagem.
  let room = [...rooms.values()].find(
    (candidate) => (candidate.state === 'waiting' || candidate.state === 'countdown')
      && candidate.players.size < MAX_PLAYERS,
  );

  if (!room && queue.length > 0) {
    room = createRoom();
    fillRoomFromQueue(room);
  }

  if (room && room.players.size < MAX_PLAYERS
      && (room.state === 'waiting' || room.state === 'countdown')) {
    addPlayerToRoom(player, room);
    maybeStartCountdown(room);
    return;
  }

  queue.push(player);
  send(player, {
    type: 'queued',
    playerId: player.id,
    playersWaiting: queue.length,
    minPlayers: MIN_PLAYERS,
    maxPlayers: MAX_PLAYERS,
    serverTime: now(),
  });
  sendQueueStatus();

  // Com dois ou mais na fila, cria a sala imediatamente.
  if (queue.length >= MIN_PLAYERS) {
    room = createRoom();
    fillRoomFromQueue(room);
  }
}

function leaveCurrentRoom(player, reason = 'left') {
  removeFromQueue(player);
  sendQueueStatus();

  if (!player.roomId) return;
  const room = rooms.get(player.roomId);
  player.roomId = null;
  if (!room) return;

  room.players.delete(player.id);
  broadcast(room, {
    type: 'player_left',
    roomId: room.id,
    playerId: player.id,
    reason,
    players: roomPlayers(room),
    serverTime: now(),
  });

  if (room.players.size === 0) {
    destroyRoom(room);
    return;
  }

  if (room.state === 'waiting') {
    fillRoomFromQueue(room);
  } else if (room.state === 'racing') {
    maybeFinishRace(room);
  }
}

function maybeFinishRace(room) {
  if (room.state !== 'racing') return;

  const activePlayers = [...room.players.values()];
  const everyoneFinished = activePlayers.every((player) => room.finishedIds.has(player.id));
  if (!everyoneFinished) return;

  room.state = 'finished';
  broadcast(room, {
    type: 'race_finished',
    roomId: room.id,
    results: room.results,
    serverTime: now(),
  });

  // Libera os jogadores na hora para poderem buscar outra corrida.
  destroyRoom(room);
}

function relayState(player, message) {
  if (!player.roomId) return;
  const room = rooms.get(player.roomId);
  if (!room || room.state !== 'racing') return;

  // Repassa somente campos numéricos conhecidos. Isso evita que um cliente
  // envie objetos enormes ou dados inesperados para os outros jogadores.
  const state = {
    type: 'player_state',
    roomId: room.id,
    playerId: player.id,
    x: cleanNumber(message.x),
    y: cleanNumber(message.y),
    z: cleanNumber(message.z),
    heading: cleanNumber(message.heading),
    speed: cleanNumber(message.speed),
    progress: cleanNumber(message.progress),
    lap: Math.max(1, Math.floor(cleanNumber(message.lap, 1))),
    position: Math.max(0, Math.floor(cleanNumber(message.position))),
    clientTime: cleanNumber(message.clientTime),
    serverTime: now(),
  };

  broadcast(room, state, player.id);
}

function finishRace(player, message) {
  if (!player.roomId) return;
  const room = rooms.get(player.roomId);
  if (!room || room.state !== 'racing' || room.finishedIds.has(player.id)) return;

  room.finishedIds.add(player.id);
  const result = {
    position: room.results.length + 1,
    playerId: player.id,
    name: player.name,
    carId: player.carId,
    timeMs: Math.max(0, Math.floor(cleanNumber(message.timeMs))),
    finishedAt: now(),
  };
  room.results.push(result);

  broadcast(room, {
    type: 'player_finished',
    roomId: room.id,
    result,
    results: room.results,
    serverTime: now(),
  });

  maybeFinishRace(room);
}

function handleMessage(player, raw) {
  const currentSecond = Math.floor(now() / 1000);
  if (player.rateLimitSecond !== currentSecond) {
    player.rateLimitSecond = currentSecond;
    player.messagesThisSecond = 0;
  }
  player.messagesThisSecond += 1;
  if (player.messagesThisSecond > MAX_MESSAGES_PER_SECOND) return;

  let message;
  try {
    message = JSON.parse(raw.toString());
  } catch {
    send(player, { type: 'error', code: 'invalid_json', message: 'Mensagem inválida.' });
    return;
  }

  if (!message || typeof message.type !== 'string') {
    send(player, { type: 'error', code: 'invalid_message', message: 'Mensagem sem tipo.' });
    return;
  }

  switch (message.type) {
    case 'join':
      joinQuickRace(player, message);
      break;
    case 'state':
      relayState(player, message);
      break;
    case 'finish':
      finishRace(player, message);
      break;
    case 'leave':
      leaveCurrentRoom(player);
      send(player, { type: 'left', serverTime: now() });
      break;
    case 'ping':
      send(player, { type: 'pong', clientTime: cleanNumber(message.clientTime), serverTime: now() });
      break;
    default:
      send(player, { type: 'error', code: 'unknown_type', message: `Tipo desconhecido: ${message.type}` });
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    const body = JSON.stringify({
      ok: true,
      service: 'muse-racing-servidor',
      playersOnline: players.size,
      playersWaiting: queue.length,
      rooms: rooms.size,
      serverTime: now(),
    });
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    res.end(body);
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ ok: false, error: 'not_found' }));
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES,
});

wss.on('connection', (ws) => {
  const player = {
    id: randomUUID(),
    ws,
    name: 'Jogador',
    carId: '',
    carName: '',
    color: '',
    roomId: null,
    isAlive: true,
    rateLimitSecond: 0,
    messagesThisSecond: 0,
    connectedAt: now(),
  };

  players.set(player.id, player);

  send(player, {
    type: 'welcome',
    playerId: player.id,
    minPlayers: MIN_PLAYERS,
    maxPlayers: MAX_PLAYERS,
    serverTime: now(),
  });

  ws.on('pong', () => {
    player.isAlive = true;
  });

  ws.on('message', (raw) => handleMessage(player, raw));

  ws.on('close', () => {
    leaveCurrentRoom(player, 'disconnected');
    players.delete(player.id);
  });

  ws.on('error', () => {
    // O evento close faz a limpeza. Não derruba o servidor por um cliente.
  });
});

// Remove conexões mortas (celular sem sinal, aplicativo fechado etc.).
const heartbeat = setInterval(() => {
  for (const player of players.values()) {
    if (!player.isAlive) {
      player.ws.terminate();
      continue;
    }
    player.isAlive = false;
    if (player.ws.readyState === WebSocket.OPEN) player.ws.ping();
  }
}, HEARTBEAT_MS);
heartbeat.unref();

server.listen(PORT, HOST, () => {
  console.log(`Muse Racing servidor ouvindo na porta ${PORT}`);
});

function shutdown(signal) {
  console.log(`Recebido ${signal}; encerrando servidor...`);
  clearInterval(heartbeat);
  for (const player of players.values()) {
    try { player.ws.close(1001, 'Servidor reiniciando'); } catch { /* ignora */ }
  }
  wss.close(() => {
    server.close(() => process.exit(0));
  });
  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
