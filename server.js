'use strict';

/**
 * Muse Racing - servidor de corrida rápida multiplayer
 *
 * Um único processo HTTP + WebSocket, pronto para o Render.
 * O Render informa a porta em process.env.PORT; localmente usa 10000.
 *
 * Fluxo (protocolo do cliente Muse Racing 3.6):
 * 1. O jogo conecta em wss://SEU-SERVICO.onrender.com e envia "hello" + "ping".
 * 2. O jogo envia: { "type": "queue_join", "name": "Jota Games", "carIdx": 0,
 *    "carName": "...", "topKmh": 200, "maxPlayers": 2, "laps": 2 }
 *    (o servidor ignora maxPlayers do cliente: é sempre 1 contra 1)
 * 3. O servidor responde "queue_update" (needed: 2) e, com exatamente
 *    2 jogadores, "match_found"
 *    (roomId, youId, trackIdx 0-29, laps, startInMs, players[{id,name,carIdx}]).
 * 4. Durante a corrida, o jogo envia "state" {total, offset, speed, time, lap}
 *    e o servidor repassa como "player_state" {id, total, offset, speed}.
 * 5. Ao terminar, o jogo envia { "type": "finish", "time": 123.45, "total": 9999 }
 *    e o servidor responde "player_finished" {id, time, place}.
 * Também aceita os nomes antigos: join, leave, state{x,y,z}, finish{timeMs}.
 */

const http = require('node:http');
const { randomUUID } = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 10000;
const HOST = '0.0.0.0';

// Corrida rápida é 1 contra 1: larga com 2 e nunca passa de 2 por sala.
// Quem procurar depois fica na fila para a próxima dupla.
const MIN_PLAYERS = 2;
const MAX_PLAYERS = 2;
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
    carIdx: player.carIdx,
    carName: player.carName,
    topKmh: player.topKmh,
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
    type: 'queue_update',
    count: queue.length,
    needed: MIN_PLAYERS,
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

function createRoom(laps = 2) {
  const room = {
    id: `corrida-${nextRoomNumber++}`,
    players: new Map(),
    state: 'waiting', // waiting | countdown | racing | finished
    trackIdx: Math.floor(Math.random() * 30),
    laps: Math.min(5, Math.max(1, Math.floor(cleanNumber(laps, 2)) || 2)),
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

function broadcastMatchFound(room, startInMs) {
  for (const player of room.players.values()) {
    send(player, {
      type: 'match_found',
      roomId: room.id,
      youId: player.id,
      trackIdx: room.trackIdx,
      trackId: room.trackIdx + 1,
      laps: room.laps,
      seed: room.seed,
      startInMs: Math.max(0, Math.floor(startInMs)),
      startsAt: room.startsAt,
      players: roomPlayers(room),
      serverTime: now(),
    });
  }
}

function maybeStartCountdown(room) {
  if (room.state !== 'waiting' || room.players.size < MIN_PLAYERS) return;

  room.state = 'countdown';
  room.startsAt = now() + COUNTDOWN_MS;

  broadcastMatchFound(room, COUNTDOWN_MS);

  room.countdownTimer = setTimeout(() => startRace(room), COUNTDOWN_MS);
}

function startRace(room) {
  room.countdownTimer = null;

  // Se alguém saiu durante a contagem, quem ficou já está no lobby com o
  // cronômetro de largada rodando no cliente: a corrida larga mesmo assim.
  if (room.players.size === 0) {
    destroyRoom(room);
    return;
  }

  room.state = 'racing';
  broadcast(room, {
    type: 'race_start',
    roomId: room.id,
    trackId: room.trackIdx + 1,
    trackIdx: room.trackIdx,
    laps: room.laps,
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
    trackId: room.trackIdx + 1,
    trackIdx: room.trackIdx,
    laps: room.laps,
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

  // Quem entra durante a contagem entra na grade: reenvia o match_found
  // para todos com a lista atualizada e o tempo restante (sem esticar).
  if (room.state === 'countdown') {
    broadcastMatchFound(room, Math.max(0, room.startsAt - now()));
  }
}

function applyPlayerInfo(player, message) {
  player.name = cleanText(message.name, player.name || 'Jogador', 24);
  player.carId = cleanText(message.carId, player.carId || '', 64);
  player.carIdx = Math.min(500, Math.max(0, Math.floor(cleanNumber(message.carIdx, player.carIdx || 0))));
  player.carName = cleanText(message.carName, player.carName || '', 64);
  player.topKmh = Math.min(600, Math.max(0, cleanNumber(message.topKmh, player.topKmh || 0)));
  player.color = cleanText(message.color, player.color || '', 32);
}

function joinQuickRace(player, message) {
  applyPlayerInfo(player, message);
  const laps = Math.min(5, Math.max(1, Math.floor(cleanNumber(message.laps, 2)) || 2));

  // queue_join repetido não é erro: só ressincroniza o cliente.
  if (queue.includes(player)) {
    sendQueueStatus();
    return;
  }
  if (player.roomId) {
    const room = rooms.get(player.roomId);
    if (room && room.state === 'countdown') {
      broadcastMatchFound(room, Math.max(0, room.startsAt - now()));
    }
    return;
  }

  // Primeiro tenta completar uma sala esperando ou em contagem.
  let room = [...rooms.values()].find(
    (candidate) => (candidate.state === 'waiting' || candidate.state === 'countdown')
      && candidate.players.size < MAX_PLAYERS,
  );

  if (!room && queue.length > 0) {
    room = createRoom(laps);
    fillRoomFromQueue(room);
  }

  if (room && room.players.size < MAX_PLAYERS
      && (room.state === 'waiting' || room.state === 'countdown')) {
    addPlayerToRoom(player, room);
    maybeStartCountdown(room);
    return;
  }

  queue.push(player);
  sendQueueStatus();

  // Com dois ou mais na fila, cria a sala imediatamente.
  if (queue.length >= MIN_PLAYERS) {
    room = createRoom(laps);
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
    id: player.id,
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
  if (!room || (room.state !== 'racing' && room.state !== 'countdown')) return;

  // Repassa somente campos numéricos conhecidos. Isso evita que um cliente
  // envie objetos enormes ou dados inesperados para os outros jogadores.
  const state = {
    type: 'player_state',
    roomId: room.id,
    id: player.id,
    playerId: player.id,
    total: cleanNumber(message.total),
    offset: Math.min(0.9, Math.max(-0.9, cleanNumber(message.offset))),
    speed: cleanNumber(message.speed),
    time: cleanNumber(message.time),
    x: cleanNumber(message.x),
    y: cleanNumber(message.y),
    z: cleanNumber(message.z),
    heading: cleanNumber(message.heading),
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
  // Cliente atual manda time em segundos; cliente antigo mandava timeMs.
  const timeSeconds = message.time != null
    ? Math.max(0, cleanNumber(message.time))
    : Math.max(0, cleanNumber(message.timeMs)) / 1000;
  const result = {
    place: room.results.length + 1,
    position: room.results.length + 1,
    id: player.id,
    playerId: player.id,
    name: player.name,
    carId: player.carId,
    carIdx: player.carIdx,
    time: timeSeconds,
    timeMs: Math.round(timeSeconds * 1000),
    total: cleanNumber(message.total),
    finishedAt: now(),
  };
  room.results.push(result);

  broadcast(room, {
    type: 'player_finished',
    roomId: room.id,
    id: player.id,
    playerId: player.id,
    time: result.time,
    place: result.place,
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
    case 'hello':
      applyPlayerInfo(player, message);
      send(player, {
        type: 'welcome',
        id: player.id,
        playerId: player.id,
        minPlayers: MIN_PLAYERS,
        maxPlayers: MAX_PLAYERS,
        serverTime: now(),
      });
      break;
    case 'queue_join':
    case 'join':
      joinQuickRace(player, message);
      break;
    case 'state':
      relayState(player, message);
      break;
    case 'finish':
      finishRace(player, message);
      break;
    case 'queue_leave':
    case 'leave_race':
    case 'leave':
      leaveCurrentRoom(player);
      send(player, { type: 'left', serverTime: now() });
      break;
    case 'ping':
      send(player, {
        type: 'pong',
        t: cleanNumber(message.t, cleanNumber(message.clientTime)),
        clientTime: cleanNumber(message.clientTime, cleanNumber(message.t)),
        serverTime: now(),
      });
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
    carIdx: 0,
    carName: '',
    topKmh: 0,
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
    id: player.id,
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
