// Сервер мультиплеера «Горила Тэк»: комнаты, позиции, чат, режим монстра
const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC = "PUBLIC";
const MONSTER = "MONSTER";
const MAX_PLAYERS = 10;
const ROUND_MS = 120000;   // длительность раунда догонялок: 2 минуты
const SERVER_VERSION = 2;   // новая версия с чатом и монстром

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("gorilla server ok");
});
const wss = new WebSocketServer({ server });

// code -> { isPrivate, hash, monster, monsterId, players: Map(id -> { ws }) }
const rooms = new Map();
function newRoom(isPrivate, hash, monster) {
  return { isPrivate, hash, monster, monsterId: null, players: new Map(), lost: new Map(), timer: null };
}
rooms.set(PUBLIC, newRoom(false, null, false));
rooms.set(MONSTER, newRoom(false, null, true));

// Публичные .glb: хранятся в памяти, пропадают при перезапуске сервера
const MAX_FILES = 6;
const publicFiles = new Map();   // id -> { kind, name, data, size }
let nextFileId = 1;

let nextId = 1;
const hashOf = s => crypto.createHash("sha256").update(s).digest("hex");
const makeCode = () => Math.random().toString(36).slice(2, 8).toUpperCase();

function send(ws, msg) {
  if (ws.readyState === 1) ws.send(JSON.stringify(msg));
}
function broadcast(room, msg, exceptId) {
  for (const [id, p] of room.players) {
    if (id !== exceptId) send(p.ws, msg);
  }
}

// Раунд: 2 минуты. В конце все руки возвращаются и выбирается новый водящий
function startRound(room) {
  clearTimeout(room.timer);
  room.timer = setTimeout(() => endRound(room), ROUND_MS);
  broadcast(room, { type: "round_start", ms: ROUND_MS });
}

function endRound(room) {
  room.timer = null;
  broadcast(room, { type: "round_end" });
  room.lost.clear();
  broadcast(room, { type: "arms_reset" });
  if (room.monsterId !== null) {
    const old = room.monsterId;
    room.monsterId = null;
    broadcast(room, { type: "role", id: old, monster: false });
  }
  ensureMonster(room);
}

// В комнате догонялок назначает водящего случайно, если его нет
function ensureMonster(room) {
  if (!room.monster) return;
  if (room.players.size < 2) {
    clearTimeout(room.timer);
    room.timer = null;
    if (room.monsterId !== null) {
      const old = room.monsterId;
      room.monsterId = null;
      broadcast(room, { type: "role", id: old, monster: false });
    }
    return;
  }
  if (room.monsterId === null || !room.players.has(room.monsterId)) {
    const ids = [...room.players.keys()];
    room.monsterId = ids[Math.floor(Math.random() * ids.length)];
    broadcast(room, { type: "role", id: room.monsterId, monster: true });
    if (!room.timer) startRound(room);
  }
}

function leaveRoom(ws) {
  if (!ws.room) return;
  const room = rooms.get(ws.room);
  if (room) {
    room.players.delete(ws.id);
    broadcast(room, { type: "left", id: ws.id });
    if (room.monsterId === ws.id) room.monsterId = null;
    room.lost.delete(ws.id);
    ensureMonster(room);
    if (room.players.size === 0 && ws.room !== PUBLIC && ws.room !== MONSTER) rooms.delete(ws.room);
  }
  ws.room = null;
}

function joinRoom(ws, code, password, name, color) {
  const room = rooms.get(code);
  if (!room) return send(ws, { type: "error", text: "Комната не найдена" });
  if (room.isPrivate && room.hash !== hashOf(password || "")) {
    return send(ws, { type: "error", text: "Неверный пароль" });
  }
  if (room.players.size >= MAX_PLAYERS) {
    return send(ws, { type: "error", text: "Комната заполнена" });
  }
  leaveRoom(ws);
  ws.room = code;
  ws.name = String(name || "Горила").slice(0, 16);
  ws.color = Number.isInteger(color) ? color : 0x1a1a1c;
  room.players.set(ws.id, { ws });

  const others = [...room.players]
    .filter(([id]) => id !== ws.id)
    .map(([id, p]) => ({ id, name: p.ws.name, color: p.ws.color }));
  send(ws, { type: "joined", code, id: ws.id, players: others, monsterRoom: room.monster });
  broadcast(room, { type: "joined_player", id: ws.id, name: ws.name, color: ws.color }, ws.id);
  ensureMonster(room);
}

wss.on("connection", ws => {
  ws.id = nextId++;
  ws.room = null;
  send(ws, { type: "hello", version: SERVER_VERSION });

  ws.on("message", raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === "create") {
      const code = makeCode();
      const password = String(m.password || "");
      rooms.set(code, newRoom(password.length > 0, password.length > 0 ? hashOf(password) : null, false));
      return joinRoom(ws, code, password, m.name, m.color);
    }

    if (m.type === "join") {
      const code = String(m.code || PUBLIC).toUpperCase();
      return joinRoom(ws, code, m.password, m.name, m.color);
    }

    if (m.type === "publish") {
      const data = String(m.data || "");
      if (!data || data.length > 21000000) return send(ws, { type: "error", text: "Файл слишком большой" });
      const id = nextFileId++;
      publicFiles.set(id, {
        kind: m.kind === "char" ? "char" : "map",
        name: String(m.name || "file").slice(0, 40),
        data,
        size: Math.floor(data.length * 0.75)
      });
      if (publicFiles.size > MAX_FILES) publicFiles.delete(publicFiles.keys().next().value);
      return send(ws, { type: "published", id });
    }

    if (m.type === "list_files") {
      const list = [...publicFiles].map(([id, f]) => ({ id, kind: f.kind, name: f.name, size: f.size }));
      return send(ws, { type: "files", list });
    }

    if (m.type === "get_file") {
      const f = publicFiles.get(Number(m.id));
      if (!f) return send(ws, { type: "error", text: "Файл не найден, возможно сервер перезапускался" });
      return send(ws, { type: "file", id: Number(m.id), kind: f.kind, name: f.name, data: f.data });
    }

    if (!ws.room) return;
    const room = rooms.get(ws.room);
    if (!room) return;

    if (m.type === "state") {
      broadcast(room, {
        type: "state",
        id: ws.id,
        x: Number(m.x) || 0,
        y: Number(m.y) || 0,
        z: Number(m.z) || 0,
        yaw: Number(m.yaw) || 0,
        color: ws.color
      }, ws.id);
      return;
    }

    if (m.type === "hit") {
      // Удар ножом: отрезается одна случайная рука, которой ещё нет
      if (!room.monster || room.monsterId !== ws.id || !room.players.has(m.id)) return;
      const cur = room.lost.get(m.id) || "";
      const free = ["L", "R"].filter(x => !cur.includes(x));
      if (!free.length) return;
      const side = free[Math.floor(Math.random() * free.length)];
      room.lost.set(m.id, cur + side);
      broadcast(room, { type: "arm", id: m.id, side });
      broadcast(room, { type: "chat", name: "СИСТЕМА", text: ws.name + " отрезал " + (side === "L" ? "левую" : "правую") + " руку у " + room.players.get(m.id).ws.name });
      return;
    }

    if (m.type === "caught") {
      // Монстр поймал игрока: роль переходит к нему
      if (!room.monster || room.monsterId !== ws.id || !room.players.has(m.id)) return;
      room.monsterId = m.id;
      broadcast(room, { type: "role", id: m.id, monster: true });
      broadcast(room, { type: "role", id: ws.id, monster: false });
      broadcast(room, { type: "chat", name: "СИСТЕМА", text: ws.name + " поймал " + room.players.get(m.id).ws.name });
      return;
    }

    if (m.type === "chat") {
      const text = String(m.text || "").slice(0, 120).trim();
      if (!text) return;
      broadcast(room, { type: "chat", name: ws.name, text });
      return;
    }
  });

  ws.on("close", () => leaveRoom(ws));
});

server.listen(PORT, () => console.log("Server started on port " + PORT));
