const WebSocket = require("ws");
const port = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port });

const MAX_PLAYERS = 4;
const rooms = new Map();

function broadcastRoom(code, payload, excludeWs = null) {
  const clients = rooms.get(code);
  if (!clients) return;
  const raw = JSON.stringify(payload);
  for (const client of clients) {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
      client.send(raw);
    }
  }
}

function getRoomRoster(code) {
  const clients = rooms.get(code);
  if (!clients) return [];
  const roster = [];
  for (const client of clients) {
    if (client.readyState === WebSocket.OPEN) {
      roster.push(client.profil || {});
    }
  }
  return roster;
}

wss.on("connection", (ws) => {
  ws.room = null;
  ws.profil = {};

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }

    if (msg.type === "join" && typeof msg.room === "string") {
      const code = msg.room.trim().toUpperCase();
      if (!rooms.has(code)) rooms.set(code, new Set());
      const clients = rooms.get(code);

      // Nettoie les sockets morts avant de vérifier la capacité
      for (const existing of clients) {
        if (existing.readyState !== WebSocket.OPEN) {
          clients.delete(existing);
        }
      }

      // Si le même joueur renvoie join dans la salle, on met à jour son profil sans le bloquer
      const incomingId = msg.profil && msg.profil.id ? String(msg.profil.id) : "";
      if (incomingId) {
        for (const existing of clients) {
          if (existing !== ws && existing.profil && String(existing.profil.id || "") === incomingId) {
            clients.delete(existing);
            existing.terminate();
          }
        }
      }

      if (!clients.has(ws) && clients.size >= MAX_PLAYERS) {
        ws.send(JSON.stringify({ type: "error", message: "Salle pleine" }));
        return;
      }

      ws.room = code;
      ws.profil = msg.profil || {};
      clients.add(ws);

      const roster = getRoomRoster(code);
      ws.send(JSON.stringify({
        type: "joined",
        room: code,
        profil: ws.profil,
        joueurs: roster,
      }));

      broadcastRoom(code, {
        type: "peer_joined",
        room: code,
        profil: ws.profil,
        joueurs: roster,
      }, ws);
      return;
    }

    if (msg.type === "action" && ws.room && rooms.has(ws.room)) {
      if (msg.action === "lobby_etat" || msg.action === "lobby_loadout" || msg.action === "lobby_pret") {
        ws.profil = Object.assign({}, ws.profil, msg.data || {});
      }
      broadcastRoom(ws.room, {
        type: "action",
        action: msg.action,
        data: msg.data || {},
      }, ws);
    }
  });

  ws.on("close", () => {
    if (ws.room && rooms.has(ws.room)) {
      const clients = rooms.get(ws.room);
      clients.delete(ws);
      const roster = getRoomRoster(ws.room);
      broadcastRoom(ws.room, {
        type: "peer_left",
        joueurs: roster,
      });
      if (clients.size === 0) rooms.delete(ws.room);
    }
  });
});

console.log("Relais WebSocket actif sur le port", port);
