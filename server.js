const WebSocket = require("ws");
const port = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port });

const rooms = new Map();

wss.on("connection", (ws) => {
  ws.room = null;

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

      if (clients.size >= 2) {
        ws.send(JSON.stringify({ type: "error", message: "Salle pleine" }));
        return;
      }

      ws.room = code;
      clients.add(ws);

      for (const client of clients) {
        if (client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({
            type: client === ws ? "joined" : "peer_joined",
            profil: msg.profil || {}
          }));
        }
      }
      return;
    }

    if (msg.type === "action" && ws.room && rooms.has(ws.room)) {
      for (const client of rooms.get(ws.room)) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({
            type: "action",
            action: msg.action,
            data: msg.data || {}
          }));
        }
      }
    }
  });

  ws.on("close", () => {
    if (ws.room && rooms.has(ws.room)) {
      const clients = rooms.get(ws.room);
      clients.delete(ws);
      for (const client of clients) {
        if (client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify({ type: "peer_left" }));
        }
      }
      if (clients.size === 0) rooms.delete(ws.room);
    }
  });
});

console.log("Relais WebSocket actif sur le port", port);