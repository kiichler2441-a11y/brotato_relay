import crypto from "crypto";
import { WebSocketServer } from "ws";

const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT });

// Map<roomCode, Map<clientId, WebSocket>>
const rooms = new Map();

wss.on("connection", (ws) => {
  const clientId = crypto.randomInt(100000, 999999);
  let currentRoom = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "join" && typeof msg.room === "string") {
      currentRoom = msg.room.trim().toUpperCase();
      if (!currentRoom) return;

      if (!rooms.has(currentRoom)) {
        rooms.set(currentRoom, new Map());
      }
      const roomPeers = rooms.get(currentRoom);
      const isHost = roomPeers.size === 0;
      roomPeers.set(clientId, ws);

      ws.send(JSON.stringify({
        type: "joined",
        room: currentRoom,
        id: clientId,
        is_host: isHost
      }));
      return;
    }

    if (msg.type === "relay" && currentRoom && rooms.has(currentRoom)) {
      const peers = rooms.get(currentRoom);
      const outgoing = JSON.stringify({
        type: "relay",
        data: msg.data ?? {}
      });

      for (const [peerId, peerWs] of peers.entries()) {
        if (peerId !== clientId && peerWs.readyState === peerWs.OPEN) {
          peerWs.send(outgoing);
        }
      }
    }
  });

  ws.on("close", () => {
    if (currentRoom && rooms.has(currentRoom)) {
      const peers = rooms.get(currentRoom);
      peers.delete(clientId);

      for (const [, peerWs] of peers.entries()) {
        if (peerWs.readyState === peerWs.OPEN) {
          peerWs.send(JSON.stringify({
            type: "peer_left",
            id: clientId
          }));
        }
      }

      if (peers.size === 0) {
        rooms.delete(currentRoom);
      }
    }
  });
});

console.log(`Relay server listening on ws://localhost:${PORT}`);