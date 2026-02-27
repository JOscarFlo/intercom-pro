const express = require('express');
const { WebSocketServer } = require('ws');
const { v4: uuidv4 } = require('uuid');
const http = require('http');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Serve static files
app.use(express.static(path.join(__dirname, 'public')));

// Store connected clients
// { id, ws, name, role, roomId }
const clients = new Map();
const rooms = new Map(); // roomId -> { adminId, name, clients: Set }

// Admin secret (simple for now)
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || 'admin123';

function broadcast(roomId, message, excludeId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  room.clients.forEach(clientId => {
    if (clientId === excludeId) return;
    const client = clients.get(clientId);
    if (client && client.ws.readyState === 1) {
      client.ws.send(JSON.stringify(message));
    }
  });
}

function sendTo(clientId, message) {
  const client = clients.get(clientId);
  if (client && client.ws.readyState === 1) {
    client.ws.send(JSON.stringify(message));
  }
}

function getRoomInfo(roomId) {
  const room = rooms.get(roomId);
  if (!room) return null;
  const members = [];
  room.clients.forEach(clientId => {
    const c = clients.get(clientId);
    if (c) members.push({ id: clientId, name: c.name, role: c.role });
  });
  return { roomId, name: room.name, members };
}

wss.on('connection', (ws) => {
  const clientId = uuidv4();
  
  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }

    switch (msg.type) {

      case 'create_room': {
        // Admin creates a room
        if (msg.adminToken !== ADMIN_TOKEN) {
          ws.send(JSON.stringify({ type: 'error', message: 'Token inválido' }));
          return;
        }
        const roomId = uuidv4().slice(0, 8).toUpperCase();
        rooms.set(roomId, { adminId: clientId, name: msg.roomName || 'Producción', clients: new Set([clientId]) });
        clients.set(clientId, { id: clientId, ws, name: msg.name || 'Admin', role: 'admin', roomId });
        ws.send(JSON.stringify({ type: 'room_created', roomId, clientId, roomInfo: getRoomInfo(roomId) }));
        break;
      }

      case 'join_room': {
        const room = rooms.get(msg.roomId);
        if (!room) {
          ws.send(JSON.stringify({ type: 'error', message: 'Sala no encontrada' }));
          return;
        }
        room.clients.add(clientId);
        clients.set(clientId, { id: clientId, ws, name: msg.name || 'Participante', role: 'participant', roomId: msg.roomId });
        
        ws.send(JSON.stringify({ type: 'joined', clientId, roomInfo: getRoomInfo(msg.roomId) }));
        
        // Notify everyone
        broadcast(msg.roomId, { type: 'member_joined', clientId, name: msg.name, roomInfo: getRoomInfo(msg.roomId) }, clientId);
        break;
      }

      case 'chat_message': {
        const client = clients.get(clientId);
        if (!client) return;
        const chatMsg = {
          type: 'chat_message',
          from: clientId,
          fromName: client.name,
          role: client.role,
          message: msg.message,
          timestamp: Date.now(),
          private: msg.toId ? true : false,
          toName: msg.toId ? clients.get(msg.toId)?.name : null
        };
        if (msg.toId) {
          // Private message (to admin or from admin to one)
          sendTo(msg.toId, chatMsg);
          ws.send(JSON.stringify({ ...chatMsg, selfSent: true }));
        } else {
          broadcast(client.roomId, chatMsg);
        }
        break;
      }

      // WebRTC signaling
      case 'offer':
      case 'answer':
      case 'ice_candidate': {
        const client = clients.get(clientId);
        if (!client) return;
        const payload = { ...msg, fromId: clientId, fromName: client.name };
        if (msg.toId) {
          sendTo(msg.toId, payload);
        } else {
          // Broadcast signaling to all in room
          broadcast(client.roomId, payload, clientId);
        }
        break;
      }

      case 'audio_broadcast': {
        // Audio data chunk broadcast
        const client = clients.get(clientId);
        if (!client) return;
        const payload = { type: 'audio_data', fromId: clientId, fromName: client.name, role: client.role, data: msg.data, toId: msg.toId || null };
        if (msg.toId) {
          sendTo(msg.toId, payload);
          // Also send back to sender confirmation
        } else {
          broadcast(client.roomId, payload, clientId);
        }
        break;
      }

      case 'ptt_start':
      case 'ptt_stop': {
        const client = clients.get(clientId);
        if (!client) return;
        const payload = { type: msg.type, fromId: clientId, fromName: client.name, role: client.role, toId: msg.toId || null };
        if (msg.toId) {
          sendTo(msg.toId, payload);
        } else {
          broadcast(client.roomId, payload, clientId);
        }
        break;
      }

      case 'kick_member': {
        const admin = clients.get(clientId);
        if (!admin || admin.role !== 'admin') return;
        const target = clients.get(msg.targetId);
        if (target) {
          sendTo(msg.targetId, { type: 'kicked' });
          const room = rooms.get(admin.roomId);
          if (room) room.clients.delete(msg.targetId);
          clients.delete(msg.targetId);
          broadcast(admin.roomId, { type: 'member_left', clientId: msg.targetId, roomInfo: getRoomInfo(admin.roomId) });
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    const client = clients.get(clientId);
    if (client) {
      const room = rooms.get(client.roomId);
      if (room) {
        room.clients.delete(clientId);
        broadcast(client.roomId, { type: 'member_left', clientId, name: client.name, roomInfo: getRoomInfo(client.roomId) });
        // If admin leaves, notify everyone
        if (room.adminId === clientId) {
          broadcast(client.roomId, { type: 'admin_disconnected' });
        }
      }
      clients.delete(clientId);
    }
  });
});

// REST: create room link
app.get('/api/room/:roomId', (req, res) => {
  const room = rooms.get(req.params.roomId);
  if (!room) return res.status(404).json({ error: 'Not found' });
  res.json({ roomId: req.params.roomId, name: room.name });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🎙️ Broadcast Intercom corriendo en puerto ${PORT}`);
});
