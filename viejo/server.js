const express = require('express');
const http = require('http');
const socketIO = require('socket.io');
const cors = require('cors');

const app = express();
const server = http.createServer(app);

app.use(cors());
app.use(express.json());

const io = socketIO(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  },
  transports: ['websocket', 'polling']
});

const PORT = process.env.PORT || 3000;

const rooms = new Map();
const activeConnections = new Map();

app.get('/', (req, res) => {
  res.json({
    status: 'online',
    message: 'EmulatorJS Netplay Server',
    version: '1.0.0',
    activeRooms: rooms.size,
    activeConnections: activeConnections.size
  });
});

app.get('/rooms', (req, res) => {
  const gameId = req.query.game_id;
  const roomList = [];
  
  rooms.forEach((room, sessionId) => {
    if (!gameId || room.gameId === gameId) {
      roomList.push({
        sessionId: sessionId,
        room_name: room.name,
        player_name: room.hostName,
        game_id: room.gameId,
        current: room.participants.length,
        max: room.maxPlayers,
        hasPassword: room.hasPassword,
        created: room.createdAt
      });
    }
  });
  
  res.json(roomList);
});

app.get('/list', (req, res) => {
  const gameId = req.query.game_id;
  const domain = req.query.domain;
  
  const roomsObj = {};
  
  rooms.forEach((room, sessionId) => {
    if ((!gameId || room.gameId == gameId) && (!domain || room.domain === domain)) {
      roomsObj[sessionId] = {
        room_name: room.name,
        player_name: room.hostName,
        gameId: room.gameId,
        current: room.participants.length,
        max: room.maxPlayers,
        hasPassword: room.hasPassword
      };
    }
  });
  
  res.json(roomsObj);
});

io.on('connection', (socket) => {
  console.log(`[${new Date().toISOString()}] Nueva conexión: ${socket.id}`);
  
  activeConnections.set(socket.id, {
    id: socket.id,
    connectedAt: new Date()
  });

  socket.on('create-room', (data) => {
    const { sessionId, roomName, playerName, gameId, maxPlayers, hasPassword, domain } = data;
    
    if (!rooms.has(sessionId)) {
      const room = {
        sessionId: sessionId,
        name: roomName || 'Sala sin nombre',
        hostId: socket.id,
        hostName: playerName || 'Jugador',
        gameId: gameId || 0,
        maxPlayers: maxPlayers || 2,
        hasPassword: hasPassword || false,
        domain: domain || 'localhost',
        participants: [socket.id],
        createdAt: new Date()
      };
      
      rooms.set(sessionId, room);
      socket.join(sessionId);
      
      console.log(`[${new Date().toISOString()}] Sala creada: ${sessionId} - ${roomName} por ${playerName}`);
      
      socket.emit('room-created', {
        success: true,
        sessionId: sessionId,
        room: room
      });
      
      io.emit('room-list-updated', Array.from(rooms.values()));
    } else {
      socket.emit('room-created', {
        success: false,
        error: 'La sala ya existe'
      });
    }
  });

  socket.on('join-room', (data) => {
    const { sessionId, playerName } = data;
    
    if (rooms.has(sessionId)) {
      const room = rooms.get(sessionId);
      
      if (room.participants.length < room.maxPlayers) {
        if (!room.participants.includes(socket.id)) {
          room.participants.push(socket.id);
        }
        socket.join(sessionId);
        
        console.log(`[${new Date().toISOString()}] ${playerName} se unió a la sala: ${sessionId}`);
        
        socket.emit('room-joined', {
          success: true,
          sessionId: sessionId,
          room: room
        });
        
        socket.to(sessionId).emit('player-joined', {
          playerId: socket.id,
          playerName: playerName,
          totalPlayers: room.participants.length
        });
        
        io.emit('room-list-updated', Array.from(rooms.values()));
      } else {
        socket.emit('room-joined', {
          success: false,
          error: 'La sala está llena'
        });
      }
    } else {
      socket.emit('room-joined', {
        success: false,
        error: 'La sala no existe'
      });
    }
  });

  socket.on('netplay-signal', (data) => {
    const { sessionId, targetId, signal } = data;
    
    if (targetId) {
      io.to(targetId).emit('netplay-signal', {
        from: socket.id,
        signal: signal
      });
    } else if (sessionId) {
      socket.to(sessionId).emit('netplay-signal', {
        from: socket.id,
        signal: signal
      });
    }
  });

  socket.on('game-state', (data) => {
    const { sessionId, state } = data;
    if (sessionId && rooms.has(sessionId)) {
      socket.to(sessionId).emit('game-state', {
        from: socket.id,
        state: state
      });
    }
  });

  socket.on('chat-message', (data) => {
    const { sessionId, message, playerName } = data;
    if (sessionId && rooms.has(sessionId)) {
      io.to(sessionId).emit('chat-message', {
        from: socket.id,
        playerName: playerName,
        message: message,
        timestamp: new Date()
      });
    }
  });

  socket.on('leave-room', (data) => {
    const { sessionId } = data;
    handleLeaveRoom(socket, sessionId);
  });

  socket.on('disconnect', () => {
    console.log(`[${new Date().toISOString()}] Desconexión: ${socket.id}`);
    
    activeConnections.delete(socket.id);
    
    rooms.forEach((room, sessionId) => {
      if (room.participants.includes(socket.id)) {
        handleLeaveRoom(socket, sessionId);
      }
    });
  });

  function handleLeaveRoom(socket, sessionId) {
    if (rooms.has(sessionId)) {
      const room = rooms.get(sessionId);
      room.participants = room.participants.filter(id => id !== socket.id);
      
      socket.leave(sessionId);
      
      if (room.participants.length === 0 || room.hostId === socket.id) {
        rooms.delete(sessionId);
        console.log(`[${new Date().toISOString()}] Sala eliminada: ${sessionId}`);
      } else {
        rooms.set(sessionId, room);
        socket.to(sessionId).emit('player-left', {
          playerId: socket.id,
          totalPlayers: room.participants.length
        });
      }
      
      io.emit('room-list-updated', Array.from(rooms.values()));
    }
  }
});

setInterval(() => {
  const now = new Date();
  rooms.forEach((room, sessionId) => {
    const roomAge = now - room.createdAt;
    if (roomAge > 24 * 60 * 60 * 1000) {
      console.log(`[${now.toISOString()}] Eliminando sala inactiva: ${sessionId}`);
      rooms.delete(sessionId);
    }
  });
}, 60 * 60 * 1000);

server.listen(PORT, () => {
  console.log(`
╔═══════════════════════════════════════════════════════════╗
║  🎮 EmulatorJS Netplay Server                             ║
║  ════════════════════════════════════════════════════════ ║
║  Estado: ✅ ONLINE                                        ║
║  Puerto: ${PORT}                                           ║
║  Timestamp: ${new Date().toISOString()}                    ║
╚═══════════════════════════════════════════════════════════╝
  `);
  console.log(`\n🌐 Servidor corriendo en http://localhost:${PORT}`);
  console.log(`📡 WebSocket listo para conexiones de netplay\n`);
});
