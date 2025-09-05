// server.js - Robust Global P2P Chat Signaling Server
const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const io = socketIo(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  },
  transports: ['websocket', 'polling'],
  pingTimeout: 60000,
  pingInterval: 25000
});

const PORT = process.env.PORT || 3000;

// Store active rooms and users with error handling
let rooms = new Map();
let users = new Map();

// Add error handling for memory leaks
const MAX_ROOMS = 1000;
const MAX_MESSAGES_PER_ROOM = 100;
const ROOM_CLEANUP_INTERVAL = 5 * 60 * 1000; // 5 minutes

// Middleware
app.use(cors());
app.use(express.json({ limit: '1mb' }));

// Add request logging
app.use((req, res, next) => {
  console.log(`${new Date().toISOString()} - ${req.method} ${req.path}`);
  next();
});

// Basic health check endpoint
app.get('/', (req, res) => {
  try {
    res.json({ 
      status: 'P2P Chat Signaling Server Running',
      activeRooms: rooms.size,
      connectedUsers: users.size,
      timestamp: new Date().toISOString(),
      uptime: Math.floor(process.uptime()),
      memory: process.memoryUsage()
    });
  } catch (error) {
    console.error('Health check error:', error);
    res.status(500).json({ error: 'Server error' });
  }
});

// Get server stats
app.get('/stats', (req, res) => {
  try {
    const roomStats = Array.from(rooms.entries()).slice(0, 50).map(([code, room]) => ({
      code,
      users: room.users ? room.users.length : 0,
      messages: room.messages ? room.messages.length : 0,
      created: room.created
    }));

    res.json({
      activeRooms: rooms.size,
      connectedUsers: users.size,
      rooms: roomStats,
      uptime: Math.floor(process.uptime()),
      memory: process.memoryUsage()
    });
  } catch (error) {
    console.error('Stats error:', error);
    res.status(500).json({ error: 'Server error' });
  }
});

// Add a simple test endpoint
app.get('/test', (req, res) => {
  res.json({ message: 'Server is working!', timestamp: new Date().toISOString() });
});

// Error handling middleware
app.use((error, req, res, next) => {
  console.error('Express error:', error);
  res.status(500).json({ error: 'Internal server error' });
});

// Safe room operations with error handling
function safeRoomOperation(operation) {
  try {
    return operation();
  } catch (error) {
    console.error('Room operation error:', error);
    return null;
  }
}

// Clean up memory periodically
function cleanupMemory() {
  try {
    // Remove rooms with no users
    for (const [roomCode, room] of rooms.entries()) {
      if (!room.users || room.users.length === 0) {
        rooms.delete(roomCode);
        console.log(`Cleaned up empty room: ${roomCode}`);
      }
    }

    // Limit number of rooms
    if (rooms.size > MAX_ROOMS) {
      const oldestRooms = Array.from(rooms.entries())
        .sort((a, b) => new Date(a[1].created) - new Date(b[1].created))
        .slice(0, rooms.size - MAX_ROOMS);
      
      oldestRooms.forEach(([code]) => {
        rooms.delete(code);
        console.log(`Removed old room: ${code}`);
      });
    }

    // Limit messages per room
    for (const [roomCode, room] of rooms.entries()) {
      if (room.messages && room.messages.length > MAX_MESSAGES_PER_ROOM) {
        room.messages = room.messages.slice(-MAX_MESSAGES_PER_ROOM);
      }
    }

    console.log(`Memory cleanup completed. Rooms: ${rooms.size}, Users: ${users.size}`);
  } catch (error) {
    console.error('Memory cleanup error:', error);
  }
}

io.on('connection', (socket) => {
  console.log(`User connected: ${socket.id}`);
  
  try {
    // Store user info with error handling
    users.set(socket.id, {
      id: socket.id,
      username: '',
      currentRoom: null,
      connectedAt: new Date()
    });

    // Create a new room
    socket.on('create-room', (data) => {
      try {
        const { roomCode, username } = data || {};
        
        if (!roomCode || !username) {
          socket.emit('room-error', { message: 'Invalid room data provided.' });
          return;
        }

        console.log(`Creating room: ${roomCode} by ${username}`);
        
        // Check if room already exists
        if (rooms.has(roomCode)) {
          socket.emit('room-error', { 
            message: 'Room code already exists. Please try a different code.' 
          });
          return;
        }

        // Create new room
        const room = {
          code: roomCode,
          host: socket.id,
          users: [{
            id: socket.id,
            username: username.substring(0, 50), // Limit username length
            isHost: true
          }],
          messages: [],
          created: new Date()
        };

        rooms.set(roomCode, room);
        socket.join(roomCode);

        // Update user info
        const user = users.get(socket.id);
        if (user) {
          user.username = username.substring(0, 50);
          user.currentRoom = roomCode;
        }

        socket.emit('room-created', { roomCode });
        console.log(`Room ${roomCode} created successfully`);
      } catch (error) {
        console.error('Create room error:', error);
        socket.emit('room-error', { message: 'Failed to create room.' });
      }
    });

    // Join an existing room
    socket.on('join-room', (data) => {
      try {
        const { roomCode, username } = data || {};
        
        if (!roomCode || !username) {
          socket.emit('room-error', { message: 'Invalid join data provided.' });
          return;
        }

        console.log(`${username} attempting to join room: ${roomCode}`);

        const room = rooms.get(roomCode);
        if (!room) {
          socket.emit('room-error', { 
            message: 'Room not found. Please check the room code.' 
          });
          return;
        }

        // Initialize room arrays if they don't exist
        if (!room.users) room.users = [];
        if (!room.messages) room.messages = [];

        // Check if user is already in the room
        const existingUser = room.users.find(u => u.id === socket.id);
        if (existingUser) {
          socket.emit('room-error', { 
            message: 'You are already in this room.' 
          });
          return;
        }

        // Limit room size
        if (room.users.length >= 50) {
          socket.emit('room-error', { 
            message: 'Room is full. Please try another room.' 
          });
          return;
        }

        // Add user to room
        const newUser = {
          id: socket.id,
          username: username.substring(0, 50),
          isHost: false
        };

        room.users.push(newUser);
        socket.join(roomCode);

        // Update user info
        const user = users.get(socket.id);
        if (user) {
          user.username = username.substring(0, 50);
          user.currentRoom = roomCode;
        }

        // Notify user of successful join
        socket.emit('room-joined', { 
          roomCode,
          messageHistory: room.messages.slice(-50) // Limit message history
        });

        // Notify other users in the room
        socket.to(roomCode).emit('user-joined', { 
          user: newUser 
        });

        // Send updated users list to all users in room
        io.to(roomCode).emit('users-list', room.users);

        console.log(`${username} joined room ${roomCode}`);
      } catch (error) {
        console.error('Join room error:', error);
        socket.emit('room-error', { message: 'Failed to join room.' });
      }
    });

    // Handle message sending
    socket.on('send-message', (data) => {
      try {
        const { roomCode, message } = data || {};
        const user = users.get(socket.id);
        
        if (!user || user.currentRoom !== roomCode) {
          socket.emit('error', 'You are not in this room');
          return;
        }

        const room = rooms.get(roomCode);
        if (!room) {
          socket.emit('error', 'Room not found');
          return;
        }

        if (!message || !message.text || typeof message.text !== 'string') {
          return; // Ignore invalid messages
        }

        // Limit message length
        const messageText = message.text.substring(0, 500);

        const messageData = {
          ...message,
          text: messageText,
          userId: socket.id,
          id: Date.now() + Math.random() // Ensure unique ID
        };

        // Initialize messages array if it doesn't exist
        if (!room.messages) room.messages = [];

        // Store message in room
        room.messages.push(messageData);

        // Limit stored messages
        if (room.messages.length > MAX_MESSAGES_PER_ROOM) {
          room.messages = room.messages.slice(-MAX_MESSAGES_PER_ROOM);
        }

        // Broadcast to all users in room except sender
        socket.to(roomCode).emit('new-message', messageData);

        console.log(`Message sent in room ${roomCode} by ${user.username}`);
      } catch (error) {
        console.error('Send message error:', error);
      }
    });

    // Handle leaving room
    socket.on('leave-room', (data) => {
      try {
        const { roomCode } = data || {};
        if (roomCode) {
          handleUserLeaving(socket.id, roomCode);
        }
      } catch (error) {
        console.error('Leave room error:', error);
      }
    });

    // Handle disconnection
    socket.on('disconnect', (reason) => {
      try {
        console.log(`User disconnected: ${socket.id}, reason: ${reason}`);
        
        const user = users.get(socket.id);
        if (user && user.currentRoom) {
          handleUserLeaving(socket.id, user.currentRoom);
        }
        
        users.delete(socket.id);
      } catch (error) {
        console.error('Disconnect error:', error);
      }
    });

    // Handle errors
    socket.on('error', (error) => {
      console.error(`Socket error for ${socket.id}:`, error);
    });

  } catch (error) {
    console.error('Socket connection error:', error);
  }

  // Function to handle user leaving a room
  function handleUserLeaving(userId, roomCode) {
    try {
      const room = rooms.get(roomCode);
      if (!room || !room.users) return;

      const user = users.get(userId);
      const userIndex = room.users.findIndex(u => u.id === userId);
      
      if (userIndex === -1) return;

      const leavingUser = room.users[userIndex];
      room.users.splice(userIndex, 1);

      // Leave the socket room
      const userSocket = io.sockets.sockets.get(userId);
      if (userSocket) {
        userSocket.leave(roomCode);
      }

      // If room is empty, delete it
      if (room.users.length === 0) {
        rooms.delete(roomCode);
        console.log(`Room ${roomCode} deleted - no users remaining`);
        return;
      }

      // If the host left, assign a new host
      if (leavingUser.isHost && room.users.length > 0) {
        room.users[0].isHost = true;
        room.host = room.users[0].id;
        console.log(`New host assigned in room ${roomCode}: ${room.users[0].username}`);
      }

      // Notify remaining users
      io.to(roomCode).emit('user-left', { 
        userId: userId,
        username: leavingUser.username 
      });

      // Send updated users list
      io.to(roomCode).emit('users-list', room.users);

      console.log(`${leavingUser.username} left room ${roomCode}`);
    } catch (error) {
      console.error('Handle user leaving error:', error);
    }
  }
});

// Cleanup empty rooms periodically
setInterval(cleanupMemory, ROOM_CLEANUP_INTERVAL);

// Global error handlers
process.on('uncaughtException', (error) => {
  console.error('Uncaught Exception:', error);
  // Don't exit the process, just log the error
});

process.on('unhandledRejection', (reason, promise) => {
  console.error('Unhandled Rejection at:', promise, 'reason:', reason);
  // Don't exit the process, just log the error
});

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('SIGTERM received, shutting down gracefully');
  server.close(() => {
    console.log('Server closed');
    process.exit(0);
  });
});

process.on('SIGINT', () => {
  console.log('SIGINT received, shutting down gracefully');
  server.close(() => {
    console.log('Server closed');
    process.exit(0);
  });
});

// Start server with error handling
server.listen(PORT, () => {
  console.log(`🌍 P2P Chat Signaling Server running on port ${PORT}`);
  console.log(`🚀 Server started at ${new Date().toISOString()}`);
  console.log(`📊 Memory usage:`, process.memoryUsage());
}).on('error', (error) => {
  console.error('Server startup error:', error);
  process.exit(1);
});

// Log server stats periodically
setInterval(() => {
  console.log(`📊 Server Stats - Rooms: ${rooms.size}, Users: ${users.size}, Memory:`, process.memoryUsage());
}, 60000); // Every minute.id);
    if (user && user.currentRoom) {
      handleUserLeaving(socket.id, user.currentRoom);
    }
    
    users.delete(socket.id);
  });

  // Function to handle user leaving a room
  function handleUserLeaving(userId, roomCode) {
    const room = rooms.get(roomCode);
    if (!room) return;

    const user = users.get(userId);
    const userIndex = room.users.findIndex(u => u.id === userId);
    
    if (userIndex === -1) return;

    const leavingUser = room.users[userIndex];
    room.users.splice(userIndex, 1);

    // Leave the socket room
    const socket = io.sockets.sockets.get(userId);
    if (socket) {
      socket.leave(roomCode);
    }

    // If room is empty, delete it
    if (room.users.length === 0) {
      rooms.delete(roomCode);
      console.log(`Room ${roomCode} deleted - no users remaining`);
      return;
    }

    // If the host left, assign a new host
    if (leavingUser.isHost && room.users.length > 0) {
      room.users[0].isHost = true;
      room.host = room.users[0].id;
      console.log(`New host assigned in room ${roomCode}: ${room.users[0].username}`);
    }

    // Notify remaining users
    io.to(roomCode).emit('user-left', { 
      userId: userId,
      username: leavingUser.username 
    });

    // Send updated users list
    io.to(roomCode).emit('users-list', room.users);

    console.log(`${leavingUser.username} left room ${roomCode}`);
  }
});

// Cleanup empty rooms periodically (every 30 minutes)
setInterval(() => {
  const now = Date.now();
  let cleanedRooms = 0;

  for (const [roomCode, room] of rooms.entries()) {
    // Remove rooms that are empty or older than 24 hours with no activity
    const roomAge = now - room.created.getTime();
    const lastMessageTime = room.messages.length > 0 
      ? Math.max(...room.messages.map(m => m.id || 0))
      : room.created.getTime();
    const timeSinceLastActivity = now - lastMessageTime;

    if (room.users.length === 0 || 
        (roomAge > 24 * 60 * 60 * 1000 && timeSinceLastActivity > 60 * 60 * 1000)) {
      rooms.delete(roomCode);
      cleanedRooms++;
    }
  }

  if (cleanedRooms > 0) {
    console.log(`Cleaned up ${cleanedRooms} inactive rooms`);
  }
}, 30 * 60 * 1000); // Run every 30 minutes

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('SIGTERM received, shutting down gracefully');
  server.close(() => {
    console.log('Server closed');
    process.exit(0);
  });
});

process.on('SIGINT', () => {
  console.log('SIGINT received, shutting down gracefully');
  server.close(() => {
    console.log('Server closed');
    process.exit(0);
  });
});

server.listen(PORT, () => {
  console.log(`🌍 P2P Chat Signaling Server running on port ${PORT}`);
  console.log(`🚀 Server started at ${new Date().toISOString()}`);
});