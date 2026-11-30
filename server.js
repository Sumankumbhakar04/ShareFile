const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, 'public')));

io.on('connection', (socket) => {
  socket.on('join-room', (roomId) => {
    const room = io.sockets.adapter.rooms.get(roomId);
    const numClients = room ? room.size : 0;

    if (numClients >= 2) {
      socket.emit('room-full');
      return;
    }

    socket.join(roomId);
    socket.emit('joined', { isInitiator: numClients === 0 });

    if (numClients === 1) {
      socket.to(roomId).emit('peer-joined');
    }
  });

  // Relay WebRTC SDP offers/answers and ICE candidates
  socket.on('signal', ({ roomId, data }) => {
    socket.to(roomId).emit('signal', data);
  });

  // Relay P2P reconnection trigger if the tunnel drops
  socket.on('reconnect-request', (roomId) => {
    socket.to(roomId).emit('reconnect-request');
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`P2P File Share running at http://localhost:${PORT}`);
});
