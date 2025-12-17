const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;

// Create HTTP server for health checks (required by cloud platforms)
const httpServer = http.createServer((req, res) => {
    // CORS headers
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
    
    if (req.method === 'OPTIONS') {
        res.writeHead(204);
        res.end();
        return;
    }
    
    if (req.url === '/health' || req.url === '/') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ 
            status: 'ok', 
            rooms: rooms.size,
            connections: wss.clients.size 
        }));
    } else {
        res.writeHead(404);
        res.end('Not Found');
    }
});

// Create WebSocket server attached to HTTP server
const wss = new WebSocket.Server({ server: httpServer });

// Room storage: roomCode -> { host: ws, guest: ws }
const rooms = new Map();

// Connection to room mapping
const connectionRooms = new Map();

function generateRoomCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    let code = '';
    for (let i = 0; i < 6; i++) {
        code += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return code;
}

function broadcast(room, message, excludeWs = null) {
    const data = JSON.stringify(message);
    if (room.host && room.host !== excludeWs && room.host.readyState === WebSocket.OPEN) {
        room.host.send(data);
    }
    if (room.guest && room.guest !== excludeWs && room.guest.readyState === WebSocket.OPEN) {
        room.guest.send(data);
    }
}

function send(ws, message) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(message));
    }
}

function cleanupRoom(roomCode) {
    const room = rooms.get(roomCode);
    if (room) {
        if (room.host) connectionRooms.delete(room.host);
        if (room.guest) connectionRooms.delete(room.guest);
        rooms.delete(roomCode);
        console.log(`Room ${roomCode} closed`);
    }
}

// Heartbeat to keep connections alive
function heartbeat() {
    this.isAlive = true;
}

wss.on('connection', (ws) => {
    ws.isAlive = true;
    ws.on('pong', heartbeat);
    
    console.log('New connection');

    ws.on('message', (data) => {
        let message;
        try {
            message = JSON.parse(data);
        } catch (e) {
            console.error('Invalid JSON:', e);
            return;
        }

        switch (message.type) {
            case 'create': {
                // Create a new room
                let roomCode = generateRoomCode();
                while (rooms.has(roomCode)) {
                    roomCode = generateRoomCode();
                }
                
                rooms.set(roomCode, { host: ws, guest: null });
                connectionRooms.set(ws, roomCode);
                
                send(ws, { 
                    type: 'created', 
                    roomCode,
                    role: 'host'
                });
                console.log(`Room ${roomCode} created`);
                break;
            }

            case 'join': {
                const roomCode = message.roomCode?.toUpperCase();
                const room = rooms.get(roomCode);
                
                if (!room) {
                    send(ws, { type: 'error', message: '방을 찾을 수 없습니다' });
                    return;
                }
                
                if (room.guest) {
                    send(ws, { type: 'error', message: '방이 가득 찼습니다' });
                    return;
                }
                
                room.guest = ws;
                connectionRooms.set(ws, roomCode);
                
                send(ws, { 
                    type: 'joined', 
                    roomCode,
                    role: 'guest'
                });
                
                // Notify host that guest joined
                send(room.host, { type: 'guest-joined' });
                console.log(`Guest joined room ${roomCode}`);
                break;
            }

            case 'offer':
            case 'answer':
            case 'ice-candidate': {
                // Relay WebRTC signaling messages to the other peer
                const roomCode = connectionRooms.get(ws);
                const room = rooms.get(roomCode);
                
                if (!room) return;
                
                const target = room.host === ws ? room.guest : room.host;
                send(target, message);
                break;
            }

            case 'leave': {
                const roomCode = connectionRooms.get(ws);
                const room = rooms.get(roomCode);
                
                if (room) {
                    broadcast(room, { type: 'peer-left' }, ws);
                    cleanupRoom(roomCode);
                }
                break;
            }
            
            case 'ping': {
                send(ws, { type: 'pong' });
                break;
            }
        }
    });

    ws.on('close', () => {
        const roomCode = connectionRooms.get(ws);
        const room = rooms.get(roomCode);
        
        if (room) {
            broadcast(room, { type: 'peer-disconnected' }, ws);
            cleanupRoom(roomCode);
        }
        
        console.log('Connection closed');
    });

    ws.on('error', (error) => {
        console.error('WebSocket error:', error);
    });
});

// Ping all clients every 30 seconds to keep connections alive
const interval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
    });
}, 30000);

wss.on('close', () => {
    clearInterval(interval);
});

// Start server
httpServer.listen(PORT, () => {
    console.log(`========================================`);
    console.log(`  BVN Online - Signaling Server`);
    console.log(`========================================`);
    console.log(`  HTTP:      http://localhost:${PORT}`);
    console.log(`  WebSocket: ws://localhost:${PORT}`);
    console.log(`  Health:    http://localhost:${PORT}/health`);
    console.log(`========================================`);
});
