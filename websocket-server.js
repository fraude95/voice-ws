const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 3000;

const server = http.createServer();
const wss = new WebSocket.Server({ server });

const rooms = new Map();

wss.on('connection', (ws) => {
    console.log('New client connected');
    
    ws.isAlive = true;
    ws.on('pong', () => {
        ws.isAlive = true;
    });

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            
            switch (data.type) {
                case 'join_room':
                    handleJoinRoom(ws, data);
                    break;
                case 'leave_room':
                    handleLeaveRoom(ws, data);
                    break;
                case 'send_gift':
                    broadcastToRoom(data.room_id, {
                        type: 'gift_sent',
                        sender: data.sender,
                        receiver: data.receiver,
                        gift: data.gift,
                        timestamp: Date.now()
                    });
                    break;
                case 'seat_request':
                    broadcastToRoom(data.room_id, {
                        type: 'seat_requested',
                        user: data.user,
                        position: data.position,
                        timestamp: Date.now()
                    });
                    break;
                case 'seat_update':
                    broadcastToRoom(room_id, {
                        type: 'seat_updated',
                        position: data.position,
                        user: data.user,
                        timestamp: Date.now()
                    });
                    break;
                case 'popularity_update':
                    broadcastToRoom(data.room_id, {
                        type: 'popularity_updated',
                        room_id: data.room_id,
                        popularity_score: data.popularity_score,
                        timestamp: Date.now()
                    });
                    break;
            }
        } catch (error) {
            console.error('Error processing message:', error);
        }
    });

    ws.on('close', () => {
        console.log('Client disconnected');
        cleanupUserRooms(ws);
    });
});

function handleJoinRoom(ws, data) {
    const { room_id, user } = data;
    
    if (!rooms.has(room_id)) {
        rooms.set(room_id, new Set());
    }
    
    ws.room_id = room_id;
    ws.user = user;
    rooms.get(room_id).add(ws);
    
    broadcastToRoom(room_id, {
        type: 'user_joined',
        user: user,
        timestamp: Date.now()
    }, ws);
    
    ws.send(JSON.stringify({
        type: 'joined',
        room_id: room_id,
        message: 'Successfully joined room'
    }));
}

function handleLeaveRoom(ws, data) {
    const { room_id, user } = data;
    
    if (rooms.has(room_id)) {
        rooms.get(room_id).delete(ws);
        
        if (rooms.get(room_id).size === 0) {
            rooms.delete(room_id);
        } else {
            broadcastToRoom(room_id, {
                type: 'user_left',
                user: user,
                timestamp: Date.now()
            });
        }
    }
    
    ws.room_id = null;
    ws.user = null;
}

function broadcastToRoom(room_id, message, excludeWs = null) {
    if (!rooms.has(room_id)) return;
    
    const messageStr = JSON.stringify(message);
    
    rooms.get(room_id).forEach((client) => {
        if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
            client.send(messageStr);
        }
    });
}

function cleanupUserRooms(ws) {
    if (ws.room_id && rooms.has(ws.room_id)) {
        rooms.get(ws.room_id).delete(ws);
        
        if (rooms.get(ws.room_id).size === 0) {
            rooms.delete(ws.room_id);
        } else if (ws.user) {
            broadcastToRoom(ws.room_id, {
                type: 'user_left',
                user: ws.user,
                timestamp: Date.now()
            });
        }
    }
}

const interval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            cleanupUserRooms(ws);
            return ws.terminate();
        }
        
        ws.isAlive = false;
        ws.ping();
    });
}, 30000);

wss.on('close', () => {
    clearInterval(interval);
});

server.listen(PORT, () => {
    console.log(`WebSocket server running on port ${PORT}`);
});
