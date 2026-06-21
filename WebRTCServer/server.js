const WebSocket = require('ws');
const PORT = process.env.PORT || 8080;

const wss = new WebSocket.Server({ port: PORT });
console.log(`WebRTC Signaling Server running on port ${PORT}`);

// Map to keep track of rooms and their connected clients
// Key: roomName, Value: Set of client sockets
const rooms = new Map();

wss.on('connection', (ws) => {
    let currentRoom = null;
    let clientId = null;

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            
            switch (data.type) {
                case 'join':
                    currentRoom = data.room;
                    clientId = data.clientId;
                    
                    if (!rooms.has(currentRoom)) {
                        rooms.set(currentRoom, new Set());
                    }
                    
                    rooms.get(currentRoom).add(ws);
                    ws.clientId = clientId;
                    
                    console.log(`Client ${clientId} joined room: ${currentRoom}`);
                    
                    // Notify other clients in the room that a new peer joined
                    broadcast(currentRoom, ws, {
                        type: 'peer-joined',
                        clientId: clientId
                    });
                    break;
                    
                case 'signal':
                    // Forward WebRTC signaling (offer, answer, ICE candidates) to the target peer
                    if (currentRoom && rooms.has(currentRoom)) {
                        broadcast(currentRoom, ws, {
                            type: 'signal',
                            senderId: clientId,
                            targetId: data.targetId,
                            signal: data.signal
                        });
                    }
                    break;
                    
                case 'leave':
                    leaveRoom();
                    break;
            }
        } catch (e) {
            console.error('Error handling message:', e);
        }
    });

    ws.on('close', () => {
        leaveRoom();
    });

    function leaveRoom() {
        if (currentRoom && rooms.has(currentRoom)) {
            const roomClients = rooms.get(currentRoom);
            roomClients.delete(ws);
            console.log(`Client ${clientId} left room: ${currentRoom}`);
            
            broadcast(currentRoom, ws, {
                type: 'peer-left',
                clientId: clientId
            });

            if (roomClients.size === 0) {
                rooms.delete(currentRoom);
            }
            currentRoom = null;
        }
    }
});

function broadcast(roomName, senderSocket, data) {
    if (!rooms.has(roomName)) return;
    
    const messageStr = JSON.stringify(data);
    for (const client of rooms.get(roomName)) {
        if (client !== senderSocket && client.readyState === WebSocket.OPEN) {
            // If targetId is specified, only send it to that specific client
            if (data.targetId && client.clientId !== data.targetId) {
                continue;
            }
            client.send(messageStr);
        }
    }
}
