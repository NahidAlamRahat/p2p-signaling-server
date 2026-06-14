const WebSocket = require('ws');
const crypto = require('crypto');

const PORT = process.env.PORT || 10000;
const wss = new WebSocket.Server({ port: PORT }, () => {
    console.log(`🚀 Signaling server running on port ${PORT}`);
});

// Maps
const clients = new Map(); // clientId -> ws
const sessions = new Map(); // sessionId -> { senderId, receiverId, deleteTimeout }
const clientSessions = new Map(); // clientId -> sessionId

function generateClientId() {
    return crypto.randomUUID();
}

function generateSessionId() {
    // Generate a 6-digit numeric code
    return Math.floor(100000 + Math.random() * 900000).toString();
}

wss.on('connection', (ws) => {
    const clientId = generateClientId();
    clients.set(clientId, ws);
    
    console.log(`[+] Client connected: ${clientId}`);

    // Register client
    ws.send(JSON.stringify({ type: 'registered', clientId: clientId }));

    ws.on('message', (messageString) => {
        try {
            const message = JSON.parse(messageString);
            const type = message.type;

            console.log(`[->] Received '${type}' from ${clientId}`);

            switch (type) {
                case 'create-session':
                    const requestedSessionId = message.sessionId;
                    let newSessionId;
                    
                    if (requestedSessionId) {
                        newSessionId = requestedSessionId;
                        const existingSession = sessions.get(newSessionId);
                        if (existingSession) {
                            existingSession.senderId = clientId;
                            if (existingSession.deleteTimeout) {
                                clearTimeout(existingSession.deleteTimeout);
                                existingSession.deleteTimeout = null;
                            }
                        } else {
                            sessions.set(newSessionId, { senderId: clientId, receiverId: null, deleteTimeout: null });
                        }
                    } else {
                        newSessionId = generateSessionId();
                        sessions.set(newSessionId, { senderId: clientId, receiverId: null, deleteTimeout: null });
                    }
                    
                    clientSessions.set(clientId, newSessionId);
                    
                    ws.send(JSON.stringify({
                        type: 'session-created',
                        sessionId: newSessionId
                    }));
                    console.log(`[*] Session created/reclaimed: ${newSessionId} by ${clientId}`);
                    break;

                case 'join-session':
                    const sId = message.sessionId;
                    const session = sessions.get(sId);

                    if (session) {
                        session.receiverId = clientId;
                        clientSessions.set(clientId, sId);
                        
                        // Notify receiver
                        ws.send(JSON.stringify({ type: 'session-joined', sessionId: sId, role: 'receiver' }));
                        
                        // Notify sender
                        const senderWs = clients.get(session.senderId);
                        if (senderWs) {
                            senderWs.send(JSON.stringify({ type: 'session-joined', sessionId: sId, role: 'sender' }));
                        }
                        console.log(`[*] Client ${clientId} joined session ${sId}`);
                    } else {
                        ws.send(JSON.stringify({ type: 'error', message: 'Session not found' }));
                    }
                    break;

                case 'offer':
                case 'answer':
                case 'candidate':
                case 'message':
                    // Auto-route based on session if 'to' is missing
                    let targetId = message.to;
                    if (!targetId) {
                        const sid = clientSessions.get(clientId);
                        const sess = sessions.get(sid);
                        if (sess) {
                            targetId = (sess.senderId === clientId) ? sess.receiverId : sess.senderId;
                        }
                    }

                    if (targetId) {
                        const targetWs = clients.get(targetId);
                        if (targetWs && targetWs.readyState === WebSocket.OPEN) {
                            message.from = clientId;
                            targetWs.send(JSON.stringify(message));
                        }
                    }
                    break;

                case 'ping':
                    ws.send(JSON.stringify({ type: 'pong' }));
                    break;
                
                case 'pong':
                    break;
            }
        } catch (error) {
            console.error(`[X] Error:`, error);
        }
    });

    ws.on('close', () => {
        const sid = clientSessions.get(clientId);
        if (sid) {
            const sess = sessions.get(sid);
            if (sess) {
                const otherPeerId = (sess.senderId === clientId) ? sess.receiverId : sess.senderId;
                const otherWs = clients.get(otherPeerId);
                if (otherWs) {
                    otherWs.send(JSON.stringify({ type: 'peer-disconnected', clientId }));
                }
                
                // If receiver disconnected, just remove them.
                if (sess.receiverId === clientId) {
                    sess.receiverId = null;
                } else if (sess.senderId === clientId) {
                    // Sender disconnected. Give them 30 seconds to reconnect and reclaim the session.
                    sess.deleteTimeout = setTimeout(() => {
                        sessions.delete(sid);
                        console.log(`[*] Session deleted (timeout): ${sid}`);
                    }, 30000);
                }
            }
            clientSessions.delete(clientId);
        }
        clients.delete(clientId);
        console.log(`[-] Client disconnected: ${clientId}`);
    });
});
