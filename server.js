const WebSocket = require('ws');
const crypto = require('crypto');

// 1. Define the port (Render provides process.env.PORT, otherwise we use 10000 locally)
const PORT = process.env.PORT || 10000;

// 2. Initialize the WebSocket server
const wss = new WebSocket.Server({ port: PORT }, () => {
    console.log(`🚀 Signaling server running on ws://localhost:${PORT}`);
});

// 3. Keep track of connected clients
// We use a Map to link a unique client ID to their WebSocket connection
const clients = new Map();

// Helper to generate a unique random ID for each client
function generateId() {
    return crypto.randomUUID(); // Requires Node.js v14.17.0+
}

// 4. Listen for new client connections
wss.on('connection', (ws) => {
    // Generate a unique ID for this new client and add them to our map
    const clientId = generateId();
    clients.set(clientId, ws);
    
    console.log(`[+] Client connected: ${clientId} | Total clients: ${clients.size}`);

    // 5. Send the client their newly assigned ID
    // So they know how other peers can address them
    ws.send(JSON.stringify({
        type: 'registered',
        clientId: clientId
    }));

    // 6. Listen for incoming messages from this client
    ws.on('message', (messageString) => {
        try {
            // Parse the message from string to a JavaScript object
            const message = JSON.parse(messageString);
            console.log(`[->] Received '${message.type}' from ${clientId}`);

            // 7. Check if the message is meant for a specific peer
            // e.g., an offer, answer, or ICE candidate
            if (message.to) {
                const targetWs = clients.get(message.to);
                
                // If the target client exists and is still connected
                if (targetWs && targetWs.readyState === WebSocket.OPEN) {
                    console.log(`[<-] Forwarding '${message.type}' to ${message.to}`);
                    
                    // Attach the sender's ID so the recipient knows who sent it
                    message.from = clientId;
                    
                    // Forward the message to the target client
                    targetWs.send(JSON.stringify(message));
                } else {
                    console.log(`[!] Target client ${message.to} is not connected.`);
                }
            } else {
                console.log(`[!] Message ignored (No "to" field):`, message);
            }
        } catch (error) {
            console.error(`[X] Error parsing message:`, error);
        }
    });

    // 8. Handle client disconnection
    ws.on('close', () => {
        clients.delete(clientId);
        console.log(`[-] Client disconnected: ${clientId} | Total clients: ${clients.size}`);
    });

    // Handle connection errors
    ws.on('error', (error) => {
        console.error(`[X] WebSocket error for client ${clientId}:`, error);
    });
});
