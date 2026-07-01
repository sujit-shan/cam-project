const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const jwt = require('jsonwebtoken');
const bcrypt = require('bcryptjs');
const { spawn } = require('child_process');
const path = require('path');
const fs = require('fs');
const net = require('net');

// Load environment variables from .env file
function loadEnv() {
    const paths = [
        path.resolve('.env'),
        path.resolve('../.env'),
        path.join(__dirname, '.env'),
        path.join(__dirname, '..', '.env'),
        path.join(__dirname, '..', '..', '.env')
    ];
    for (const p of paths) {
        if (fs.existsSync(p)) {
            try {
                const content = fs.readFileSync(p, 'utf-8');
                content.split(/\r?\n/).forEach(line => {
                    line = line.trim();
                    if (!line || line.startsWith('#')) return;
                    const match = line.match(/^([^=]+)=(.*)$/);
                    if (match) {
                        const key = match[1].trim();
                        let val = match[2].trim();
                        if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
                            val = val.substring(1, val.length - 1);
                        }
                        if (process.env[key] === undefined) {
                            process.env[key] = val;
                        }
                    }
                });
                break;
            } catch (err) {
                // ignore errors
            }
        }
    }
}
loadEnv();

const db = require('./database');


const nvrOnlineStatus = {};
function checkNvrsOnline() {
    const nvrs = [];
    for (let i = 0; i < 5; i++) {
        const ip = process.env[`NVR${i}_IP`];
        const port = parseInt(process.env[`NVR${i}_PORT`], 10) || 554;
        if (ip) {
            nvrs.push({ index: i, ip, port });
        }
    }
    
    return Promise.all(nvrs.map(nvr => {
        return new Promise((resolve) => {
            const socket = new net.Socket();
            socket.setTimeout(400);
            socket.on('connect', () => {
                nvrOnlineStatus[nvr.index] = true;
                console.log(`[NVR Check] NVR ${nvr.index} (${nvr.ip}:${nvr.port}) is ONLINE`);
                socket.destroy();
                resolve(true);
            });
            socket.on('timeout', () => {
                nvrOnlineStatus[nvr.index] = false;
                console.log(`[NVR Check] NVR ${nvr.index} (${nvr.ip}:${nvr.port}) TIMEOUT (OFFLINE)`);
                socket.destroy();
                resolve(false);
            });
            socket.on('error', (err) => {
                nvrOnlineStatus[nvr.index] = false;
                console.log(`[NVR Check] NVR ${nvr.index} (${nvr.ip}:${nvr.port}) ERROR: ${err.message} (OFFLINE)`);
                socket.destroy();
                resolve(false);
            });
            socket.connect(nvr.port, nvr.ip);
        });
    }));
}

// Perform initial check and update status every 10 seconds
checkNvrsOnline();
setInterval(checkNvrsOnline, 10000);


const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ noServer: true });

const PORT = process.env.PORT || 4000;
const JWT_SECRET = process.env.JWT_SECRET || 'super-secret-key-cam-dashboard';

app.use(cors());
app.use(express.json());

// --- AUTHENTICATION MIDDLEWARE ---
function authenticateToken(req, res, next) {
    const authHeader = req.headers['authorization'];
    const token = authHeader && authHeader.split(' ')[1];
    
    if (!token) return res.status(401).json({ error: 'Access token required' });
    
    jwt.verify(token, JWT_SECRET, (err, user) => {
        if (err) return res.status(403).json({ error: 'Invalid or expired token' });
        req.user = user;
        next();
    });
}

// --- REST ENDPOINTS ---

// User Login API
app.post('/api/auth/login', (req, res) => {
    const { username, password } = req.body;
    
    if (!username || !password) {
        return res.status(400).json({ error: 'Username and password are required' });
    }
    
    db.get('SELECT * FROM users WHERE username = ?', [username], (err, user) => {
        if (err) {
            return res.status(500).json({ error: 'Database query error' });
        }
        if (!user) {
            return res.status(401).json({ error: 'Invalid username or password' });
        }
        
        const validPassword = bcrypt.compareSync(password, user.password_hash);
        if (!validPassword) {
            return res.status(401).json({ error: 'Invalid username or password' });
        }
        
        const token = jwt.sign({ id: user.id, username: user.username, role: user.role }, JWT_SECRET, { expiresIn: '24h' });
        res.json({ token, username: user.username, role: user.role });
    });
});

// Fetch all cameras
app.get('/api/cameras', authenticateToken, (req, res) => {
    db.all('SELECT * FROM cameras ORDER BY channel ASC', [], (err, rows) => {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        res.json(rows);
    });
});

// Fetch recent/unresolved alerts
app.get('/api/alerts', authenticateToken, (req, res) => {
    db.all(`
        SELECT a.*, c.name as camera_name, c.channel as camera_channel 
        FROM alerts a
        JOIN cameras c ON a.camera_id = c.id
        ORDER BY a.timestamp DESC 
        LIMIT 50
    `, [], (err, rows) => {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        res.json(rows);
    });
});

// Resolve alert
app.post('/api/alerts/resolve/:id', authenticateToken, (req, res) => {
    const alertId = req.params.id;
    db.run('UPDATE alerts SET resolved = 1 WHERE id = ?', [alertId], function(err) {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        res.json({ success: true, message: `Alert ${alertId} resolved.` });
    });
});

// Clear all alerts (for testing convenience)
app.post('/api/alerts/clear', authenticateToken, (req, res) => {
    db.run('DELETE FROM alerts', [], function(err) {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        res.json({ success: true, message: 'All alerts cleared.' });
    });
});

// UDP Receiver Fallback Endpoint:
// Saves live metrics directly to DB when Kafka is offline
app.post('/api/metrics/udp-fallback', (req, res) => {
    const { channel, status, fps, bandwidth, motion_detected } = req.body;
    
    if (channel === undefined) {
        return res.status(400).json({ error: 'Missing channel ID' });
    }
    
    // Update SQLite with raw metrics
    db.run(`
        UPDATE cameras 
        SET status = ?, fps = ?, bandwidth = ?, motion_detected = ?, last_seen = CURRENT_TIMESTAMP 
        WHERE channel = ?
    `, [status, fps, bandwidth, motion_detected, channel], function(err) {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        
        // Return metrics processed status
        res.json({ success: true, message: `Channel ${channel} metrics updated.` });
    });
});

// Fetch historical metrics for a specific camera (for analytics charts)
app.get('/api/cameras/:id/metrics', authenticateToken, (req, res) => {
    const camId = req.params.id;
    db.all(`
        SELECT timestamp, fps, bandwidth 
        FROM camera_metrics 
        WHERE camera_id = ? 
        ORDER BY timestamp DESC 
        LIMIT 30
    `, [camId], (err, rows) => {
        if (err) {
            return res.status(500).json({ error: err.message });
        }
        res.json(rows.reverse()); // Return in chronological order
    });
});

// --- RTSP TRANSCODING MJPEG STREAM ---
app.get('/api/cameras/stream/:id', (req, res) => {
    const camId = req.params.id;
    
    db.get('SELECT * FROM cameras WHERE id = ?', [camId], (err, camera) => {
        if (err || !camera) {
            return res.status(404).send('Camera not found');
        }
        
        // Write multi-part MJPEG header response
        res.writeHead(200, {
            'Content-Type': 'multipart/x-mixed-replace; boundary=frame',
            'Cache-Control': 'no-cache, no-store, must-revalidate',
            'Connection': 'keep-alive',
            'Pragma': 'no-cache',
            'Expires': '0'
        });
        
        // Spawn Python helper process to stream OpenCV frames from NVR
        const pythonScript = path.join(__dirname, 'stream_handler.py');
        const args = ['--url', camera.rtsp_url, '--name', camera.name];
        
        // If camera status is known offline, we can skip and launch mock placeholder stream directly
        if (camera.status === 'offline') {
            args.push('--mock');
        } else if (process.env.FORCE_MOCK_STREAM === 'true') {
            args.push('--mock-online');
        }
        
        console.log(`[Streaming Server] Spawning streamer for ${camera.name}`);
        const streamProcess = spawn('python', ['-u', pythonScript, ...args]);
        
        let buffer = Buffer.alloc(0);
        
        streamProcess.stdout.on('data', (data) => {
            buffer = Buffer.concat([buffer, data]);
            
            while (true) {
                // Find "START:" header
                const startIndex = buffer.indexOf('START:');
                if (startIndex === -1) break;
                
                // Find colon after START and the length specifier
                const firstColon = startIndex + 5;
                const nextColon = buffer.indexOf(':', firstColon + 1);
                
                if (nextColon === -1) break;
                
                const lengthStr = buffer.toString('ascii', firstColon + 1, nextColon);
                const frameLength = parseInt(lengthStr, 10);
                
                if (isNaN(frameLength)) {
                    // Malformed protocol: discard data to recover
                    buffer = buffer.subarray(nextColon + 1);
                    continue;
                }
                
                const headerLength = nextColon + 1 - startIndex;
                const totalLength = headerLength + frameLength;
                
                // Ensure complete frame buffer is available
                if (buffer.length < startIndex + totalLength) break;
                
                const frameData = buffer.subarray(startIndex + headerLength, startIndex + totalLength);
                
                // Write frame to multipart stream
                res.write(`--frame\r\n`);
                res.write(`Content-Type: image/jpeg\r\n`);
                res.write(`Content-Length: ${frameData.length}\r\n\r\n`);
                res.write(frameData);
                res.write(`\r\n`);
                
                // Advance buffer
                buffer = buffer.subarray(startIndex + totalLength);
            }
        });
        
        streamProcess.stderr.on('data', (data) => {
            console.error(`[Streaming Server Error] ${camera.name}: ${data.toString()}`);
        });
        
        // Close stream handling
        const closeStream = () => {
            console.log(`[Streaming Server] Terminating streamer for ${camera.name}`);
            try {
                streamProcess.kill();
            } catch (e) {}
        };
        
        req.on('close', closeStream);
        streamProcess.on('exit', () => res.end());
    });
});

// Map to track active camera stream processes per WebSocket client
const clientStreams = new Map();

function updateSubscriptions(ws, cameraIds, featuredId) {
    if (!clientStreams.has(ws)) {
        clientStreams.set(ws, new Map());
    }
    const activeStreams = clientStreams.get(ws);
    
    const targetIds = new Set();
    if (featuredId) {
        targetIds.add(Number(featuredId));
    }
    if (Array.isArray(cameraIds)) {
        cameraIds.forEach(id => targetIds.add(Number(id)));
    }
    
    // Kill processes for cameras no longer visible/subscribed (with 3s keep-alive)
    // NOTE: We do NOT restart streams when FPS role changes to avoid reconnection delays
    for (const [camId, streamObj] of activeStreams.entries()) {
        if (!targetIds.has(camId)) {
            if (!streamObj.killTimeout) {
                console.log(`[WS Stream] Camera ID ${camId} unsubscribed. Scheduling 3s keep-alive...`);
                streamObj.killTimeout = setTimeout(() => {
                    console.log(`[WS Stream] Keep-alive expired. Stopping stream for camera ID ${camId}`);
                    try {
                        streamObj.process.kill();
                    } catch (e) {}
                    activeStreams.delete(camId);
                }, 3000);
            }
        } else {
            if (streamObj.killTimeout) {
                clearTimeout(streamObj.killTimeout);
                delete streamObj.killTimeout;
                console.log(`[WS Stream] Restored stream for camera ID ${camId} from keep-alive`);
            }
            // Update the featured status without restarting the stream
            const nowFeatured = (camId === Number(featuredId));
            streamObj.isFeatured = nowFeatured;
        }
    }
    
    // Start processes for newly visible/subscribed cameras
    for (const camId of targetIds) {
        if (!activeStreams.has(camId)) {
            const isFeatured = (camId === Number(featuredId));
            
            db.get('SELECT * FROM cameras WHERE id = ?', [camId], (err, camera) => {
                if (err || !camera) return;
                if (ws.readyState !== WebSocket.OPEN) return;
                if (activeStreams.has(camId)) return;
                
                // OPTIMIZATION: Only spawn streamer process if camera is online!
                if (camera.status !== 'online') {
                    return;
                }
                
                // Use adaptive FPS: 25 FPS for featured, 15 FPS for grid (better performance)
                const fps = isFeatured ? 25.0 : 15.0;
                
                const pythonScript = path.join(__dirname, 'stream_handler.py');
                const args = [
                    '--url', camera.rtsp_url, 
                    '--name', camera.name, 
                    '--status', camera.status,
                    '--fps', fps.toString()
                ];
                
                // If NVR is offline/unreachable, or mock mode is forced, use mock online stream to avoid 2-second connection delays
                const nvrIdx = Math.floor((camera.channel - 1) / 80);
                const isThisNvrOnline = nvrOnlineStatus[nvrIdx] !== false;
                const forceMock = process.env.FORCE_MOCK_STREAM === 'true';
                if (!isThisNvrOnline || forceMock) {
                    args.push('--mock-online');
                }
                
                console.log(`[WS Stream] Spawning streamer for ${camera.name} (ID: ${camId}, Role: ${isFeatured ? 'FEATURED' : 'GRID'}, FPS: ${fps}, isNvrOnline: ${isThisNvrOnline}, args: ${JSON.stringify(args)})`);
                const streamProcess = spawn('python', ['-u', pythonScript, ...args]);
                let buffer = Buffer.alloc(0);
                
                streamProcess.stdout.on('data', (data) => {
                    if (ws.readyState !== WebSocket.OPEN) {
                        try { streamProcess.kill(); } catch (e) {}
                        return;
                    }
                    console.log(`[WS Stream Debug - Cam ${camId}]: Received ${data.length} bytes`);
                    buffer = Buffer.concat([buffer, data]);
                    
                    while (true) {
                        const startIndex = buffer.indexOf('START:');
                        if (startIndex === -1) break;
                        
                        const firstColon = startIndex + 5;
                        const nextColon = buffer.indexOf(':', firstColon + 1);
                        if (nextColon === -1) break;
                        
                        const lengthStr = buffer.toString('ascii', firstColon + 1, nextColon);
                        const frameLength = parseInt(lengthStr, 10);
                        if (isNaN(frameLength)) {
                            buffer = buffer.subarray(nextColon + 1);
                            continue;
                        }
                        
                        const headerLength = nextColon + 1 - startIndex;
                        const totalLength = headerLength + frameLength;
                        
                        if (buffer.length < startIndex + totalLength) break;
                        
                        const frameData = buffer.subarray(startIndex + headerLength, startIndex + totalLength);
                        
                        if (ws.readyState === WebSocket.OPEN) {
                            ws.send(JSON.stringify({
                                type: 'frame',
                                cameraId: camId,
                                frame: frameData.toString('base64')
                            }));
                        }
                        
                        buffer = buffer.subarray(startIndex + totalLength);
                    }
                });
                
                streamProcess.stderr.on('data', (data) => {
                    console.error(`[WS Stream Error - Cam ${camId}]:`, data.toString());
                });
                
                streamProcess.on('exit', (code) => {
                    console.log(`[WS Stream Exit - Cam ${camId}]: Process exited with code`, code);
                    activeStreams.delete(camId);
                });
                
                activeStreams.set(camId, { process: streamProcess, isFeatured: isFeatured });
            });
        }
    }
}

function clearAllClientStreams(ws) {
    if (clientStreams.has(ws)) {
        const activeStreams = clientStreams.get(ws);
        for (const [camId, streamObj] of activeStreams.entries()) {
            if (streamObj.killTimeout) {
                clearTimeout(streamObj.killTimeout);
            }
            try {
                streamObj.process.kill();
            } catch (e) {}
        }
        clientStreams.delete(ws);
        console.log('[WS Stream] Cleaned up all camera streams for disconnected client');
    }
}

// --- WEBSOCKET REAL-TIME BROADCASTER ---
wss.on('connection', (ws) => {
    console.log('[WebSocket Server] Client connected');
    
    // Immediately send current states on connection
    sendLatestState(ws);
    
    const interval = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
            sendLatestState(ws);
        }
    }, 1500); // Send updates every 1.5s
    
    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            if (data.type === 'subscribe') {
                updateSubscriptions(ws, data.cameraIds, data.featuredId);
            }
        } catch (e) {
            console.error('[WebSocket message error]', e);
        }
    });
    
    ws.on('close', () => {
        clearInterval(interval);
        clearAllClientStreams(ws);
        console.log('[WebSocket Server] Client disconnected');
    });
});

function sendLatestState(ws) {
    // Queries database for camera state and active alerts and sends over WS
    db.all('SELECT * FROM cameras ORDER BY channel ASC', [], (err, cameras) => {
        if (err) return;
        
        db.all(`
            SELECT a.*, c.name as camera_name, c.channel as camera_channel 
            FROM alerts a 
            JOIN cameras c ON a.camera_id = c.id
            WHERE a.resolved = 0 
            ORDER BY a.timestamp DESC
        `, [], (err, alerts) => {
            if (err) return;
            
            ws.send(JSON.stringify({
                type: 'state-update',
                cameras,
                activeAlerts: alerts,
                timestamp: Date.now()
            }));
        });
    });
}

// Upgrade WebSocket request connection
server.on('upgrade', (request, socket, head) => {
    const pathname = new URL(request.url, `http://${request.headers.host}`).pathname;
    
    if (pathname === '/ws') {
        wss.handleUpgrade(request, socket, head, (ws) => {
            wss.emit('connection', ws, request);
        });
    } else {
        socket.destroy();
    }
});

// Start API Server
server.listen(PORT, () => {
    console.log(`[API Server] Running on http://localhost:${PORT}`);
});
