const sqlite3 = require('sqlite3').verbose();
const path = require('path');
const bcrypt = require('bcryptjs');
const fs = require('fs');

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
                // ignore
            }
        }
    }
}
loadEnv();


const dbPath = path.join(__dirname, 'camera_dashboard.db');
const db = new sqlite3.Database(dbPath, (err) => {
    if (err) {
        console.error('Error opening SQLite database:', err.message);
    } else {
        console.log('Connected to the SQLite database.');
        initDatabase();
    }
});

function initDatabase() {
    db.serialize(() => {
        // 1. Users Table
        db.run(`
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT DEFAULT 'user',
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        `);

        // 2. Cameras Table
        db.run(`
            CREATE TABLE IF NOT EXISTS cameras (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel INTEGER UNIQUE NOT NULL,
                name TEXT NOT NULL,
                rtsp_url TEXT NOT NULL,
                status TEXT DEFAULT 'connecting',
                fps REAL DEFAULT 0,
                bandwidth REAL DEFAULT 0,
                motion_detected INTEGER DEFAULT 0,
                last_seen DATETIME
            )
        `);

        // 3. Alerts Table
        db.run(`
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                camera_id INTEGER NOT NULL,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                type TEXT NOT NULL,
                description TEXT NOT NULL,
                resolved INTEGER DEFAULT 0,
                FOREIGN KEY (camera_id) REFERENCES cameras(id) ON DELETE CASCADE
            )
        `);

        // 4. Metrics Table (Historical)
        db.run(`
            CREATE TABLE IF NOT EXISTS camera_metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                camera_id INTEGER NOT NULL,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                fps REAL,
                bandwidth REAL,
                FOREIGN KEY (camera_id) REFERENCES cameras(id) ON DELETE CASCADE
            )
        `);

        // Seed data
        seedData();
    });
}

function seedData() {
    // Hash password 'test@1234'
    const password = 'test@1234';
    const salt = bcrypt.genSaltSync(10);
    const hash = bcrypt.hashSync(password, salt);

    // Insert user 'test' if not exists
    db.run(
        `INSERT OR IGNORE INTO users (username, password_hash, role) VALUES (?, ?, ?)`,
        ['test', hash, 'admin'],
        function(err) {
            if (err) {
                console.error('Error seeding user:', err.message);
            } else if (this.changes > 0) {
                console.log("Seeded user 'test' successfully.");
            }
        }
    );

    // Insert camera channels D1 to D400
    const insertStmt = db.prepare(`
        INSERT OR IGNORE INTO cameras (channel, name, rtsp_url, status) 
        VALUES (?, ?, ?, ?)
    `);

    const updateStmt = db.prepare(`
        UPDATE cameras SET rtsp_url = ? WHERE channel = ?
    `);

    const nvrs = [];
    for (let i = 0; i < 5; i++) {
        const ip = process.env[`NVR${i}_IP`];
        const port = parseInt(process.env[`NVR${i}_PORT`], 10) || 554;
        const user = process.env[`NVR${i}_USER`] || 'test';
        const pass = process.env[`NVR${i}_PASS`] || 'test@1234';
        if (ip) {
            nvrs.push({ ip, port, user, pass });
        }
    }

    for (let c = 1; c <= 400; c++) {
        // Format channel names as D1, D2, ..., D400
        const channelName = `Camera D${c}`;
        
        // Find which NVR to map to (80 channels per NVR)
        const nvrIdx = Math.floor((c - 1) / 80);
        const nvrCh = ((c - 1) % 80) + 1;
        
        let nvr = nvrs[nvrIdx];
        if (!nvr) {
            // Fallback to first NVR if configuration is missing
            nvr = nvrs[0] || { ip: '172.18.35.95', port: 554, user: 'test', pass: 'test@1234' };
        }
        
        const encodedPass = encodeURIComponent(nvr.pass);
        const rtspUrl = `rtsp://${nvr.user}:${encodedPass}@${nvr.ip}:554/unicast/c${nvrCh}/s1/live`;
        insertStmt.run(c, channelName, rtspUrl, 'connecting');
        updateStmt.run(rtspUrl, c);
    }

    insertStmt.finalize();
    updateStmt.finalize((err) => {
        if (err) {
            console.error('Error seeding/updating cameras:', err.message);
        } else {
            console.log('Seeded and updated camera channels D1 to D400 RTSP URLs.');
        }
    });

}

module.exports = db;
