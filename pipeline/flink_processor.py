import json
import time
import sqlite3
import threading
import os
import sys
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

# Load environment variables from .env file
def load_env():
    # Try current directory, parent directory, and grandparent directory
    search_paths = [
        os.path.abspath(".env"),
        os.path.abspath("../.env"),
        os.path.abspath("../../.env"),
        os.path.join(os.path.dirname(__file__), ".env") if "__file__" in globals() else "",
        os.path.join(os.path.dirname(__file__), "..", ".env") if "__file__" in globals() else "",
        os.path.join(os.path.dirname(__file__), "..", "..", ".env") if "__file__" in globals() else ""
    ]
    for path in search_paths:
        if path and os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line or line.startswith("#"):
                            continue
                        if "=" in line:
                            k, v = line.split("=", 1)
                            k = k.strip()
                            v = v.strip().strip('"').strip("'")
                            os.environ.setdefault(k, v)
                break
            except Exception:
                pass
load_env()

# Configuration
KAFKA_SERVER = os.environ.get("KAFKA_SERVER", "127.0.0.1:9092")
RAW_TOPIC = os.environ.get("KAFKA_TOPIC", "camera-raw-events")
PROCESSED_TOPIC = os.environ.get("PROCESSED_TOPIC", "camera-processed-alerts")
DB_PATH = os.environ.get("DB_PATH", os.path.join(os.path.dirname(os.path.dirname(__file__)), 'backend', 'camera_dashboard.db'))


# Stream Processing window parameters
WINDOW_SIZE = 5.0  # seconds
SLIDE_INTERVAL = 2.0  # seconds

# Global buffer to store incoming events for windowing
event_buffer = []
buffer_lock = threading.Lock()

def get_db_connection():
    """Create a SQLite database connection with a timeout for concurrency."""
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.row_factory = sqlite3.Row
    # Enable WAL mode for parallel reads/writes
    conn.execute("PRAGMA journal_mode=WAL")
    return conn

def write_metrics_to_db(camera_id, fps, bandwidth):
    """Write aggregated metrics to database."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # 1. Insert history
        cursor.execute(
            "INSERT INTO camera_metrics (camera_id, fps, bandwidth) VALUES (?, ?, ?)",
            (camera_id, fps, bandwidth)
        )
        
        # 2. Update camera live status
        cursor.execute(
            "UPDATE cameras SET fps = ?, bandwidth = ?, last_seen = CURRENT_TIMESTAMP WHERE id = ?",
            (fps, bandwidth, camera_id)
        )
        
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[Flink Engine] Error writing metrics to DB: {e}", file=sys.stderr)

def raise_alert(camera_id, alert_type, description, producer=None):
    """Create an alert in SQLite and publish to Kafka processed topic."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Check if an unresolved alert of the same type already exists for this camera
        cursor.execute(
            "SELECT id FROM alerts WHERE camera_id = ? AND type = ? AND resolved = 0",
            (camera_id, alert_type)
        )
        existing = cursor.fetchone()
        
        # If no active alert of this type, create one
        if not existing:
            cursor.execute(
                "INSERT INTO alerts (camera_id, type, description) VALUES (?, ?, ?)",
                (camera_id, alert_type, description)
            )
            
            # Also update the camera status if it went offline
            if alert_type == "CAMERA_OFFLINE":
                cursor.execute("UPDATE cameras SET status = 'offline' WHERE id = ?", (camera_id,))
            elif alert_type == "MOTION_DETECTED":
                cursor.execute("UPDATE cameras SET motion_detected = 1 WHERE id = ?", (camera_id,))
                
            conn.commit()
            print(f"[Flink Engine] ALERT TRIGGERED: Cam {camera_id} - {alert_type}: {description}")
            
            # Send alert event to Kafka if available
            if producer:
                alert_payload = {
                    "camera_id": camera_id,
                    "type": alert_type,
                    "description": description,
                    "timestamp": time.time()
                }
                try:
                    producer.send(PROCESSED_TOPIC, value=alert_payload)
                except Exception as ke:
                    pass
        else:
            # If motion alert is active but there is no motion in the current window, we might resolve it.
            # But resolving is handled separately, or we can just update last seen.
            pass
            
        conn.close()
    except Exception as e:
        print(f"[Flink Engine] Error writing alert: {e}", file=sys.stderr)

def resolve_motion_alerts():
    """Timer job to clear motion detection and resolve motion alerts after inactivity."""
    while True:
        time.sleep(4.0)
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            
            # Reset motion_detected flags in cameras table
            cursor.execute("UPDATE cameras SET motion_detected = 0")
            
            # Resolve motion alerts older than 10 seconds
            cursor.execute("""
                UPDATE alerts 
                SET resolved = 1 
                WHERE type = 'MOTION_DETECTED' 
                  AND resolved = 0 
                  AND (strftime('%s', 'now') - strftime('%s', timestamp)) > 10
            """)

            
            conn.commit()
            conn.close()
        except Exception:
            pass

def process_window_events(events, producer=None):
    """Aggregates metrics for a list of events in the current window."""
    if not events:
        return
        
    # Group events by camera channel
    camera_events = {}
    for event in events:
        ch = event.get("channel")
        if ch not in camera_events:
            camera_events[ch] = []
        camera_events[ch].append(event)
        
    # Open SQLite to resolve channel number to database camera ID
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT id, channel, status FROM cameras")
    cameras_map = {row["channel"]: {"id": row["id"], "prev_status": row["status"]} for row in cursor.fetchall()}
    conn.close()
    
    for ch, ch_evs in camera_events.items():
        if ch not in cameras_map:
            continue
            
        cam_db_id = cameras_map[ch]["id"]
        prev_status = cameras_map[ch]["prev_status"]
        
        # Calculate window aggregates
        statuses = [e.get("status", "offline") for e in ch_evs]
        fps_values = [e.get("fps", 0.0) for e in ch_evs]
        bw_values = [e.get("bandwidth", 0.0) for e in ch_evs]
        motion_events = [e.get("motion_detected", 0) for e in ch_evs]
        
        avg_fps = sum(fps_values) / len(fps_values) if fps_values else 0.0
        avg_bw = sum(bw_values) / len(bw_values) if bw_values else 0.0
        
        # Determine if online in this window
        # At least one message online means we classify as online
        is_online = any(s == "online" for s in statuses)
        
        # Update metrics database
        if is_online:
            write_metrics_to_db(cam_db_id, avg_fps, avg_bw)
            
            # Resolve camera offline status
            if prev_status in ("offline", "connecting"):
                try:
                    c_conn = get_db_connection()
                    c_conn.execute("UPDATE cameras SET status = 'online' WHERE id = ?", (cam_db_id,))
                    c_conn.execute("UPDATE alerts SET resolved = 1 WHERE camera_id = ? AND type = 'CAMERA_OFFLINE'", (cam_db_id,))
                    c_conn.commit()
                    c_conn.close()
                    print(f"[Flink Engine] Camera D{ch} went ONLINE.")
                except Exception:
                    pass
            
            # Anomaly: Low FPS
            if avg_fps > 0 and avg_fps < 5.0:
                raise_alert(
                    cam_db_id, 
                    "LOW_FPS", 
                    f"Warning: Low frame rate detected on Camera D{ch} (Average: {avg_fps:.1f} FPS)", 
                    producer
                )
            else:
                # Resolve low FPS alerts if FPS is healthy
                try:
                    c_conn = get_db_connection()
                    c_conn.execute("UPDATE alerts SET resolved = 1 WHERE camera_id = ? AND type = 'LOW_FPS'", (cam_db_id,))
                    c_conn.commit()
                    c_conn.close()
                except Exception:
                    pass
                    
            # Motion detection
            if any(m == 1 for m in motion_events):
                raise_alert(
                    cam_db_id, 
                    "MOTION_DETECTED", 
                    f"Motion event triggered on Camera D{ch}!", 
                    producer
                )
        else:
            # Camera is offline
            raise_alert(
                cam_db_id, 
                "CAMERA_OFFLINE", 
                f"Alert: Lost connection to Camera D{ch}!", 
                producer
            )

def run_window_timer(producer=None):
    """Flink-like window manager running a sliding window process."""
    global event_buffer
    
    print(f"[Flink Engine] Initializing stream processing sliding window (Size: {WINDOW_SIZE}s, Slide: {SLIDE_INTERVAL}s)")
    
    while True:
        time.sleep(SLIDE_INTERVAL)
        
        now = time.time()
        window_start = now - WINDOW_SIZE
        
        # Extract events within the window
        window_events = []
        with buffer_lock:
            # Filter events
            window_events = [e for e in event_buffer if e["timestamp"] >= window_start]
            # Prune buffer to keep only relevant events (plus extra buffer margin)
            event_buffer = [e for e in event_buffer if e["timestamp"] >= (now - WINDOW_SIZE * 2)]
            
        if window_events:
            process_window_events(window_events, producer)

def kafka_consumer_loop(producer=None):
    """Consumes raw camera events from Kafka and appends them to window buffer."""
    global event_buffer
    
    print(f"[Flink Engine] Connecting to Kafka Consumer on {KAFKA_SERVER}...")
    try:
        import socket
        # Pre-check if Kafka port is open to avoid hanging on connection
        ip, port_str = KAFKA_SERVER.split(":")
        port = int(port_str)
        temp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        temp_sock.settimeout(0.5)
        temp_sock.connect((ip, port))
        temp_sock.close()

        consumer = KafkaConsumer(
            RAW_TOPIC,
            bootstrap_servers=[KAFKA_SERVER],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True,
            consumer_timeout_ms=1000
        )
        print("[Flink Engine] Successfully started Kafka Consumer!")
        
        while True:
            for message in consumer:
                event = message.value
                with buffer_lock:
                    event_buffer.append(event)
            time.sleep(0.1)
    except KafkaError as ke:
        print(f"[Flink Engine] Kafka Consumer Error: {ke}. Switching to SQLite fallback loop.")
        sqlite_fallback_loop()
    except Exception as e:
        print(f"[Flink Engine] Kafka Consumer Exception: {e}. Switching to SQLite fallback loop.")
        sqlite_fallback_loop()

def sqlite_fallback_loop():
    """Fallback loop that polls SQLite state for events when Kafka is offline."""
    global event_buffer
    print("[Flink Engine] Running in Fallback Mode. Directly syncing from database updates.")
    
    # In fallback mode, the Node.js backend writes UDP events directly to SQLite.
    # The Flink engine can poll SQLite or we can pipe the metrics in-memory.
    # We will simulate windowing by reading the current states of the cameras
    # and creating events to trigger window calculations.
    while True:
        time.sleep(SLIDE_INTERVAL)
        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            cursor.execute("SELECT channel, status, fps, bandwidth, motion_detected FROM cameras")
            rows = cursor.fetchall()
            conn.close()
            
            simulated_events = []
            for row in rows:
                simulated_events.append({
                    "channel": row["channel"],
                    "status": row["status"],
                    "fps": row["fps"],
                    "bandwidth": row["bandwidth"],
                    "motion_detected": row["motion_detected"],
                    "timestamp": time.time()
                })
            
            with buffer_lock:
                event_buffer.extend(simulated_events)
        except Exception as e:
            # Database might be locked briefly, ignore
            pass

def main():
    print("Starting Apache Flink Stream Processor...")
    
    # Try to initialize Kafka Producer for processed alerts
    producer = None
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_SERVER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            request_timeout_ms=1000
        )
    except Exception:
        pass # Will run without Kafka output producer
        
    # Start motion alert resolver daemon thread
    resolver_thread = threading.Thread(target=resolve_motion_alerts)
    resolver_thread.daemon = True
    resolver_thread.start()
    
    # Start the sliding window timer thread
    window_thread = threading.Thread(target=run_window_timer, args=(producer,))
    window_thread.daemon = True
    window_thread.start()
    
    # Run the consumer loop
    kafka_consumer_loop(producer)

if __name__ == "__main__":
    # Ensure the DB file exists before running
    # If not, wait for backend to create it
    print("Checking database path availability...")
    retries = 10
    while retries > 0:
        if os.path.exists(DB_PATH):
            break
        print("Waiting for database.js to create SQLite DB...")
        time.sleep(2)
        retries -= 1
        
    main()
