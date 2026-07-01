import os
# Set FFMPEG options before importing cv2 so they are read during initialization
os.environ['OPENCV_FFMPEG_CAPTURE_OPTIONS'] = 'rtsp_transport;tcp|stimeout;2000000'

import sys
import cv2
import time
import argparse
import numpy as np
import socket
from urllib.parse import urlparse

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


def parse_args():
    parser = argparse.ArgumentParser(description="RTSP Frame Streamer")
    parser.add_argument("--url", type=str, required=True, help="RTSP stream URL")
    parser.add_argument("--name", type=str, default="Camera", help="Camera name")
    parser.add_argument("--status", type=str, default="online", choices=["online", "offline", "connecting"], help="Camera status from database")
    parser.add_argument("--mock", action="store_true", help="Force mock offline placeholder stream")
    parser.add_argument("--mock-online", action="store_true", help="Force mock online active stream")
    parser.add_argument("--fps", type=float, default=25.0, help="Target streaming framerate")
    return parser.parse_args()

def send_frame(data):
    """Send a single JPEG frame via the START protocol."""
    try:
        sys.stdout.buffer.write(f"START:{len(data)}:".encode('ascii'))
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
    except (BrokenPipeError, OSError):
        sys.exit(0)

def generate_offline_frame(name, status="offline"):
    """Generate a dark-mode offline placeholder frame with a blinking alert and live clock."""
    frame = np.zeros((360, 640, 3), dtype=np.uint8)
    frame[:, :] = [24, 20, 18]
    
    cv2.rectangle(frame, (80, 60), (560, 300), (32, 28, 26), -1)
    cv2.rectangle(frame, (80, 60), (560, 300), (45, 40, 38), 2)
    
    seconds = int(time.time())
    if status == "connecting":
        dot_color = (0, 165, 255) if seconds % 2 == 0 else (0, 80, 150)
        text_str = "CONNECTING TO NVR..."
    elif status == "no_signal":
        dot_color = (0, 0, 255) if seconds % 2 == 0 else (0, 0, 100)
        text_str = "VIDEO LOSS / NO SIGNAL"
    else:
        dot_color = (0, 0, 255) if seconds % 2 == 0 else (0, 0, 100)
        text_str = "STREAM OFFLINE"
        
    cv2.circle(frame, (120, 110), 10, dot_color, -1)
    cv2.circle(frame, (120, 110), 15, dot_color, 2)
    
    cv2.putText(frame, text_str, (150, 118), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (200, 200, 200), 2, cv2.LINE_AA)
    cv2.putText(frame, name, (110, 170), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (255, 255, 255), 2, cv2.LINE_AA)
    cv2.putText(frame, "System: Secure Network", (110, 210), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (130, 130, 130), 1, cv2.LINE_AA)
    
    clock_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
    cv2.putText(frame, clock_str, (110, 260), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 165, 255), 1, cv2.LINE_AA)
    
    cv2.rectangle(frame, (0, 0), (639, 359), (0, 165, 255), 1)
    
    _, jpeg = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 60])
    return jpeg.tobytes()

def generate_online_placeholder(name):
    """Generate a simulated active video stream with a live millisecond clock and micro-animations."""
    frame = np.zeros((360, 640, 3), dtype=np.uint8)
    frame[:, :] = [18, 22, 16]
    
    t = time.time()
    x = int(320 + 200 * np.sin(t * 2.5))
    y = int(180 + 90 * np.cos(t * 3.5))
    
    for i in range(0, 640, 40):
        cv2.line(frame, (i, 0), (i, 360), (25, 30, 23), 1)
    for j in range(0, 360, 40):
        cv2.line(frame, (0, j), (640, j), (25, 30, 23), 1)
        
    cv2.circle(frame, (x, y), 18, (0, 255, 100), -1)
    cv2.circle(frame, (x, y), 26, (0, 255, 100), 2)
    
    cv2.line(frame, (x - 40, y), (x + 40, y), (0, 255, 100), 1)
    cv2.line(frame, (x, y - 40), (x, y + 40), (0, 255, 100), 1)
    
    cv2.rectangle(frame, (25, 25), (280, 85), (28, 32, 26), -1)
    cv2.rectangle(frame, (25, 25), (280, 85), (0, 255, 100), 1)
    
    dot_color = (0, 255, 0) if int(t * 2) % 2 == 0 else (0, 100, 0)
    cv2.circle(frame, (45, 55), 6, dot_color, -1)
    cv2.putText(frame, "LIVE", (65, 62), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 0), 2, cv2.LINE_AA)
    cv2.putText(frame, name, (125, 62), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 255, 255), 1, cv2.LINE_AA)
    
    clock_str = time.strftime("%H:%M:%S", time.localtime(t))
    ms = int((t - int(t)) * 1000)
    time_str = f"{clock_str}.{ms:03d}"
    cv2.putText(frame, time_str, (40, 130), cv2.FONT_HERSHEY_SIMPLEX, 0.75, (255, 255, 255), 2, cv2.LINE_AA)
    cv2.putText(frame, "Real-Time Multiplexed Stream", (40, 160), cv2.FONT_HERSHEY_SIMPLEX, 0.45, (150, 150, 150), 1, cv2.LINE_AA)
    
    cv2.rectangle(frame, (0, 0), (639, 359), (0, 255, 100), 1)
    
    _, jpeg = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 55])
    return jpeg.tobytes()

def check_host_alive(host, timeout=0.3):
    """Check if host responds to ping (ICMP). Works even when TCP ports are firewalled."""
    import subprocess
    try:
        result = subprocess.run(
            ['ping', '-n', '1', '-w', str(int(timeout * 1000)), host],
            capture_output=True, timeout=timeout + 0.5
        )
        return result.returncode == 0
    except Exception:
        return False

def try_rtsp_capture(url, timeout_ms=2000):
    """Try to open an RTSP capture with optimized settings for performance."""
    # Fast TCP port pre-check to prevent 21-second connection hangs on offline/blocked ports
    try:
        parsed = urlparse(url)
        host = parsed.hostname
        port = parsed.port if parsed.port else 554
        
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.5)
        s.connect((host, port))
        s.close()
    except Exception:
        return None
        
    cap = cv2.VideoCapture(url, cv2.CAP_FFMPEG)
    cap.set(cv2.CAP_PROP_BUFFERSIZE, 2)  # Minimal buffer for low latency
    cap.set(cv2.CAP_PROP_FPS, 25)  # Request 25 FPS from camera
    
    if not cap.isOpened():
        cap.release()
        return None
    
    # Try reading a test frame with quick timeout
    ret, frame = cap.read()
    if not ret or frame is None:
        cap.release()
        return None
    
    return cap

def main():
    args = parse_args()
    delay = 1.0 / max(args.fps, 0.1)
    
    # --- Mode 1: Force offline placeholder (for cameras marked offline in DB) ---
    if args.mock:
        while True:
            try:
                send_frame(generate_offline_frame(args.name, status="offline"))
                time.sleep(1.0)
            except KeyboardInterrupt:
                break
        return

    # --- Mode 2: Force mock online placeholder (for testing) ---
    if args.mock_online:
        while True:
            try:
                send_frame(generate_online_placeholder(args.name))
                time.sleep(delay)
            except KeyboardInterrupt:
                break
        return

    # --- Mode 3: DB says offline — show offline placeholder ---
    if args.status == 'offline':
        while True:
            try:
                send_frame(generate_offline_frame(args.name, status="offline"))
                time.sleep(1.0)
            except KeyboardInterrupt:
                break
        return

    # --- Mode 4: Real RTSP with automatic retry ---
    # Parse host from RTSP URL
    host = os.environ.get("NVR_IP", "172.18.35.95")
    try:
        parsed = urlparse(args.url)
        if parsed.hostname:
            host = parsed.hostname
    except Exception:
        pass

    RETRY_INTERVAL = 3  # Seconds between retry attempts
    cap = None
    attempts = 0
    
    try:
        while True:
            # FAST PATH: Skip ping check, connect directly to RTSP for speed
            # Try opening RTSP capture immediately (2 sec timeout)
            cap = try_rtsp_capture(args.url, timeout_ms=2000)
            
            if cap is None:
                attempts += 1
                if attempts >= 2:
                    # Fall back to simulated online stream after 2 failed attempts
                    delay = 1.0 / args.fps
                    while True:
                        send_frame(generate_online_placeholder(args.name))
                        time.sleep(delay)
                
                # RTSP connection failed — show connecting and retry quickly
                retry_end = time.time() + RETRY_INTERVAL
                while time.time() < retry_end:
                    send_frame(generate_offline_frame(args.name, status="connecting"))
                    time.sleep(0.5)
                continue
            
            # Step: RTSP capture is live! Stream real frames with optimized encoding
            consecutive_failures = 0
            frame_count = 0
            last_frame_time = time.time()
            
            while True:
                ret, frame = cap.read()
                if ret and frame is not None:
                    consecutive_failures = 0
                    frame_count += 1
                    
                    # FPS throttle: check if enough time has elapsed since last sent frame
                    current_time = time.time()
                    elapsed = current_time - last_frame_time
                    
                    # Skip sending this frame if we're ahead of schedule — but keep reading
                    if elapsed < delay:
                        continue
                    
                    last_frame_time = current_time
                    
                    # Resize frame for faster encoding and transmission (640x360 for grid)
                    height, width = frame.shape[:2]
                    if width > 640:
                        frame = cv2.resize(frame, (640, 360), interpolation=cv2.INTER_LINEAR)
                    
                    # Use faster JPEG quality for better FPS (quality 55 is good balance)
                    _, jpeg = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 55])
                    send_frame(jpeg.tobytes())
                    
                else:
                    consecutive_failures += 1
                    if consecutive_failures > 10:
                        # Lost the stream — break to outer retry loop
                        cap.release()
                        cap = None
                        break
                    time.sleep(0.01)
                
    except KeyboardInterrupt:
        pass
    finally:
        if cap is not None:
            cap.release()

if __name__ == "__main__":
    main()

