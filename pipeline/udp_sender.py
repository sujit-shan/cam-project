import os
# Set FFMPEG options before importing cv2 so they are read during initialization
os.environ['OPENCV_FFMPEG_CAPTURE_OPTIONS'] = 'rtsp_transport;tcp|buffer_size;102400|stimeout;2000000|max_delay;500000'

import cv2
import json
import socket
import time
import threading
import sys
import argparse
import random
import numpy as np
import urllib.parse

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
UDP_IP = os.environ.get("UDP_IP", "127.0.0.1")
UDP_PORT = int(os.environ.get("UDP_PORT", 9999))
NUM_CHANNELS = int(os.environ.get("NUM_CHANNELS", 400))

NVRs = []
for i in range(5):
    ip = os.environ.get(f"NVR{i}_IP")
    port = int(os.environ.get(f"NVR{i}_PORT", 554))
    user = os.environ.get(f"NVR{i}_USER", "test")
    password = os.environ.get(f"NVR{i}_PASS", "test@1234")
    if ip:
        NVRs.append({"ip": ip, "port": port, "user": user, "pass": password})


# Global dictionary to track last frame for motion detection
last_frames = {}
lock = threading.Lock()

# Round-robin channel tracker
next_rr_channel = 1

def parse_args():
    parser = argparse.ArgumentParser(description="UDP Camera Metrics Sender")
    parser.add_argument("--mock", action="store_true", help="Run in mock/simulation mode")
    parser.add_argument("--interval", type=float, default=3.0, help="Interval between metric updates (seconds)")
    return parser.parse_args()

def detect_motion(channel, frame):
    """Simple motion detection using frame difference."""
    global last_frames
    
    # Resize frame to reduce processing time
    small_frame = cv2.resize(frame, (160, 120))
    gray = cv2.cvtColor(small_frame, cv2.COLOR_BGR2GRAY)
    gray = cv2.GaussianBlur(gray, (21, 21), 0)
    
    motion_val = 0
    with lock:
        if channel in last_frames:
            prev_gray = last_frames[channel]
            # Calculate absolute difference
            frame_delta = cv2.absdiff(prev_gray, gray)
            thresh = cv2.threshold(frame_delta, 25, 255, cv2.THRESH_BINARY)[1]
            thresh = cv2.dilate(thresh, None, iterations=2)
            
            # Count white pixels
            white_pixels = np.sum(thresh == 255)
            # If significant portion of the image changed, mark as motion
            if white_pixels > 800:  # Threshold for 160x120 frame
                motion_val = 1
        
        last_frames[channel] = gray
        
    return motion_val

def check_camera(channel, mock_mode, sock):
    """Checks camera status, measures metrics, and sends them via UDP."""
    # Resolve channel to correct NVR (80 channels per NVR)
    nvr_idx = (channel - 1) // 80
    nvr_ch = ((channel - 1) % 80) + 1
    
    if nvr_idx < len(NVRs):
        nvr = NVRs[nvr_idx]
    else:
        nvr = NVRs[0] if NVRs else {"ip": "172.18.35.95", "port": 4435, "user": "test", "pass": "test@123"}
        
    nvr_ip = nvr["ip"]
    nvr_port = nvr["port"]
    nvr_user = nvr["user"]
    nvr_pass = nvr["pass"]
    
    encoded_password = urllib.parse.quote(nvr_pass)
    rtsp_url = f"rtsp://{nvr_user}:{encoded_password}@{nvr_ip}:554/unicast/c{nvr_ch}/s1/live"
    
    metric = {
        "channel": channel,
        "name": f"Camera D{channel}",
        "status": "offline",
        "fps": 0.0,
        "bandwidth": 0.0,
        "motion_detected": 0,
        "timestamp": time.time()
    }
    
    if mock_mode:
        # Fast mock simulation: 80% online, 12% connecting, 8% offline
        rand_val = random.random()
        if channel == 1:
            metric["status"] = "online"
        elif rand_val < 0.08:
            metric["status"] = "offline"
        elif rand_val < 0.20:
            metric["status"] = "connecting"
        else:
            metric["status"] = "online"
            
        if metric["status"] == "online":
            metric["fps"] = round(random.uniform(12.0, 25.0), 1)
            metric["bandwidth"] = round(random.uniform(50.0, 250.0), 1)
            metric["motion_detected"] = 1 if random.random() > 0.95 else 0
    else:
        # In real mode, set status to connecting initially
        metric["status"] = "connecting"
        
        # Check TCP port availability first to avoid blocking cv2 hangs
        port_open = False
        try:
            temp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            temp_sock.settimeout(0.3)
            temp_sock.connect((nvr_ip, 554))
            port_open = True
            temp_sock.close()
        except Exception:
            pass
            
        if port_open:
            # We are actively attempting to connect/capture
            cap = cv2.VideoCapture(rtsp_url, cv2.CAP_FFMPEG)
            cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
            
            start_time = time.time()
            ret, frame = cap.read()
            duration = time.time() - start_time
            
            if ret and frame is not None:
                metric["status"] = "online"
                metric["fps"] = round(1.0 / max(duration, 0.001), 1)
                if metric["fps"] > 30.0:
                    metric["fps"] = 25.0
                
                _, buffer = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 50])
                kb_size = len(buffer) / 1024.0
                metric["bandwidth"] = round(kb_size * metric["fps"], 1)
                metric["motion_detected"] = detect_motion(channel, frame)
            else:
                metric["status"] = "offline"
            cap.release()
        else:
            metric["status"] = "offline"
            
    # Send UDP packet
    try:
        payload = json.dumps(metric).encode('utf-8')
        sock.sendto(payload, (UDP_IP, UDP_PORT))
    except Exception as e:
        pass

def main():
    global next_rr_channel
    args = parse_args()
    print(f"Starting UDP Sender on {UDP_IP}:{UDP_PORT}...")
    print(f"Mode: {'MOCK' if args.mock else 'REAL (RTSP)'}")
    print(f"Tracking {NUM_CHANNELS} channels...")
    
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    
    try:
        while True:
            start_cycle = time.time()
            
            if args.mock:
                # Fast mock path (single-threaded for scale)
                for c in range(1, NUM_CHANNELS + 1):
                    check_camera(c, True, sock)
                if random.random() > 0.9:
                    print(f"[UDP Sender] Simulated heartbeat sent for all {NUM_CHANNELS} channels.")
            else:
                # Real mode connection pre-check for each NVR
                nvr_online_status = {}
                for idx, nvr in enumerate(NVRs):
                    nvr_online = False
                    try:
                        temp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                        temp_sock.settimeout(0.5)
                        temp_sock.connect((nvr["ip"], nvr["port"]))
                        nvr_online = True
                        temp_sock.close()
                    except Exception:
                        pass
                    nvr_online_status[idx] = nvr_online
                
                # Check status of each NVR and handle offline broadcasts
                for idx, nvr in enumerate(NVRs):
                    nvr_online = nvr_online_status.get(idx, False)
                    if not nvr_online:
                        # Broadcast offline state for all channels assigned to this NVR (80 per NVR)
                        start_c = idx * 80 + 1
                        end_c = (idx + 1) * 80 + 1
                        for c in range(start_c, end_c):
                            metric = {
                                "channel": c,
                                "name": f"Camera D{c}",
                                "status": "offline",
                                "fps": 0.0,
                                "bandwidth": 0.0,
                                "motion_detected": 0,
                                "timestamp": time.time()
                            }
                            payload = json.dumps(metric).encode('utf-8')
                            sock.sendto(payload, (UDP_IP, UDP_PORT))
                        print(f"[UDP Sender] NVR {nvr['ip']} offline. Broadcasted offline state for its channels.")
                
                # Gather channels to check from online NVRs
                online_nvr_indices = [idx for idx, online in nvr_online_status.items() if online]
                if online_nvr_indices:
                    channels_to_check = []
                    # Check channel 1 if its NVR (NVR 0) is online
                    if 0 in online_nvr_indices:
                        channels_to_check.append(1)
                    
                    # Choose up to 4 other channels from online NVRs in round-robin
                    attempts = 0
                    added = 0
                    max_attempts = NUM_CHANNELS * 2
                    while added < 4 and attempts < max_attempts:
                        next_rr_channel = (next_rr_channel % NUM_CHANNELS) + 1
                        attempts += 1
                        if next_rr_channel in channels_to_check:
                            continue
                        ch_nvr_idx = (next_rr_channel - 1) // 80
                        if ch_nvr_idx in online_nvr_indices:
                            channels_to_check.append(next_rr_channel)
                            added += 1
                    
                    threads = []
                    for c in channels_to_check:
                        t = threading.Thread(target=check_camera, args=(c, False, sock))
                        t.daemon = True
                        t.start()
                        threads.append(t)
                        
                    for t in threads:
                        t.join(timeout=1.5)
            
            # Rate limiting
            elapsed = time.time() - start_cycle
            sleep_time = max(0.05, args.interval - elapsed)
            time.sleep(sleep_time)
            
    except KeyboardInterrupt:
        print("\nStopping UDP Sender...")
    finally:
        sock.close()

if __name__ == "__main__":
    main()

