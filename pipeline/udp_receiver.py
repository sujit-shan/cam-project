import socket
import json
import sys
import urllib.request
import urllib.error
from kafka import KafkaProducer
from kafka.errors import KafkaError
import os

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
KAFKA_SERVER = os.environ.get("KAFKA_SERVER", "127.0.0.1:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "camera-raw-events")
BACKEND_FALLBACK_URL = os.environ.get("BACKEND_FALLBACK_URL", "http://localhost:4000/api/metrics/udp-fallback")


def main():
    print(f"Starting UDP Receiver on {UDP_IP}:{UDP_PORT}...")
    
    # Initialize socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind((UDP_IP, UDP_PORT))
    except Exception as e:
        print(f"Error binding UDP port {UDP_PORT}: {e}", file=sys.stderr)
        sys.exit(1)
        
    # Try to initialize Kafka Producer
    producer = None
    kafka_online = False
    try:
        # Pre-check if Kafka port is open
        ip, port_str = KAFKA_SERVER.split(":")
        port = int(port_str)
        temp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        temp_sock.settimeout(0.5)
        temp_sock.connect((ip, port))
        kafka_online = True
        temp_sock.close()
    except Exception:
        pass

    if kafka_online:
        try:
            print(f"Connecting to Kafka broker at {KAFKA_SERVER}...")
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_SERVER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                request_timeout_ms=2000,
                max_block_ms=1000
            )
            print("Successfully connected to Kafka broker!")
        except KafkaError as e:
            print(f"[WARNING] Kafka connection failed: {e}. Falling back to Backend HTTP Direct Post.")
        except Exception as e:
            print(f"[WARNING] Could not initialize Kafka: {e}. Falling back to Backend HTTP Direct Post.")
    else:
        print(f"[WARNING] Kafka broker at {KAFKA_SERVER} is offline. Falling back to Backend HTTP Direct Post.")

    try:
        while True:
            data, addr = sock.recvfrom(65535) # buffer size
            try:
                message = json.loads(data.decode('utf-8'))
                
                # Try to send to Kafka first
                kafka_success = False
                if producer:
                    try:
                        future = producer.send(KAFKA_TOPIC, value=message)
                        # Block briefly to ensure message is sent
                        future.get(timeout=0.5)
                        kafka_success = True
                    except Exception as e:
                        # Kafka failed mid-stream, fall back
                        print(f"[WARNING] Failed to send message to Kafka: {e}")
                
                # If Kafka failed or wasn't initialized, forward directly to Node backend HTTP fallback
                if not kafka_success:
                    try:
                        req_data = json.dumps(message).encode('utf-8')
                        req = urllib.request.Request(
                            BACKEND_FALLBACK_URL,
                            data=req_data,
                            headers={'Content-Type': 'application/json'}
                        )
                        # Open and read response (with short timeout)
                        with urllib.request.urlopen(req, timeout=1.0) as response:
                            response.read()
                    except urllib.error.URLError as e:
                        # Backend server might be offline, ignore or print
                        pass
                    except Exception as e:
                        # General request error, ignore
                        pass
                        
            except json.JSONDecodeError:
                print(f"Received malformed JSON from {addr}")
            except Exception as e:
                print(f"Error processing packet: {e}")
                
    except KeyboardInterrupt:
        print("\nStopping UDP Receiver...")
    finally:
        sock.close()
        if producer:
            producer.close()

if __name__ == "__main__":
    main()
