# recv_udp.py
import socket

HOST = '0.0.0.0'
PORT = 1162

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind((HOST, PORT))
print(f"Listening for UDP packets on {HOST}:{PORT} ... (press Ctrl+C to stop)")

try:
    while True:
        data, addr = sock.recvfrom(65535)
        print(f"\nReceived {len(data)} bytes from {addr}")
        # not a full SNMP parser — show hex and raw bytes for quick verification
        print("Raw (hex):", data.hex())
        print("Raw (repr):", repr(data[:200]))
except KeyboardInterrupt:
    print("\nStopped.")
finally:
    sock.close()
