import socket
import threading
import time
import os
import sys
from datetime import datetime

class Peer:
    def __init__(self, name, peer_addr, download_dir=None):
        self.name = name
        self.ip, self.port = peer_addr.split(':')
        self.port = int(self.port)
        self.mode = "share"
        self.trackers = {}
        self.shared_files = {}
        self.download_dir = download_dir or f"downloads_{self.port}"
        self.running = True
        self.heartbeat_interval = 60
        
        os.makedirs(self.download_dir, exist_ok=True)
        
    def start(self):
        # TCP Server
        self.tcp_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_server.bind((self.ip, self.port))
        self.tcp_server.listen(5)
        threading.Thread(target=self.handle_connections, daemon=True).start()
        print(f"Peer {self.name} started at {self.ip}:{self.port}")
        self.command_interface()

    def log(self, message):
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        print(f"[{timestamp}] [{self.name}] {message}")

    def handle_connections(self):
        while self.running:
            try:
                client, addr = self.tcp_server.accept()
                threading.Thread(target=self.handle_request, args=(client,)).start()
            except:
                break
    
    def set_mode(self, new_mode):
        self.mode = new_mode
        self.log(f"Mode changed to {new_mode}")

        for name, (ip, port) in self.trackers.items():
            self.send_register(name, ip, port)

    def handle_request(self, client):
        try:
            filename = client.recv(1024).decode().strip()
            if filename in self.shared_files:
                with open(self.shared_files[filename], 'rb') as f:
                    client.sendfile(f)
                self.log(f"Sent {filename} to {client.getpeername()}")
            else:
                client.send(b"FILE_NOT_FOUND")
        except Exception as e:
            self.log(f"Request error: {str(e)}")
        finally:
            client.close()

    def add_tracker(self, name, addr):
        try:
            ip, port = addr.split(':')
            self.trackers[name] = (ip, int(port))
            self.log(f"Added tracker {name}")
            self.send_register(name, ip, int(port))
            if not hasattr(self, 'heartbeat_thread'):
                self.heartbeat_thread = threading.Thread(target=self.send_heartbeats, daemon=True)
                self.heartbeat_thread.start()
        except ValueError:
            self.log(f"Invalid tracker address: {addr}")
    
    def send_register(self, name, ip, port):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            msg = f"REGISTER {self.ip}:{self.port} {self.name} {self.mode}"
            sock.sendto(msg.encode(), (ip, port))
            sock.close()
        except Exception as e:
            self.log(f"Register failed for {name}: {str(e)}")

    def send_heartbeats(self):
        while self.running:
            for name, (ip, port) in self.trackers.items():
                try:
                    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    msg = f"HEARTBEAT {self.ip}:{self.port} {self.name} {self.mode}"
                    sock.sendto(msg.encode(), (ip, port))
                    sock.close()
                except Exception as e:
                    self.log(f"Heartbeat failed for {name}: {str(e)}")
            time.sleep(self.heartbeat_interval)

    def share_file(self, filepath):
        if self.mode != "share":
            self.log("Mode is not share")
            return False
        
        if not os.path.exists(filepath):
            self.log(f"File not found: {filepath}")
            return False

        filename = os.path.basename(filepath)
        self.shared_files[filename] = filepath
        
        for name, (ip, port) in self.trackers.items():
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                msg = f"SHARE {self.ip}:{self.port} {filename}"
                sock.sendto(msg.encode(), (ip, port))
                sock.close()
            except Exception as e:
                self.log(f"Share failed with {name}: {str(e)}")
        return True

    def download_file(self, filename):
        if (self.mode != "get") or (filename in self.shared_files):
            self.log(f"bad mode or {filename} exists")
            return False
        
        seeders = set()
        for name, (ip, port) in self.trackers.items():
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                sock.settimeout(2)
                sock.sendto(f"GET {self.ip}:{self.port} {filename}".encode(), (ip, port))
                data, _ = sock.recvfrom(1024)
                if data.decode().startswith("SEEDERS"):
                    seeders.update(data.decode().split()[1:])
                sock.close()
            except:
                continue

        for attempt in range(3):
            for seeder in seeders:
                try:
                    ip, port = seeder.split(':')
                    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                    sock.settimeout(5)
                    sock.connect((ip, int(port)))
                    sock.send(filename.encode())
                    
                    filepath = os.path.join(self.download_dir, filename)
                    with open(filepath, 'wb') as f:
                        while True:
                            data = sock.recv(4096)
                            if not data: break
                            f.write(data)
                            
                    self.log(f"Downloaded {filename} from {seeder}")
                    self.set_mode("share")
                    self.share_file(filepath)
                    return True
                except Exception as e:
                    self.log(f"Attempt {attempt+1} failed: {str(e)}")
            time.sleep(2)
        self.log("Download failed! No seeders available")
        return False

    def command_interface(self):
        while self.running:
            try:
                cmd = input("Peer> ").strip()
                if cmd == "exit":
                    self.running = False
                    self.tcp_server.close()
                elif cmd.startswith("set_mode"):
                    new_mode = cmd.split()[-1]
                    if new_mode in ["get", "share"]:
                        self.set_mode(new_mode)
                elif cmd.startswith("share "):
                    self.share_file(cmd[6:])
                elif cmd.startswith("get "):
                    self.download_file(cmd[4:])
                elif cmd.startswith("add_tracker "):
                    parts = cmd.split(maxsplit=2)
                    if len(parts) == 3:
                        self.add_tracker(parts[1], parts[2])
                    else:
                        self.log("Usage: add_tracker <name> <ip:port>")
                else:
                    self.log("Unknown command")
            except Exception as e:
                self.log(f"Command error: {str(e)}")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: peer.py <name> <ip:port> [download_dir]")
        sys.exit(1)
    
    name = sys.argv[1]
    addr = sys.argv[2]
    download_dir = sys.argv[3] if len(sys.argv) > 3 else None
    
    peer = Peer(name, addr, download_dir)
    peer.start()
    