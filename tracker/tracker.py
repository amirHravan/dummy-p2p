import socket
import threading
import time
from datetime import datetime

class Tracker:
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.files = {}
        self.peers = {}
        self.logs = []
        self.lock = threading.Lock()
        self.heartbeat_timeout = 70

    def start(self):
        udp_thread = threading.Thread(target=self.run_udp_server, daemon=True)
        udp_thread.start()
        threading.Thread(target=self.cleanup_peers, daemon=True).start()
        self.run_command_interface()

    def run_udp_server(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((self.host, self.port))
        print(f"Tracker {self.host}:{self.port} running")

        while True:
            try:
                data, addr = sock.recvfrom(1024)
                threading.Thread(target=self.handle_message, args=(data, addr, sock)).start()
            except:
                break

    def handle_message(self, data, addr, sock):
        message = data.decode().strip()
        parts = message.split()
        if not parts: return

        with self.lock:
            peer_addr = parts[1]
            
            if parts[0] == "REGISTER":
                if len(parts) >= 3:
                    self.handle_register(peer_addr, parts[2], parts[3], sock, addr)
                    
            elif parts[0] == "SHARE":
                if len(parts) >= 3:
                    self.handle_share(peer_addr, parts[2], sock, addr)
                        
            elif parts[0] == "GET":
                if len(parts) >= 2:
                    self.handle_get(peer_addr, parts[2], sock, addr)
                    
            elif parts[0] == "HEARTBEAT":
                self.handle_heartbeat(peer_addr, parts[2])

    def handle_register(self, peer_addr, name, mode, sock, addr):
        prev_mode = self.peers.get(peer_addr, {}).get('mode', '')
        self.peers[peer_addr] = {
            'name': name,
            'last_heartbeat': time.time(),
            'mode': mode
        }
        
        # Remove from files if switching to get mode
        if prev_mode == 'share' and mode == 'get':
            for f in list(self.files.keys()):
                if peer_addr in self.files[f]:
                    self.files[f].remove(peer_addr)
                    if not self.files[f]:
                        del self.files[f]
        
        sock.sendto(b"REGISTER_ACK", addr)
        self.log(f"Peer {name} ({peer_addr}) registered in {mode} mode")

    def handle_share(self, peer_addr, filename, sock, addr):
        if peer_addr not in self.peers:
            return
        if self.peers[peer_addr]['mode'] != 'share':
            return
            
        if filename not in self.files:
            self.files[filename] = set()
        self.files[filename].add(peer_addr)
        sock.sendto(b"SHARE_ACK", addr)
        self.log(f"File {filename} shared by {self.peers[peer_addr]['name']}")

    def handle_get(self, peer_addr, filename, sock, addr):
        requesters_addr = f"{addr[0]}:{addr[1]}"
        seeders = [s for s in self.files.get(filename, []) 
                  if s != requesters_addr and self.peers.get(s, {}).get('mode') == 'share']
        response = f"SEEDERS {' '.join(seeders)}" if seeders else "NO_SEEDERS"
        sock.sendto(response.encode(), addr)
        self.log(f"File {filename} requested by {addr[0]}")

    def handle_heartbeat(self, peer_addr, mode):
        if peer_addr in self.peers:
            self.peers[peer_addr]['last_heartbeat'] = time.time()
            self.log(f"Heartbeat from {self.peers[peer_addr]['name']}", "DEBUG")

        prev_mode = self.peers.get(peer_addr, {}).get('mode', '')
        # Remove from files if switching to get mode
        if prev_mode == 'share' and mode == 'get':
            for f in list(self.files.keys()):
                if peer_addr in self.files[f]:
                    self.files[f].remove(peer_addr)
                    if not self.files[f]:
                        del self.files[f]
        

    def cleanup_peers(self):
        while True:
            time.sleep(self.heartbeat_timeout)
            with self.lock:
                current_time = time.time()
                to_remove = [p for p in list(self.peers.keys()) 
                            if (current_time - self.peers[p]['last_heartbeat']) > self.heartbeat_timeout]
                
                for peer_addr in to_remove:
                    peer_name = self.peers[peer_addr]['name']
                    # Remove from files
                    for f in list(self.files.keys()):
                        if peer_addr in self.files[f]:
                            self.files[f].remove(peer_addr)
                            if not self.files[f]:
                                del self.files[f]
                    # Remove from peers
                    del self.peers[peer_addr]
                    self.log(f"Peer {peer_name} ({peer_addr}) timed out", "WARNING")

    def log(self, message, level="INFO"):
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        entry = f"[{timestamp}] [{level}] {message}"
        self.logs.append(entry)
        print(entry)

    def run_command_interface(self):
        while True:
            cmd = input("Tracker> ").strip()
            if cmd == "all_logs":
                print("\n".join(self.logs))
            elif cmd.startswith("file_logs"):
                parts = cmd.split()
                if len(parts) == 2:
                    print("\n".join([log for log in self.logs if parts[1] in log]))
                else:
                    print("Usage: file_logs <filename>")
            else:
                print("Unknown command")

if __name__ == "__main__":
    import sys
    if len(sys.argv) != 2:
        print("Usage: tracker.py <ip:port>")
        sys.exit(1)
    
    ip, port = sys.argv[1].split(':')
    Tracker(ip, int(port)).start()