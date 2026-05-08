#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - chat_server_threaded.py (Task 3)

Multithreaded TCP chat server with CLI control interface.

Threading model (required architecture):
    * Main CLI loop runs on the process main thread.
    * accept_connections() runs in its own daemon thread — blocking listen() / accept().
    * Each accepted socket is serviced in handle_client on its own daemon thread.
    * clients map is mutated only while holding threading.Lock.
    * Worker threads use queue.Queue for logging to the main thread.

Networking uses only socket + threading.
"""

from __future__ import annotations

import queue
import socket
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, Optional, TypedDict

from smtp_notifier import send_email

HOST = "0.0.0.0"
PORT = 12000
ENCODING = "utf-8"
WELCOME = "200 OK ; Connected to ChatNet Server"
LOG_FILE = Path("server.log")

# Strict /throughput framing: THROUGHPUT_START:<size>\n then exactly size raw octets (no trailer).

# Backlog for simultaneous TCP handshakes (Windows benefits from an explicit cap).
_LISTEN_BACKLOG = min(512, getattr(socket, "SOMAXCONN", 128))


class ClientInfo(TypedDict):
    sock: socket.socket
    ip: str
    udp_port: Optional[int]
    email: str


def _detect_display_ip() -> str:
    try:
        return socket.gethostbyname(socket.gethostname())
    except OSError:
        return "127.0.0.1"


def _peer_label(addr: object) -> str:
    """Format (host, port) as host:port for log lines."""
    try:
        host, port = addr[0], addr[1]  # type: ignore[index]
        return f"{host}:{port}"
    except Exception:
        return str(addr)


class ChatNetThreadedServer:
    """CLI chat server controller."""

    def __init__(self) -> None:
        self._listen_sock: Optional[socket.socket] = None
        self._accept_thread: Optional[threading.Thread] = None
        self._server_running = threading.Event()

        self._clients_lock = threading.Lock()
        self._clients: Dict[str, ClientInfo] = {}

        # Queue for log messages from worker threads
        self._log_queue: queue.Queue[str] = queue.Queue()
        
        # Server info
        self._display_ip = _detect_display_ip()

    def _stamp(self) -> str:
        return datetime.now().strftime("%H:%M:%S")

    def log_event(self, text: str, ts: Optional[str] = None) -> None:
        """Unified logging: print to console and persist to server.log."""
        stamp = ts or self._stamp()
        line = f"[{stamp}] {text}"
        print(line)
        try:
            with LOG_FILE.open("a", encoding=ENCODING, errors="replace") as f:
                f.write(line + "\n")
        except OSError:
            pass

    def _safe_send_line(self, conn: socket.socket, text: str) -> None:
        """Send line to client; ignore errors."""
        try:
            conn.sendall((text + "\n").encode(ENCODING))
        except OSError:
            pass

    def _broadcast_text(self, text: str) -> None:
        """Broadcast text to all clients except sender."""
        with self._clients_lock:
            for username, info in self._clients.items():
                try:
                    info["sock"].sendall((text + "\n").encode(ENCODING))
                except OSError:
                    pass

    def _register_client(self, username: str, conn: socket.socket, addr, email: str = "") -> bool:
        with self._clients_lock:
            if username in self._clients:
                return False
            self._clients[username] = {
                "sock": conn,
                "ip": _peer_label(addr),
                "udp_port": None,
                "email": email,
            }
        self.log_event(f"[SERVER] Client `{username}` registered from {addr}")
        return True

    def _remove_client_registration(self, username: Optional[str], addr) -> None:
        if username is None:
            return
        with self._clients_lock:
            removed = self._clients.pop(username, None)
        if removed:
            self.log_event(f"[SERVER] Client `{username}` disconnected from {addr}")

    def _handle_client(self, conn: socket.socket, addr) -> None:
        """Service one client connection."""
        username: Optional[str] = None
        buffer = bytearray()
        
        try:
            conn.settimeout(300)
            conn.sendall((WELCOME + "\n").encode(ENCODING))
            
            # Read initial registration line
            line_raw = b""
            while b"\n" not in line_raw:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                line_raw += chunk
            
            init_line = line_raw.decode(ENCODING, errors="replace").strip()
            
            # Parse LOGIN:username:email or just username
            if init_line.startswith("LOGIN:"):
                parts = init_line[6:].split(":", 1)
                username = parts[0].strip() or "guest"
                email = parts[1].strip() if len(parts) > 1 else ""
            else:
                username = init_line.strip() or "guest"
                email = ""
            
            # Check for duplicate
            if not self._register_client(username, conn, addr, email):
                self._safe_send_line(conn, "409 Conflict (duplicate nickname)")
                self.log_event(f"[SERVER] Duplicate nickname from {addr}: {username}")
                return
            
            self._safe_send_line(conn, f"[SERVER] Your display name is `{username}`. Welcome!")
            join_banner = f"[{self._stamp()}] [SERVER]: `{username}` joined the room."
            self._broadcast_text(join_banner)
            
            # Message loop
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                buffer.extend(data)
                
                while b"\n" in buffer:
                    line_bytes, _, buffer[:] = [buffer.partition(b"\n")[0], b"", buffer.partition(b"\n")[2]]
                    if not line_bytes:
                        continue
                    
                    line = line_bytes.decode(ENCODING, errors="replace").rstrip("\r")
                    
                    # Handle special commands
                    if line.strip() in {"/quit", "/exit"}:
                        self._safe_send_line(conn, "[SERVER] Goodbye.")
                        break
                    
                    if line.strip() == "/ping":
                        self._safe_send_line(conn, f"PONG {time.time()}")
                        self.log_event(f"[Diagnostics] Client '{username}' requested /ping.")
                        continue
                    
                    if line.startswith("/throughput "):
                        try:
                            size = int(line.split(maxsplit=1)[1].strip())
                        except (ValueError, IndexError):
                            self._safe_send_line(conn, "ERR throughput: usage /throughput <bytes>")
                            continue
                        size = max(0, min(size, 50_000_000))
                        conn.sendall(f"THROUGHPUT_START:{size}\n".encode(ENCODING))
                        conn.sendall(b"x" * size)
                        self.log_event(f"[Diagnostics] Client '{username}' testing /throughput.")
                        continue
                    
                    if line.strip() == "/users":
                        with self._clients_lock:
                            roster_csv = ",".join(sorted(self._clients.keys()))
                        self._safe_send_line(conn, "USERS: " + roster_csv)
                        continue
                    
                    if line.startswith("/msg "):
                        parts = line.split(maxsplit=2)
                        if len(parts) < 3:
                            self._safe_send_line(conn, "ERR usage: /msg <username> <text>")
                            continue
                        target_user = parts[1].strip()
                        pm_text = parts[2]
                        with self._clients_lock:
                            tinfo = self._clients.get(target_user)
                        if tinfo is None:
                            self._safe_send_line(conn, f"ERR user `{target_user}` not connected")
                            continue
                        try:
                            tinfo["sock"].sendall(
                                (f"[{self._stamp()}] [PM] {username}: {pm_text}\n").encode(ENCODING)
                            )
                            self._safe_send_line(conn, f"[PM] sent to `{target_user}`")
                        except OSError as exc:
                            self._safe_send_line(conn, f"[PM] failed for `{target_user}`: {exc}")
                        continue
                    
                    if line.startswith("SET_UDP_PORT:"):
                        raw_port = line.partition(":")[2].strip()
                        try:
                            udp_port = int(raw_port)
                            if udp_port < 1 or udp_port > 65535:
                                raise ValueError("out of range")
                        except ValueError:
                            self._safe_send_line(conn, "UDP_ERR:Invalid UDP port")
                            continue
                        with self._clients_lock:
                            info = self._clients.get(username)
                            if info is not None:
                                info["udp_port"] = udp_port
                        self._safe_send_line(conn, f"UDP_PORT_SET:{udp_port}")
                        self.log_event(f"[Diagnostics] SET_UDP_PORT {username} => {udp_port}")
                        continue
                    
                    if line.startswith("GET_UDP_ADDR:"):
                        target = line.partition(":")[2].strip()
                        with self._clients_lock:
                            target_info = self._clients.get(target)
                        if target_info is not None and target_info["udp_port"] is not None:
                            tip = target_info["ip"]
                            tport = target_info["udp_port"]
                            self._safe_send_line(conn, f"UDP_RES:{tip}:{tport}")
                            self.log_event(f"[Diagnostics] GET_UDP_ADDR {target} => {tip}:{tport}")
                        else:
                            self._safe_send_line(conn, "UDP_ERR:User not found")
                        continue
                    
                    # Regular chat message
                    spoken = f"[{self._stamp()}] {username}: {line}"
                    self.log_event(f"[CHAT] {username}: {line}")
                    self._broadcast_text(spoken)
        
        except OSError as exc:
            self.log_event(f"{addr} `{username}` I/O failure: {exc}")
        except Exception:
            self.log_event(traceback.format_exc())
        finally:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass
            self._remove_client_registration(username, addr)

    def accept_connections(self) -> None:
        """Accept loop running in a worker thread."""
        self.log_event(f"[SERVER] Accept thread started on {HOST}:{PORT}")
        
        while self._server_running.is_set():
            try:
                conn, addr = self._listen_sock.accept()
            except OSError:
                if self._server_running.is_set():
                    self.log_event("[SERVER] Accept error")
                break
            
            # Spawn handler thread
            t = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
            t.start()

    def start_server(self) -> bool:
        """Start the server."""
        if self._server_running.is_set():
            return False
        
        self._listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        
        try:
            self._listen_sock.bind((HOST, PORT))
            self._listen_sock.listen(_LISTEN_BACKLOG)
        except OSError as e:
            self.log_event(f"[SERVER] Bind failed: {e}")
            return False
        
        self._server_running.set()
        
        # Start accept thread
        self._accept_thread = threading.Thread(target=self.accept_connections, daemon=True)
        self._accept_thread.start()
        
        self.log_event(f"[SERVER] Listening on {HOST}:{PORT}")
        self.log_event(f"[SERVER] Use Control+C to stop server")
        return True

    def stop_server(self) -> None:
        """Stop the server."""
        self._server_running.clear()
        
        if self._listen_sock:
            try:
                self._listen_sock.close()
            except OSError:
                pass
            self._listen_sock = None
        
        # Close all client connections
        with self._clients_lock:
            for username, info in list(self._clients.items()):
                try:
                    info["sock"].shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    info["sock"].close()
                except OSError:
                    pass
            self._clients.clear()
        
        self.log_event("[SERVER] Stopped")

    def send_email_notification(self, to_user: str, from_user: str, msg: str, to_email: str) -> None:
        """Send email notification to user when mentioned."""
        try:
            subject = f"ChatNet: {from_user} mentioned you"
            body = f"You were mentioned by {from_user} in ChatNet:\n\n{msg}"
            send_email(to_email, subject, body)
        except Exception as e:
            self.log_event(f"[EMAIL] Failed to notify {to_email}: {e}")


def main() -> None:
    print("=" * 50)
    print("  ChatNet CLI Server")
    print(f"  Server IP: {_detect_display_ip()}")
    print(f"  Port: {PORT}")
    print("=" * 50)
    
    server = ChatNetThreadedServer()
    
    print("\nStarting server...")
    if not server.start_server():
        print("Failed to start server")
        return
    
    print("\nServer started! Press Ctrl+C to stop.\n")
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nShutting down...")
        server.stop_server()
        print("Server stopped.")


if __name__ == "__main__":
    main()
