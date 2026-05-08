#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - chat_client_v2.py (Task 3)

Professional CLI client for the multithreaded ChatNet server.

Features
--------
* Terminal-based chat interface using input() and print()
* Non-blocking receive path using a dedicated worker thread + queue
* Commands:
    - /ping RTT measurement
    - /throughput <n> bulk receive benchmark
    - /sendfile <username> — send file to user via UDP
    - /users show active users
    - /msg <username> <text> send private message
    - /quit exit the application

Run after chat_server_threaded.py is listening on TCP 12000.
"""

from __future__ import annotations

import queue
import re
import select
import socket
import struct
import sys
import threading
import time
from pathlib import Path
from typing import Optional

from dns_resolver import resolve as dns_resolve
from file_sender import udp_send_file

CHAT_PORT = 12000
ENCODING = "utf-8"
LOCAL_DNS = {"chatnet.local": "127.0.0.1"}
FILES_BASE_DIR = Path("ChatNet_Files")

THROUGHPUT_START_PREFIX = "THROUGHPUT_START:"

# Thread-safe output lock for print statements
_print_lock = threading.Lock()


def _sync_print(*args, **kwargs) -> None:
    """Thread-safe print wrapper."""
    with _print_lock:
        print(*args, **kwargs)


def _parse_sendfile_command(text: str) -> tuple[Path, str] | None:
    """
    Exact form: /sendfile <recipient_username>.
    """
    if not text.startswith("/sendfile "):
        return None
    rest = text[len("/sendfile"):].strip()
    pivot = rest.rfind(" ")
    if pivot <= 0:
        return None
    path_str, recipient = rest[:pivot].strip(), rest[pivot:].strip().strip("`\"")
    if not path_str or not recipient:
        return None
    return Path(path_str), recipient


def _pop_line(buf: bytearray) -> str | None:
    """Extract first LF-delimited line from buffer; keep remainder."""
    try:
        idx = buf.index(b"\n")
    except ValueError:
        return None
    raw = bytes(buf[:idx])
    del buf[: idx + 1]
    return raw.decode(ENCODING, errors="replace").rstrip("\r")


class ChatNetworkThread(threading.Thread):
    """Owns TCP socket + feeds CLI output queue with chat lines."""

    def __init__(self, output_queue: "queue.Queue[str]", host: str, udp_port: int) -> None:
        super().__init__(daemon=True)
        self.output_queue = output_queue
        self.host = host
        self.udp_port = int(udp_port)
        self.username = ""
        self.sock: socket.socket | None = None
        self.cmd_queue: queue.Queue[tuple[str, object]] = queue.Queue()
        self.stop_event = threading.Event()
        self._rx_buf = bytearray()

    def connect(self, username: str, email: str) -> tuple[bool, str]:
        """Blocking connect performed before worker starts."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(10)
            s.connect((self.host, CHAT_PORT))
        except OSError as e:
            return False, f"connect failed: {e}"

        greeting = self._blocking_recv_line(s)
        if greeting is None:
            s.close()
            return False, "server closed prior to handshake"

        if "409" in greeting and "Conflict" in greeting:
            s.close()
            return False, "409 Conflict (duplicate nickname)"

        try:
            s.sendall((f"LOGIN:{username}:{email}\n").encode(ENCODING))
        except OSError as e:
            s.close()
            return False, f"login payload send error: {e}"

        reg = self._blocking_recv_line(s)
        if reg is None:
            s.close()
            return False, "Server closed during registration."
        if "409" in reg and "Conflict" in reg:
            s.close()
            return (
                False,
                "This username is already in use — each client needs a unique nickname.",
            )

        self.sock = s
        self.username = username
        self.sock.setblocking(False)
        try:
            self.sock.sendall(f"SET_UDP_PORT:{self.udp_port}\n".encode(ENCODING))
        except OSError as e:
            self.sock.close()
            self.sock = None
            return False, f"failed to register UDP port: {e}"
        return True, f"{greeting}\n{reg}\n[INFO] UDP receiver registered on port {self.udp_port}"

    def disconnect(self) -> None:
        self.stop_event.set()
        sock = self.sock
        self.sock = None
        if sock:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def enqueue_send(self, text: str) -> None:
        self.cmd_queue.put(("send", text))

    def enqueue_users_refresh(self) -> None:
        self.cmd_queue.put(("users", None))

    def enqueue_ping(self, reply_queue: queue.Queue[str]) -> None:
        self.cmd_queue.put(("ping", reply_queue))

    def enqueue_throughput(self, nbytes: int, reply_queue: queue.Queue[str]) -> None:
        self.cmd_queue.put(("throughput", (nbytes, reply_queue)))

    def enqueue_sendfile(self, filepath: Path, recipient_username: str, reply_queue: queue.Queue[str]) -> None:
        self.cmd_queue.put(("sendfile", (filepath, recipient_username, reply_queue)))

    def _blocking_recv_line(self, sock: socket.socket) -> str | None:
        """Blocking LF read."""
        buf = bytearray(self._rx_buf)
        self._rx_buf.clear()
        while b"\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                return None
            buf += chunk
            if len(buf) > 2_000_000:
                return None
        raw_line, _, rest = buf.partition(b"\n")
        if rest:
            self._rx_buf.extend(rest)
        return raw_line.decode(ENCODING, errors="replace").rstrip("\r")

    def _recv_more(self) -> None:
        assert self.sock is not None
        chunk = self.sock.recv(8192)
        if not chunk:
            raise ConnectionError("socket closed")
        self._rx_buf.extend(chunk)

    def _read_line(self) -> str | None:
        line = _pop_line(self._rx_buf)
        if line is not None:
            return line
        while line is None and self.sock is not None:
            r, _, _ = select.select([self.sock], [], [], 0.25)
            if self.stop_event.is_set():
                return None
            if not r:
                continue
            try:
                self._recv_more()
            except ConnectionError:
                return None
            line = _pop_line(self._rx_buf)
        return line

    def _recv_throughput_header_line(self) -> str | None:
        """Blocking: read exactly one LF-terminated ASCII line without consuming binary payload octets."""
        while True:
            try:
                idx = self._rx_buf.index(b"\n")
                break
            except ValueError:
                pass

            if self.sock is None:
                return None
            r, _, _ = select.select([self.sock], [], [], 120.0)
            if self.stop_event.is_set():
                return None
            if not r:
                continue
            try:
                self._recv_more()
            except ConnectionError:
                return None
            if len(self._rx_buf) > 8_000_000:
                return None

        raw = bytes(self._rx_buf[:idx])
        del self._rx_buf[: idx + 1]
        return raw.decode(ENCODING, errors="replace").rstrip("\r")

    def _ensure_line_available(self) -> None:
        while self._rx_buf and b"\n" not in self._rx_buf:
            if self.sock is None:
                break
            r, _, _ = select.select([self.sock], [], [], 0.05)
            if not r:
                continue
            try:
                self._recv_more()
            except ConnectionError:
                break

    def run(self) -> None:
        """Process inbound chat lines and outbound command queue."""
        while not self.stop_event.is_set():
            # Drain commands from queue
            try:
                while True:
                    cmd, arg = self.cmd_queue.get_nowait()
            except queue.Empty:
                pass

            if self.sock is None:
                continue

            if cmd == "send":
                text = str(arg)
                try:
                    self.sock.sendall((text + "\n").encode(ENCODING))
                except OSError:
                    pass
            elif cmd == "users":
                try:
                    self.sock.sendall(b"/users\n")
                except OSError:
                    pass
            elif cmd == "ping":
                rq = arg
                try:
                    self.sock.sendall(b"/ping\n")
                    line = self._read_line()
                    if rq is not None:
                        rq.put(line or "")
                except OSError:
                    if rq is not None:
                        rq.put("")
            elif cmd == "throughput":
                nbytes, rq = arg
                try:
                    self.sock.sendall(f"/throughput {nbytes}\n".encode(ENCODING))
                    header = self._recv_throughput_header_line()
                    if not header or not header.startswith(THROUGHPUT_START_PREFIX):
                        rq.put(f"ERR: {header!r}")
                        continue
                    size = int(header.split(":", 1)[1].strip())
                    remain = size
                    self._ensure_line_available()
                    while remain > 0:
                        piece = self._read_line()
                        if piece is None:
                            break
                        l = min(len(piece.encode()), remain)
                        remain -= l
                    rq.put(f"THROUGHPUT: received {size} bytes")
                except Exception as exc:
                    rq.put(f"ERR: {exc}")
            elif cmd == "sendfile":
                filepath, recipient, rq = arg
                try:
                    self.sock.sendall(f"GET_UDP_ADDR:{recipient}\n".encode(ENCODING))
                    line = self._read_line()
                    if not line or not line.startswith("UDP_RES:"):
                        rq.put(f"User {recipient} not found or no UDP port")
                        continue
                    parts = line.partition(":")
                    udp_info = parts[2].split(":")
                    if len(udp_info) != 2:
                        rq.put("Malformed UDP address")
                        continue
                    target_host, target_port = udp_info
                    target_port = int(target_port)
                    udp_send_file(target_host, target_port, filepath, self.username)
                    rq.put(f"File sent to {recipient}")
                except Exception as exc:
                    rq.put(f"ERR: {exc}")

            # Now handle inbound
            if self.sock is None:
                break
            ready, _, _ = select.select([self.sock], [], [], 0.1)
            if not ready:
                continue
            try:
                self._recv_more()
            except ConnectionError:
                self.output_queue.put("[INFO] Server closed connection.")
                break

            line = _pop_line(self._rx_buf)
            if not line:
                continue
            if line.startswith("USERS: "):
                self.output_queue.put(f"__USERS__{line}")
            else:
                self.output_queue.put(line)


class ChatNetCLI:
    """CLI chat client application."""

    def __init__(self) -> None:
        self.net: Optional[ChatNetworkThread] = None
        self._username = ""
        self._email = ""
        self._output_queue: queue.Queue[str] = queue.Queue()
        self._running = True
        self._udp_port = 0

    def _find_available_udp_port(self) -> int:
        """Find an available UDP port for file receiver."""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("", 0))
            _, port = sock.getsockname()[:2]
            sock.close()
            return port
        except OSError:
            return 9000

    def run(self) -> None:
        """Main CLI entry point."""
        print("=" * 50)
        print("  ChatNet CLI Client")
        print("  Connect to a ChatNet threaded server")
        print("=" * 50)
        
        # Get server address
        host_input = input("Server address [127.0.0.1]: ").strip() or "127.0.0.1"
        
        # Resolve hostname if needed
        try:
            resolved_host = dns_resolve(host_input)
        except Exception:
            resolved_host = host_input
        
        # Get username
        username = input("Username: ").strip() or "anon"
        
        # Get email (optional)
        email = input("Email (optional): ").strip() or ""
        
        # Find a UDP port for file transfers
        self._udp_port = self._find_available_udp_port()
        
        # Create network thread
        self.net = ChatNetworkThread(self._output_queue, resolved_host, self._udp_port)
        
        # Connect
        print(f"\n[INFO] Connecting to {resolved_host}:{CHAT_PORT}...")
        ok, msg = self.net.connect(username, email)
        
        if not ok:
            print(f"[ERROR] {msg}")
            return
        
        print(msg)
        self._username = username
        self.net.start()
        
        # Print help
        print("\n" + "-" * 40)
        print("Commands:")
        print("  /ping              - Measure RTT")
        print("  /throughput <bytes> - Test throughput")
        print("  /users             - List active users")
        print("  /msg <user> <msg>   - Send private message")
        print("  /sendfile <user>    - Send file to user")
        print("  /quit              - Exit")
        print("-" * 40 + "\n")
        
        # Main loop
        self._main_loop()

    def _main_loop(self) -> None:
        """Main input loop."""
        while self._running and self.net and self.net.sock:
            # Check for output in queue
            try:
                while True:
                    msg = self._output_queue.get_nowait()
                    if msg.startswith("__USERS__"):
                        users = msg.split(":", 2)[2].strip()
                        print("\n[USERS] " + users + "\n> ", end="", flush=True)
                    else:
                        print(msg)
            except queue.Empty:
                pass
            
            # Get input
            try:
                line = input("> ").strip()
            except EOFError:
                break
            
            if not line:
                continue
            
            # Process commands
            if line.strip() in ("/quit", "/exit"):
                self._running = False
                if self.net:
                    try:
                        self.net.enqueue_send("/quit")
                    except:
                        pass
                print("[INFO] Goodbye!")
                break
            
            if line.strip() == "/users":
                if self.net and self.net.sock:
                    self.net.enqueue_users_refresh()
                continue
            
            if line.strip() == "/ping":
                if not self.net or not self.net.sock:
                    print("[ERROR] Not connected")
                    continue
                rq: queue.Queue[str] = queue.Queue()
                self.net.enqueue_ping(rq)
                
                def waiter() -> None:
                    line = rq.get()
                    print(f"[diag] {line}")
                
                threading.Thread(target=waiter, daemon=True).start()
                continue
            
            if line.startswith("/throughput "):
                if not self.net or not self.net.sock:
                    print("[ERROR] Not connected")
                    continue
                try:
                    val = int(line.split(maxsplit=1)[1].strip())
                except (ValueError, IndexError):
                    print("Usage: /throughput <bytes>")
                    continue
                rq: queue.Queue[str] = queue.Queue()
                self.net.enqueue_throughput(val, rq)
                
                def waiter() -> None:
                    line = rq.get()
                    print(f"[diag] {line}")
                
                threading.Thread(target=waiter, daemon=True).start()
                continue
            
            # Parse sendfile command
            pf = _parse_sendfile_command(line)
            if pf:
                path_obj, recv_user = pf
                resolved = path_obj.expanduser()
                if not resolved.is_file():
                    print(f"[ERROR] Cannot read file: {resolved}")
                    continue
                
                rq_file: queue.Queue[str] = queue.Queue()
                self.net.enqueue_sendfile(resolved.resolve(), recv_user, rq_file)
                
                def waiter_file() -> None:
                    msg = rq_file.get()
                    print(f"[diag] {msg}")
                
                threading.Thread(target=waiter_file, daemon=True).start()
                continue
            
            # Send regular message
            if self.net and self.net.sock:
                self.net.enqueue_send(line)
        
        # Cleanup
        if self.net:
            self.net.disconnect()
            self.net = None


def main() -> None:
    app = ChatNetCLI()
    app.run()


if __name__ == "__main__":
    main()