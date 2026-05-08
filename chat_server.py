#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - chat_server.py (Task 2)

Sequential (single-client-at-a-time) TCP chat server on port 12000.
Uses only the standard `socket` module.

Protocol:
  1. On connect, server sends: 200 OK ; Connected to ChatNet Server
  2. Client sends first non-empty line: display name (or USERNAME <name>)
  3. Subsequent lines are chat messages, formatted as [HH:MM:SS] <username>: <message>
  4. Supports /ping and /throughput for chat_client.py diagnostics.
"""

import socket
import time
from datetime import datetime

HOST = "0.0.0.0"
PORT = 12000
ENCODING = "utf-8"

WELCOME = "200 OK ; Connected to ChatNet Server"

def _now_tag() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _format_line(username: str, message: str) -> str:
    return f"[{_now_tag()}] {username}: {message}"


def _handle_client(conn: socket.socket, addr) -> None:
    """Serve one client until disconnect or error."""
    print(f"[SEQUENTIAL] Connection from {addr}")
    username = "guest"
    pending_user = True

    try:
        conn.sendall((WELCOME + "\n").encode(ENCODING))

        buffer = ""
        while True:
            data = conn.recv(4096)
            if not data:
                print(f"[SEQUENTIAL] {addr} disconnected (EOF).")
                break
            buffer += data.decode(ENCODING, errors="replace")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.rstrip("\r")
                if not line:
                    continue

                # First-message nick: accept plain name or USERNAME <name>
                if pending_user:
                    if line.upper().startswith("USERNAME "):
                        username = line[9:].strip() or username
                    else:
                        username = line.strip() or username
                    conn.sendall(f"[SERVER] Your display name is '{username}'.\n".encode(ENCODING))
                    pending_user = False
                    continue

                if line.strip() == "/ping":
                    ts = time.time()
                    conn.sendall(f"PONG {ts}\n".encode(ENCODING))
                    continue

                if line.startswith("/throughput "):
                    try:
                        size = int(line.split(maxsplit=1)[1].strip())
                    except (ValueError, IndexError):
                        conn.sendall(b"ERR throughput: usage /throughput <bytes>\n")
                        continue
                    size = max(0, min(size, 50_000_000))
                    conn.sendall(f"THROUGHPUT_START:{size}\n".encode(ENCODING))
                    conn.sendall(b"x" * size)
                    continue

                formatted = _format_line(username, line)
                print(formatted)
                conn.sendall((formatted + "\n").encode(ENCODING))
    except (ConnectionResetError, BrokenPipeError, OSError) as e:
        print(f"[SEQUENTIAL] Connection error from {addr}: {e}")
    finally:
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        conn.close()
        print(f"[SEQUENTIAL] Closed connection {addr}")


def main() -> None:
    """Bind, listen, and accept clients one after another."""
    host_ip = socket.gethostbyname(socket.gethostname())
    print(f"ChatNet sequential server starting. Host IP (gethostbyname): {host_ip}")
    print(f"Listening on {HOST}:{PORT} ...")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((HOST, PORT))
        srv.listen(1)

        while True:
            conn, addr = srv.accept()
            _handle_client(conn, addr)


if __name__ == "__main__":
    main()
