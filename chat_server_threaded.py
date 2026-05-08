#!/usr/bin/env python3
"""Simple multithreaded ChatNet server."""

import socket
import threading
from datetime import datetime as dt

HOST = "0.0.0.0"
PORT = 12000
clients = {}
client_lock = threading.Lock()


def log(msg):
    print(f"[{dt.now().strftime('%H:%M:%S')}] {msg}")


def broadcast(msg, sender=None):
    for user, (sock, _) in clients.items():
        if user != sender:
            try:
                sock.sendall((msg + "\n").encode())
            except:
                pass


def handle_client(conn, addr):
    username = None
    try:
        conn.sendall(b"200 OK ; Connected to ChatNet\n")

        # Get username
        username = conn.recv(1024).decode().strip() or "guest"
        with client_lock:
            if username in clients:
                conn.sendall(b"409 Conflict\n")
                return
            clients[username] = (conn, addr)

        conn.sendall(f"[SERVER] Welcome {username}!\n".encode())
        broadcast(f"[{username}] joined", username)
        log(f"Client {username} connected from {addr}")

        # Message loop
        while True:
            data = conn.recv(4096)
            if not data:
                break
            msg = data.decode().strip()

            if msg == "/quit":
                break
            if msg == "/users":
                with client_lock:
                    conn.sendall(f"USERS: {','.join(clients.keys())}\n".encode())
                continue
            if msg.startswith("/msg "):
                parts = msg.split(maxsplit=2)
                if len(parts) >= 3:
                    with client_lock:
                        if parts[1] in clients:
                            clients[parts[1]][0].sendall(f"[{username}] {parts[2]}\n".encode())
                continue

            log(f"{username}: {msg}")
            broadcast(f"[{username}]: {msg}", username)

    except Exception as e:
        log(f"Error: {e}")
    finally:
        with client_lock:
            clients.pop(username, None)
        conn.close()
        log(f"Client {username} disconnected")


def accept_loop():
    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(5)
    log(f"Server running on {HOST}:{PORT}")

    while True:
        conn, addr = server.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()


if __name__ == "__main__":
    accept_loop()
