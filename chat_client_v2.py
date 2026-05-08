#!/usr/bin/env python3
"""Simple ChatNet CLI client."""

import socket
import threading
import select
import sys

HOST = "127.0.0.1"
PORT = 12000
running = True


def recv_loop():
    global running
    while running:
        try:
            ready, _, _ = select.select([sock], [], [], 0.5)
            if ready:
                data = sock.recv(4096)
                if data:
                    print(data.decode().strip())
        except:
            break


print("=" * 40)
print("ChatNet CLI Client")
print("=" * 40)

host = input("Server [127.0.0.1]: ").strip() or HOST
username = input("Username: ").strip() or "anon"

sock = socket.socket()
sock.connect((host, PORT))

# Welcome
print(sock.recv(1024).decode().strip())

# Send username
sock.sendall(username.encode())
print(sock.recv(1024).decode().strip())

# Start receiver thread
threading.Thread(target=recv_loop, daemon=True).start()

print("\nCommands: /quit, /users, /msg <user> <msg>")
print("-" * 40)

while running:
    try:
        msg = input("> ").strip()
        if not msg:
            continue
        if msg == "/quit":
            sock.sendall(b"/quit\n")
            running = False
            break
        if msg == "/users":
            sock.sendall(b"/users\n")
            continue
        sock.sendall((msg + "\n").encode())
    except EOFError:
        break

sock.close()
print("Disconnected.")
