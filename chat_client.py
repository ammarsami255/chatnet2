#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - chat_client.py (Task 2)

Terminal TCP client for ChatNet sequential or threaded servers.

Uses standard `socket` and `threading` (daemon receiver thread).

Diagnostics:
  /ping               — measure RTT via `PONG` echo
  /throughput <n> — ``THROUGHPUT_START:<n>`` line then ``n`` raw bytes; rate in kbps

Usage:
  python chat_client.py [host]

Note: /ping and /throughput contend with background receive —
this client temporarily pauses the receiver thread during those benchmarks.
"""

import socket
import sys
import threading
import time
from typing import Optional

DEFAULT_HOST = "127.0.0.1"
PORT = 12000
ENCODING = "utf-8"

# Thread-safe output lock
_print_lock = threading.Lock()


def _sync_print(*args, **kwargs) -> None:
    """Thread-safe print wrapper."""
    with _print_lock:
        print(*args, **kwargs)


class ChatClient:
    def __init__(self, host: str) -> None:
        self.host = host
        self.sock: Optional[socket.socket] = None
        self._rx_lock = threading.Lock()
        self._rx_alive = threading.Event()
        self._extra_buffer = b""

    def _push_rest(self, data: bytes) -> None:
        self._extra_buffer += data

    def _read_chunk(self) -> Optional[bytes]:
        if self._extra_buffer:
            b = self._extra_buffer
            self._extra_buffer = b""
            return b
        if not self.sock:
            return None
        return self.sock.recv(65536)

    def _recv_line(self) -> Optional[str]:
        buf = b""
        while b"\n" not in buf:
            piece = self._read_chunk()
            if piece is None or piece == b"":
                return None
            buf += piece
            if len(buf) > 4_000_000:
                return None
        line, _, rest = buf.partition(b"\n")
        self._push_rest(rest)
        return line.decode(ENCODING, errors="replace").rstrip("\r")

    def _recv_exact(self, n: int) -> Optional[bytes]:
        out = bytearray()
        while len(out) < n:
            need = n - len(out)
            chunk = self._read_chunk()
            if chunk is None or chunk == b"":
                return None
            out.extend(chunk[:need])
            if len(chunk) > need:
                self._push_rest(chunk[need:])
        return bytes(out)

    def connect_handshake(self, username: str) -> bool:
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.settimeout(30)
            self.sock.connect((self.host, PORT))
        except OSError as e:
            _sync_print(f"[client] Connect failed: {e}")
            return False

        welcome = self._recv_line()
        if welcome is None:
            _sync_print("[client] Closed before greeting.")
            return False
        _sync_print(welcome)
        if "409" in welcome and "Conflict" in welcome:
            return False

        try:
            self.sock.sendall((username.strip() + "\n").encode(ENCODING))
        except OSError as e:
            _sync_print(f"[client] Username send failed: {e}")
            return False

        ack = self._recv_line()
        if ack is None:
            _sync_print("[client] Server closed during registration.")
            return False
        if "409" in ack and "Conflict" in ack:
            _sync_print(ack)
            _sync_print("[client] That nickname is already online — choose another name.")
            return False
        _sync_print(ack)
        return True

    def recv_loop(self) -> None:
        """Background prints inbound chat until `_rx_alive` cleared."""
        self._rx_alive.set()
        while self._rx_alive.is_set() and self.sock:
            try:
                with self._rx_lock:
                    line = self._recv_line()
                if line is None:
                    _sync_print("\n[client] Server closed connection.")
                    break
                _sync_print(line)
            except OSError:
                break
            except Exception as e:
                _sync_print(f"[client] Receiver error: {e}")
                break

    def send_chat(self, text: str) -> None:
        if not self.sock:
            raise OSError("not connected")
        self.sock.sendall((text + "\n").encode(ENCODING))

    def cmd_ping(self) -> None:
        with self._rx_lock:
            t0 = time.perf_counter()
            self.sock.sendall(b"/ping\n")
            line = self._recv_line()
            t1 = time.perf_counter()
        if line is None:
            _sync_print("[client] /ping: empty response.")
            return
        if line.startswith("PONG"):
            _sync_print(f"[client] /ping RTT ≈ {(t1 - t0) * 1000:.3f} ms — {line}")
        else:
            _sync_print(f"[client] /ping: unexpected {line!r}")

    def cmd_throughput(self, nbytes: int) -> None:
        nbytes = max(0, min(int(nbytes), 50_000_000))
        with self._rx_lock:
            self.sock.sendall(f"/throughput {nbytes}\n".encode(ENCODING))
            header = self._recv_line()
            if header is None or not header.startswith("THROUGHPUT_START:"):
                _sync_print(f"[client] /throughput header error: {header!r}")
                return
            try:
                size = int(header.split(":", 1)[1].strip())
            except (ValueError, IndexError):
                _sync_print(f"[client] /throughput bad header: {header!r}")
                return

            start_time = time.time()
            payload = self._recv_exact(size)
            end_time = time.time()

        if payload is None or len(payload) != size:
            _sync_print("[client] /throughput: short read.")
            return

        dt = max(end_time - start_time, 1e-12)
        speed_kbps = (size * 8) / dt / 1000
        _sync_print(f"[client] Throughput: {speed_kbps:.2f} kbps")

    def close(self) -> None:
        self._rx_alive.clear()
        if self.sock:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None


def main() -> None:
    host = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_HOST
    _sync_print(f"[client] Target {host}:{PORT}")
    username = input("Username: ").strip() or "anon"

    client = ChatClient(host)
    if not client.connect_handshake(username):
        client.close()
        return

    rx_thread = threading.Thread(target=client.recv_loop, daemon=True)
    rx_thread.start()

    _sync_print("Commands: /ping, /throughput <bytes>, /quit")
    try:
        while client.sock:
            line = input()
            if line.strip() in ("/quit", "/exit"):
                try:
                    client.send_chat("/quit")
                except OSError:
                    pass
                break

            if line.strip() == "/ping":
                client._rx_alive.clear()
                rx_thread.join(timeout=0.25)
                try:
                    client.cmd_ping()
                finally:
                    client._rx_alive.set()
                    rx_thread = threading.Thread(target=client.recv_loop, daemon=True)
                    rx_thread.start()
                continue

            if line.startswith("/throughput "):
                try:
                    n = int(line.split(maxsplit=1)[1].strip())
                except (ValueError, IndexError):
                    _sync_print("usage: /throughput <integer_bytes>")
                    continue
                client._rx_alive.clear()
                rx_thread.join(timeout=0.25)
                try:
                    client.cmd_throughput(n)
                finally:
                    client._rx_alive.set()
                    rx_thread = threading.Thread(target=client.recv_loop, daemon=True)
                    rx_thread.start()
                continue

            try:
                client.send_chat(line)
            except OSError as e:
                _sync_print(f"[client] send failed: {e}")
                break
    except (KeyboardInterrupt, EOFError):
        _sync_print("\nLeave.")
    finally:
        client.close()


if __name__ == "__main__":
    main()
