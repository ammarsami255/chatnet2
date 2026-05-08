#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - chat_server_threaded.py (Task 3)

Multithreaded TCP chat server with a Tkinter control panel.

Threading model (required architecture):
    * Tkinter ``mainloop()`` runs on the process main thread.
    * ``accept_connections()`` runs in its own daemon thread — blocking ``listen()`` / ``accept()``.
    * Each accepted socket is serviced in ``handle_client`` on its own daemon thread.
    * ``clients`` map is mutated only while holding ``threading.Lock``.
    * Worker threads never call ``Tk.after`` directly; they push callables onto a
      ``queue.Queue`` drained by ``_pump_gui_queue`` on the main thread (Tcl/Tk is not thread-safe).

Networking uses only ``socket`` + ``threading`` plus ``tkinter`` for the UI.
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

import tkinter as tk
from tkinter import messagebox
from tkinter import scrolledtext

HOST = "0.0.0.0"
PORT = 12000
ENCODING = "utf-8"
WELCOME = "200 OK ; Connected to ChatNet Server"
LOG_FILE = Path("server.log")

# Strict /throughput framing: ``THROUGHPUT_START:<size>\\n`` then exactly ``size`` raw octets (no trailer).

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
    """Format ``(host, port)`` as ``host:port`` for log lines."""
    try:
        host, port = addr[0], addr[1]  # type: ignore[index]
        return f"{host}:{port}"
    except Exception:
        return str(addr)


class ChatNetThreadedServerApp(tk.Tk):
    """
    Tkinter shell around the chat server controller.

    The accept loop executes in ``accept_connections`` inside a worker thread spawned
    from "Start Server". Each client spins up ``handle_client`` in another worker thread.
    """

    def __init__(self) -> None:
        super().__init__()
        self.title("ChatNet — Multithreaded Server")
        self.geometry("1000x640")
        self.minsize(820, 480)
        self.configure(bg="#0f172a")

        self._listen_sock: Optional[socket.socket] = None
        self._accept_thread: Optional[threading.Thread] = None
        self._server_running = threading.Event()

        self._clients_lock = threading.Lock()
        self._clients: Dict[str, ClientInfo] = {}

        # Worker threads must NEVER call ``Tk.after`` directly (Tcl is not thread-safe).
        # They enqueue callables here; only ``_pump_gui_queue`` (main thread) runs them.
        self._gui_queue = queue.Queue()  # Callables scheduled for the Tk main thread only

        self._build_ui()
        self.after(0, self._pump_gui_queue)

    # ---------------------------------------------------------------- GUI construction
    def _build_ui(self) -> None:
        outer = tk.Frame(self, bg="#0f172a")
        outer.pack(fill=tk.BOTH, expand=True, padx=12, pady=12)

        hdr = tk.Frame(outer, bg="#0f172a")
        hdr.pack(fill=tk.X)

        display_ip = _detect_display_ip()
        self.banner = tk.Label(
            hdr,
            text=f"Server IP: {display_ip}    Port: {PORT}",
            fg="#e2e8f0",
            bg="#0f172a",
            font=("Segoe UI", 13, "bold"),
        )
        self.banner.pack(anchor="w")

        body = tk.Frame(outer, bg="#0f172a")
        body.pack(fill=tk.BOTH, expand=True, pady=(14, 0))

        sidebar = tk.Frame(body, bg="#111827", highlightbackground="#1e293b", highlightthickness=1)
        sidebar.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 12))

        tk.Label(
            sidebar,
            text="Active Connections",
            fg="#cbd5f5",
            bg="#111827",
            font=("Segoe UI Semibold", 10),
        ).pack(pady=(10, 4))

        self._conn_listbox = tk.Listbox(
            sidebar,
            width=26,
            height=26,
            bg="#111827",
            fg="#e2e8f0",
            selectbackground="#1d4ed8",
            bd=0,
            highlightthickness=0,
            activestyle="dotbox",
            font=("Consolas", 10),
        )
        self._conn_listbox.pack(fill=tk.BOTH, expand=True, padx=8, pady=(4, 10))

        log_frame = tk.Frame(body, bg="#0f172a")
        log_frame.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        tk.Label(log_frame, text="Server Logs", fg="#cbd5f5", bg="#0f172a", font=("Segoe UI", 11, "bold")).pack(
            anchor="w", pady=(0, 6)
        )

        self._log_area = scrolledtext.ScrolledText(
            log_frame,
            wrap=tk.WORD,
            state=tk.DISABLED,
            bg="#020617",
            fg="#f8fafc",
            insertbackground="#38bdf8",
            font=("Consolas", 10),
            height=26,
            relief=tk.FLAT,
        )
        self._log_area.pack(fill=tk.BOTH, expand=True)

        ctrl = tk.Frame(outer, bg="#0f172a")
        ctrl.pack(fill=tk.X, pady=(14, 0))

        style = {"bd": 0, "padx": 18, "pady": 10, "font": ("Segoe UI", 10, "bold")}

        self._btn_start = tk.Button(
            ctrl, text="Start Server", command=self._on_start_server, bg="#047857", fg="#fff", **style
        )
        self._btn_start.pack(side=tk.LEFT)

        self._btn_stop = tk.Button(
            ctrl,
            text="Stop Server",
            command=self._on_stop_server,
            bg="#991b1b",
            fg="#fff",
            state=tk.DISABLED,
            **style,
        )
        self._btn_stop.pack(side=tk.LEFT, padx=(12, 0))

        self.after(250, lambda: self._log_line_gui(f"Ready — press Start Server (listening on {HOST}:{PORT})."))

    # ---------------------------------------------------------------- Thread-safe Tk helpers (queue + main-thread pump only)

    def _pump_gui_queue(self) -> None:
        """Drain GUI work queued by networking threads; runs exclusively on the Tk main thread."""
        for _ in range(256):
            try:
                fn = self._gui_queue.get_nowait()
            except queue.Empty:
                break
            try:
                fn()
            except tk.TclError:
                pass
            except Exception:
                traceback.print_exc()
        try:
            self.after(25, self._pump_gui_queue)
        except tk.TclError:
            pass

    def _invoke_gui(self, fn: Callable[..., None]) -> None:
        """Thread-safe: callable ``fn`` will run on the Tk main thread via the queue + pump."""
        self._gui_queue.put(fn)

    def _apply_log_line(self, text: str, ts: Optional[str] = None) -> None:
        """Must run on main thread only — mutates GUI and persists to disk."""
        stamp = ts or datetime.now().strftime("%H:%M:%S")
        line = f"[{stamp}] {text}\n"
        self._log_area.configure(state=tk.NORMAL)
        self._log_area.insert(tk.END, line)
        self._log_area.see(tk.END)
        self._log_area.configure(state=tk.DISABLED)
        try:
            # `with open` guarantees close/flush so log_server.py sees updates immediately.
            with LOG_FILE.open("a", encoding=ENCODING, errors="replace") as f:
                f.write(line)
        except OSError:
            # Do not break server operation if disk logging fails.
            pass

    def log_event(self, text: str, ts: Optional[str] = None) -> None:
        """Unified logging sink: schedules GUI append + immediate append to `server.log`."""
        stamp = ts or datetime.now().strftime("%H:%M:%S")
        self._invoke_gui(lambda s=stamp, t=text: self._apply_log_line(t, ts=s))

    def _log_line_gui(self, text: str, ts: Optional[str] = None) -> None:
        """Compatibility wrapper; routes all logging through `log_event`."""
        self.log_event(text, ts=ts)

    def _log_line_net(self, text: str) -> None:
        """Compatibility wrapper for worker-thread logs."""
        self.log_event(text)

    def _paint_connection_names(self, names: list[str]) -> None:
        """Must run on main thread only."""
        self._conn_listbox.delete(0, tk.END)
        for nm in sorted(names):
            self._conn_listbox.insert(tk.END, nm)

    def _refresh_connection_list(self, frozen_names: Optional[list[str]] = None) -> None:
        snapshot = frozen_names if frozen_names is not None else self._snapshot_usernames()
        snap_copy = list(snapshot)
        self._invoke_gui(lambda: self._paint_connection_names(list(snap_copy)))

    def _snapshot_usernames(self) -> list[str]:
        with self._clients_lock:
            return sorted(self._clients.keys())

    # ---------------------------------------------------------------- Server lifecycle

    def _on_start_server(self) -> None:
        if self._server_running.is_set():
            messagebox.showinfo("ChatNet Server", "Server already running.")
            return

        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((HOST, PORT))
            sock.listen(_LISTEN_BACKLOG)
            self._listen_sock = sock
        except OSError as exc:
            messagebox.showerror("ChatNet Server", f"Unable to bind {HOST}:{PORT}\n{exc}")
            self._listen_sock = None
            return

        self._server_running.set()
        self._btn_start.configure(state=tk.DISABLED)
        self._btn_stop.configure(state=tk.NORMAL)

        thr = threading.Thread(target=self.accept_connections, name="chatnet-accept", daemon=True)
        self._accept_thread = thr
        thr.start()
        self._log_line_gui(f"Listening thread started ({HOST}:{PORT}).")

    def _on_stop_server(self) -> None:
        if not self._server_running.is_set():
            return

        self._server_running.clear()

        listen_ref = self._listen_sock
        self._listen_sock = None
        if listen_ref is not None:
            try:
                listen_ref.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                listen_ref.close()
            except OSError:
                pass

        with self._clients_lock:
            client_items = list(self._clients.items())
            self._clients.clear()

        for uname, cinfo in client_items:
            csock = cinfo["sock"]
            try:
                csock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                csock.close()
            except OSError:
                pass
            self._log_line_gui(f"Closed socket for `{uname}`.")

        accept_thr = self._accept_thread
        self._accept_thread = None

        self._refresh_connection_list([])
        self._btn_start.configure(state=tk.NORMAL)
        self._btn_stop.configure(state=tk.DISABLED)

        self._log_line_gui("Server stopped.")

        if accept_thr and accept_thr.is_alive():
            accept_thr.join(timeout=2.0)

    # ---------------------------------------------------------------- Accept loop (dedicated listener thread)

    def accept_connections(self) -> None:
        """Exclusive thread for blocking ``listen`` / ``accept`` (never runs on Tk mainloop)."""
        self._log_line_net("[accept-loop] Listening for TCP clients…")
        listen_sock = self._listen_sock

        while self._server_running.is_set() and listen_sock is not None:
            try:
                conn, addr = listen_sock.accept()
            except OSError:
                break
            except Exception:
                self._log_line_net(f"[accept-loop] unexpected error:\n{traceback.format_exc()}")
                continue

            try:
                conn.setblocking(True)
                if hasattr(socket, "TCP_NODELAY") and hasattr(socket, "IPPROTO_TCP"):
                    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError as exc:
                self._log_line_net(f"[accept] socket tune failed for {addr}: {exc}")

            self._log_line_net(f"[accept] New TCP connection from {_peer_label(addr)} (dispatching handle_client).")
            threading.Thread(target=self.handle_client, args=(conn, addr), daemon=True).start()

            listen_sock = self._listen_sock

        self._log_line_net("[accept-loop] Stopped.")

    # ---------------------------------------------------------------- Socket helpers per client thread

    @staticmethod
    def _safe_send_line(conn: socket.socket, text: str) -> None:
        conn.sendall((text + "\n").encode(ENCODING))

    @staticmethod
    def _stamp() -> str:
        return datetime.now().strftime("%H:%M:%S")

    def _broadcast_text(self, line: str) -> None:
        """Multicast one logical line (+ newline) to every currently registered peer."""
        with self._clients_lock:
            roster = [(nick, info["sock"]) for nick, info in self._clients.items()]

        for nick, sock in roster:
            try:
                sock.sendall((line + "\n").encode(ENCODING))
            except OSError as exc:
                self._log_line_net(f"[broadcast] failed for `{nick}`: {exc}")

    def _remove_client_registration(self, username: Optional[str], addr: object) -> None:
        """Lock-protected teardown + Tk listbox repaint + farewell broadcast."""
        if not username:
            return

        with self._clients_lock:
            self._clients.pop(username, None)
            snapshot = sorted(self._clients.keys())

        self._refresh_connection_list(snapshot)
        self._log_line_net(f"[DISCONNECT] Client {username} left the room")
        self._broadcast_text(f"[{self._stamp()}] [SERVER]: `{username}` left the room.")
        print(f"Active connections/threads: {threading.active_count()}")

    def send_email_notification(self, mentioned_user: str, sender_name: str, chat_message: str, receiver_email: str) -> None:
        """Send SMTP notification for @mention events via raw socket notifier."""
        try:
            subject = f"ChatNet Alert: {sender_name} mentioned you!"
            body = (
                f"Hello {mentioned_user},\n\n"
                f"You were mentioned by {sender_name} in ChatNet:\n\n"
                f"'{chat_message}'\n\n"
                "-- ChatNet System"
            )
            send_email(receiver_email, subject, body)
            self.log_event(f"[SMTP] Notification sent for '@{mentioned_user}'")
        except Exception as exc:
            self.log_event(f"[SMTP] Notification failed for '@{mentioned_user}': {exc}")

    def handle_client(self, conn: socket.socket, addr: tuple[object, ...]) -> None:
        """Dedicated thread servicing one persistent TCP chat session."""
        username: Optional[str] = None

        try:
            self._safe_send_line(conn, WELCOME)

            buffer = ""
            pending_name = True

            while True:
                data = conn.recv(8192)
                if not data:
                    break

                buffer += data.decode(ENCODING, errors="replace")
                while "\n" in buffer:
                    raw_line, buffer = buffer.split("\n", 1)
                    line = raw_line.rstrip("\r")
                    if not line:
                        continue

                    if pending_name:
                        login_line = line.strip()
                        email = ""
                        if login_line.startswith("LOGIN:"):
                            payload = login_line[len("LOGIN:") :]
                            if ":" in payload:
                                name, email = payload.split(":", 1)
                                name = name.strip()
                                email = email.strip()
                            else:
                                name = payload.strip()
                        else:
                            # Backward-compatible: legacy clients still send only a username.
                            name = login_line
                        if not name:
                            self._safe_send_line(conn, "[SERVER] Username required.")
                            continue

                        peer_ip_str = str(addr[0])

                        with self._clients_lock:
                            conflict = name in self._clients
                            if not conflict:
                                self._clients[name] = {
                                    "sock": conn,
                                    "ip": peer_ip_str,
                                    "udp_port": None,
                                    "email": email,
                                }

                        if conflict:
                            self._safe_send_line(conn, "409 Conflict")
                            try:
                                conn.shutdown(socket.SHUT_RDWR)
                            except OSError:
                                pass
                            conn.close()
                            self._log_line_net(
                                f"[409] nickname `{name}` already online (rejected {_peer_label(addr)})."
                            )
                            return

                        username = name
                        pending_name = False
                        # Explicit registration ACK so clients can detect 409 vs success (same nick = 409 only).
                        try:
                            self._safe_send_line(conn, "200 OK ; Registered")
                        except OSError:
                            with self._clients_lock:
                                self._clients.pop(username, None)
                            raise

                        self._log_line_net(
                            f"[CONNECT] Client {username} joined from {_peer_label(addr)}"
                        )
                        snapshot = self._snapshot_usernames()
                        print(f"Active connections/threads: {threading.active_count()}")
                        self._refresh_connection_list(snapshot)
                        join_banner = f"[{self._stamp()}] [SERVER]: `{username}` joined the room."
                        self._broadcast_text(join_banner)
                        continue

                    assert username is not None

                    if line.strip() in {"/quit", "/exit"}:
                        self._safe_send_line(conn, "[SERVER] Goodbye.")
                        break

                    if line.strip() == "/ping":
                        self._safe_send_line(conn, f"PONG {time.time()}")
                        self._log_line_net(
                            f"[Diagnostics] Client '{username}' requested /ping. Responded."
                        )
                        continue

                    if line.startswith("/throughput "):
                        try:
                            size = int(line.split(maxsplit=1)[1].strip())
                        except (ValueError, IndexError):
                            self._safe_send_line(conn, "ERR throughput: usage /throughput <bytes>")
                            self._log_line_net(
                                f"[Diagnostics] Client '{username}' requested /throughput. Invalid arguments."
                            )
                            continue
                        size = max(0, min(size, 50_000_000))
                        conn.sendall(f"THROUGHPUT_START:{size}\n".encode("utf-8"))
                        conn.sendall(b"x" * size)
                        self._log_line_net(f"[Diagnostics] Client '{username}' testing /throughput.")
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
                            self._log_line_net(
                                f"[Diagnostics] SET_UDP_PORT invalid from `{username}`: {raw_port!r}"
                            )
                            continue
                        with self._clients_lock:
                            info = self._clients.get(username)
                            if info is not None:
                                info["udp_port"] = udp_port
                        self._safe_send_line(conn, f"UDP_PORT_SET:{udp_port}")
                        self._log_line_net(
                            f"[Diagnostics] SET_UDP_PORT `{username}` => {udp_port}"
                        )
                        continue

                    # Directory lookup for UDP /sendfile (username → observed TCP peer IP + reported UDP port).
                    if line.startswith("GET_UDP_ADDR:"):
                        target = line.partition(":")[2].strip()
                        if not target:
                            self._safe_send_line(conn, "UDP_ERR:User not found")
                            self._log_line_net(
                                f"[Diagnostics] GET_UDP_ADDR from `{username}` with empty username."
                            )
                            continue
                        with self._clients_lock:
                            target_info = self._clients.get(target)
                        if target_info is not None and target_info["udp_port"] is not None:
                            tip = target_info["ip"]
                            tport = target_info["udp_port"]
                            self._safe_send_line(conn, f"UDP_RES:{tip}:{tport}")
                            self._log_line_net(
                                f"[Diagnostics] GET_UDP_ADDR `{target}` → {tip}:{tport} "
                                f"(queried by `{username}`)"
                            )
                        else:
                            self._safe_send_line(conn, "UDP_ERR:User not found")
                            self._log_line_net(
                                f"[Diagnostics] GET_UDP_ADDR `{target}` not found or missing UDP port "
                                f"(queried by `{username}`)."
                            )
                        continue

                    msg_text = line
                    if "@" in msg_text:
                        for word in msg_text.split():
                            if len(word) <= 1 or not word.startswith("@"):
                                continue
                            mentioned_user = word[1:].rstrip(".,!?;:)]}\"'")
                            if not mentioned_user:
                                continue
                            with self._clients_lock:
                                m_info = self._clients.get(mentioned_user)
                            if m_info is None:
                                continue
                            receiver_email = m_info.get("email", "").strip()
                            if not receiver_email:
                                continue
                            threading.Thread(
                                target=self.send_email_notification,
                                args=(mentioned_user, username, msg_text, receiver_email),
                                daemon=True,
                            ).start()

                    spoken = f"[{self._stamp()}] {username}: {line}"
                    self._log_line_net(f"[CHAT] {username}: {line}")
                    self._broadcast_text(spoken)

        except OSError as exc:
            self._log_line_net(f"{addr} `{username}` I/O failure: {exc}")
        except Exception:
            self._log_line_net(traceback.format_exc())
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


def main() -> None:
    app = ChatNetThreadedServerApp()

    def on_close() -> None:
        try:
            if app._server_running.is_set():
                app._on_stop_server()
        finally:
            app.destroy()

    app.protocol("WM_DELETE_WINDOW", on_close)
    app.mainloop()


if __name__ == "__main__":
    main()
