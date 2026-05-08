#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - chat_client_v2.py (Task 3)

Professional ``tkinter`` GUI client for the multithreaded ChatNet server.

Features
--------
* Scrollable transcript (read-only) + active user list (refreshed via ``/users``).
* Non-blocking receive path using a dedicated worker thread + ``select.select``.
* Commands exposed through UI actions:
    - ``/ping`` RTT measurement
    - ``/throughput <n>`` bulk receive benchmark
    - ``/sendfile <filepath> <username>`` — server directory lookup (`GET_UDP_ADDR`) then UDP to peer on the
      recipient's dynamically registered receiver port.

Run after ``chat_server_threaded.py`` is listening on TCP 12000.
"""

from __future__ import annotations

import queue
import re
import select
import shutil
import socket
import subprocess
import sys
import threading
import time
import traceback
import webbrowser
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, simpledialog, ttk
from typing import Optional

CHAT_PORT = 12000
ENCODING = "utf-8"
LOCAL_DNS = {"chatnet.local": "127.0.0.1"}
FILES_BASE_DIR = Path("ChatNet_Files")

THROUGHPUT_START_PREFIX = "THROUGHPUT_START:"


def _parse_sendfile_command(text: str) -> tuple[Path, str] | None:
    """
    Exact form: ``/sendfile <filename> <recipient_username>``.
    Paths may contain spaces; the recipient username is taken as the last whitespace-delimited token.
    """
    if not text.startswith("/sendfile "):
        return None
    rest = text[len("/sendfile") :].strip()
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
    """Owns TCP socket + feeds GUI queue with chat lines."""

    def __init__(self, gui_queue: "queue.Queue[str]", host: str, udp_port: int) -> None:
        super().__init__(daemon=True)
        self.gui_queue = gui_queue
        self.host = host
        self.udp_port = int(udp_port)
        self.username = ""
        self.sock: socket.socket | None = None
        self.cmd_queue: queue.Queue[tuple[str, object]] = queue.Queue()
        self.stop_event = threading.Event()
        self._rx_buf = bytearray()

    def connect(self, username: str, email: str) -> tuple[bool, str]:
        """Blocking connect performed from GUI thread before worker starts."""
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

        # Must read registration result: duplicate nick => 409 and closed by server.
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
        # Show server greeting plus registration line in the transcript.
        return True, f"{greeting}\n{reg}\n[system] UDP receiver registered on dynamic port {self.udp_port}"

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
        """Blocking LF read; merges any bytes already sitting in ``_rx_buf`` (handshake-safe)."""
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
        """
        Blocking: read exactly one LF-terminated ASCII line without consuming binary payload octets.
        Coalescing-safe: leftover bytes after ``\\n`` remain in ``_rx_buf`` for payload consumption.
        """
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
        return raw.decode("utf-8", errors="replace").rstrip("\r")

    def _consume_throughput_payload_bytes(self, total: int) -> bool:
        """
        Consume exactly ``total`` bytes from stream (buffer + recv). Never UTF-8-decode payload.
        Excess octets from the last recv are pushed back onto ``_rx_buf`` for subsequent chat decoding.
        """
        remaining = int(total)
        if remaining < 0:
            return False
        if remaining == 0:
            return True
        sock = self.sock
        while remaining > 0:
            buf_len = len(self._rx_buf)
            if buf_len >= remaining:
                del self._rx_buf[:remaining]
                return True
            if buf_len > 0:
                del self._rx_buf[:]  # entire prefix is payload-only
                remaining -= buf_len
                continue
            if sock is None:
                return False
            r, _, _ = select.select([sock], [], [], 120.0)
            if self.stop_event.is_set():
                return False
            if not r:
                continue
            try:
                chunk = sock.recv(4096)
            except OSError:
                return False
            if not chunk:
                return False
            if len(chunk) <= remaining:
                remaining -= len(chunk)
                continue
            # More than ``remaining``: keep tail for UTF-8 line parser.
            self._rx_buf.extend(chunk[remaining:])
            return True
        return True

    def _handle_ping(self, reply: queue.Queue[str]) -> None:
        assert self.sock is not None
        t0 = time.perf_counter()
        try:
            self.sock.sendall(b"/ping\n")
        except OSError as e:
            reply.put(f"ping send error: {e}")
            return
        line = self._read_line()
        t1 = time.perf_counter()
        if line is None:
            reply.put("ping: no reply")
            return
        reply.put(f"RTT {(t1 - t0) * 1000:.3f} ms — {line}")

    def _handle_throughput(self, nbytes: int, reply: queue.Queue[str]) -> None:
        """
        Length-prefixed throughput: ASCII ``THROUGHPUT_START:<size>\\n``, then ``size`` raw bytes (ASCII ``x``),
        decoded only by byte count — no END marker — so TCP coalescing cannot break framing.
        """
        assert self.sock is not None
        try:
            self.sock.sendall(f"/throughput {nbytes}\n".encode(ENCODING))

            hdr_decoded = self._recv_throughput_header_line()
            if hdr_decoded is None:
                reply.put("throughput: no header line")
                return
            if not hdr_decoded.startswith(THROUGHPUT_START_PREFIX):
                reply.put(f"throughput: expected THROUGHPUT_START, got {hdr_decoded!r}")
                return

            try:
                size = int(hdr_decoded.split(":", 1)[1].strip())
            except (IndexError, ValueError):
                reply.put(f"throughput: bad THROUGHPUT_START line {hdr_decoded!r}")
                return

            start_time = time.time()
            if not self._consume_throughput_payload_bytes(size):
                reply.put("throughput: incomplete payload")
                return
            end_time = time.time()

            dt = max(end_time - start_time, 1e-12)
            speed_kbps = (size * 8) / dt / 1000
            reply.put(f"Throughput: {speed_kbps:.2f} kbps")
        except (ValueError, OSError, IndexError) as e:
            reply.put(f"throughput failure: {e}")

    def _handle_sendfile(
        self,
        filepath: Path,
        recipient_username: str,
        reply: queue.Queue[str],
    ) -> None:
        assert self.sock is not None

        resolved = filepath.expanduser().resolve(strict=False)

        try:
            from file_sender import udp_send_file
        except ImportError as exc:
            reply.put(f"sendfile: cannot load file_sender ({exc})")
            return

        if not resolved.is_file():
            reply.put(f"/sendfile: not a readable file → {resolved}")
            return

        me = (self.username or "unknown").strip() or "unknown"
        archive_dir = FILES_BASE_DIR / me
        archive_dir.mkdir(parents=True, exist_ok=True)

        try:
            self.sock.sendall(f"GET_UDP_ADDR:{recipient_username}\n".encode(ENCODING))
        except OSError as exc:
            reply.put(f"sendfile: TCP send failed ({exc})")
            return

        while True:
            line = self._read_line()
            if line is None:
                reply.put("sendfile: disconnected while waiting for directory reply")
                return

            if line.startswith("UDP_RES:"):
                parts = line.split(":", 2)
                if len(parts) != 3:
                    reply.put(f"sendfile: malformed UDP_RES ({line!r})")
                    return
                dest_ip = parts[1].strip()
                try:
                    dest_port = int(parts[2].strip())
                except ValueError:
                    reply.put(f"sendfile: invalid UDP port in response ({line!r})")
                    return
                if not dest_ip or dest_port < 1 or dest_port > 65535:
                    reply.put(f"sendfile: invalid UDP target from directory service ({line!r})")
                    return
                try:
                    stem, ext = resolved.stem, resolved.suffix
                    archived_name = f"{stem}_sent_to_{recipient_username}{ext}"
                    archived_path = archive_dir / archived_name
                    shutil.copy2(resolved, archived_path)
                    udp_send_file(dest_ip, dest_port, resolved, sender_username=me)
                except Exception as exc:
                    reply.put(f"UDP send failed: {exc}")
                    return
                reply.put(
                    f"Sent `{resolved.name}` → `{recipient_username}` @ {dest_ip}:{dest_port} "
                    f"(archived: {archived_path})"
                )
                return

            if line.startswith("UDP_ERR:"):
                reply.put(line[len("UDP_ERR:") :].strip() or line)
                return
            if line.startswith("IP_ERR:"):
                reply.put(line[len("IP_ERR:") :].strip() or line)
                return

            if line.startswith("USERS:"):
                users_csv = line.split(":", 1)[1].strip()
                self.gui_queue.put(f"__USERS__::{users_csv}")
            else:
                self.gui_queue.put(line)

    def _handle_users(self) -> None:
        assert self.sock is not None
        try:
            self.sock.sendall(b"/users\n")
        except OSError:
            self.gui_queue.put("[system] Failed to refresh /users.")

    def run(self) -> None:
        try:
            while not self.stop_event.is_set() and self.sock:
                # Drain UI-issued commands before waiting on the socket.
                while True:
                    try:
                        op, payload = self.cmd_queue.get_nowait()
                    except queue.Empty:
                        break
                    if not self.sock:
                        break
                    if op == "send" and isinstance(payload, str):
                        try:
                            self.sock.sendall((payload + "\n").encode(ENCODING))
                        except OSError as e:
                            self.gui_queue.put(f"[system] send error: {e}")
                    elif op == "users":
                        self._handle_users()
                    elif op == "ping" and isinstance(payload, queue.Queue):
                        self._handle_ping(payload)
                    elif op == "throughput" and isinstance(payload, tuple):
                        nbytes, rq = payload
                        self._handle_throughput(int(nbytes), rq)
                    elif (
                        op == "sendfile"
                        and isinstance(payload, tuple)
                        and len(payload) == 3
                    ):
                        sf_path, sf_user, sf_reply = payload
                        self._handle_sendfile(sf_path, str(sf_user), sf_reply)

                sock = self.sock
                if not sock:
                    break

                readable, _, _ = select.select([sock], [], [], 0.1)
                if self.stop_event.is_set():
                    break
                if not readable:
                    continue

                try:
                    self._recv_more()
                except ConnectionError:
                    self.gui_queue.put("[system] Disconnected from server.")
                    break

                while True:
                    line = _pop_line(self._rx_buf)
                    if line is None:
                        break
                    if line.startswith("USERS:"):
                        users_csv = line.split(":", 1)[1].strip()
                        self.gui_queue.put(f"__USERS__::{users_csv}")
                    elif line.startswith("UDP_PORT_SET:"):
                        continue
                    else:
                        self.gui_queue.put(line)
        finally:
            self.disconnect()


class ChatNetApp(tk.Tk):
    def __init__(self) -> None:
        super().__init__()
        self.title("ChatNet — GUI Client")
        self.geometry("960x600")
        self.configure(bg="#0f172a")

        self.net: ChatNetworkThread | None = None
        self.gui_queue: queue.Queue[str] = queue.Queue()
        self._users_after_id: Optional[int] = None  # Tk after() job id (int); None if inactive
        self._username: str = ""

        self._udp_stop = threading.Event()
        self._udp_thread: Optional[threading.Thread] = None
        self._udp_socket: Optional[socket.socket] = None
        self._udp_port: Optional[int] = None
        self._mention_box: Optional[tk.Listbox] = None
        self._mention_start: Optional[int] = None
        self._mention_end: Optional[int] = None

        try:
            self._build_styles()
            self._build_layout()
        except Exception:
            traceback.print_exc()
            self._minimal_fallback_ui()
        finally:
            # Background UDP Stop-and-Wait receiver (paired with /sendfile); never block Tk init.
            self._start_udp_file_receiver_safe()

        self.after(100, self._pump_gui_queue)
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def _start_udp_file_receiver_safe(self) -> None:
        """Runs ``file_receiver.recv_loop`` on an OS-assigned UDP port until ``_udp_stop`` is set."""
        recv_root = Path(__file__).resolve().parent / FILES_BASE_DIR

        def runner() -> None:
            try:
                from file_receiver import recv_loop
                udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                udp_sock.bind(("", 0))
                self._udp_socket = udp_sock
                self._udp_port = int(udp_sock.getsockname()[1])
                self.gui_queue.put(f"[system] UDP receiver ready on dynamic port {self._udp_port}")
                recv_loop(
                    "0.0.0.0",
                    0,
                    recv_root,
                    stop_event=self._udp_stop,
                    sock=udp_sock,
                    on_file_saved=lambda p: self.gui_queue.put(
                        f"[File Transfer] Received '{p.name}' successfully."
                    ),
                    username_provider=lambda: self._username or "anonymous",
                )
            except OSError as exc:
                tb = traceback.format_exc()
                try:
                    self.gui_queue.put(
                        f"[system] UDP receiver bind failed (dynamic port) — {exc}\n"
                        + tb.splitlines()[-1]
                    )
                except Exception:
                    pass
            except Exception:
                traceback.print_exc()

        try:
            t = threading.Thread(target=runner, daemon=True, name="chatnet-udp-recv")
            self._udp_thread = t
            t.start()
        except Exception:
            traceback.print_exc()

    def _minimal_fallback_ui(self) -> None:
        """
        If the full layout fails, still expose Connect / Login + chat controls so the app is usable.
        (Automatic UDP receiver on a dynamic port is best-effort; bind errors appear in-chat.)
        """
        outer = tk.Frame(self, bg="#0f172a")
        outer.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)

        bar = tk.Frame(outer, bg="#0f172a")
        bar.pack(fill=tk.X)
        tk.Label(
            bar,
            text="ChatNet (fallback UI — check console for layout error)",
            fg="#fecaca",
            bg="#0f172a",
            font=("Segoe UI", 11, "bold"),
        ).pack(side=tk.LEFT)
        tk.Button(
            bar,
            text="Connect / Login",
            command=self._connect_dialog,
            bg="#4338ca",
            fg="#ffffff",
            bd=0,
            padx=12,
            pady=6,
            font=("Segoe UI", 10, "bold"),
        ).pack(side=tk.RIGHT)

        self.status = tk.Label(outer, text="Disconnected", fg="#94a3b8", bg="#0f172a")
        self.status.pack(anchor="w", pady=(8, 4))

        mid = tk.Frame(outer, bg="#0f172a")
        mid.pack(fill=tk.BOTH, expand=True)

        lb_fr = tk.Frame(mid, bg="#111827")
        lb_fr.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 8))
        tk.Label(lb_fr, text="Users", fg="#cbd5f5", bg="#111827").pack()
        self.user_listbox = tk.Listbox(
            lb_fr,
            width=22,
            height=14,
            bg="#111827",
            fg="#e2e8f0",
            bd=0,
            highlightthickness=0,
        )
        self.user_listbox.pack(fill=tk.BOTH, expand=True)

        self.chat_view = tk.Text(
            mid,
            bg="#020617",
            fg="#f8fafc",
            wrap=tk.WORD,
            font=("Segoe UI", 11),
            state=tk.DISABLED,
        )
        self.chat_view.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        row = tk.Frame(outer, bg="#0f172a")
        row.pack(fill=tk.X, pady=(10, 0))
        self.entry = tk.Entry(row, bg="#1e293b", fg="#f8fafc", insertbackground="#38bdf8")
        self.entry.pack(side=tk.LEFT, fill=tk.X, expand=True, ipady=6, padx=(0, 8))
        tk.Button(row, text="Send", command=self._send_clicked, bg="#2563eb", fg="#ffffff", bd=0, padx=14, pady=8).pack(
            side=tk.RIGHT
        )
        self.entry.bind("<Return>", self._on_entry_return)
        self.entry.bind("<KP_Enter>", self._on_entry_return)
        self.entry.bind("<KeyRelease>", self._on_entry_key_release)

    def _on_close(self) -> None:
        self._udp_stop.set()
        if self._udp_socket is not None:
            try:
                self._udp_socket.close()
            except OSError:
                pass
            self._udp_socket = None
        if self.net:
            self.net.disconnect()
        self.destroy()

    def _build_styles(self) -> None:
        style = ttk.Style(self)
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass
        style.configure(
            "TFrame",
            background="#0f172a",
        )
        style.configure(
            "Header.TLabel",
            background="#0f172a",
            foreground="#e2e8f0",
            font=("Segoe UI", 13, "bold"),
        )
        style.configure(
            "Status.TLabel",
            background="#0f172a",
            foreground="#94a3b8",
            font=("Segoe UI", 9),
        )
        style.configure(
            "TButton",
            font=("Segoe UI", 10),
            padding=(10, 6),
        )

    def _build_layout(self) -> None:
        outer = ttk.Frame(self)
        outer.pack(fill=tk.BOTH, expand=True, padx=12, pady=12)

        # Keep Connect / Login on the top bar so it stays visible (never clipped by the chat column).
        top_bar = ttk.Frame(outer)
        top_bar.pack(fill=tk.X)
        ttk.Label(top_bar, text="ChatNet", style="Header.TLabel").pack(side=tk.LEFT)
        tk.Button(
            top_bar,
            text="Connect / Login",
            command=self._connect_dialog,
            bg="#4338ca",
            fg="#ffffff",
            bd=0,
            padx=12,
            pady=6,
            font=("Segoe UI", 10, "bold"),
        ).pack(side=tk.RIGHT)

        self.status = ttk.Label(outer, text="Disconnected", style="Status.TLabel")
        self.status.pack(anchor="w", pady=(6, 0))

        cols = ttk.Frame(outer)
        cols.pack(fill=tk.BOTH, expand=True, pady=(8, 0))

        sidebar = tk.Frame(cols, width=200, bg="#111827", highlightbackground="#1e293b", highlightthickness=1)
        sidebar.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 8))

        tk.Label(sidebar, text="Active Users", fg="#cbd5f5", bg="#111827", font=("Segoe UI Semibold", 10)).pack(
            pady=(8, 4)
        )
        self.user_listbox = tk.Listbox(
            sidebar,
            bd=0,
            highlightthickness=0,
            activestyle="dotbox",
            bg="#111827",
            fg="#e2e8f0",
            selectbackground="#1d4ed8",
            font=("Consolas", 10),
            height=26,
        )
        self.user_listbox.pack(fill=tk.BOTH, expand=True, padx=6)
        tk.Button(sidebar, text="Refresh", command=self._manual_users, bg="#1e293b", fg="#fff", bd=0, padx=8, pady=4).pack(
            pady=(4, 8)
        )

        # Main chat column: transcript (flex) + bottom composer (anchored to bottom).
        chat_frame = tk.Frame(cols, bg="#0f172a")
        chat_frame.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        bottom_panel = tk.Frame(chat_frame, bg="#0f172a")
        bottom_panel.pack(side=tk.BOTTOM, fill=tk.X, pady=(10, 0))

        # Slim utility row above the wide message bar (does not compete with input width).
        tools_row = tk.Frame(bottom_panel, bg="#0f172a")
        tools_row.pack(fill=tk.X, pady=(0, 8))
        for label, cmd in (
            ("/ping", self._cmd_ping_ui),
            ("/throughput", self._cmd_throughput_ui),
            ("/sendfile", self._open_sendfile_dialog),
            ("View Logs (Web)", self._open_logs_web),
        ):
            tk.Button(
                tools_row,
                text=label,
                command=cmd,
                bg="#334155",
                fg="#ffffff",
                bd=0,
                padx=10,
                pady=4,
                font=("Segoe UI", 9),
            ).pack(side=tk.LEFT, padx=(0, 6))

        # Bottom row: wide message field + Send (modern chat layout).
        composer_row = tk.Frame(bottom_panel, bg="#0f172a")
        composer_row.pack(fill=tk.X)

        self.entry = tk.Entry(
            composer_row,
            bg="#1e293b",
            fg="#f8fafc",
            insertbackground="#38bdf8",
            relief=tk.FLAT,
            font=("Segoe UI", 12),
            highlightthickness=1,
            highlightbackground="#334155",
            highlightcolor="#3b82f6",
        )
        self.entry.pack(side=tk.LEFT, fill=tk.X, expand=True, ipady=10, padx=(0, 10))

        tk.Button(
            composer_row,
            text="Send",
            command=self._send_clicked,
            bg="#2563eb",
            fg="#ffffff",
            bd=0,
            padx=20,
            pady=10,
            font=("Segoe UI", 11, "bold"),
        ).pack(side=tk.RIGHT)

        transcript_outer = tk.Frame(chat_frame, bg="#0f172a")
        transcript_outer.pack(fill=tk.BOTH, expand=True)

        scrollbar = ttk.Scrollbar(transcript_outer)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        self.chat_view = tk.Text(
            transcript_outer,
            bg="#020617",
            fg="#f8fafc",
            wrap=tk.WORD,
            state=tk.DISABLED,
            font=("Segoe UI", 11),
            insertbackground="#38bdf8",
            relief=tk.FLAT,
            yscrollcommand=scrollbar.set,
        )
        self.chat_view.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scrollbar.configure(command=self.chat_view.yview)

        self.entry.bind("<Return>", self._on_entry_return)
        self.entry.bind("<KP_Enter>", self._on_entry_return)
        self.entry.bind("<KeyRelease>", self._on_entry_key_release)

    def _active_other_users(self) -> list[str]:
        users: list[str] = []
        for i in range(self.user_listbox.size()):
            u = str(self.user_listbox.get(i)).strip()
            if not u:
                continue
            if self._username and u == self._username:
                continue
            users.append(u)
        return users

    def _hide_mention_box(self) -> None:
        if self._mention_box is not None:
            self._mention_box.place_forget()
        self._mention_start = None
        self._mention_end = None

    def _show_mention_box(self, candidates: list[str], start_idx: int, end_idx: int) -> None:
        if not candidates:
            self._hide_mention_box()
            return
        if self._mention_box is None:
            self._mention_box = tk.Listbox(self, height=5, bg="#111827", fg="#e2e8f0", selectbackground="#1d4ed8")
            self._mention_box.bind("<<ListboxSelect>>", self._on_mention_select)
            self._mention_box.bind("<Return>", self._on_mention_select)
        self._mention_start = start_idx
        self._mention_end = end_idx
        self._mention_box.delete(0, tk.END)
        for u in candidates:
            self._mention_box.insert(tk.END, u)
        self._mention_box.selection_clear(0, tk.END)
        self._mention_box.selection_set(0)
        self._mention_box.activate(0)
        self.update_idletasks()
        ex = self.entry.winfo_rootx() - self.winfo_rootx()
        ey = self.entry.winfo_rooty() - self.winfo_rooty()
        h = min(5, len(candidates)) * 20 + 6
        self._mention_box.place(x=ex, y=max(0, ey - h - 4), width=self.entry.winfo_width(), height=h)

    def _on_entry_key_release(self, event: object | None = None) -> None:
        text = self.entry.get()
        cursor = self.entry.index(tk.INSERT)
        prefix = text[:cursor]
        at = prefix.rfind("@")
        if at < 0:
            self._hide_mention_box()
            return
        if at > 0 and not prefix[at - 1].isspace():
            self._hide_mention_box()
            return
        token = prefix[at + 1 :]
        if any(ch.isspace() for ch in token):
            self._hide_mention_box()
            return
        users = self._active_other_users()
        if token:
            users = [u for u in users if u.lower().startswith(token.lower())]
        self._show_mention_box(users, at, cursor)

    def _on_mention_select(self, event: object | None = None) -> None:
        lb = self._mention_box
        if lb is None:
            return
        sel = lb.curselection()
        if not sel:
            return
        chosen = str(lb.get(sel[0])).strip()
        if not chosen:
            self._hide_mention_box()
            return
        text = self.entry.get()
        if self._mention_start is None or self._mention_end is None:
            self._hide_mention_box()
            return
        new_text = text[: self._mention_start] + f"@{chosen} " + text[self._mention_end :]
        self.entry.delete(0, tk.END)
        self.entry.insert(0, new_text)
        self.entry.icursor(self._mention_start + len(chosen) + 2)
        self.entry.focus_set()
        self._hide_mention_box()

    def _append_chat(self, line: str) -> None:
        self.chat_view.configure(state=tk.NORMAL)
        self.chat_view.insert(tk.END, line + "\n")
        self.chat_view.see(tk.END)
        self.chat_view.configure(state=tk.DISABLED)

    def _on_entry_return(self, event: object | None = None) -> str:
        """Send on Enter without propagating optional default Tk behavior/noise."""
        self._send_clicked()
        return "break"

    def _connect_dialog(self) -> None:
        result: dict[str, str] = {}

        dlg = tk.Toplevel(self)
        dlg.title("Connect / Login")
        dlg.configure(bg="#0f172a")
        dlg.transient(self)
        dlg.grab_set()
        dlg.resizable(False, False)

        frm = tk.Frame(dlg, bg="#0f172a")
        frm.pack(fill=tk.BOTH, expand=True, padx=14, pady=14)

        host_var = tk.StringVar(value="127.0.0.1")
        user_var = tk.StringVar()
        email_var = tk.StringVar()

        tk.Label(frm, text="Server host", bg="#0f172a", fg="#cbd5f5").pack(anchor="w")
        ttk.Entry(frm, textvariable=host_var, width=40).pack(fill=tk.X, pady=(4, 8))
        tk.Label(frm, text="Username", bg="#0f172a", fg="#cbd5f5").pack(anchor="w")
        ttk.Entry(frm, textvariable=user_var, width=40).pack(fill=tk.X, pady=(4, 8))
        tk.Label(frm, text="Email Address", bg="#0f172a", fg="#cbd5f5").pack(anchor="w")
        ttk.Entry(frm, textvariable=email_var, width=40).pack(fill=tk.X, pady=(4, 12))

        def submit() -> None:
            host = host_var.get().strip()
            username = user_var.get().strip()
            email = email_var.get().strip()
            if not host:
                messagebox.showwarning("ChatNet", "Server host is required.", parent=dlg)
                return
            if not username:
                messagebox.showwarning("ChatNet", "Username is required.", parent=dlg)
                return
            if "@" not in email or "." not in email:
                messagebox.showwarning("ChatNet", "Please enter a valid email address.", parent=dlg)
                return
            result["host"] = host
            result["username"] = username
            result["email"] = email
            dlg.destroy()

        tk.Button(
            frm,
            text="Connect",
            command=submit,
            bg="#2563eb",
            fg="#ffffff",
            bd=0,
            padx=14,
            pady=7,
        ).pack(anchor="e")

        dlg.bind("<Return>", lambda _e: submit())
        self.wait_window(dlg)

        host = result.get("host")
        username = result.get("username")
        email = result.get("email")
        if not host or not username or not email:
            return
        entered_host = host.strip()
        if not entered_host:
            messagebox.showerror("ChatNet", "Server host is required.")
            return

        if entered_host in LOCAL_DNS:
            resolved_host = LOCAL_DNS[entered_host]
        else:
            try:
                from dns_resolver import resolve as dns_resolve

                resolved_host = dns_resolve(entered_host)
            except Exception:
                messagebox.showerror(
                    "ChatNet",
                    f"DNS Resolution Failed: Cannot resolve host '{entered_host}'",
                )
                return

        if self.net:
            self.net.disconnect()

        if self._udp_port is None:
            messagebox.showerror("ChatNet", "UDP receiver is not ready yet. Please try again in a moment.")
            return

        self._append_chat(f"Resolved {entered_host} -> {resolved_host}")

        nt = ChatNetworkThread(self.gui_queue, resolved_host, self._udp_port)
        ok, msg = nt.connect(username.strip(), email.strip())
        if not ok:
            messagebox.showerror("ChatNet", msg)
            return

        self._append_chat(msg)
        self.status.configure(text=f"Connected to {resolved_host}:{CHAT_PORT} as {username}")
        self._username = username.strip()
        self.net = nt
        self.net.start()
        self.net.enqueue_users_refresh()
        if self._users_after_id is not None:
            try:
                self.after_cancel(self._users_after_id)
            except tk.TclError:
                pass
            self._users_after_id = None
        self._schedule_users_poll()

    def _send_clicked(self) -> None:
        if not self.net or not self.net.sock:
            messagebox.showinfo("ChatNet", "Connect first.")
            return
        text = self.entry.get().strip()
        if not text:
            return

        active_users = set(self._active_other_users())
        for m in re.finditer(r"@([A-Za-z0-9_.-]+)", text):
            mentioned = m.group(1)
            if mentioned not in active_users:
                messagebox.showwarning("ChatNet", f"Unknown mentioned user: @{mentioned}")
                return

        pf = _parse_sendfile_command(text)
        if pf:
            path_obj, recv_user = pf
            resolved = path_obj.expanduser()
            if not resolved.is_file():
                messagebox.showerror("Send file", f"Cannot read file:\n{resolved}")
                self.entry.delete(0, tk.END)
                return

            self.entry.delete(0, tk.END)
            rq_file: queue.Queue[str] = queue.Queue()
            self.net.enqueue_sendfile(resolved.resolve(), recv_user, rq_file)

            def waiter_file() -> None:
                msg = rq_file.get()
                self.after(0, lambda m=msg: self._append_chat(f"[diag] {m}"))

            threading.Thread(target=waiter_file, daemon=True).start()
            return

        self.entry.delete(0, tk.END)
        self.net.enqueue_send(text)

    def _manual_users(self) -> None:
        if self.net and self.net.sock:
            self.net.enqueue_users_refresh()

    def _cmd_ping_ui(self) -> None:
        if not self.net or not self.net.sock:
            messagebox.showinfo("ChatNet", "Connect first.")
            return
        rq: queue.Queue[str] = queue.Queue()
        self.net.enqueue_ping(rq)

        def waiter() -> None:
            line = rq.get()
            self.after(0, lambda: self._append_chat(f"[diag] {line}"))

        threading.Thread(target=waiter, daemon=True).start()

    def _cmd_throughput_ui(self) -> None:
        if not self.net or not self.net.sock:
            messagebox.showinfo("ChatNet", "Connect first.")
            return
        val = simpledialog.askinteger("Throughput", "Payload size in bytes:", minvalue=1024, maxvalue=20_000_000)
        if not val:
            return
        rq: queue.Queue[str] = queue.Queue()
        self.net.enqueue_throughput(val, rq)

        def waiter() -> None:
            line = rq.get()
            self.after(0, lambda: self._append_chat(f"[diag] {line}"))

        threading.Thread(target=waiter, daemon=True).start()

    def _open_sendfile_dialog(self) -> None:
        if not self.net or not self.net.sock:
            messagebox.showinfo("Send File", "Connect first.")
            return

        users: list[str] = []
        for i in range(self.user_listbox.size()):
            val = str(self.user_listbox.get(i)).strip()
            if not val:
                continue
            if self._username and val == self._username:
                continue
            users.append(val)

        dlg = tk.Toplevel(self)
        dlg.title("Send File")
        dlg.configure(bg="#0f172a")
        dlg.transient(self)
        dlg.grab_set()
        dlg.resizable(False, False)

        frame = tk.Frame(dlg, bg="#0f172a")
        frame.pack(fill=tk.BOTH, expand=True, padx=14, pady=14)

        tk.Label(frame, text="Recipient", bg="#0f172a", fg="#cbd5f5").pack(anchor="w")
        user_var = tk.StringVar()
        user_box = ttk.Combobox(frame, textvariable=user_var, values=users, state="readonly", width=40)
        user_box.pack(fill=tk.X, pady=(4, 10))
        if users:
            user_box.current(0)

        tk.Label(frame, text="File path", bg="#0f172a", fg="#cbd5f5").pack(anchor="w")
        path_var = tk.StringVar()
        path_entry = ttk.Entry(frame, textvariable=path_var, state="readonly", width=54)
        path_entry.pack(fill=tk.X, pady=(4, 8))

        def browse_file() -> None:
            fp = filedialog.askopenfilename(parent=dlg, title="Select file to send")
            if fp:
                path_var.set(fp)

        tk.Button(
            frame,
            text="Browse File",
            command=browse_file,
            bg="#334155",
            fg="#ffffff",
            bd=0,
            padx=12,
            pady=5,
        ).pack(anchor="w", pady=(0, 12))

        def send_from_dialog() -> None:
            selected_user = user_var.get().strip()
            selected_file = path_var.get().strip()
            if not selected_user:
                messagebox.showwarning("Send File", "Please select a recipient.", parent=dlg)
                return
            if not selected_file:
                messagebox.showwarning("Send File", "Please choose a file.", parent=dlg)
                return

            cmd = f"/sendfile {selected_file} {selected_user}"
            self.entry.delete(0, tk.END)
            self.entry.insert(0, cmd)
            self._send_clicked()
            dlg.destroy()

        btn_row = tk.Frame(frame, bg="#0f172a")
        btn_row.pack(fill=tk.X)
        tk.Button(
            btn_row,
            text="Send",
            command=send_from_dialog,
            bg="#2563eb",
            fg="#ffffff",
            bd=0,
            padx=14,
            pady=7,
        ).pack(side=tk.RIGHT)

    def _open_logs_web(self) -> None:
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.settimeout(0.5)
            probe.connect(("127.0.0.1", 8080))
            webbrowser.open("http://localhost:8080/chatlog")
            return
        except OSError:
            try:
                subprocess.Popen([sys.executable, "log_server.py"])
            except Exception as exc:
                messagebox.showerror("View Logs (Web)", f"Could not start log_server.py:\n{exc}")
                return
            self.after(1000, lambda: webbrowser.open("http://localhost:8080/chatlog"))
        finally:
            try:
                probe.close()
            except OSError:
                pass

    def _pump_gui_queue(self) -> None:
        try:
            while True:
                item = self.gui_queue.get_nowait()
                if item.startswith("__USERS__::"):
                    blob = item.split(":", 2)[2]
                    users = [u for u in blob.split(",") if u]
                    self.user_listbox.delete(0, tk.END)
                    for u in sorted(users):
                        self.user_listbox.insert(tk.END, u)
                else:
                    self._append_chat(item)
        except queue.Empty:
            pass
        self.after(120, self._pump_gui_queue)

    def _schedule_users_poll(self) -> None:
        """Request `/users` periodically so sidebar stays aligned with roster."""
        if self.net and self.net.sock:
            self.net.enqueue_users_refresh()
        self._users_after_id = self.after(45_000, self._schedule_users_poll)


def main() -> None:
    app = ChatNetApp()
    app.mainloop()


if __name__ == "__main__":
    main()
