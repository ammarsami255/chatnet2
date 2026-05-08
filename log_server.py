#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - log_server.py (Task 4)

Multithreaded *raw* TCP HTTP/1.x-ish listener on port 8080 implementing only:
    GET /chatlog HTTP/1.1           → 200 OK + HTML excerpt of `server.log`
    Anything else                 → 404 Not Found

Parses the first request line + headers by waiting for ``\\r\\n\\r\\n`` delimiter.
Generates minimal valid response headers: Date, Content-Type, Content-Length.

Only stdlib modules (``socket``, ``threading``, ``email.utils.formatdate``) are used —
no ``http.server``.
"""

import html
import socket
import threading
from email.utils import formatdate
from pathlib import Path
from typing import Optional, Tuple

LISTEN_HOST = "0.0.0.0"
HTTP_PORT = 8080
LOG_PATH = Path("server.log")
ENCODING = "utf-8"


def read_http_request(conn: socket.socket, limit: int = 65536) -> Optional[str]:
    """Slurp bytes until header terminator; return decoded text (best-effort)."""
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            return None
        buf += chunk
        if len(buf) > limit:
            raise ValueError("Headers too large.")
    head, _, rest = buf.partition(b"\r\n\r\n")
    return head.decode(errors="replace")


def parse_request_line(head: str) -> Tuple[str, str, str]:
    """
    Return (method, path, version_stub) from FIRST line.
    """
    lines = head.splitlines()
    if not lines:
        return "", "", ""
    parts = lines[0].split()
    if len(parts) != 3:
        return "", "", ""
    method, path = parts[0], parts[1]
    ver = parts[2]
    return method.upper(), path, ver


def tail_lines(path: Path, max_lines: int = 50) -> str:
    """Return up to last `max_lines` text lines joined with newlines."""
    if not path.exists():
        return ""

    try:
        text = path.read_text(encoding=ENCODING, errors="replace")
    except OSError:
        return ""

    lines = text.splitlines()
    if len(lines) <= max_lines:
        return "\n".join(lines)
    return "\n".join(lines[-max_lines:])


def render_html_log(log_text: str) -> str:
    """Wrap log body in a concise HTML5 document with escaped content."""
    escaped = html.escape(log_text, quote=True)
    return (
        "<!DOCTYPE html>\n"
        "<html lang=\"en\"><head><meta charset=\"utf-8\"/>"
        "<meta http-equiv=\"refresh\" content=\"3\">"
        "<title>ChatNet server log</title>"
        "<style>"
        "body{font-family:Consolas,monospace;background:#0b1020;color:#e6e9ff;margin:24px;}"
        ".hdr{display:flex;align-items:center;gap:14px;flex-wrap:wrap;}"
        "h1{color:#7dd3fc;font-weight:500;margin:0;}"
        ".live{display:inline-flex;align-items:center;gap:8px;color:#a7f3d0;font-size:14px;}"
        ".dot{width:10px;height:10px;border-radius:50%;background:#22c55e;"
        "box-shadow:0 0 10px #22c55e;animation:blink 1s infinite;}"
        "@keyframes blink{0%,100%{opacity:1;}50%{opacity:.25;}}"
        "pre{white-space:pre-wrap;background:#121a33;padding:16px;border-radius:8px;"
        "border:1px solid #1f2b52;margin-top:14px;}"
        "</style></head><body>"
        "<div class=\"hdr\"><h1>ChatNet — last 50 log lines</h1>"
        "<span class=\"live\"><span class=\"dot\"></span>Live Updates</span></div>"
        f"<pre>{escaped}</pre>"
        "</body></html>"
    )


def build_http_response(status_code: int, reason: str, body_bytes: bytes, mime: str) -> bytes:
    date_hdr = formatdate(usegmt=True)
    status_line = f"HTTP/1.1 {status_code} {reason}\r\n"
    headers = (
        f"Date: {date_hdr}\r\n"
        f"Content-Type: {mime}\r\n"
        f"Content-Length: {len(body_bytes)}\r\n"
        f"Connection: close\r\n"
        f"\r\n"
    ).encode("ascii", errors="ignore")
    return status_line.encode("ascii", errors="ignore") + headers + body_bytes


def handle_http_client(conn: socket.socket, addr) -> None:
    try:
        conn.settimeout(10)
        raw = read_http_request(conn)
        if raw is None:
            return

        method, path, ver = parse_request_line(raw)
        if method == "GET" and path == "/chatlog" and ver in {"HTTP/1.1", "HTTP/1.0"}:
            tail = tail_lines(LOG_PATH, max_lines=50)
            body_txt = render_html_log(tail if tail else "(log empty or missing)")
            payload = body_txt.encode("utf-8")
            response = build_http_response(200, "OK", payload, "text/html; charset=utf-8")
        else:
            msg = (
                "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"/>"
                "<title>404 Not Found</title>"
                "<style>"
                "body{font-family:Segoe UI,Arial,sans-serif;background:#0b1020;color:#dbe4ff;"
                "display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;}"
                ".card{background:#121a33;border:1px solid #1f2b52;border-radius:12px;padding:24px;max-width:640px;}"
                "h1{margin:0 0 8px;color:#fca5a5;}p{margin:6px 0 0;color:#c7d2fe;}"
                "code{background:#0f172a;padding:2px 6px;border-radius:6px;}"
                "</style></head><body><div class=\"card\">"
                "<h1>404 Not Found</h1>"
                f"<p>Requested path <code>{html.escape(path or '/')}</code> is not available.</p>"
                "<p>Use <code>GET /chatlog HTTP/1.1</code> or <code>HTTP/1.0</code>.</p>"
                "</div></body></html>"
            )
            payload = msg.encode("utf-8")
            response = build_http_response(404, "Not Found", payload, "text/html; charset=utf-8")

        conn.sendall(response)
    except (ConnectionResetError, BrokenPipeError, OSError, TimeoutError, ValueError) as e:
        print(f"[log_server] client {addr} error: {e}")
    finally:
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        conn.close()


def client_worker(conn: socket.socket, addr) -> None:
    handle_http_client(conn, addr)


def main() -> None:
    print(f"[log_server] Binding {LISTEN_HOST}:{HTTP_PORT} …")
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((LISTEN_HOST, HTTP_PORT))
    srv.listen(64)

    try:
        ip = socket.gethostbyname(socket.gethostname())
    except OSError:
        ip = LISTEN_HOST
    print(f"[log_server] Host IP lookup: {ip}")
    print(f"[log_server] Serving GET /chatlog from `{LOG_PATH}` (tail ≤50 lines)")

    while True:
        conn, addr = srv.accept()
        t = threading.Thread(target=client_worker, args=(conn, addr), daemon=True)
        t.start()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nShutdown.")
