#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Raw SMTP sender for ChatNet (socket + modern ssl context, no smtplib)."""

import base64
import socket
import ssl

SMTP_HOST = "smtp.gmail.com"
SMTP_PORT = 465
SMTP_TIMEOUT = 20.0
SENDER_EMAIL = "toptopooo639@gmail.com"
APP_PASSWORD = "urkttebbjdgdbamw"

def _send_line(sock: socket.socket, line: str) -> None:
    # السطر ده هيطبع الأوامر اللي طالعة من السيرفر بتاعك
    print(f"[SMTP SENDER] -> {line}")
    sock.sendall((line + "\r\n").encode("utf-8"))

def _recv_response(sock: socket.socket) -> str:
    buf = b""
    while b"\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("SMTP socket closed unexpectedly.")
        buf += chunk
        if len(buf) > 256_000:
            raise RuntimeError("SMTP response too large.")
    line = buf.split(b"\r\n", 1)[0]
    return line.decode("utf-8", errors="replace")

def _expect(sock: socket.socket, expected_prefix: str) -> str:
    resp = _recv_response(sock)
    # السطر ده هيطبع ردود سيرفرات جوجل عليك
    print(f"[SMTP GOOGLE] <- {resp}")
    if not resp.startswith(expected_prefix):
        raise RuntimeError(f"SMTP unexpected response: {resp}")
    return resp

def send_email(recipient: str, subject: str, body: str) -> None:
    """Send a single email using raw SMTP commands over SSL-wrapped TCP."""
    plain = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    plain.settimeout(SMTP_TIMEOUT)
    plain.connect((SMTP_HOST, SMTP_PORT))
    
    # استخدام الطريقة الحديثة المعتمدة للـ SSL (ودي اللي هتحل الإيرور اللي ظهرلك)
    ctx = ssl.create_default_context()
    secure = ctx.wrap_socket(plain, server_hostname=SMTP_HOST)
    
    try:
        _expect(secure, "220")
        _send_line(secure, "HELO chatnet.local")
        _expect(secure, "250")

        _send_line(secure, "AUTH LOGIN")
        _expect(secure, "334")
        _send_line(secure, base64.b64encode(SENDER_EMAIL.encode("utf-8")).decode("ascii"))
        _expect(secure, "334")
        _send_line(secure, base64.b64encode(APP_PASSWORD.encode("utf-8")).decode("ascii"))
        _expect(secure, "235")

        _send_line(secure, f"MAIL FROM:<{SENDER_EMAIL}>")
        _expect(secure, "250")
        _send_line(secure, f"RCPT TO:<{recipient}>")
        _expect(secure, "250")
        _send_line(secure, "DATA")
        _expect(secure, "354")

        # Dot-stuff lines beginning with '.'
        safe_lines = []
        for ln in body.replace("\r\n", "\n").split("\n"):
            safe_lines.append("." + ln if ln.startswith(".") else ln)
        safe_body = "\r\n".join(safe_lines)
        
        print("[SMTP SENDER] -> [Sending Email Headers and Body Data...]")
        
        payload = (
            f"From: {SENDER_EMAIL}\r\n"
            f"To: {recipient}\r\n"
            f"Subject: {subject}\r\n"
            "MIME-Version: 1.0\r\n"
            "Content-Type: text/plain; charset=utf-8\r\n"
            "\r\n"
            f"{safe_body}\r\n.\r\n"
        )
        secure.sendall(payload.encode("utf-8"))
        _expect(secure, "250")

        _send_line(secure, "QUIT")
        _expect(secure, "221")
    finally:
        try:
            secure.close()
        except OSError:
            pass