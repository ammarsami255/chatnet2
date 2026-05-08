#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - file_sender.py (Task 3)

UDP file transfer with strict Stop-and-Wait reliability (stdlib ``socket`` only;
this module deliberately runs synchronously inside the caller's thread — no UDP worker threads needed).

Packet format:
    [ 4-byte big-endian sequence ][ ≤512-byte payload ]

Special sequence ``0xFFFFFFFF`` carries UTF-8 metadata:
    FILENAME=<name>\\nBYTES=<int>\\n

ACK format (receiver → sender):
    b'CNACK' + seq (uint32 BE)  --- 9 bytes total

Timing:
    Sender blocks up to **2 seconds** waiting for ACK; on timeout → retransmit.

Usage:
    python file_sender.py <receiver_host> <udp_port> <path/to/file>
"""

import socket
import struct
import sys
import time
from pathlib import Path
from typing import Optional, Tuple

CHUNK_PAYLOAD = 512
META_SEQ = 0xFFFFFFFF  # sentinel for handshake chunk
TIMEOUT_SEC = 2.0
MAX_RETRIES = 5


def _u32(value: int) -> int:
    """Normalize any integer into unsigned 32-bit space."""
    return int(value) & 0xFFFFFFFF


def _seq_label(seq: int) -> str:
    """Readable sequence for logs; avoids confusing META_SEQ as plain decimal."""
    s = _u32(seq)
    return "META_SEQ" if s == META_SEQ else str(s)


def _pack_packet(seq: int, payload: bytes) -> bytes:
    if len(payload) > CHUNK_PAYLOAD:
        raise ValueError("Chunk exceeds configured 512-byte payload limit.")
    return struct.pack("!I", _u32(seq)) + payload


def _parse_ack(datagram: bytes) -> Optional[int]:
    """Return acknowledged sequence or None when malformed."""
    if len(datagram) != 9:
        return None
    prefix, seq_raw = datagram[:5], datagram[5:]
    if prefix != b"CNACK":
        return None
    seq, = struct.unpack("!I", seq_raw)
    return _u32(seq)


def stop_and_wait_send(sock: socket.socket, addr: Tuple[str, int], seq: int, payload: bytes) -> bool:
    """Transmit datagram and wait for ACK(seq) with bounded retries."""
    pkt = _pack_packet(seq, payload)
    seq_u32 = _u32(seq)
    attempts = 0
    while attempts < MAX_RETRIES:
        try:
            sock.sendto(pkt, addr)
        except OSError as e:
            print(f"[sender] sendto failure: {e}")
            return False
        sock.settimeout(TIMEOUT_SEC)
        try:
            ack_data, _peer = sock.recvfrom(65535)
        except OSError:
            attempts += 1
            print(f"[sender] Timeout ACK seq={_seq_label(seq_u32)} — retry {attempts}/{MAX_RETRIES}")
            continue
        got = _parse_ack(ack_data)
        if got == seq_u32:
            return True
        attempts += 1
        got_lbl = _seq_label(got) if got is not None else "malformed"
        print(
            f"[sender] Ignored ACK mismatch (wanted {_seq_label(seq_u32)}, saw {got_lbl}) "
            f"{attempts}/{MAX_RETRIES}"
        )
    print("[sender] Max retries reached. Transfer failed.")
    return False


def udp_send_file(host: str, port: int, filepath: Path, sender_username: str = "unknown") -> None:
    """Send filepath over UDP Stop-and-Wait to ``host:port`` (port may be dynamic from directory service)."""
    if not filepath.is_file():
        raise FileNotFoundError(str(filepath))

    fname = filepath.name
    blob = filepath.read_bytes()
    if len(blob) == 0:
        raise ValueError("Refusing to send empty file (0 bytes).")
    meta_body = (
        f"FILENAME={fname}\nBYTES={len(blob)}\nSENDER={sender_username}\n"
    ).encode("utf-8", errors="surrogateescape")
    if len(meta_body) > CHUNK_PAYLOAD:
        raise ValueError("Metadata header exceeds 512 bytes")

    addr = (host, int(port))
    if addr[1] < 1 or addr[1] > 65535:
        raise ValueError(f"Invalid destination UDP port: {addr[1]}")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        print(f"[sender] Destination {addr} size={len(blob)} bytes")
        t0 = time.perf_counter()
        print("[sender] Packet META/metadata sent... waiting ACK")
        if not stop_and_wait_send(sock, addr, META_SEQ, meta_body):
            raise RuntimeError("Metadata ACK failed.")
        print("[sender] Packet META/metadata ACK received")

        seq = 0
        offset = 0
        total_packets = (len(blob) + CHUNK_PAYLOAD - 1) // CHUNK_PAYLOAD
        while offset < len(blob):
            chunk = blob[offset : offset + CHUNK_PAYLOAD]
            print(f"[sender] Packet {seq + 1}/{total_packets} sent... waiting ACK")
            if not stop_and_wait_send(sock, addr, seq, chunk):
                raise RuntimeError(f"Payload ACK failed at seq={seq}.")
            print(f"[sender] Packet {seq + 1}/{total_packets} ACK received")
            offset += len(chunk)
            seq += 1
        dt = time.perf_counter() - t0
        print(f"[sender] Completed {seq} payload chunks (+ meta) in {dt:.3f}s average rate={len(blob)/max(dt,1e-9)/1024:.1f} KiB/s")
    finally:
        sock.close()


def main(argv: Optional[list[str]] = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if len(argv) != 3:
        print("usage: file_sender.py <host> <port> <filepath>")
        return 2
    host, port_s, path = argv
    try:
        udp_send_file(host, int(port_s), Path(path))
    except Exception as exc:
        print(f"[sender] Error: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
