#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ChatNet - file_receiver.py (Task 3)

UDP listener that participates in ChatNet Stop-and-Wait file transfer pairing with
file_sender.py. Reassembles 512-byte (max) payloads in order into a restored file.

ACK policy:
    - After each ACCEPTED chunk, emits ``CNACK`` + matching sequence integer.
    - Duplicates trigger repeat ACK so sender can drain its wait-window.

Only stdlib sockets are used.
"""

import argparse
import socket
import struct
import sys
from pathlib import Path
from typing import Any, Callable, Optional, Tuple

CHUNK_PAYLOAD = 512
META_SEQ = 0xFFFFFFFF


def _u32(value: int) -> int:
    """Normalize sequence into unsigned 32-bit range."""
    return int(value) & 0xFFFFFFFF


def parse_meta(payload: bytes) -> Tuple[str, int, str]:
    text = payload.decode("utf-8", errors="replace")
    name: Optional[str] = None
    nbytes: Optional[int] = None
    sender = "unknown"
    for line in text.splitlines():
        if line.startswith("FILENAME="):
            name = line.split("=", 1)[1].strip()
        if line.startswith("BYTES="):
            nbytes = int(line.split("=", 1)[1].strip())
        if line.startswith("SENDER="):
            sender = line.split("=", 1)[1].strip() or "unknown"
    if not name or nbytes is None:
        raise ValueError("Malformed metadata block")
    if nbytes < 0 or nbytes > 500_000_000:
        raise ValueError("Refusing unrealistic size declaration")
    return name, nbytes, sender


def build_ack(seq: int) -> bytes:
    return b"CNACK" + struct.pack("!I", _u32(seq))


def recv_loop(
    bind_host: str,
    port: int,
    out_dir: Path,
    stop_event: Optional[Any] = None,
    sock: Optional[socket.socket] = None,
    on_file_saved: Optional[Callable[[Path], None]] = None,
    username_provider: Optional[Callable[[], str]] = None,
) -> None:
    """
    Blocking UDP Stop-and-Wait receiver loop.

    If ``stop_event`` is a threading.Event-like object with ``is_set()``, periodic
    ``socket.timeout`` wakeups exit the loop when the event becomes set so GUI
    clients can shut down cleanly.
    """
    owns_socket = sock is None
    if sock is None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((bind_host, port))
    if stop_event is not None:
        sock.settimeout(0.25)
    bound_host, bound_port = sock.getsockname()[:2]
    print(f"[receiver] Listening UDP {bound_host}:{bound_port}")

    awaiting_meta = True

    outfile = None  # lazy open after metadata parsed
    target_path: Optional[Path] = None
    declared_size: Optional[int] = None
    sender_username = "unknown"
    received_bytes = 0
    expected_data_seq = 0
    total_packets = 0

    while True:
        try:
            data, peer = sock.recvfrom(2048)
        except socket.timeout:
            if stop_event is not None and stop_event.is_set():
                print("[receiver] Stopped.")
                break
            continue
        if len(data) < 4:
            continue
        seq, = struct.unpack("!I", data[:4])
        seq = _u32(seq)
        chunk = data[4:]

        if awaiting_meta:
            if seq != META_SEQ:
                # Still waiting handshake
                sock.sendto(build_ack(META_SEQ), peer)
                continue
            try:
                fname, declared_size, sender_username = parse_meta(chunk)
            except ValueError:
                sock.sendto(build_ack(META_SEQ), peer)
                continue
            my_user = (username_provider() if username_provider is not None else "anonymous").strip() or "anonymous"
            user_dir = out_dir / my_user
            user_dir.mkdir(parents=True, exist_ok=True)
            stem, ext = Path(fname).stem, Path(fname).suffix
            target_path = user_dir / f"{stem}_received_from_{sender_username}{ext}"
            total_packets = (declared_size + CHUNK_PAYLOAD - 1) // CHUNK_PAYLOAD if declared_size else 0

            dup_idx = 1
            while target_path.exists():
                target_path = user_dir / f"{stem}_received_from_{sender_username}_{dup_idx}{ext}"
                dup_idx += 1

            outfile = target_path.open("wb")
            print(f"[receiver] Writing -> {target_path} ({declared_size} bytes) from {peer}")
            sock.sendto(build_ack(META_SEQ), peer)
            print("[receiver] Packet META/metadata ACK sent")

            awaiting_meta = False
            expected_data_seq = 0
            received_bytes = 0
            continue

        # Data phase ---------------------------------------------------------
        assert declared_size is not None and outfile is not None

        if seq == expected_data_seq:
            if len(chunk) > CHUNK_PAYLOAD:
                sock.sendto(build_ack(seq), peer)
                continue
            remaining = declared_size - received_bytes
            if remaining <= 0:
                sock.sendto(build_ack(seq), peer)
                continue
            to_write = chunk[:remaining]
            outfile.write(to_write)
            received_bytes += len(to_write)
            sock.sendto(build_ack(seq), peer)
            current_packet = expected_data_seq + 1
            print(f"[receiver] Packet {current_packet}/{max(total_packets,1)} received... ACK sent")

            expected_data_seq += 1
            if received_bytes >= declared_size:
                outfile.flush()
                outfile.close()
                outfile = None
                print(f"[receiver] Saved {target_path} ({received_bytes} bytes). Ready for next transfer.")
                if on_file_saved is not None and target_path is not None:
                    try:
                        on_file_saved(target_path)
                    except Exception:
                        pass
                awaiting_meta = True
                target_path = None
                declared_size = None
                received_bytes = 0
            continue

        # Duplicate or future chunk in stop-and-wait (should not happen often)
        if seq < expected_data_seq:
            sock.sendto(build_ack(seq), peer)
        else:
            # Out-of-order (re)packet — ask sender to back off by not ACKing forward seq
            pass

    if owns_socket:
        try:
            sock.close()
        except OSError:
            pass


def main() -> int:
    ap = argparse.ArgumentParser(description="ChatNet UDP file receiver (Stop-and-Wait).")
    ap.add_argument("-H", "--host", default="0.0.0.0", help="Bind address (default 0.0.0.0)")
    ap.add_argument("-p", "--port", type=int, default=9090, help="UDP port (default 9090)")
    ap.add_argument("-o", "--outdir", default="received_files", help="Output directory")
    args = ap.parse_args()

    try:
        recv_loop(args.host, args.port, Path(args.outdir))
    except KeyboardInterrupt:
        print("\n[receiver] Stopped.")
    except OSError as e:
        print(f"[receiver] Fatal: {e}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
