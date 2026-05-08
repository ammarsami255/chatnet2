#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Raw DNS A-record resolver (UDP socket, no gethostbyname)."""

import random
import socket
import struct
import sys
from typing import List, Optional, Tuple

PUBLIC_DNS = "8.8.8.8"
DNS_PORT = 53


def encode_hostname_qname(hostname: str) -> bytes:
    """Encode labels per RFC1035 NAME wire format ending with NUL."""
    hostname = hostname.rstrip(".").strip()
    if not hostname:
        raise ValueError("Empty hostname.")
    blob = bytearray()
    for label in hostname.split("."):
        ascii_label = label.encode("ascii", errors="strict")
        if len(ascii_label) > 63:
            raise ValueError(f"DNS label `{label}` too long.")
        blob.append(len(ascii_label))
        blob.extend(ascii_label)
    blob.append(0)
    return bytes(blob)


def build_query(hostname: str) -> Tuple[bytes, int]:
    """Return (UDP payload, txn_id matching header)."""
    txn_id = random.randint(1, 0xFFFF)
    flags = 0x0100  # standard query + RD recursion desired
    header = struct.pack("!HHHHHH", txn_id, flags, 1, 0, 0, 0)

    qname = encode_hostname_qname(hostname)
    qtype_qclass = struct.pack("!HH", 1, 1)  # TYPE A , CLASS IN
    return header + qname + qtype_qclass, txn_id


def decode_name(packet: bytes, offset: int) -> Tuple[str, int]:
    """
    Decode dotted-name from OFFSET; return (human_name, resume_offset_resume_after_name).
    When compression jumps occur resume_offset jumps back to ptr after FIRST pointer tuple.
    """
    parts: List[str] = []
    original_jump_resume: Optional[int] = None
    idx = offset

    while True:
        if idx >= len(packet):
            raise ValueError("Malformed DNS NAME (truncate).")
        length = packet[idx]
        idx += 1

        if length == 0:
            if original_jump_resume is None:
                return ".".join(parts), idx
            return ".".join(parts), original_jump_resume

        if (length & 0xC0) == 0xC0:
            if idx >= len(packet):
                raise ValueError("Malformed pointer.")
            ptr = ((length & 0x3F) << 8) | packet[idx]
            idx += 1
            if original_jump_resume is None:
                original_jump_resume = idx  # resume after FIRST compression pointer tuple
            idx = ptr
            continue

        label = packet[idx : idx + length]
        parts.append(label.decode("ascii", errors="replace"))
        idx += length


def skip_question_section(packet: bytes, offset: int) -> int:
    _, ptr = decode_name(packet, offset)
    return ptr + 4


def harvest_a_records(packet: bytes) -> List[str]:
    if len(packet) < 12:
        raise ValueError("Packet shorter than DNS header.")

    _, _, qd_count, an_count, *_ = struct.unpack("!HHHHHH", packet[:12])
    ptr = 12

    for _ in range(qd_count):
        ptr = skip_question_section(packet, ptr)

    answers: List[str] = []

    for _ in range(an_count):
        _, ptr = decode_name(packet, ptr)
        atype, _aclass, _ttl, rdlength = struct.unpack("!HHIH", packet[ptr : ptr + 10])
        ptr += 10
        rdata = packet[ptr : ptr + rdlength]
        ptr += rdlength

        if atype == 1 and len(rdata) == 4:  # A RDATA IPv4 octets only
            a, b, c, d = struct.unpack("!BBBB", rdata)
            answers.append(f"{a}.{b}.{c}.{d}")

    return answers


def resolve(hostname: str) -> str:
    # 1. التعديل اللي ضفناه: التأكد لو المدخل IP جاهز
    parts = hostname.split('.')
    if len(parts) == 4 and all(p.isdigit() for p in parts):
        return hostname
        
    # 2. التعديل اللي ضفناه: فحص الأسماء المحلية الخاصة بالمشروع
    if hostname.lower() in ["localhost", "chatnet.local"]:
        return "127.0.0.1"

    # لو مش IP جاهز ولا اسم محلي، وقتها يروح يكلم جوجل
    blob, txn_id = build_query(hostname)

    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.settimeout(5)
    try:
        udp.sendto(blob, (PUBLIC_DNS, DNS_PORT))
        reply, peer = udp.recvfrom(4096)
    except socket.timeout:
        raise TimeoutError(f"No reply within timeout from {PUBLIC_DNS}")
    finally:
        udp.close()

    inbound_id = struct.unpack("!H", reply[:2])[0]
    rcode = reply[3] & 0x0F
    meanings = ["NOERROR", "FORMERR", "SERVFAIL", "NXDOMAIN", "NOTIMP", "REFUSED"]
    rc_txt = meanings[rcode] if rcode < len(meanings) else f"rcode={rcode}"

    if inbound_id != txn_id:
        raise ValueError(f"DNS transaction ID mismatch (got={inbound_id} expected={txn_id})")

    try:
        ips = harvest_a_records(reply)
    except ValueError as e:
        raise ValueError(f"Parse error ({rc_txt}): {e}")

    if not ips:
        raise ValueError(f"No IPv4 A record found for `{hostname}` ({rc_txt}).")
    return ips[0]


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: dns_resolver.py <hostname>")
        return 2
    try:
        ip = resolve(sys.argv[1])
        print(ip)
    except UnicodeEncodeError as e:
        print(f"[dns] Hostname encoding error: {e}")
        return 1
    except TimeoutError as e:
        print(f"[dns] {e}")
        return 1
    except OSError as e:
        print(f"[dns] OS error: {e}")
        return 1
    except ValueError as e:
        print(f"[dns] {e}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())