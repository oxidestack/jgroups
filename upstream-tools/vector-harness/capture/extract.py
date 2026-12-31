#!/usr/bin/env python3
"""Turns a pcap of the two nodes' TCP connections into `<run>.<sender>.handshake` / `.frame.<n>` vector lines.

Usage: extract.py RUN PCAP IP=SENDER IP=SENDER. Of each sender's frames, the first two of every
(frame flags, length) pair are kept: heartbeats and acknowledgements repeat, nothing new is in the repeats.
"""
import struct
import sys


def segments(path):
    data = open(path, "rb").read()
    magic = data[:4]
    order = "<" if magic in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1") else ">"
    link = struct.unpack(order + "I", data[20:24])[0]
    assert link == 1, f"expected an ethernet capture, got link type {link}"
    pos = 24
    while pos < len(data):
        _, _, size, full = struct.unpack(order + "IIII", data[pos:pos + 16])
        assert size == full, "a truncated packet"
        packet = data[pos + 16:pos + 16 + size]
        pos += 16 + size
        if packet[12:14] != b"\x08\x00" or packet[23] != 6:
            continue
        ip = packet[14:]
        ip = ip[:struct.unpack(">H", ip[2:4])[0]]
        tcp = ip[(ip[0] & 15) * 4:]
        sport, dport, seq = struct.unpack(">HHI", tcp[:8])
        yield (ip[12:16], sport, ip[16:20], dport), seq, tcp[13], tcp[(tcp[12] >> 4) * 4:]


def streams(path):
    """Each direction of each connection, reassembled by sequence number, in order of its first byte."""
    found, order = {}, []
    for key, seq, flags, payload in segments(path):
        if flags & 2:  # SYN: a new connection on this four-tuple
            found[key] = {"start": (seq + 1) & 0xFFFFFFFF, "parts": {}}
            order.append((key, found[key]))
        if payload and key in found:
            found[key]["parts"][(seq - found[key]["start"]) & 0xFFFFFFFF] = payload
    for key, stream in order:
        out = bytearray()
        for offset in sorted(stream["parts"]):
            assert offset <= len(out), "a gap in the capture"
            out[offset:offset + len(stream["parts"][offset])] = stream["parts"][offset]
        yield key[0], bytes(out)


def main():
    run, pcap, *names = sys.argv[1:]
    names = dict(n.split("=") for n in names)
    handshakes, frames, seen, total = {}, {}, {}, {}
    for source, stream in streams(pcap):
        sender = names[".".join(map(str, source))]
        if stream[:4] == b"bela":
            size = 8 + struct.unpack(">H", stream[6:8])[0]
            handshakes.setdefault(sender, stream[:size])
            stream = stream[size:]
        while len(stream) >= 4:
            length = struct.unpack(">i", stream[:4])[0]
            frame, stream = stream[4:4 + length], stream[4 + length:]
            if len(frame) != length or frame in (b"OK", b"FAIL"):
                continue
            total[sender] = total.get(sender, 0) + 1
            signature = (sender, frame[2], length)
            seen[signature] = seen.get(signature, 0) + 1
            if seen[signature] <= 2:
                frames.setdefault(sender, []).append(frame)
    for sender in sorted(frames):
        if sender in handshakes:
            print(f"{run}.{sender}.handshake={handshakes[sender].hex()}")
        for n, frame in enumerate(frames[sender]):
            print(f"{run}.{sender}.frame.{n}={frame.hex()}")
        print(f"{run}: {sender}: {len(frames[sender])} of {total[sender]} frames kept", file=sys.stderr)


if __name__ == "__main__":
    main()
