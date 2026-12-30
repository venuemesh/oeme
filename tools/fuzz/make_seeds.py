#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes the fuzz targets' seed corpus: test/fuzz/corpus/<name>/, a few dozen small inputs
per target, from which a campaign starts (tools/fuzz/campaign.sh) and which ctest replays.

    python3 tools/fuzz/make_seeds.py            # writes every target's seeds afresh
    python3 tools/fuzz/make_seeds.py --check    # exits 1 if the committed seeds differ

Deterministic: the same script writes the same bytes. The network decoders' seeds are well-formed
messages and streams of them, laid out as src/wire/include/oeme/wire/*.hpp lay them out
(little-endian, each body its struct copied), with a few cut short or malformed; the core's older
targets get each of their modes with bodies of a few lengths. The first byte of every input is the
target's mode, as each target reads it.

Addresses in the PROXY headers are from the documentation ranges (192.0.2.0/24, 2001:db8::/32).
"""

import argparse
import random
import struct
import sys
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
OUT = ROOT / "test" / "fuzz" / "corpus"

# Order entry (order_entry.hpp): type numbers and body sizes.
ORDER_ENTRY = {
    "HEARTBEAT": (3, 8), "LOGIN": (1, 48), "LOGOUT": (2, 0), "RESEND": (4, 8),
    "NEW_ORDER": (10, 72), "CANCEL": (11, 24), "MOVE": (12, 32), "REDUCE": (13, 32),
    "REPLACE": (14, 48), "INCREASE": (15, 40), "CANCEL_ALL": (16, 16),
    "STATE_REQUEST": (17, 8), "HISTORY_REQUEST": (18, 16), "CHALLENGE": (100, 32),
    "LOGIN_ACCEPTED": (101, 32), "LOGIN_REJECTED": (102, 8), "LOGGED_OUT": (103, 8),
    "ACK": (110, 56), "FILL": (112, 96), "ORDER_DONE": (113, 64), "TRIGGERED": (114, 56),
    "ORDER_STATUS": (115, 72), "BALANCE": (116, 24), "POSITION": (117, 56),
    "REQUEST_DONE": (118, 32),
}
FEED = {
    "SUBSCRIBE": 201, "UNSUBSCRIBE": 202, "REPLAY_TRADES": 203, "BOOK_SNAPSHOT": 210,
    "BATCH": 211, "SUBSCRIBE_REJECTED": 212, "FEED_HELLO": 213, "TRADE_REPLAY": 214,
    "REPLAY_DONE": 215,
}
ADMIN_REQUEST, ADMIN_RESULT = 301, 302
ADMIN_SET, ADMIN_HALT, ADMIN_SNAPSHOT, ADMIN_BALANCE = 21, 1, 20, 22


def frame(kind, body=b"", flags=0):
    return struct.pack("<IHH", 8 + len(body), kind, flags) + body


def fixed(name, head=b"", flags=0):
    kind, size = ORDER_ENTRY[name]
    return frame(kind, head.ljust(size, b"\0")[:size], flags)


def login(session, last_seen=0):
    return fixed("LOGIN", struct.pack("<HHI", 1, 0, session) + bytes(range(32))
                 + struct.pack("<Q", last_seen))


def new_order(seq, cl_ord_id, symbol=1, side=1, kind=0, price=100, size=10):
    return fixed("NEW_ORDER", struct.pack("<QqiBBBB", seq, cl_ord_id, symbol, side, kind, 0, 0)
                 + struct.pack("<qqq", price, size, 0))


def order_entry_seeds(rng):
    seeds = []
    session = [login(7), new_order(1, 1), new_order(2, 2, side=0), fixed("CANCEL",
               struct.pack("<Qqi", 3, 1, 1)), fixed("RESEND", struct.pack("<Q", 1)),
               new_order(2, 2, side=0), fixed("HEARTBEAT"), fixed("LOGOUT")]
    seeds.append(b"\0" + b"".join(session))
    seeds.append(b"\0" + b"".join(session[:3]) + session[3][:13])  # cut inside a frame
    seeds.append(b"\0" + login(7, 2**44) + fixed("STATE_REQUEST", struct.pack("<Ii", 1, -1))
                 + fixed("HISTORY_REQUEST", struct.pack("<IIq", 2, 0, 0)))
    seeds.append(b"\0" + login(9) + new_order(1, 2**40 - 1, kind=5) + new_order(2, 3, kind=4)
                 + fixed("CANCEL_ALL", struct.pack("<Qi", 3, -1)))
    seeds.append(b"\0" + struct.pack("<IHH", 4, 1, 0))  # a length below a header's
    seeds.append(b"\0" + struct.pack("<IHH", 70_000, 10, 0) + bytes(16))  # above the largest
    seeds.append(b"\0" + struct.pack("<IHH", 79, 10, 0) + bytes(71))  # NEW_ORDER, a byte short
    for name in ORDER_ENTRY:
        body = bytes(rng.randrange(256) for _ in range(ORDER_ENTRY[name][1]))
        seeds.append(b"\0" + fixed(name, body, flags=rng.choice([0, 1])))
    for length in (8, 40, 120, 400):
        seeds.append(b"\1" + bytes(rng.randrange(256) for _ in range(length)))
    for length in (12, 52, 156):
        seeds.append(b"\2" + bytes(rng.randrange(256) for _ in range(length)))
    return seeds


SIGNATURE = bytes([0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A])


def proxy(command, family, addresses, tlvs=b""):
    body = addresses + tlvs
    return SIGNATURE + bytes([0x20 | command, family]) + struct.pack(">H", len(body)) + body


def proxy_header_seeds(rng):
    v4 = bytes([192, 0, 2, 1, 192, 0, 2, 2]) + struct.pack(">HH", 40_000, 9_001)
    v6 = (bytes.fromhex("20010db8000000000000000000000001")
          + bytes.fromhex("20010db8000000000000000000000002") + struct.pack(">HH", 40_001, 9_001))
    tlv = bytes([0x01, 0x00, 0x02]) + b"h2" + bytes([0x04, 0x00, 0x00])
    after = login(7)
    raw = [
        proxy(1, 0x11, v4), proxy(1, 0x11, v4) + after, proxy(1, 0x21, v6) + after,
        proxy(0, 0x00, b""), proxy(0, 0x00, b"") + after, proxy(1, 0x11, v4, tlv) + after,
        proxy(1, 0x21, v6, tlv), proxy(1, 0x12, v4),  # UDP: refused
        proxy(1, 0x11, v4[:8]),  # too short for its family
        proxy(2, 0x11, v4),  # an unknown command
        SIGNATURE[:7], SIGNATURE, proxy(1, 0x11, v4)[:20],
        bytes([0x31]) + proxy(1, 0x11, v4)[1:],  # not the signature
        SIGNATURE + bytes([0x10, 0x11, 0, 12]) + v4,  # version 1 in the binary form
        b"PROXY TCP4 192.0.2.1 192.0.2.2 40000 9001\r\n",
        after,
    ]
    seeds = [b"\0" + r for r in raw]
    for length in (2, 40, 80, 120, 200):
        seeds.append(b"\1" + bytes(rng.randrange(256) for _ in range(length)))
    seeds.append(b"\1" + bytes([0, 0, 10]) + bytes(48))
    seeds.append(b"\1" + bytes([1, 1, 0]) + bytes(range(36)))
    return seeds


def feed_wire_seeds(rng):
    def level(price, size, orders):
        return struct.pack("<qqq", price, size, orders)

    def snapshot(symbol, bids, asks, seq=5):
        head = struct.pack("<iHHqq", symbol, len(bids), len(asks), seq, 1_700_000_000_000_000_000)
        return frame(FEED["BOOK_SNAPSHOT"], head + b"".join(bids) + b"".join(asks))

    def item(kind, side, price, size, orders=0, ask_price=0, ask_size=0):
        return struct.pack("<BB6xqqqqq", kind, side, price, size, orders, ask_price, ask_size)

    def batch(symbol, items, first, flags=0):
        head = struct.pack("<iHHqqq", symbol, len(items), 0, first, first + len(items) - 1, 1)
        return frame(FEED["BATCH"], head + b"".join(items), flags)

    def trade(trade_id, price, size, side):
        return struct.pack("<qqqqB7x", trade_id, price, size, 1, side)

    subscribe = frame(FEED["SUBSCRIBE"], struct.pack("<HHiBB6x", 1, 10, 1, 1, 0))
    raw = [
        subscribe,
        frame(FEED["SUBSCRIBE"], struct.pack("<HHiBB6x", 1, 0, 2, 0, 1)),
        subscribe + frame(FEED["REPLAY_TRADES"], struct.pack("<iIq", 1, 0, 0))
        + frame(FEED["UNSUBSCRIBE"], struct.pack("<iI", 1, 0)),
        frame(FEED["FEED_HELLO"], struct.pack("<Qq", 3, 1)) + snapshot(1, [level(99, 5, 1)],
                                                                         [level(101, 7, 2)]),
        snapshot(1, [], []),
        snapshot(2, [level(100 - i, i + 1, 1) for i in range(10)],
                 [level(101 + i, i + 1, 2) for i in range(10)]),
        batch(1, [item(4, 1, 99, 0), item(3, 0, 100, 3, 17), item(5, 0, 99, 5, 0, 101, 7)], 6),
        batch(1, [item(6, 0, 0, 2)], 9, flags=2) + batch(1, [item(4, 0, 101, 1, 1)], 9),
        frame(FEED["TRADE_REPLAY"], struct.pack("<iHH", 1, 2, 0) + trade(1, 100, 3, 0)
              + trade(2, 101, 1, 1)) + frame(FEED["REPLAY_DONE"], struct.pack("<iiqq", 1, 0, 1, 3)),
        frame(FEED["SUBSCRIBE_REJECTED"], struct.pack("<ii", 3, -7004)),
        snapshot(1, [level(1, 1, 1)], [])[:-4],  # cut short
        frame(FEED["BOOK_SNAPSHOT"], struct.pack("<iHHqq", 1, 3, 0, 1, 1) + level(1, 1, 1)),
        frame(FEED["BATCH"], struct.pack("<iHHqqq", 1, 9, 0, 1, 9, 1)),  # counts 9, holds none
    ]
    seeds = [b"\0" + r for r in raw]
    for choice in range(3):
        for length in (16, 120, 600):
            seeds.append(b"\1" + bytes([choice])
                         + bytes(rng.randrange(256) for _ in range(length)))
    return seeds


def admin_request(action, text=b"", symbol=0, uid=0, value=0, request=1):
    head = struct.pack("<QHHiqqqiI", request, action, len(text), symbol, uid, value, 0, 0, 1)
    return frame(ADMIN_REQUEST, head + text)


def admin_result(result, text=b"", request=1):
    return frame(ADMIN_RESULT, struct.pack("<QiHH", request, result, len(text), 0) + text)


SETTINGS = [b"gateway.heartbeat_ms=500", b"gateway.idle_timeout_ms=20000", b"snapshot.keep=3",
            b"snapshot.interval_s=0", b"node.stall_s=5", b"journal.archive_poll_ms=1000",
            b"gateway.heartbeat_ms", b"gateway.heartbeat_ms=-1", b"gateway.heartbeat_ms=abc",
            b"pipeline.risk_shards=4", b"no.such=1", b"=", b"", b"futures.funding_cap_bps=75"]


def admin_wire_seeds(rng):
    raw = [admin_request(ADMIN_SET, text) for text in SETTINGS]
    raw += [
        admin_request(ADMIN_HALT, symbol=1), admin_request(ADMIN_SNAPSHOT),
        admin_request(ADMIN_BALANCE, uid=42), admin_result(0, b"snapshot 12 written"),
        admin_result(-7004), admin_request(ADMIN_SET, b"snapshot.keep=2")[:-3],
        admin_request(ADMIN_HALT, symbol=1) + admin_request(ADMIN_SET, SETTINGS[0], request=2),
    ]
    seeds = [b"\0" + r for r in raw]
    for text in SETTINGS[:8]:
        seeds.append(b"\1" + struct.pack(">Q", 1) + bytes([ADMIN_SET]) + bytes(4 + 8 + 8) + text)
    for length in (8, 40):
        seeds.append(b"\1" + bytes(rng.randrange(256) for _ in range(length)))
    return seeds


def replication_message_seeds(rng):
    nonce = bytes(range(32))
    raw0 = [
        struct.pack("<Q", 0x1234_5678_9ABC_DEF0),
        struct.pack("<QB7x", 0x1234_5678_9ABC_DEF0, 1) + nonce,
        struct.pack("<QB7x", 7, 0) + nonce,
        struct.pack("<QB7x", 7, 2) + nonce,  # a flag that is not one
        struct.pack("<B3xIQQII", 1, 0, 0, 16, 0xDEADBEEF, 0) + struct.pack("<qq", 9, 1) + bytes(16),
        struct.pack("<B3xIQQII", 3, 2, 16, 16, 1, 0) + struct.pack("<qq", 9, 1),
        struct.pack("<B3xIQQII", 2, 0, 8, 4, 1, 0) + struct.pack("<qq", 9, 1),  # past its body
    ]
    seeds = [b"\0" + r for r in raw0]
    for length in (60, 200, 500, 900):
        seeds.append(b"\1" + bytes(rng.randrange(256) for _ in range(length)))
    keys = [b"00" * 32, b"  " + bytes(range(48, 58)).hex().encode() * 4 + b"\n", b"ab" * 31,
            b"zz" * 32, b"0123456789abcdef" * 4 + b"\n\n", b"", b"AB" * 40]
    seeds += [b"\2" + k for k in keys]
    return seeds


def replication_header(kind, sequence, epoch, payload):
    head = struct.pack("<IB3xqQI", 0x4543_5200 | 1, kind, sequence, epoch, len(payload))
    return head + struct.pack("<I", zlib.crc32(head)) + payload


def moded(rng, modes, lengths, per_mode=None):
    seeds = []
    for mode in range(modes):
        for length in (per_mode or {}).get(mode, lengths):
            seeds.append(bytes([mode]) + bytes(rng.randrange(256) for _ in range(length)))
    return seeds


def replication_decode_seeds(rng):
    seeds = [b"\0" + replication_header(k, 5, 1, b"") for k in range(1, 8)]
    seeds += [b"\0" + replication_header(2, 9, 2, bytes(range(20)))]
    seeds += moded(rng, 3, (16, 96, 400))
    return seeds


def gateway_session_seeds(rng):
    """Sessions as gateway_session_fuzz reads them: a configuration byte, then steps, each an
    operation byte and what that operation takes (see the target's step())."""

    def connect(slot):
        return bytes([0, slot, 0])

    def login(slot, session=1, right=1, version=0, last_seen=0):
        # version: 0 the newest, 6 one below the oldest, 7 one above the newest; last_seen: 0
        # none, 1 the highest number the session sent.
        return bytes([1, slot, session - 1, right, version, last_seen, 0, 0])

    def order(slot, seq_choice=0, extra=b""):
        # A NEW_ORDER numbered as `seq_choice` says (0 the next, 6 the same again, 7 one an
        # earlier connection sent, 8 a jump), a limit order to buy, good till cancelled.
        return bytes([2, slot, seq_choice]) + extra + bytes([0, 1, 0, 0, 0, 1, 1])

    def cancel(slot):
        return bytes([3, slot, 0, 2])

    def cancel_all(slot):
        return bytes([4, slot, 0, 7, 0])

    def burst(slot, count):
        # `count` NEW_ORDERs and cancels in one write.
        body = b"".join((bytes([0, 0, 1, 0, 0, 0, 1, 1]) if i % 3 else bytes([0, 2]))
                        for i in range(count))
        return bytes([17, slot, count - 1]) + body

    def answer(count, result=0):
        return bytes([12, count, result])

    def ring(index):  # index 0-5: room for 0, 1, 2, 5, 64 or 1024 commands
        return bytes([14, index])

    def advance(index):  # index 0-4: 1 ms, 60 ms, 1.1 s, 6 s, 11 s
        return bytes([11, index])

    state_request = lambda slot: bytes([5, slot, 0, 0])
    history_request = lambda slot: bytes([5, slot, 1, 0])
    resend = lambda slot: bytes([6, slot, 1])
    heartbeat = lambda slot: bytes([7, slot])
    logout = lambda slot: bytes([8, slot])
    garbage = lambda slot: bytes([9, slot, 2, 5]) + bytes(5)
    hang_up = lambda slot: bytes([10, slot])
    refusing = bytes([15, 0])  # the core refuses, or no longer does

    raw = [
        # A day: orders, a cancel, a cancel-all, answers, requests, a resend, a heartbeat, logout.
        bytes([0]) + connect(0) + login(0) + order(0) + order(0) + order(0) + cancel(0)
        + cancel_all(0) + answer(11) + state_request(0) + history_request(0) + resend(0)
        + advance(2) + heartbeat(0) + answer(11) + logout(0),
        # The fair queue: two sessions, no room in the ring, bursts that fill their queues, room
        # given back a little at a time.
        bytes([1]) + connect(0) + connect(1) + login(0, 1) + login(1, 3) + ring(0) + burst(0, 40)
        + burst(1, 30) + burst(0, 40) + ring(2) + answer(2) + answer(2) + ring(3) + answer(5)
        + ring(4) + answer(11) + answer(11) + ring(5) + answer(11) + answer(11),
        # A cancel on disconnect with commands still queued, then the session back with last_seen.
        bytes([2]) + connect(0) + login(0, 1) + ring(0) + burst(0, 12) + hang_up(0) + ring(3)
        + answer(11) + answer(11) + connect(0) + login(0, 1, last_seen=1) + order(0)
        + answer(11),
        # Logins refused: a version below and above those served, a wrong key, no such session.
        bytes([3]) + connect(0) + login(0, version=6) + connect(1) + login(1, version=7)
        + connect(2) + login(2, right=0) + connect(3) + login(3, session=4),
        # Numbers sent again: the same on one connection, one an earlier connection sent, a jump.
        bytes([4]) + connect(0) + login(0, 2) + order(0) + order(0) + answer(4) + order(0, 6)
        + hang_up(0) + connect(0) + login(0, 2, last_seen=1) + order(0, 7, bytes([0, 0]))
        + order(0, 8, bytes([3])) + answer(11) + resend(0),
        # Frames cut in two, garbage on another connection, idle connections timed out.
        bytes([5]) + connect(0) + connect(1) + login(0) + bytes([16, 0, 0, 2, 7])
        + garbage(1) + advance(3) + advance(4) + answer(4) + connect(1) + heartbeat(1)
        + advance(4),
        # A core that refuses what it is given, then takes it again.
        bytes([6]) + connect(0) + login(0) + refusing + order(0) + order(0) + refusing + order(0)
        + answer(11),
        # A session already logged in, and commands before any login.
        bytes([7]) + connect(0) + login(0) + connect(1) + login(1) + connect(2) + order(2),
        # The node's account rate and the gateway busy: configuration bits 0x80 and 0x40.
        bytes([0xC3]) + connect(0) + login(0) + ring(3) + burst(0, 48) + answer(11)
        + burst(0, 48) + answer(11) + ring(5) + answer(11) + answer(11),
    ]
    seeds = list(raw)
    for length in (64, 256, 1024):
        seeds.append(bytes(rng.randrange(256) for _ in range(length)))
    return seeds


TARGETS = {
    "order_entry": order_entry_seeds,
    "gateway_session": gateway_session_seeds,
    "proxy_header": proxy_header_seeds,
    "feed_wire": feed_wire_seeds,
    "admin_wire": admin_wire_seeds,
    "replication_message": replication_message_seeds,
    "replication_decode": replication_decode_seeds,
    "decode": lambda rng: moded(rng, 6, (8, 64, 300)),
    "snapshot_read": lambda rng: moded(rng, 14, (16, 160)),
    "journal_read": lambda rng: moded(rng, 1, ()) + [bytes([rng.randrange(256)])
                                                    + bytes(rng.randrange(256) for _ in range(n))
                                                    for n in (64, 256, 1024, 2048) * 6],
    "command": lambda rng: [bytes(rng.randrange(256) for _ in range(n))
                            for n in (16, 64, 256, 1024) * 6],
    "book_differential": lambda rng: [bytes(rng.randrange(256) for _ in range(4 + 8 * n))
                                      for n in (1, 8, 32, 128) * 6],
}


def written():
    out = {}
    for name, make in TARGETS.items():
        rng = random.Random(f"oeme-seed-{name}")
        out[name] = {f"seed-{i:03d}": data for i, data in enumerate(make(rng))}
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true",
                        help="compare with the committed seeds instead of writing them")
    args = parser.parse_args()
    seeds = written()
    differ = []
    for name, files in seeds.items():
        folder = OUT / name
        if args.check:
            present = {p.name: p.read_bytes() for p in folder.glob("seed-*")}
            if present != files:
                differ.append(name)
            continue
        folder.mkdir(parents=True, exist_ok=True)
        for old in folder.glob("seed-*"):
            old.unlink()
        for file, data in files.items():
            (folder / file).write_bytes(data)
        print(f"{name}: {len(files)} seeds")
    if differ:
        print("seeds differ from the script's: " + ", ".join(differ), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
