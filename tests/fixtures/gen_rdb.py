"""Generate sample RDB files for testing the RDB parser.

Usage (from the repo root):
    python3 tests/fixtures/gen_rdb.py tests/fixtures

Writes:
    dump.rdb     4 keys: no expiry, ms expiry (FC), s expiry (FD), int-encoded value (C0)
    expired.rdb  2 keys: one expiring in 2100, one that already expired (April 2024)

Only the 6-bit size encoding is used, so every length must be < 64.
The checksum is written as 8 zero bytes, which Redis treats as "not checked".
"""
import struct, sys, os

def size(n):
    # size encoding: only the 6-bit form is needed for these small samples
    assert n < 64
    return bytes([n])

def string(s):
    b = s.encode()
    return size(len(b)) + b

def build(entries):
    out = b"REDIS0011"                                    # header
    out += b"\xFA" + string("redis-ver") + string("7.2.0")  # metadata
    out += b"\xFE" + size(0)                              # database 0
    n_expire = sum(1 for e in entries if e[2] is not None)
    out += b"\xFB" + size(len(entries)) + size(n_expire)  # hash table sizes
    for key, value, expire in entries:
        if expire is not None:
            kind, ts = expire
            if kind == "ms":
                out += b"\xFC" + struct.pack("<Q", ts)    # 8-byte little-endian ms
            else:
                out += b"\xFD" + struct.pack("<I", ts)    # 4-byte little-endian seconds
        out += b"\x00"                                    # value type: string
        out += string(key)
        out += value if isinstance(value, bytes) else string(value)
    out += b"\xFF" + b"\x00" * 8                          # EOF + checksum (0 = not checked)
    return out

FUTURE_MS = 4102444800000   # 2100-01-01T00:00:00Z
FUTURE_S  = 4102444800
PAST_MS   = 1713824559637   # from the stage description (April 2024)

sample = build([
    ("foobar", "bazqux", None),
    ("foo",    "bar",    ("ms", FUTURE_MS)),
    ("baz",    "qux",    ("s",  FUTURE_S)),
    ("num",    b"\xC0\x7B", None),          # integer-encoded string: "123"
])
expired = build([
    ("alive",   "yes", ("ms", FUTURE_MS)),
    ("expired", "no",  ("ms", PAST_MS)),
])

outdir = sys.argv[1]
os.makedirs(outdir, exist_ok=True)
for name, data in [("dump.rdb", sample), ("expired.rdb", expired)]:
    with open(os.path.join(outdir, name), "wb") as f:
        f.write(data)
    print(name, len(data), "bytes")
