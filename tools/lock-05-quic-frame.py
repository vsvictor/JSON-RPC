#!/usr/bin/env python3
"""Read two accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-datagram/src/codec.rs",
        "86e8f66e635bbfaf96ea7d9953ac32ce660f00075d0406b83fbb56d1d36753c3",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "eb53cb74fba8886087f0b1b56e04ca177d951285842f872cd17cbeb4c190c5ab",
    ),
)


def main():
    mismatches = []
    for relative, expected in EXPECTED:
        path = ROOT / relative
        try:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as error:
            print(f"{relative}: {error}", file=sys.stderr)
            raise SystemExit(1)
        if digest != expected:
            mismatches.append(f"{relative}: SHA-256 {digest}")
    if mismatches:
        print("\n".join(mismatches), file=sys.stderr)
        raise SystemExit(1)
    print("lock-05-quic-frame: 2 files SHA-256 held")


if __name__ == "__main__":
    main()
