#!/usr/bin/env python3
"""Read two accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-datagram/src/codec.rs",
        "f74fb16f33098e9d2a3c2c5c0fac6705918c9aced0b7a98cdb4af67b1c34fde0",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "e757d15c72589837a49699dc0ad1e02f65c7086812a8d3d908af48216ee99122",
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
