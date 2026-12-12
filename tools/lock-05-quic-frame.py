#!/usr/bin/env python3
"""Read two accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-datagram/src/codec.rs",
        "a085a9a8cd2da0cfb920d06b8707d3c5404cb870b0b60039441ccdb83826419a",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "32ff3dab4ab764f3f7bc76b57064f2b3088c2bc86dbdfd9ad27928be68f0db9c",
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
