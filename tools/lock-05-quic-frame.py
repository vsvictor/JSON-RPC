#!/usr/bin/env python3
"""Read two accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-datagram/src/codec.rs",
        "3eadb7afe23161228596355fd636980e69bdf77e198e88a7d318de5cc7099409",
    ),
    (
        "json-rpc-runtime/src/listen.rs",
        "eb087a224d54b36bc565ef7a4294d63b9694674fd311ec368d65bc1f763b4af0",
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
