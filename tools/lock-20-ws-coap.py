#!/usr/bin/env python3
"""Read two accepted ws-coap files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_ws.rs",
        "882537c6826e0f6a6356340a29a2d45154b77057c8db8c95e02f6d5c449c00be",
    ),
    (
        "json-rpc-iot/src/coap.rs",
        "b253a28b7b8c45934a08b53db82f846bba18d0759a0bf97af8ca4f13a8ef97e3",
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
    print("lock-20-ws-coap: 2 files SHA-256 held")


if __name__ == "__main__":
    main()
