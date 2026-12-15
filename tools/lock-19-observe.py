#!/usr/bin/env python3
"""Read two accepted Observe files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_udp.rs",
        "ee084777f4ec0d956d402fdab9f649ba606d9ebe1d9c7462280b8c4c68d21151",
    ),
    (
        "json-rpc-iot/src/coap.rs",
        "29f42c026977336e98f95c0c5ce9abae0d5110dbedc5fab9aaf55cf63a32b2e4",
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
    print("lock-19-observe: 2 files SHA-256 held")


if __name__ == "__main__":
    main()
