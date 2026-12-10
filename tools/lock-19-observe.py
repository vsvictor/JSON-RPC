#!/usr/bin/env python3
"""Read two accepted Observe files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_udp.rs",
        "3689deb3950b3b456246e3ab70d5f1b953ab22cb3ac45a8995b097086e533e49",
    ),
    (
        "json-rpc-iot/src/coap.rs",
        "b35851294849b68f762af18c30de966e0c2e3cda8c72f5826ec5fbcd203ffdb4",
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
