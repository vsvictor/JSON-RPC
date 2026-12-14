#!/usr/bin/env python3
"""Read two accepted Observe files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_udp.rs",
        "d9621d9d0930c48e8e3368ea5bc613fcfac8d4580c6b2f0cc4ac00f79a957191",
    ),
    (
        "json-rpc-iot/src/coap.rs",
        "e341bba5ba5ab0babbc587e1de7b8024c72cfef32e3d7de36455e02314e221a1",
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
