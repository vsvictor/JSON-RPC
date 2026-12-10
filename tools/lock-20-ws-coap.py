#!/usr/bin/env python3
"""Read two accepted ws-coap files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_ws.rs",
        "7703b2438551c563b43690b0ed28628c851765c1f4ec7783a21819d7b51389cb",
    ),
    (
        "json-rpc-iot/src/coap.rs",
        "f577138a63d3dc686634899db167b870cb19178966f4be3129846e0185cab697",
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
