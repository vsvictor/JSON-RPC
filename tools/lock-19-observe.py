#!/usr/bin/env python3
"""Read two accepted Observe files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_udp.rs",
        "298478a05a39a0cae56bc5b1944388bd96e30d1be3c684b53f12cb68d08487ec",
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
    print("lock-19-observe: 2 files SHA-256 held")


if __name__ == "__main__":
    main()
