#!/usr/bin/env python3
"""Read two accepted ws-coap files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/coap_ws.rs",
        "f14ab65d75e1101b485b82ff0a3710aba9cb8442b95cfd36c21b241a532f594e",
    ),
    (
        "json-rpc-iot/src/coap.rs",
        "f6405405c01fcaf22d5efbc786f98e26dfb717789c3c0e5b8a94e87fb9152331",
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
