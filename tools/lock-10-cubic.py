#!/usr/bin/env python3
"""Read the accepted profile. Exit 0 only when its SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RELATIVE = "json-rpc-quic/src/profile.rs"
EXPECTED = "1e180862fa9876bc9e2cd065114fca7055452dc991e618eadb885687e9b82539"


def main():
    path = ROOT / RELATIVE
    try:
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError as error:
        print(f"{RELATIVE}: {error}", file=sys.stderr)
        raise SystemExit(1)
    if digest != EXPECTED:
        print(f"{RELATIVE}: SHA-256 {digest}", file=sys.stderr)
        raise SystemExit(1)
    print("lock-10-cubic: 1 file SHA-256 held")


if __name__ == "__main__":
    main()
