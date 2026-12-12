#!/usr/bin/env python3
"""Read the accepted profile. Exit 0 only when its SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RELATIVE = "json-rpc-quic/src/profile.rs"
EXPECTED = "2b06293ba9165a5d99074727e94c829ae5ed6c19e65401879e6b0284739be389"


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
