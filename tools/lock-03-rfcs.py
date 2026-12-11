#!/usr/bin/env python3
"""Read RFCS.md. Exit 0 only when its SHA-256 is the accepted digest."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = "464d310f1d63abed44fa855436322decfd96d84d0207c21e94cb94e1664be3a9"


def main():
    path = ROOT / "RFCS.md"
    try:
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError as error:
        print(f"RFCS.md: {error}", file=sys.stderr)
        raise SystemExit(1)
    if digest != EXPECTED:
        print(f"RFCS.md: SHA-256 {digest}", file=sys.stderr)
        raise SystemExit(1)
    print(f"lock-03-rfcs: RFCS.md SHA-256 {digest}")


if __name__ == "__main__":
    main()
