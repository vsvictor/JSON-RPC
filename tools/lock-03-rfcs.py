#!/usr/bin/env python3
"""Read RFCS.md. Exit 0 only when its SHA-256 is the accepted digest."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = "1470620d08bb599d37fe2c2460702cb907ee4f84b084b4247095af8024d67eb9"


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
