#!/usr/bin/env python3
"""Read the accepted CLI log file. Exit 0 only when its SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RELATIVE = "json-rpc-cli/src/main.rs"
EXPECTED = "7822dd6dca052430aec223fd742da12976d31f1743546a33618584cacb27dd41"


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
    print("lock-23-cli-log: 1 file SHA-256 held")


if __name__ == "__main__":
    main()
