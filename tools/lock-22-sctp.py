#!/usr/bin/env python3
"""Read two accepted SCTP files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-tcp/src/sctp_profile.rs",
        "e798eeeeaea92c21cc19edcb020fb7ade6859e3ca47458bfc2c8481eb853e05f",
    ),
    (
        "json-rpc-tcp/src/sctp.rs",
        "1e96f4fc0962acda3544c4156c755ffce8f82b14219c90d5533b7367bdc133cd",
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
    print("lock-22-sctp: 2 files SHA-256 held")


if __name__ == "__main__":
    main()
