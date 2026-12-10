#!/usr/bin/env python3
"""Read five accepted dialect files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-server/src/lib.rs",
        "db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200",
    ),
    (
        "json-rpc-client/src/lib.rs",
        "5ad81c885721d267e23f4faf9526e4b1b6b56fbf14bcced9ae6109df6d23a1b5",
    ),
    (
        "json-rpc-core/src/dialect.rs",
        "29cf17f3e0febcb30fb0943644732a98013125112ceea8ad73af0b05ecdda290",
    ),
    (
        "json-rpc-core/src/lib.rs",
        "ac9021d9b54e7e95d7d7d196d4e73564677314dc0e4948ecda5f1b9066677188",
    ),
    (
        "json-rpc-gateway/src/lib.rs",
        "185160acaeeed5e959a43d711b938aaa0c7c8a9df8ed26bcc8ada3568ac63070",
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
    print("lock-12-dialect: 5 files SHA-256 held")


if __name__ == "__main__":
    main()
