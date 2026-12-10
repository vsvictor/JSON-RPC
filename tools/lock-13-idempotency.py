#!/usr/bin/env python3
"""Read four accepted idempotency files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-server/src/idempotency.rs",
        "b5b680d34db1a120b10d3fc92dd7bed3587bf1bbe76d0931bcfced8f0fa7275c",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200",
    ),
    (
        "json-rpc-server/src/observe.rs",
        "020ec4f08da9321db430be5b470641d924c87e4f83c408632950a928f96b7b73",
    ),
    (
        "json-rpc-core/src/dialect.rs",
        "29cf17f3e0febcb30fb0943644732a98013125112ceea8ad73af0b05ecdda290",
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
    print("lock-13-idempotency: 4 files SHA-256 held")


if __name__ == "__main__":
    main()
