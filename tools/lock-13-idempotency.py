#!/usr/bin/env python3
"""Read four accepted idempotency files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-server/src/idempotency.rs",
        "029954681f365586dca198a446ee1c22c62a554fc951362adb1f56ece78059a9",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "62659c0c98fcf9235c954dcd871779d1e4995940ee8408d6e5a522e6ff9cb1ca",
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
