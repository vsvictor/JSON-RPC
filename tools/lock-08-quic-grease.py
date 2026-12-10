#!/usr/bin/env python3
"""Read two accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "fc3504e4a151c2dd4bbe033cc6f0858c11f82f04e113be75342c598e0cc68f56",
    ),
    (
        "vendor/quinn-proto/src/config/mod.rs",
        "b55ffc096fff76b9858f097eadf81fdbc70e1af52b32bb13c297082ced62f031",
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
    print("lock-08-quic-grease: 2 files SHA-256 held")


if __name__ == "__main__":
    main()
