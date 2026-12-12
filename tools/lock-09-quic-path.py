#!/usr/bin/env python3
"""Read five accepted path files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "37c60feedd64320e4344db3bc4b347a047559982f404ab511d48bd9ec4451589",
    ),
    (
        "vendor/quinn-proto/src/connection/multipath.rs",
        "c76dfbee7a315d0bf39b5d806767e0eba0f7da7fffe59afc90075ae8ea971aaf",
    ),
    (
        "vendor/quinn-proto/src/crypto.rs",
        "08305f3d72ad8eb9ca918e0a097a19c3f6807e60cfa7835c615184b7418b4c2d",
    ),
    (
        "vendor/quinn-proto/src/connection/mod.rs",
        "39aac5e54ffa043e5de97ff41044d56511634bc411ecbb1352bb11f3ab6f9437",
    ),
    (
        "vendor/quinn-proto/src/connection/packet_builder.rs",
        "848984e8f5050005149b711bb7d45d20969f0d529c643e9bddfe754b3a261fee",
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
    print("lock-09-quic-path: 5 files SHA-256 held")


if __name__ == "__main__":
    main()
