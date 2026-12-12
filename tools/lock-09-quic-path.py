#!/usr/bin/env python3
"""Read five accepted path files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "bc93435d73e1099161d172d73650b59e9f2d77c1973519dd0f030ea4e6544d8c",
    ),
    (
        "vendor/quinn-proto/src/connection/multipath.rs",
        "c76dfbee7a315d0bf39b5d806767e0eba0f7da7fffe59afc90075ae8ea971aaf",
    ),
    (
        "vendor/quinn-proto/src/crypto.rs",
        "a735dae5f02965926d49d4d3a249dad8dbfd5c3122600e52aab2faa4499962a2",
    ),
    (
        "vendor/quinn-proto/src/connection/mod.rs",
        "7c3654259d14121f77d765c8f7f506b71d6ae4929247b96018112f9420d2ff7d",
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
