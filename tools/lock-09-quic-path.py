#!/usr/bin/env python3
"""Read five accepted path files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "88cb172ae1840e1f1968107f6dcfabd58eb49729a3213feb85391833ff188756",
    ),
    (
        "vendor/quinn-proto/src/connection/multipath.rs",
        "621633145edc1a91df4c4edc9153eafa8eca7c0abdc265eaa525f31892b8012c",
    ),
    (
        "vendor/quinn-proto/src/crypto.rs",
        "a735dae5f02965926d49d4d3a249dad8dbfd5c3122600e52aab2faa4499962a2",
    ),
    (
        "vendor/quinn-proto/src/connection/mod.rs",
        "7522dfa9f835cdd91fe2392d02dada7d38ccdc90ec6417209a63c5bed71dd637",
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
