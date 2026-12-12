#!/usr/bin/env python3
"""Read five accepted QUIC version files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "vendor/quinn-proto/src/endpoint.rs",
        "ac5708c7d82a1a5b18251b30b30a33f53200035bcd8450c80fae663493b6a0ae",
    ),
    (
        "vendor/quinn-proto/src/lib.rs",
        "675ab2057c25543c2003aa32a38ffa73370573649c2b4720cb854e54441e03c3",
    ),
    (
        "vendor/quinn-proto/src/crypto/rustls.rs",
        "8a2b33d593b5ee057cf0c18b45f092f5bdcd9b3a63efa4e276bee9331414acc5",
    ),
    (
        "vendor/quinn-proto/src/config/transport.rs",
        "98ca7b42ac8807b05e2b6e8b652c107fcbf5c2a82054f45c1fd8bb2e6eb6ee45",
    ),
    (
        "json-rpc-quic/src/profile.rs",
        "bc93435d73e1099161d172d73650b59e9f2d77c1973519dd0f030ea4e6544d8c",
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
    print("lock-07-quic-version: 5 files SHA-256 held")


if __name__ == "__main__":
    main()
