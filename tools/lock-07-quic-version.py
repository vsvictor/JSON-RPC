#!/usr/bin/env python3
"""Read five accepted QUIC version files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "vendor/quinn-proto/src/endpoint.rs",
        "ace82a3cee86a515aeb5f838af8c2accdaf7b29c837aa57824331c937c568a4c",
    ),
    (
        "vendor/quinn-proto/src/lib.rs",
        "675ab2057c25543c2003aa32a38ffa73370573649c2b4720cb854e54441e03c3",
    ),
    (
        "vendor/quinn-proto/src/crypto/rustls.rs",
        "2a7b994f445b8279c73e55f7327f701cdbcdf28aae39cf7c2b83e3dea6223395",
    ),
    (
        "vendor/quinn-proto/src/config/transport.rs",
        "98ca7b42ac8807b05e2b6e8b652c107fcbf5c2a82054f45c1fd8bb2e6eb6ee45",
    ),
    (
        "json-rpc-quic/src/profile.rs",
        "37c60feedd64320e4344db3bc4b347a047559982f404ab511d48bd9ec4451589",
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
