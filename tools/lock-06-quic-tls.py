#!/usr/bin/env python3
"""Read seven accepted QUIC TLS files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-quic/src/profile.rs",
        "ee0de387688b6332ad1b3c0cdaf2454b4f9edc8f41738ccd2e8b08c22fb36288",
    ),
    (
        "json-rpc-quic/src/client_trust.rs",
        "91bd26c56b958fa38ba01b452a306b3ee4fb8f1df993d9bb15916ce90df4bd3b",
    ),
    (
        "json-rpc-quic/src/identity.rs",
        "6aff4bc3325eabbb5b7da4d963456e38b102da012ab6ae4007450a2fb8016ad5",
    ),
    (
        "json-rpc-quic/src/client/transports/quic.rs",
        "d41ba891f84211e234ba8e48614c2f0e15b7622243f8a7926237012d9dffc901",
    ),
    (
        "json-rpc-quic/src/server/transports/quic.rs",
        "7651db139827995eeac7df84d624c27b9d41a89746216ad7adf4510777003409",
    ),
    (
        "json-rpc-ffi/src/bind.rs",
        "aaf7ce41c6c3333bdd2f972d6ee9d5359b9a9a961a723da137ac35c4f59d99a2",
    ),
    (
        "json-rpc-quic/Cargo.toml",
        "e9c70e987bad939386d73ad331d27640edb3bc02704f4cacbe96340bef4d1123",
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
    print("lock-06-quic-tls: 7 files SHA-256 held")


if __name__ == "__main__":
    main()
