#!/usr/bin/env python3
"""Read six accepted association files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-transport/src/admission.rs",
        "a544f9cab5d4793af9e3426946fe516b4de454019f19f0cb21058b5c44240f0d",
    ),
    (
        "json-rpc-transport/src/server_transport.rs",
        "b57fafd092b07c5cffbaa94f450e70a3b0db3a40f319d7a48c92f8c5af387af6",
    ),
    (
        "json-rpc-datagram/src/pump.rs",
        "17d64b54d094e2551cf95410a3891eeb8054f1e12f67ac65778edbc6d370d17e",
    ),
    (
        "json-rpc-websockets/src/server/transports/sctp.rs",
        "5a178ae3d1f07977e338dfa30c3e8e59cb431cf3424488133e075f5314b3e3ec",
    ),
    (
        "json-rpc-websockets/src/server/transports/srt.rs",
        "ff6905c140455c39a96bfd2b51dd5d4fcd8181a987f2cfee586a6a4b35c2a453",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "62659c0c98fcf9235c954dcd871779d1e4995940ee8408d6e5a522e6ff9cb1ca",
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
    print("lock-14-association: 6 files SHA-256 held")


if __name__ == "__main__":
    main()
