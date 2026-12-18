#!/usr/bin/env python3
"""Read eleven accepted files. Exit 0 only when each SHA-256 matches."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    (
        "json-rpc-iot/src/mqtt.rs",
        "b925403c657b84f942c684d5d6ca5fae0971994133e6c5db4cf02b5dfefad5ec",
    ),
    (
        "json-rpc-iot/src/amqp1.rs",
        "552d48ba6e25221043eb9c09859981400c8ab4b9bdcc8ea2f013c177ea3fbde7",
    ),
    (
        "json-rpc-server/src/sdp.rs",
        "f3580ac6b3880693b6c9814d56a6eb5561c64937420e8e4b564256dd387233c7",
    ),
    (
        "json-rpc-datagram/src/codec.rs",
        "3eadb7afe23161228596355fd636980e69bdf77e198e88a7d318de5cc7099409",
    ),
    (
        "json-rpc-iot/src/wsu2.rs",
        "7bcea12a34d4f017edf7fa30e00d1392000d84fd4b6cac198042847aff378a8d",
    ),
    (
        "json-rpc-iot/src/wire.rs",
        "e2652395af0d807996f1b7db4a78cd73d5052efdfb8f776aa9110ee0080ebfb2",
    ),
    (
        "json-rpc-iot/src/amqp.rs",
        "6f49f81a663986d87f1e77d6f43df148a89b62017f3e8eae4e91b9ae1a387fa6",
    ),
    (
        "json-rpc-iot/src/broker_server.rs",
        "15dd78d93d9a16351f4cc17b79abb9eb5973db045b17bb6997f886e38dcfcc6c",
    ),
    (
        "json-rpc-iot/Cargo.toml",
        "1fddf155a033334c5e0d1798b2abd0a4f4be474d8d1be2411b550008e47f66eb",
    ),
    (
        "json-rpc-server/src/lib.rs",
        "db5a3c632783f65bdb36ba6fec2477ee3c5d619f11117d9b0172beab01619200",
    ),
    (
        "json-rpc-transport/src/session.rs",
        "397009667922694aa023282a2e56b6c693ed0c338ea2de5157bfaa87e4c51f63",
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
    print("lock-11-goldens: 11 files SHA-256 held")


if __name__ == "__main__":
    main()
