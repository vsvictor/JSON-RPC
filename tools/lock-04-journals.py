#!/usr/bin/env python3
"""Read twelve journals. Exit 0 only when each SHA-256 is the accepted digest."""

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXPECTED = (
    ("tools/phase-13-abi.txt", "1ce8b88a91c94fb1238148d75e10dbcedab6d9dc567bb3ed21399fa098a7ff3f"),
    ("tools/phase-13-fuzz.txt", "1fc8c0aeff5d06d4e56ed8d8c54701d463462d25430a2c45de93c908d5503f49"),
    ("tools/phase-13-linux.txt", "46f8e53feb4eaf8e4c68798644b409d7401385176a84b2b9aaa9c3faab679661"),
    ("tools/plane-other-13-armv7.txt", "b1eb831838cb2b8f3ec9c355d64ceacb35f5adeaa54b29b7564c8eeec609ef7e"),
    ("tools/plan-after-9-brokers.txt", "2510c7cb53ea2556dcf6d091b85abbc97ffd4d5732e940301130584cffdaa5bd"),
    ("tools/plan-after-9-fuzz.txt", "e97635c01f834c96542a33ec5d75b77955f34afcb30245c2c3539fc7e8d0daac"),
    ("tools/plan-after-9-srt.txt", "a841fb8ed53d316fb3a94e38df14c88604b87cd567db82c31d139bf6d2dd8f22"),
    ("tools/plan-after-9-windows.txt", "8b47fa5893c01ace815d74573984620c6974ba064223aa27ddb1d6de10bbf9a9"),
    ("tools/plane-iot-24-dccp.txt", "ff5d020d636a27e0d5e8ccc036c9efd417a8251bc9ebe2f2b55891bd4b6d4bdc"),
    ("tools/plane-iot-24-sctp.txt", "391cfae45feaa903d6283f478f2243e48b3a48a903032841e0fa0d33191abbb9"),
    ("tools/plane-iot-24-srt.txt", "67cbf214e8575566ff92695ec8307976e598bf2aca157f578248568bbcc61b63"),
    ("tools/plane-iot-24-udplite.txt", "ef3e264928c33db1bdc715bd9dc5e565a6d5e5a1affe26a478281755569c8574"),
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
    print("lock-04-journals: 12 journals SHA-256 held")


if __name__ == "__main__":
    main()
