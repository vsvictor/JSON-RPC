#!/usr/bin/env bash
# The facade default feature set does not include srt, mqtt, or amqp.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

cargo metadata --locked --no-deps --format-version 1 | python3 -c '
import json
import sys

data = json.loads(sys.stdin.read())
packages = [package for package in data["packages"] if package["name"] == "json-rpc"]
if len(packages) != 1:
    sys.stderr.write("json-rpc package is missing\n")
    sys.exit(1)
features = packages[0].get("features", {})
enabled = set()
pending = list(features.get("default", []))
while pending:
    name = pending.pop()
    if name in enabled:
        continue
    enabled.add(name)
    pending.extend(features.get(name, []))
forbidden = sorted({"srt", "mqtt", "amqp"} & enabled)
if forbidden:
    sys.stderr.write("default features include %s\n" % ", ".join(forbidden))
    sys.exit(1)
'