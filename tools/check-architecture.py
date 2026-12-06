#!/usr/bin/env python3
"""Check production crate boundaries using Cargo's actual manifest metadata."""

import json
import subprocess
import sys
from pathlib import Path


ALLOWED = {
    "json-rpc-core": set(),
    "json-rpc-transport": {"json-rpc-core"},
    "json-rpc-client": {"json-rpc-core", "json-rpc-transport"},
    "json-rpc-server": {
        "json-rpc-core", "json-rpc-transport", "json-rpc-macros",
    },
    "json-rpc-macros": set(),
    "json-rpc-plugin": set(),
    "json-rpc-tcp": {"json-rpc-core", "json-rpc-transport"},
    "json-rpc-datagram": {"json-rpc-core", "json-rpc-transport"},
    "json-rpc-quic": {"json-rpc-core", "json-rpc-transport"},
    "json-rpc-iot": {"json-rpc-core", "json-rpc-transport"},
    "json-rpc-websockets": {
        "json-rpc-core", "json-rpc-transport", "json-rpc-tcp",
        "json-rpc-datagram", "json-rpc-quic", "json-rpc-iot",
    },
    "json-rpc-runtime": {
        "json-rpc-core", "json-rpc-transport", "json-rpc-server",
        "json-rpc-tcp", "json-rpc-datagram", "json-rpc-quic",
        "json-rpc-iot", "json-rpc-websockets", "json-rpc-ext",
    },
    "json-rpc": {
        "json-rpc-core", "json-rpc-transport", "json-rpc-client",
        "json-rpc-server", "json-rpc-runtime", "json-rpc-tcp",
        "json-rpc-datagram", "json-rpc-quic", "json-rpc-iot",
        "json-rpc-websockets",
    },
    "json-rpc-config": {"json-rpc"},
    "json-rpc-cli": {"json-rpc", "json-rpc-config"},
    "json-rpc-ffi": {"json-rpc"},
    "json-rpc-gateway": {
        "json-rpc-core", "json-rpc-transport", "json-rpc-callback",
    },
    "json-rpc-backend": {
        "json-rpc-core", "json-rpc-gateway", "json-rpc-runtime",
        "json-rpc-server", "json-rpc-transport",
    },
    "json-rpc-ext": {"json-rpc-core"},
    "json-rpc-callback": {"json-rpc-core"},
}
CORE_ALLOWED_EXTERNAL = {"bytes", "serde", "serde_json", "aes-gcm", "sha2"}


def violations(packages):
    names = {package["name"] for package in packages}
    errors = []
    for name in sorted(set(ALLOWED) - names):
        errors.append(f"Required architecture crate is missing: {name}")
    graph = {}
    for package in packages:
        name = package["name"]
        if name not in ALLOWED:
            errors.append(f"No architecture policy for workspace crate: {name}")
        graph[name] = set()
        for dependency in package["dependencies"]:
            if dependency.get("kind") == "dev":
                continue
            target = dependency["name"]
            if target in names:
                graph[name].add(target)
                if target not in ALLOWED.get(name, set()):
                    errors.append(f"Forbidden production dependency: {name} -> {target}")
            elif name == "json-rpc-core" and target not in CORE_ALLOWED_EXTERNAL:
                errors.append(f"Non-wire dependency in core: {target}")
    visited = set()
    active = set()

    def visit(name):
        if name in active:
            errors.append(f"Production dependency cycle through {name}")
            return
        if name in visited:
            return
        active.add(name)
        for target in sorted(graph[name]):
            visit(target)
        active.remove(name)
        visited.add(name)

    for name in sorted(graph):
        visit(name)
    return errors


FULL_CRATES = {
    "json-rpc",
    "json-rpc-runtime",
    "json-rpc-cli",
    "json-rpc-ffi",
}
FULL_FEATURES = ["mqtt", "amqp", "srt"]
SRT_BONDING = ["srt", "json-rpc-datagram/srt-bonding"]


def feature_errors(packages):
    errors = []
    for package in packages:
        name = package["name"]
        features = package.get("features", {})
        if name in FULL_CRATES:
            if features.get("full") != FULL_FEATURES:
                errors.append(f"{name} feature full must be {FULL_FEATURES}")
            if "default" not in features or features["default"] != []:
                errors.append(f"{name} feature default must be []")
        elif "full" in features:
            errors.append(f"{name} must not define feature full")
        if name == "json-rpc-iot" and features.get("amqp1") != []:
            errors.append("json-rpc-iot feature amqp1 must stay []")
        if name == "json-rpc" and features.get("srt-bonding") != SRT_BONDING:
            errors.append(f"json-rpc feature srt-bonding must stay {SRT_BONDING}")
    return errors


def main():
    root = Path(__file__).resolve().parent.parent
    result = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=root, check=False, capture_output=True, text=True,
    )
    if result.returncode:
        print(result.stderr, file=sys.stderr, end="")
        return result.returncode
    metadata = json.loads(result.stdout)
    members = set(metadata["workspace_members"])
    packages = [package for package in metadata["packages"] if package["id"] in members]
    errors = violations(packages)
    errors.extend(feature_errors(packages))
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"Architecture boundaries verified for {len(packages)} workspace crates.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
