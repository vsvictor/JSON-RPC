#!/usr/bin/env bash
# Shared paths and the locked CLI build. Sourcing this file does not start a server or a client.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT}/target/debug/json-rpc-cli"
ADDR_FILE="${ROOT}/target/json-rpc-cli.addr"

json_rpc_build() {
  local status=0
  (
    cd "$ROOT"
    cargo build --locked -p json-rpc-cli
  ) || status=$?
  if [[ "$status" -ne 0 ]]; then
    exit 1
  fi
}

# Wait up to 10 seconds for a `{name} {address}` line written by server.sh.
json_rpc_address() {
  local name="$1"
  local deadline=$((SECONDS + 10))
  local address=""
  local line first rest
  while (( SECONDS < deadline )); do
    if [[ -f "$ADDR_FILE" ]]; then
      while IFS= read -r line; do
        line="${line%$'\r'}"
        [[ -z "$line" ]] && continue
        first="${line%% *}"
        rest="${line#* }"
        if [[ "$first" == "$name" && "$rest" != "$line" && -n "$rest" ]]; then
          address="$rest"
          break
        fi
      done < "$ADDR_FILE"
    fi
    if [[ -n "$address" ]]; then
      printf '%s\n' "$address"
      return 0
    fi
    sleep 0.1
  done
  printf 'no %s line in %s\n' "$name" "$ADDR_FILE" >&2
  return 1
}
