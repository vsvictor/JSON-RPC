#!/usr/bin/env bash
# One carrier name. Does not start a server.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -ne 1 ]]; then
  printf 'one transport name\n' >&2
  exit 1
fi

name="$1"
json_rpc_build
address="$(json_rpc_address "$name")"
exec "$BIN" client "$name" "$address" echo '["ok"]'
