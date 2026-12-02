#!/usr/bin/env bash
# Loopback tcp and http1 only.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ -z "${JSON_RPC_BIND+x}" ]]; then
  export JSON_RPC_BIND=127.0.0.1
fi

json_rpc_build

# Remove the previous run before either child can read it. server.sh clears
# the file again before its own build.
mkdir -p "${ROOT}/target"
: > "$ADDR_FILE"

server_pid=""
stop_server() {
  if [[ -n "$server_pid" ]]; then
    kill -INT "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
}
trap stop_server EXIT

"$ROOT/tools/server.sh" tcp http1 &
server_pid=$!

tcp_out="$("$ROOT/tools/client.sh" tcp)"
http_out="$("$ROOT/tools/client.sh" http1)"
printf '%s\n' "$tcp_out"
printf '%s\n' "$http_out"
if [[ "$tcp_out" != '["ok"]' || "$http_out" != '["ok"]' ]]; then
  printf 'client echo failed\n' >&2
  exit 1
fi

http1_addr="$(json_rpc_address http1)"
"$ROOT/tools/curl.sh" "$http1_addr"

stop_server
trap - EXIT
