#!/usr/bin/env bash
# `server.sh tcp` runs `json-rpc-cli server tcp` in this process group.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

# Drop the previous run before cargo build. A client blocked on the build
# lock must not read that run's address.
mkdir -p "${ROOT}/target"
: > "$ADDR_FILE"
json_rpc_build

# The binary's stdout is a pty, so each address line is flushed, and the child
# stays in this process group (no new session), so SIGINT reaches it.
exec python3 - "$BIN" "$ADDR_FILE" "$@" <<'PY'
import os
import select
import signal
import sys

bin_path = sys.argv[1]
addr_path = sys.argv[2]
server_args = sys.argv[3:]

master, slave = os.openpty()
pid = os.fork()
if pid == 0:
    os.close(master)
    os.dup2(slave, 1)
    if slave != 1:
        os.close(slave)
    try:
        os.execv(bin_path, [bin_path, "server"] + server_args)
    except OSError as error:
        sys.stderr.write(str(error) + "\n")
        os._exit(127)

os.close(slave)

def forward(signum, _frame):
    try:
        os.kill(pid, signal.SIGINT)
    except ProcessLookupError:
        pass

signal.signal(signal.SIGINT, forward)
signal.signal(signal.SIGTERM, forward)

def emit(chunk):
    chunk = chunk.replace(b"\r\n", b"\n").replace(b"\r", b"")
    if not chunk:
        return
    sys.stdout.buffer.write(chunk)
    sys.stdout.buffer.flush()
    addr.write(chunk)
    addr.flush()

addr = open(addr_path, "ab", buffering=0)
status = None
while status is None:
    try:
        ready, _, _ = select.select([master], [], [], 0.2)
    except InterruptedError:
        continue
    if ready:
        try:
            chunk = os.read(master, 4096)
        except OSError:
            chunk = b""
        if chunk:
            emit(chunk)
    child, raw = os.waitpid(pid, os.WNOHANG)
    if child == pid:
        status = raw

while True:
    try:
        ready, _, _ = select.select([master], [], [], 0)
    except InterruptedError:
        continue
    if not ready:
        break
    try:
        chunk = os.read(master, 4096)
    except OSError:
        break
    if not chunk:
        break
    emit(chunk)

addr.close()
os.close(master)
if os.WIFEXITED(status):
    sys.exit(os.WEXITSTATUS(status))
if os.WIFSIGNALED(status):
    sys.exit(128 + os.WTERMSIG(status))
sys.exit(1)
PY
