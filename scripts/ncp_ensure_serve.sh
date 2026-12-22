#!/usr/bin/env bash
# Idempotently ensure an NCP memory bus is reachable.
#
# Health-checks http://HOST:PORT/healthz and, if the bus is down and autostart
# is enabled, launches `ncp serve` in the background. Safe to call repeatedly.
#
# Env:
#   NCP_HOST       default 127.0.0.1
#   NCP_PORT       default 4242
#   NCP_CWD        project root passed to `ncp serve` (default: current dir)
#   NCP_AUTOSTART  set to 0 to health-check only (never start a server)
#
# All human-readable output goes to stderr so callers can capture a clean
# status on stdout: "up" (exit 0) or "down" (exit 1).
set -euo pipefail

HOST="${NCP_HOST:-127.0.0.1}"
PORT="${NCP_PORT:-4242}"
CWD="${NCP_CWD:-$(pwd)}"
AUTOSTART="${NCP_AUTOSTART:-1}"
URL="http://${HOST}:${PORT}/healthz"
SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

log() { printf '%s\n' "ncp-ensure-serve: $*" >&2; }

if ! command -v curl >/dev/null 2>&1; then
  log "'curl' is required to health-check ${URL}"
  echo "down"
  exit 1
fi

healthy() {
  curl -fsS -o /dev/null --max-time 2 "$URL" 2>/dev/null
}

if healthy; then
  log "bus already up at ${HOST}:${PORT}"
  echo "up"
  exit 0
fi

if [ "$AUTOSTART" = "0" ]; then
  log "bus down at ${HOST}:${PORT} (autostart disabled)"
  echo "down"
  exit 1
fi

if [ -x "${CWD}/.venv/bin/ncp" ]; then
  NCP_BIN="${CWD}/.venv/bin/ncp"
elif [ -x "${SCRIPT_ROOT}/.venv/bin/ncp" ]; then
  NCP_BIN="${SCRIPT_ROOT}/.venv/bin/ncp"
elif command -v ncp >/dev/null 2>&1; then
  NCP_BIN="$(command -v ncp)"
else
  log "bus down and 'ncp' not on PATH; run 'pip install neural-context-protocol'"
  echo "down"
  exit 1
fi

mkdir -p "${CWD}/.ncp"

LOCK_FILE="${CWD}/.ncp/serve.lock"
LOCK_DIR="${CWD}/.ncp/serve.lock.d"
LOCK_HELD_DIR=0

cleanup_lock() {
  if [ "$LOCK_HELD_DIR" -eq 1 ]; then
    rmdir "$LOCK_DIR" >/dev/null 2>&1 || true
  fi
}

if command -v flock >/dev/null 2>&1; then
  exec 9>"$LOCK_FILE"
  flock -x 9
else
  trap cleanup_lock EXIT
  waited=0
  while ! mkdir "$LOCK_DIR" 2>/dev/null; do
    if [ "$waited" -ge 15 ]; then
      log "timed out waiting for startup lock at ${LOCK_DIR}"
      echo "down"
      exit 1
    fi
    waited=$((waited + 1))
    sleep 1
  done
  LOCK_HELD_DIR=1
fi

# Re-check after acquiring the lock in case another caller just started it.
if healthy; then
  log "bus already up at ${HOST}:${PORT}"
  echo "up"
  exit 0
fi

log "starting '${NCP_BIN} serve' on ${HOST}:${PORT} (logs: ${CWD}/.ncp/serve.log)"
nohup "$NCP_BIN" serve --host "$HOST" --port "$PORT" --cwd "$CWD" \
  </dev/null >>"${CWD}/.ncp/serve.log" 2>&1 9>&- &
SERVE_PID=$!
printf '%s\n' "$SERVE_PID" >"${CWD}/.ncp/serve.pid"

# Wait up to 10s (POSIX sleep 1) for the bus to come up.
for _ in 1 2 3 4 5 6 7 8 9 10; do
  if healthy; then
    log "bus is up (pid ${SERVE_PID})"
    echo "up"
    exit 0
  fi
  sleep 1
done

log "bus did not become ready; check ${CWD}/.ncp/serve.log"
echo "down"
exit 1
