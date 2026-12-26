#!/bin/sh
# Stop a maintenance worker if one is running, then start it again. It goes on
# from its saved position.
#
#   restart_worker.sh STATE PROJECT SCOPE PIPELINE PRINCIPAL ACCESS_POLICY [SECONDS]
#   restart_worker.sh --stop STATE
#
# ACCESS_POLICY is the TOML file with the access filters, or "none".
# Writes STATE.pid and STATE.log next to the sidecar. PYTHON picks the interpreter.
set -eu
umask 077
python=${PYTHON:-python3}

usage() { sed -n '2,10p' "$0" >&2; exit 2; }

is_worker() {  # is process $1 a worker on $state? (a stale pid file may name another program)
    command=$(ps -ww -o command= -p "$1" 2>/dev/null) || return 1
    case $command in *"ncp.consistency maintain"*"--state $state "*) return 0 ;; esac
    return 1
}

stop_worker() {
    [ -f "$state.pid" ] || return 0
    pid=$(cat "$state.pid")
    if is_worker "$pid"; then
        kill -TERM "$pid"
        waited=0
        while is_worker "$pid"; do
            # It finishes the unit it is in and releases the lease.
            [ "$waited" -lt 60 ] || { echo "worker $pid did not stop in 60 s; not starting another" >&2; exit 1; }
            sleep 1
            waited=$((waited + 1))
        done
        echo "stopped $pid"
    fi
    rm -f "$state.pid"
}

[ $# -ge 2 ] || usage
if [ "$1" = "--stop" ]; then
    state=$2
    stop_worker
    exit 0
fi
[ $# -ge 6 ] || usage
state=$1
[ -f "$state" ] || { echo "no sidecar at $state" >&2; exit 1; }
case $6 in
    none) filters=--no-access-filters ;;
    *) [ -f "$6" ] || { echo "no access policy at $6" >&2; exit 1; }
       filters=--access-policy=$6 ;;
esac
stop_worker
nohup "$python" -m ncp.consistency maintain --state "$state" --apply --project "$2" --scope "$3" \
    --pipeline "$4" --principal "$5" "$filters" --every "${7:-30}" >>"$state.log" 2>&1 </dev/null &
pid=$!
echo "$pid" >"$state.pid"
sleep 2
is_worker "$pid" || { echo "the worker ended at once; see $state.log" >&2; rm -f "$state.pid"; exit 1; }
echo "started $pid, log in $state.log"
