#!/bin/sh
# Benchmark-only launcher for the scaling rig's private OpenCode servers. Shipped hosts
# never use it.
#
#   owner-watch.sh <owner pid> <tag> <opencode executable> [opencode arguments...]
#
# The scaling test runs the module's runner in its own process, and the runner starts a
# private OpenCode server in a new process group. If the test process is killed (nextest
# stops a test at its time limit), the module's shutdown never runs, and an OpenCode 1
# server has no way of its own to notice: the module relies on the next host start's
# inventory sweep to reap a server whose owner died, and a benchmark run has no next start.
# So this launcher runs OpenCode and watches the owner: once the owner is gone it stops
# OpenCode by that child's own pid. Descendants OpenCode started are not signalled, because
# this launcher never recorded them when they started; a server that outlives the SIGTERM is
# reported and left alone.
#
# <tag> is recorded for the log only. It puts the rig's private folder in this process's
# command line, which is useful when reading that line, but it is not ownership of anything.
#
# The owner is polled once a second with `kill -0`; a dead owner whose process id was
# already reused by another process would go unnoticed, which a benchmark run accepts.
set -u
owner=$1
binary=$3
shift 3

"$binary" "$@" &
child=$!

# Only a real pid of a process this launcher started is ever signalled. `kill` here refuses
# 0 and 1 and any negative target, because those name a group (ours or someone else's)
# rather than one process.
signal_child() {
    target=$1
    shift
    case $target in
        ''|*[!0-9]*) return 0 ;;
    esac
    if [ "$target" -le 1 ]; then
        return 0
    fi
    kill "$@" "$target" 2>/dev/null
    return 0
}

alive() {
    case $1 in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ "$1" -gt 1 ] || return 1
    kill -0 "$1" 2>/dev/null
}

# The watcher runs beside OpenCode. When the owner goes away it stops OpenCode by its own
# pid. If OpenCode ignores SIGTERM it is reported, not escalated to its process group:
# group members were started by OpenCode and none of them was recorded here.
(
    while alive "$owner"; do
        sleep 1
    done
    signal_child "$child" -TERM
    sleep 2
    if alive "$child"; then
        echo "owner-watch: OpenCode $child survived SIGTERM; leaving it and reporting" >&2
    fi
) &
watcher=$!

# A signal for this launcher (the module stopping its host signals the whole group) is
# passed on to OpenCode; the launcher then exits with OpenCode's status.
trap 'signal_child "$child" -TERM' TERM INT HUP
wait "$child"
status=$?
# A trapped signal interrupts `wait` before OpenCode has exited; wait for the real exit.
while alive "$child"; do
    wait "$child"
    status=$?
done
signal_child "$watcher" -TERM
wait "$watcher" 2>/dev/null
exit "$status"
