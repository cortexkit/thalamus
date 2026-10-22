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
# OpenCode, then kills its whole process group, which is OpenCode's group too, so nothing
# the server started outlives it either.
#
# <tag> is not used here; it puts the rig's private folder in this process's command line,
# so the driver can find any of its servers that survived (drive.py `survivors`).
#
# The owner is polled once a second with `kill -0`; a dead owner whose process id was
# already reused by another process would go unnoticed, which a benchmark run accepts.
set -u
owner=$1
binary=$3
shift 3

"$binary" "$@" &
child=$!

# The watcher runs beside OpenCode in the same process group.
(
    while kill -0 "$owner" 2>/dev/null; do
        sleep 1
    done
    kill -TERM "$child" 2>/dev/null
    sleep 2
    kill -KILL 0
) &
watcher=$!

# A signal for this launcher (the module stopping its host signals the whole group) is
# passed on to OpenCode; the launcher then exits with OpenCode's status.
trap 'kill -TERM "$child" 2>/dev/null' TERM INT HUP
wait "$child"
status=$?
# A trapped signal interrupts `wait` before OpenCode has exited; wait for the real exit.
while kill -0 "$child" 2>/dev/null; do
    wait "$child"
    status=$?
done
kill "$watcher" 2>/dev/null
exit "$status"
