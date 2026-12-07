#!/bin/sh
# Runs a heavy command, such as the tests, once no other heavy command is running on this machine.
# Several checkouts share one laptop, and two test runs at once leave it too slow to use. A command
# started inside a queued command runs at once, since its parent already holds the place.
#
# The command gets 30 minutes. When it ends, is stopped, or runs out of time, every process it
# started and left behind is stopped too, so none keeps running and holding memory afterwards.
# Dipper has the same script, and both use one lock file, so the two repositories share the
# queue. HEAVY_CHECKS_LOCK names another lock file and HEAVY_CHECKS_LIMIT_SECONDS another time
# limit, which this script's own test uses.
#
# The command runs at low CPU and IO priority, so the machine's real work, such as a client's
# loads and builds, goes first: nice, with ionice on Linux and taskpolicy on macOS.
# HEAVY_CHECKS_FULL_SPEED=1 runs it at normal priority. HEAVY_CHECKS_BEFORE names a program that
# runs once the place is held and before the command's time starts, such as a wait for that work.
# Usage: scripts/queue.sh <command> [arguments]
set -eu
lock=${HEAVY_CHECKS_LOCK:-/tmp/heavy-checks.lock}
limit_seconds=${HEAVY_CHECKS_LIMIT_SECONDS:-1800}

if [ -n "${HEAVY_CHECKS_QUEUED:-}" ]; then
  exec "$@"
fi

# With the place held, this script starts itself again as below. The command's time starts here,
# so a wait in the queue costs it none. Whoever started the queue stops what the command leaves.
if [ "${1:-}" = --holding ]; then
  shift
  export HEAVY_CHECKS_QUEUED=1
  if [ -n "${HEAVY_CHECKS_BEFORE:-}" ]; then
    "$HEAVY_CHECKS_BEFORE" >/dev/null || :
  fi
  if [ "${HEAVY_CHECKS_FULL_SPEED:-0}" != 1 ]; then
    # Best effort, lowest level: an idle IO class could wait behind a busy disk indefinitely.
    if ionice -c 2 -n 7 true >/dev/null 2>&1; then
      set -- ionice -c 2 -n 7 "$@"
    fi
    # Utility clamps the command's CPU and IO below what a person is doing.
    if taskpolicy -c utility true >/dev/null 2>&1; then
      set -- taskpolicy -c utility "$@"
    fi
    set -- nice -n 10 "$@"
  fi
  "$@" &
  command=$!
  (
    sleep "$limit_seconds" &
    sleeper=$!
    trap 'kill "$sleeper" 2>/dev/null; exit 0' TERM
    wait "$sleeper"
    echo "Stopped after $limit_seconds seconds: $*" >&2
    kill -TERM "$command"
  ) &
  timer=$!
  status=0
  wait "$command" || status=$?
  kill "$timer" 2>/dev/null || :
  exit "$status"
fi

# The queued command gets a process group of its own, so one signal reaches all of it: the wait
# for the place, the command, its timer, and everything the command started. Linux's setsid
# makes one with or without a terminal; without one, job control (set -m) cannot. A background
# job is not a group leader, so setsid runs in place and the job's process ID names the group.
# macOS has lockf and Linux has flock. Either one frees the place when the command and all it left
# behind end, are stopped below, or die.
group=
if command -v setsid >/dev/null 2>&1; then
  group=setsid
else
  set -m
fi
if command -v lockf >/dev/null 2>&1; then
  if ! lockf -k -s -t 0 "$lock" true; then
    echo "Waiting for another test run on this machine to finish." >&2
  fi
  $group lockf -k "$lock" "$0" --holding "$@" &
elif command -v flock >/dev/null 2>&1; then
  if ! flock -n "$lock" true; then
    echo "Waiting for another test run on this machine to finish." >&2
  fi
  $group flock "$lock" "$0" --holding "$@" &
else
  $group "$0" --holding "$@" &
fi
job=$!

finish() {
  trap '' INT TERM HUP
  kill -TERM "-$job" 2>/dev/null || return 0
  # A process that ignores the request is killed.
  for _ in 1 2 3 4 5; do
    kill -0 "-$job" 2>/dev/null || return 0
    sleep 1
  done
  kill -KILL "-$job" 2>/dev/null || return 0
}
trap 'finish; exit 130' INT
trap 'finish; exit 143' TERM
trap 'finish; exit 129' HUP

status=0
wait "$job" || status=$?
finish
exit "$status"
