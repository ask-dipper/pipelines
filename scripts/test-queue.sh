#!/bin/sh
# Check that the queue runs a command, marks it queued, and keeps its status.
set -eu
queue_fixture=$(mktemp -d)
trap 'rm -rf "$queue_fixture"' EXIT
# Its own lock file, so the test never waits for a real check on this machine.
export HEAVY_CHECKS_LOCK="$queue_fixture/lock"
unset HEAVY_CHECKS_QUEUED

# shellcheck disable=SC2016 # The queued shell expands the variable.
test "$(scripts/queue.sh sh -c 'echo "$HEAVY_CHECKS_QUEUED"')" = 1
scripts/queue.sh sh -c 'exit 7' && queue_rc=0 || queue_rc=$?
test "$queue_rc" = 7
# A command inside a queued command runs at once, even while the place is held.
# shellcheck disable=SC2016 # The queued shell expands the script path.
test "$(scripts/queue.sh sh -c 'scripts/queue.sh echo nested')" = nested
echo 'Queue runs commands in turn and preserves their status'
