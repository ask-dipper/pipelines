#!/bin/sh
# Set one exact pin (name==version) in every Python project that declares it,
# then relock those projects. Each project keeps its own pin and lockfile
# (ADR 0008), and uv reads no shared constraints file when it locks, so this
# changes the copies together; check-versions.sh fails when they differ.
#
#   sh scripts/pin.sh ruff 0.16.11
set -eu

if [ "$#" -ne 2 ]; then
    echo 'Usage: pin.sh <name> <version>' >&2
    exit 2
fi
pin_name=$1 pin_version=$2
# If a project does not resolve, every project gets its pins and lock back.
pin_changed=
restore() {
    for pin_file in $pin_changed; do
        mv "$pin_file.before" "$pin_file"
        mv "$(dirname "$pin_file")/uv.lock.before" "$(dirname "$pin_file")/uv.lock"
    done
}
for pin_file in packages/*/pyproject.toml packages/*/*/pyproject.toml deploy/*/pyproject.toml; do
    # The name as the files spell it, with or without extras.
    pin_match="\"$pin_name\(\[[^]\"]*\]\)\{0,1\}==[^\"]*\""
    if [ ! -f "$pin_file" ] || ! grep -q "$pin_match" "$pin_file"; then
        continue
    fi
    cp "$pin_file" "$pin_file.before"
    cp "$(dirname "$pin_file")/uv.lock" "$(dirname "$pin_file")/uv.lock.before"
    pin_changed="$pin_changed $pin_file"
    sed "s/\"\($pin_name\(\[[^]\"]*\]\)\{0,1\}\)==[^\"]*\"/\"\1==$pin_version\"/" \
        "$pin_file.before" > "$pin_file"
    if ! (cd "$(dirname "$pin_file")" && uv lock); then
        restore
        echo "$pin_file does not resolve with $pin_name==$pin_version; nothing changed" >&2
        exit 1
    fi
    echo "Pinned $pin_name==$pin_version in $pin_file"
done
for pin_file in $pin_changed; do
    rm "$pin_file.before" "$(dirname "$pin_file")/uv.lock.before"
done
if [ -z "$pin_changed" ]; then
    echo "No project pins $pin_name" >&2
    exit 1
fi
