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
pin_found=
for pin_file in packages/*/pyproject.toml packages/*/*/pyproject.toml deploy/*/pyproject.toml; do
    # The name as the files spell it, with or without extras.
    pin_match="\"$pin_name\(\[[^]\"]*\]\)\{0,1\}==[^\"]*\""
    if [ ! -f "$pin_file" ] || ! grep -q "$pin_match" "$pin_file"; then
        continue
    fi
    pin_found=1
    sed "s/\"\($pin_name\(\[[^]\"]*\]\)\{0,1\}\)==[^\"]*\"/\"\1==$pin_version\"/" \
        "$pin_file" > "$pin_file.new"
    mv "$pin_file.new" "$pin_file"
    (cd "$(dirname "$pin_file")" && uv lock)
    echo "Pinned $pin_name==$pin_version in $pin_file"
done
if [ -z "$pin_found" ]; then
    echo "No project pins $pin_name" >&2
    exit 1
fi
