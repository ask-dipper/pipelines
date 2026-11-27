#!/bin/sh
# Exercise environment selection without starting a container.
set -eu
entrypoint_source=$(pwd)/scripts/container-entrypoint.sh
entrypoint_fixture=$(mktemp -d)
trap 'rm -rf "$entrypoint_fixture"' EXIT
mkdir "$entrypoint_fixture/bin"
for entrypoint_command in dagster dagster-webserver dagster-daemon; do
    printf '#!/bin/sh\necho executed\n' > "$entrypoint_fixture/bin/$entrypoint_command"
    chmod +x "$entrypoint_fixture/bin/$entrypoint_command"
done
export PATH="$entrypoint_fixture/bin:$PATH"

# Run capacity lives in the instance files; Dagster processes need only an explicit
# environment.
for entrypoint_command in dagster dagster-webserver dagster-daemon; do
    for entrypoint_environment in '' local ci development production invalid; do
        entrypoint_expected=2
        case "$entrypoint_environment" in
            local|ci|development|production) entrypoint_expected=0 ;;
        esac
        env ANALYTICS_ENVIRONMENT="$entrypoint_environment" \
            sh "$entrypoint_source" "$entrypoint_command" \
            > "$entrypoint_fixture/output" 2>&1 && entrypoint_rc=0 || entrypoint_rc=$?
        test "$entrypoint_rc" = "$entrypoint_expected"
        if [ "$entrypoint_expected" = 0 ]; then
            grep -qx executed "$entrypoint_fixture/output"
        elif grep -qx executed "$entrypoint_fixture/output"; then
            echo 'A missing environment reached the workload' >&2
            exit 1
        fi
    done
done
# Database initialization and ordinary diagnostics need no environment.
env -u ANALYTICS_ENVIRONMENT sh "$entrypoint_source" true
echo 'Container entrypoint requires an explicit environment for Dagster processes'
