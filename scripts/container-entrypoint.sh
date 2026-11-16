#!/bin/sh
set -eu

case "${1:-}" in
    dagster|dagster-webserver|dagster-daemon)
        case "${ANALYTICS_ENVIRONMENT:-}" in
            local|ci|development|production) ;;
            *) echo 'Select an explicit ANALYTICS_ENVIRONMENT' >&2; exit 2 ;;
        esac
        ;;
esac

if [ "${1:-}" = dagster ] && [ "${2:-}" = api ]; then
    run_dir=$(mktemp -d /tmp/analytics-run-XXXXXX)
    cd "$run_dir"
fi

exec "$@"
