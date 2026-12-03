# shellcheck shell=sh
# summary: Run dg in a Dagster package's check image: dg <package> [arguments]
# targets: local ci

# A Dagster package is one whose pyproject.toml configures dg, so none is listed.
dg_package=
case "${1:-}" in
    ''|*/*|.*) ;;
    *)
        if grep -qx '\[tool\.dg\]' "packages/$1/pyproject.toml" 2>/dev/null; then
            dg_package=$1
            shift
        fi
        ;;
esac
if [ -z "$dg_package" ]; then
    echo "Usage: scripts/platform $ANALYTICS_ENVIRONMENT dg <$(
        grep -lx '\[tool\.dg\]' packages/*/pyproject.toml |
            sed -e 's|^packages/||' -e 's|/pyproject.toml$||' | paste -sd '|' -
    )> [dg arguments]" >&2
    exit 2
fi
if [ "$#" -eq 0 ]; then
    set -- --help
fi

# Check images contain the installed package, so rebuild to pick up source edits.
compose --profile checks --profile toolkit run --rm --no-deps --build --entrypoint dg "$dg_package-check" "$@"
