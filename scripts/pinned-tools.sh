# shellcheck shell=sh
# Run a Python tool at an exact version on the host, sourced by the host check
# scripts. GitHub runners provide pipx; hosts with uv can use uvx instead.

pinned() {
    tool=$1 version=$2
    shift 2
    if command -v uvx >/dev/null 2>&1; then
        uvx --from "$tool==$version" "$tool" "$@"
    else
        pipx run --spec "$tool==$version" "$tool" "$@"
    fi
}

# Take the versions from the ingestion package so the pins cannot drift.
version() {
    sed -n "s/.*\"$1==\([^\"]*\)\".*/\1/p" packages/ingestion/pyproject.toml
}
