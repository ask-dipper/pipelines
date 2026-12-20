# shellcheck shell=sh
# summary: Run CI checks and integration with cleanup: verify [--base REV | --stack-only]
# targets: ci

# --stack-only runs the configuration checks and the stack alone: the stable
# release's gate runs each package and the upgrade rehearsal in jobs of
# their own, beside it (ADR 0083).
verify_stack_only=
if [ "$#" -eq 1 ] && [ "$1" = --stack-only ]; then
    verify_stack_only=true
    shift
elif [ "$#" -ne 0 ] && { [ "$#" -ne 2 ] || [ "$1" != --base ] || [ -z "$2" ]; }; then
    echo 'Usage: scripts/platform ci verify [--base REV | --stack-only]' >&2
    exit 2
fi

# Without a base this is the full check, which runs only in CI (CI is set there).
if [ "$#" -eq 0 ] && [ -z "${CI:-}" ]; then
    echo 'The full check runs only in CI. Here, name a base: verify --base main' >&2
    exit 2
fi

if [ "$(uname -s)" = Linux ] && [ -z "${DOCKER_SOCKET_GID:-}" ]; then
    DOCKER_SOCKET_GID=$(stat -c '%g' /var/run/docker.sock)
    export DOCKER_SOCKET_GID
fi

verify_cleanup() {
    verify_rc=$?
    trap - EXIT
    compose logs --no-color || :
    # Dagster launches run containers outside compose; remove them so that
    # compose can also remove the volumes they mount.
    verify_runs=$(docker ps -aq --filter "label=analytics/project=$ANALYTICS_PROJECT") || verify_runs=
    # shellcheck disable=SC2086 # One container ID per word.
    [ -z "$verify_runs" ] || docker rm -f $verify_runs >/dev/null || :
    # Only the default project keeps named volumes for reuse.
    verify_down=--volumes
    [ "$ANALYTICS_PROJECT" != analytics-ci ] || verify_down=
    # shellcheck disable=SC2086 # Empty when volumes are kept.
    compose down $verify_down || { [ "$verify_rc" -ne 0 ] || verify_rc=1; }
    exit "$verify_rc"
}
trap verify_cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

sh scripts/validate-scripts.sh || exit $?
./scripts/platform ci config --quiet || exit $?
# Nothing else resolves the development overlays. Fixture values stand in for
# the real env file, which CI does not have; nothing starts.
ANALYTICS_ENV_FILE=deploy/compose/.env.development.example \
    DAGSTER_POSTGRES_PASSWORD=config-check \
    SOURCE_SETTINGS_HOST_DIR=/nonexistent/sources \
    CLIENT_REPO_HOST_DIR=/nonexistent/client-repo \
    DUCKLAKE_CATALOG_PASSWORD_HOST_PATH=/nonexistent/ducklake-catalog-password \
    DUCKLAKE_READER_PASSWORD_HOST_PATH=/nonexistent/ducklake-reader-password \
    ./scripts/platform development config --quiet || exit $?
# Development requires the client git repository; without it, config must fail.
if (
    unset CLIENT_REPO_HOST_DIR
    ANALYTICS_ENV_FILE=deploy/compose/.env.development.example \
        DAGSTER_POSTGRES_PASSWORD=config-check \
        SOURCE_SETTINGS_HOST_DIR=/nonexistent/sources \
        DUCKLAKE_CATALOG_PASSWORD_HOST_PATH=/nonexistent/ducklake-catalog-password \
        DUCKLAKE_READER_PASSWORD_HOST_PATH=/nonexistent/ducklake-reader-password \
        ./scripts/platform development config --quiet
) >/dev/null 2>&1; then
    echo 'development config unexpectedly passed without CLIENT_REPO_HOST_DIR' >&2
    exit 1
fi
# A DuckLake load attaches the lake on each connection it opens, and each
# attach holds the catalog in memory, so its runs load one job at a time.
verify_ducklake=$(mktemp -d)
ANALYTICS_ENV_FILE=deploy/compose/.env.development.example \
    DAGSTER_POSTGRES_PASSWORD=config-check \
    SOURCE_SETTINGS_HOST_DIR=/nonexistent/sources \
    CLIENT_REPO_HOST_DIR=/nonexistent/client-repo \
    DUCKLAKE_CATALOG_PASSWORD_HOST_PATH=/nonexistent/ducklake-catalog-password \
    DUCKLAKE_READER_PASSWORD_HOST_PATH=/nonexistent/ducklake-reader-password \
    ./scripts/platform development compose --profile toolkit config --format json > "$verify_ducklake/config.json" && \
    python3 - "$verify_ducklake/config.json" <<'PYTHON'
import json
import sys

with open(sys.argv[1]) as file:
    services = json.load(file)["services"]
working = set()
for name in ("ingestion", "transformations"):
    env = services[name]["environment"]
    context = json.loads(env["DAGSTER_CONTAINER_CONTEXT"])["docker"]
    if name == "ingestion":
        assert "LOAD__WORKERS=1" in context["env_vars"], "DuckLake runs must load one job at a time"
    mounts = context["container_kwargs"]["volumes"]
    [volume] = [m for m in mounts if m.endswith((":/var/lib/analytics/working", ":/var/lib/analytics/working:rw"))]
    working.add(volume.split(":")[0])
assert len(working) == 1, "DuckLake loads and builds need the same writable working volume"
PYTHON
verify_ducklake_rc=$?
rm -r "$verify_ducklake"
[ "$verify_ducklake_rc" -eq 0 ] || exit "$verify_ducklake_rc"
# The same for a Snowflake client, which the sample client is not.
verify_snowflake=$(mktemp -d)
printf 'version: 1\nclient: config-check\nwarehouse: snowflake\n' > "$verify_snowflake/client.yaml"
CLIENT_DIR=$verify_snowflake \
    ANALYTICS_ENV_FILE=deploy/compose/.env.development.example \
    DAGSTER_POSTGRES_PASSWORD=config-check \
    SOURCE_SETTINGS_HOST_DIR=/nonexistent/sources \
    CLIENT_REPO_HOST_DIR=/nonexistent/client-repo \
    SNOWFLAKE_ACCOUNT=config-check SNOWFLAKE_USER=config-check \
    SNOWFLAKE_ROLE=config-check SNOWFLAKE_DATABASE=config_check \
    SNOWFLAKE_WAREHOUSE=config-check \
    SNOWFLAKE_PRIVATE_KEY_HOST_PATH=/nonexistent/snowflake-private-key \
    ./scripts/platform development compose --profile toolkit config --format json > "$verify_snowflake/config.json" && \
    python3 - "$verify_snowflake/config.json" <<'PYTHON'
import json
import sys

with open(sys.argv[1]) as file:
    services = json.load(file)["services"]
for name in ("ingestion", "transformations"):
    env = services[name]["environment"]
    context = json.loads(env["DAGSTER_CONTAINER_CONTEXT"])["docker"]
    assert "SNOWFLAKE_PRIVATE_KEY_PATH=/run/secrets/snowflake_private_key" in context["env_vars"]
    assert "/nonexistent/snowflake-private-key:/run/secrets/snowflake_private_key:ro" in context["container_kwargs"]["volumes"]
    assert not any(key.startswith("DUCKLAKE_") for key in env)
    assert not any("ducklake" in value for value in context["container_kwargs"]["volumes"])
PYTHON
verify_snowflake_rc=$?
rm -r "$verify_snowflake"
[ "$verify_snowflake_rc" -eq 0 ] || exit "$verify_snowflake_rc"
# And for a MotherDuck client.
verify_motherduck=$(mktemp -d)
printf 'version: 1\nclient: config-check\nwarehouse: motherduck\n' > "$verify_motherduck/client.yaml"
CLIENT_DIR=$verify_motherduck \
    ANALYTICS_ENV_FILE=deploy/compose/.env.development.example \
    DAGSTER_POSTGRES_PASSWORD=config-check \
    SOURCE_SETTINGS_HOST_DIR=/nonexistent/sources \
    CLIENT_REPO_HOST_DIR=/nonexistent/client-repo \
    MOTHERDUCK_DATABASE=config_check \
    MOTHERDUCK_TOKEN_HOST_PATH=/nonexistent/motherduck-token \
    ./scripts/platform development compose --profile toolkit config --format json > "$verify_motherduck/config.json" && \
    python3 - "$verify_motherduck/config.json" <<'PYTHON'
import json
import sys

with open(sys.argv[1]) as file:
    services = json.load(file)["services"]
for name in ("ingestion", "transformations"):
    env = services[name]["environment"]
    context = json.loads(env["DAGSTER_CONTAINER_CONTEXT"])["docker"]
    assert "MOTHERDUCK_DATABASE=config_check" in context["env_vars"]
    assert "MOTHERDUCK_TOKEN_PATH=/run/secrets/motherduck_token" in context["env_vars"]
    assert "/nonexistent/motherduck-token:/run/secrets/motherduck_token:ro" in context["container_kwargs"]["volumes"]
    assert not any(key.startswith(("DUCKLAKE_", "SNOWFLAKE_")) for key in env)
    assert not any("ducklake" in value for value in context["container_kwargs"]["volumes"])
for name in ("webserver", "daemon"):
    assert services[name]["environment"]["DAGSTER_HOME"] == "/opt/dagster/instances/concurrent-writers"
PYTHON
verify_motherduck_rc=$?
rm -r "$verify_motherduck"
[ "$verify_motherduck_rc" -eq 0 ] || exit "$verify_motherduck_rc"
# Integration does not make unrelated packages relevant. With no base, in CI,
# this still runs every package and every dbt test.
[ -n "$verify_stack_only" ] || ./scripts/platform ci check "$@" || exit $?
# The upgrade rehearsal has its own project and cleanup (ADR 0075). It goes
# first, so two stacks never run at once. With a base, it runs only for a
# change to what it runs or to the upgrade code; CI rehearses main each night.
verify_upgrade=true
if [ "$#" -eq 2 ]; then
    verify_upgrade=$(python3 scripts/ci_docs.py "$2" | sed -n 's/^upgrade=//p')
fi
if [ -n "$verify_stack_only" ]; then
    :
elif [ "$verify_upgrade" = false ]; then
    echo 'This change leaves the upgrade rehearsal to the nightly run.'
else
    ./scripts/platform ci upgrade || exit $?
fi
# The stack lane also checks actual bucket-backed runs against a local S3 service.
./scripts/platform ci lake-storage || exit $?
./scripts/platform ci up || exit $?
./scripts/platform ci smoke || exit $?
