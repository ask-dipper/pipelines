# shellcheck shell=sh
# summary: Rehearse an upgrade from the last release to this checkout: upgrade [--from REV]
# targets: local ci

# ADR 0075: every other check starts an empty stack on the candidate. This one
# loads data on the previous release's images, restarts the same volumes on
# the candidate's, and requires what a client needs after an upgrade:
# raw_upgrade finishes by itself, no row is lost, and loads and builds work.
# It uses a local DuckLake and a made-up Shopify shop; nothing leaves the
# machine.

if [ "$#" -ne 0 ] && { [ "$#" -ne 2 ] || [ "$1" != --from ] || [ -z "$2" ]; }; then
    echo 'Usage: scripts/platform <local|ci> upgrade [--from REV]' >&2
    exit 2
fi
# Only a release changes VERSION (ADR 0082), so the tag of the version it names
# is the last release, what clients run now. A checkout of that release itself
# is rehearsed from the release before it, the changelog's second version.
# shellcheck source=/dev/null
. scripts/release-names.env
upgrade_name=${2:-$RELEASE_TAG_PREFIX$(cat VERSION)}
if [ "$#" -eq 0 ] && git diff --quiet "$upgrade_name" -- . 2>/dev/null &&
    [ -z "$(git ls-files --others --exclude-standard)" ]; then
    upgrade_name=$RELEASE_TAG_PREFIX$(awk '/^## [0-9]/ && ++n == 2 { print $2 }' CHANGELOG.md)
fi
upgrade_from=$(git rev-parse --verify --quiet "$upgrade_name^{commit}") || {
    echo "Unknown revision: $upgrade_name (a missing release tag needs git fetch)" >&2
    exit 2
}
upgrade_old=$(git show "$upgrade_from:./VERSION")
# Its own project and image tag for each run, so that cleanup removes only
# what this run made.
upgrade_new=rehearsal-${ANALYTICS_PROJECT#analytics-}-$$
upgrade_project=$ANALYTICS_PROJECT-upgrade-$$
upgrade_work=$(mktemp -d)
# scripts/platform runs every command from the repository root.
upgrade_root=$PWD

if [ "$(uname -s)" = Linux ] && [ -z "${DOCKER_SOCKET_GID:-}" ]; then
    DOCKER_SOCKET_GID=$(stat -c '%g' /var/run/docker.sock)
    export DOCKER_SOCKET_GID
fi

# The release the stack runs: its files and its images' tag. Empty until the
# stack first starts.
upgrade_tree=
upgrade_version=

# Docker compose on the rehearsal's project, with that release's compose files,
# client and images.
upgrade_stack() {
    ANALYTICS_ENVIRONMENT=development ANALYTICS_PROJECT="$upgrade_project" \
        CLIENT_DIR="$upgrade_tree/examples/sample-client" \
        SOURCE_SETTINGS_HOST_DIR="$upgrade_work/sources" \
        DAGSTER_POSTGRES_PASSWORD="$upgrade_password" DAGSTER_PORT=0 DOCS_PORT=0 \
        DUCKLAKE_CATALOG_PASSWORD_HOST_PATH="$upgrade_work/catalog-password" \
        DUCKLAKE_READER_PASSWORD_HOST_PATH="$upgrade_work/reader-password" \
        DUCKLAKE_DATA_PATH=/var/lib/analytics/lake DUCKLAKE_S3_SETTINGS_HOST_PATH=/dev/null \
        TOOLKIT_VERSION="$upgrade_version" TOOLKIT_REVISION=rehearsal \
        INGESTION_IMAGE="analytics-ingestion:$upgrade_version" \
        TRANSFORMATIONS_IMAGE="$upgrade_project-transformations:$upgrade_version" \
        REHEARSAL_FIXTURE_IMAGE="analytics-ingestion:$upgrade_new" \
        REHEARSAL_TLS_DIR="$upgrade_work/tls" \
        REHEARSAL_FIXTURE_TESTS="$upgrade_root/packages/ingestion/tests" \
        python3 "$upgrade_tree/scripts/run_context.py" --env-file /dev/null \
        --project-name "$upgrade_project" \
        -f "$upgrade_tree/deploy/compose/compose.yaml" \
        -f "$upgrade_tree/deploy/compose/host.yaml" \
        -f "$upgrade_tree/deploy/compose/ducklake.yaml" \
        -f "$upgrade_tree/deploy/compose/release.yaml" \
        -f "$upgrade_root/deploy/compose/rehearsal.yaml" -- "$@"
}

# upgrade_client TREE VERSION: the client's image, as a client repository
# builds it FROM the toolkit image of VERSION.
upgrade_client() {
    docker build --quiet --build-arg "TOOLKIT_VERSION=$2" \
        --tag "$upgrade_project-transformations:$2" \
        --file "$1/examples/sample-client/Dockerfile.transformations" \
        "$1/examples/sample-client" >/dev/null
}

# A step of scripts/upgrade_rehearsal.py, in the running stack.
upgrade_step() {
    upgrade_stack exec -T ingestion python - "$@" < scripts/upgrade_rehearsal.py
}

# upgrade_orders RAW [STAGED]: the orders under the source's current raw
# schema and, when STAGED is given, in its staging model. A staging view the
# previous release built can name a legacy schema until the candidate's first
# build, so only a count after a build includes it. Candidate's image only.
upgrade_orders() {
    upgrade_found=$(upgrade_stack exec -T ingestion python - "$#" <<'PYTHON'
import os
import sys
from analytics_client_config import raw_dataset_name
from analytics_ingestion.kit.migration_gates import sql_client
from analytics_ingestion.kit.runtime import target

staged = "stg_shopify_orders__orders"
where = target(os.environ, "shopify_orders")
with sql_client(where.destination(), raw_dataset_name("shopify_orders")) as client:
    counts = [client.execute_sql("select count(*) from orders")[0][0]]
    if sys.argv[1] == "2":
        [[schema]] = client.execute_sql(
            "select table_schema from information_schema.tables "
            "where table_catalog = current_database() and table_name = %s",
            staged,
        )
        counts.append(
            client.execute_sql(f'select count(*) from "{schema}"."{staged}"')[0][0]
        )
print(*counts)
PYTHON
    ) || return
    if [ "$upgrade_found" != "$*" ]; then
        echo "Expected $* orders (raw, then staged), found: ${upgrade_found:-none}" >&2
        return 1
    fi
}

upgrade_cleanup() {
    upgrade_rc=$?
    trap - EXIT
    [ "$upgrade_rc" -eq 0 ] || [ -z "$upgrade_tree" ] ||
        upgrade_stack logs --no-color --tail 200 || :
    # Dagster launches run containers outside compose. Stop what starts them,
    # then remove them, so that compose can also remove the volumes they mount.
    [ -z "$upgrade_tree" ] || upgrade_stack stop daemon webserver || :
    upgrade_runs=$(docker ps -aq --filter "label=analytics/project=$upgrade_project") || upgrade_runs=
    # shellcheck disable=SC2086 # One container ID per word.
    [ -z "$upgrade_runs" ] || docker rm -f $upgrade_runs >/dev/null || :
    [ -z "$upgrade_tree" ] ||
        upgrade_stack down --volumes --remove-orphans ||
        { [ "$upgrade_rc" -ne 0 ] || upgrade_rc=1; }
    # The previous release's toolkit images stay: a release is immutable.
    docker image rm --force "$upgrade_project-transformations:$upgrade_old" \
        "$upgrade_project-transformations:$upgrade_new" \
        "analytics-control-plane:$upgrade_new" "analytics-ingestion:$upgrade_new" \
        "analytics-transformations:$upgrade_new" >/dev/null 2>&1 || :
    rm -rf "$upgrade_work"
    exit "$upgrade_rc"
}
trap upgrade_cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "Rehearsing an upgrade from toolkit $upgrade_old ($upgrade_from)."
# Before any image builds: the record of raw schema names may only grow.
upgrade_names=packages/ingestion/tests/fixtures/raw_schema_names.json
{ git show "$upgrade_from:./$upgrade_names" 2>/dev/null || :; } |
    python3 scripts/upgrade_rehearsal.py names "$upgrade_names"

mkdir -p "$upgrade_work/base" "$upgrade_work/sources" "$upgrade_work/tls"
git archive "$upgrade_from" deploy/compose scripts/run_context.py examples/sample-client |
    tar -x -C "$upgrade_work/base"
upgrade_password=$(openssl rand -hex 24)
openssl rand -hex 24 > "$upgrade_work/catalog-password"
openssl rand -hex 24 > "$upgrade_work/reader-password"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=fixture.myshopify.com \
    -addext subjectAltName=DNS:fixture.myshopify.com \
    -keyout "$upgrade_work/tls/server.key" -out "$upgrade_work/tls/server.crt" 2>/dev/null
# The fixture accepts only this made-up token (tests/history_trim_fixture.py).
printf '{"shop_domain": "fixture.myshopify.com", "access_token": "not-a-real-shopify-key"}\n' \
    > "$upgrade_work/sources/shopify.json"
# The containers read these as UID 10001.
chmod 755 "$upgrade_work" "$upgrade_work/sources" "$upgrade_work/tls"
chmod 644 "$upgrade_work/catalog-password" "$upgrade_work/reader-password" \
    "$upgrade_work/sources/shopify.json" "$upgrade_work/tls/server.crt"

# The previous release's images, built from its commit unless they exist.
./scripts/platform local release "$upgrade_from"
upgrade_client "$upgrade_work/base" "$upgrade_old"
# The candidate's images, built from this checkout as it is.
upgrade_tree=$upgrade_root upgrade_version=$upgrade_new
upgrade_stack --profile toolkit build --quiet webserver ingestion transformations-toolkit
upgrade_client "$upgrade_root" "$upgrade_new"

# The fixture has two orders updated on the first day and one on the second.
upgrade_tree=$upgrade_work/base upgrade_version=$upgrade_old
upgrade_stack up --no-build --detach --wait --wait-timeout 240
upgrade_step run shopify_orders_load 2026-01-01
upgrade_step settle
upgrade_stack down --remove-orphans

echo "Upgrading the same volumes to this checkout."
upgrade_tree=$upgrade_root upgrade_version=$upgrade_new
# What the previous release loaded, read before anything upgrades it.
upgrade_before=$(upgrade_stack run --rm -T --entrypoint python ingestion - snapshot \
    < packages/ingestion/tests/upgrade_rows.py)
upgrade_stack up --no-build --detach --wait --wait-timeout 240
# raw_upgrade starts by itself (ADR 0074). Until it has moved every table,
# the comparison fails, also while a table is on its way.
upgrade_waited=0
until upgrade_stack exec -T ingestion python - compare "$upgrade_before" \
    < packages/ingestion/tests/upgrade_rows.py 2> "$upgrade_work/compare.log"; do
    if [ "$upgrade_waited" -ge 300 ]; then
        cat "$upgrade_work/compare.log" >&2
        exit 1
    fi
    sleep 10
    upgrade_waited=$((upgrade_waited + 10))
done
upgrade_step settle
# Again, now that every run the upgrade started has finished.
upgrade_stack exec -T ingestion python - compare "$upgrade_before" \
    < packages/ingestion/tests/upgrade_rows.py
upgrade_step run shopify_orders_load 2026-01-02
upgrade_step run dbt_build
upgrade_step settle
upgrade_orders 3 3
echo "The upgrade from toolkit $upgrade_old kept every row; loads and builds work."
