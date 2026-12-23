# shellcheck shell=sh
# summary: Exercise a fresh synthetic lake on disk and in an S3 bucket
# targets: local ci

# Each mode gets a fresh Postgres catalog, object prefix and Dagster instance.
# All source data and client models are fixtures. Provider mode reads only the
# supplied settings file and writes under a freshly generated benchmark prefix.
if [ "$#" -ne 0 ] && { [ "$#" -ne 4 ] || [ "$1" != --provider ]; }; then
    echo 'Usage: scripts/platform local lake-storage [--provider s3://bucket/prefix/ /absolute/writer.json /absolute/reader.json]' >&2
    exit 2
fi
lake_provider=${2:-}
lake_settings=${3:-}
lake_reader=${4:-}
if [ -n "$lake_provider" ]; then
    case "$lake_provider" in s3://*/*/) ;; *) echo 'Expected s3://bucket/prefix/' >&2; exit 2 ;; esac
    case "$lake_settings" in /*) ;; *) echo 'Expected an absolute settings file' >&2; exit 2 ;; esac
    case "$lake_reader" in /*) ;; *) echo 'Expected an absolute reader settings file' >&2; exit 2 ;; esac
    [ -f "$lake_reader" ] || { echo 'Missing reader settings file' >&2; exit 2; }
    [ -f "$lake_settings" ] || { echo 'Missing writer settings file' >&2; exit 2; }
fi
lake_work=$(mktemp -d)
lake_id=$(openssl rand -hex 8)
lake_project=analytics-lake-test-$lake_id
lake_version=${LAKE_TEST_IMAGE_TAG:-lake-test-$lake_id}
lake_active=
lake_compose() {
    python3 scripts/run_context.py --env-file /dev/null --project-name "$lake_project" \
        -f deploy/compose/compose.yaml -f deploy/compose/host.yaml \
        -f deploy/compose/development.yaml -f deploy/compose/ducklake.yaml \
        -f deploy/compose/release.yaml -f deploy/compose/rehearsal.yaml \
        -f deploy/compose/lake-rehearsal.yaml -- "$@"
}
lake_down() {
    lake_compose stop daemon webserver >/dev/null || :
    lake_runs=$(docker ps -aq --filter "label=analytics/project=$lake_project") || return
    # shellcheck disable=SC2086 # Docker prints one id per run container.
    [ -z "$lake_runs" ] || docker rm -f $lake_runs >/dev/null || return
    lake_compose down --volumes --remove-orphans
}
lake_cleanup() {
    lake_rc=$?
    trap - EXIT
    if [ -n "$lake_active" ]; then
        [ "$lake_rc" -eq 0 ] || lake_compose logs --tail 60 webserver daemon ingestion transformations || :
        lake_down || lake_rc=1
    fi
    docker image rm "$TRANSFORMATIONS_IMAGE" >/dev/null 2>&1 || :
    if [ -z "${LAKE_TEST_IMAGE_TAG:-}" ]; then
        docker image rm "$INGESTION_IMAGE" "analytics-control-plane:$lake_version" \
            "analytics-transformations:$lake_version" >/dev/null 2>&1 || :
    fi
    rm -rf "$lake_work"
    exit "$lake_rc"
}
export ANALYTICS_ENVIRONMENT=development ANALYTICS_PROJECT="$lake_project"
export CLIENT_DIR="$lake_work/client" CLIENT_REPO_HOST_DIR="$lake_work/client"
export SLACK_WEBHOOK_HOST_PATH=/dev/null CLIENT_REPO_DBT_FOLDER=transform CLIENT_REPO_PIPES_FOLDER=pipes
export SOURCE_SETTINGS_HOST_DIR="$lake_work/sources" REHEARSAL_TLS_DIR="$lake_work/tls"
export REHEARSAL_FIXTURE_TESTS="$PWD/packages/ingestion/tests"
export TOOLKIT_VERSION="$lake_version" TOOLKIT_REVISION=storage-drill
export INGESTION_IMAGE="analytics-ingestion:$lake_version"
export TRANSFORMATIONS_IMAGE="$lake_project-transformations:$lake_version"
export REHEARSAL_FIXTURE_IMAGE="$INGESTION_IMAGE"
export DUCKLAKE_CATALOG_PASSWORD_HOST_PATH="$lake_work/catalog"
export DUCKLAKE_READER_PASSWORD_HOST_PATH="$lake_work/reader"
export DUCKLAKE_DATA_PATH=/var/lib/analytics/lake DUCKLAKE_S3_SETTINGS_HOST_PATH=/dev/null
export DAGSTER_PORT=0 DOCS_PORT=0
if [ "$(uname -s)" = Linux ] && [ -z "${DOCKER_SOCKET_GID:-}" ]; then
    DOCKER_SOCKET_GID=$(stat -Lc '%g' /var/run/docker.sock)
    export DOCKER_SOCKET_GID
fi
DAGSTER_POSTGRES_PASSWORD=$(openssl rand -hex 24)
export DAGSTER_POSTGRES_PASSWORD
trap lake_cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$SOURCE_SETTINGS_HOST_DIR" "$REHEARSAL_TLS_DIR" "$CLIENT_DIR"
git -C examples/sample-client archive HEAD > "$lake_work/client.tar"
tar -xf "$lake_work/client.tar" -C "$CLIENT_DIR"
# Explicit runs make measured loads and builds comparable across fresh catalogs.
sed 's/build_after_loads: true/build_after_loads: false/' "$CLIENT_DIR/client.yaml" > "$lake_work/benchmark.yaml"
mv "$lake_work/benchmark.yaml" "$CLIENT_DIR/client.yaml"
git -C "$CLIENT_DIR" init -q
git -C "$CLIENT_DIR" add .
git -C "$CLIENT_DIR" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm fixture
lake_ref=$(git -C "$CLIENT_DIR" rev-parse HEAD)
openssl rand -hex 24 > "$DUCKLAKE_CATALOG_PASSWORD_HOST_PATH"
openssl rand -hex 24 > "$DUCKLAKE_READER_PASSWORD_HOST_PATH"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=fixture.myshopify.com \
    -addext subjectAltName=DNS:fixture.myshopify.com \
    -keyout "$REHEARSAL_TLS_DIR/server.key" -out "$REHEARSAL_TLS_DIR/server.crt" 2>/dev/null
printf '%s\n' '{"shop_domain":"fixture.myshopify.com","access_token":"not-a-real-shopify-key"}' > "$SOURCE_SETTINGS_HOST_DIR/shopify.json"
printf '%s\n' '{"endpoint_url":"http://object-store:9000","region":"us-east-1","access_key_id":"fixtureuser","secret_access_key":"fixturepassword"}' > "$lake_work/writer.json"
# These are disposable fixture credentials. Provider settings stay in their original file.
chmod -R a+rX "$lake_work"

if [ -z "${LAKE_TEST_IMAGE_TAG:-}" ]; then
    lake_compose --profile toolkit build webserver ingestion transformations-toolkit
fi
# The Shopify fixture uses its own CA. Keep the runtime image's system CAs
# alongside it so provider-mode HTTPS still validates the regional endpoint.
cp "$REHEARSAL_TLS_DIR/server.crt" "$REHEARSAL_TLS_DIR/client-ca.crt"
docker run --rm --entrypoint cat "$INGESTION_IMAGE" /etc/ssl/certs/ca-certificates.crt \
    >> "$REHEARSAL_TLS_DIR/client-ca.crt"
chmod a+r "$REHEARSAL_TLS_DIR/client-ca.crt"
docker build --quiet --build-arg "TOOLKIT_VERSION=$lake_version" -t "$TRANSFORMATIONS_IMAGE" \
    -f "$CLIENT_DIR/Dockerfile.transformations" "$CLIENT_DIR" >/dev/null
lake_run() {
    lake_compose exec -T ingestion python - "$@" < scripts/upgrade_rehearsal.py
}
for lake_mode in disk bucket; do
    export DUCKLAKE_DATA_PATH=/var/lib/analytics/lake
    export DUCKLAKE_S3_SETTINGS_HOST_PATH="$lake_work/writer.json"
    if [ "$lake_mode" = bucket ]; then
        export DUCKLAKE_DATA_PATH="${lake_provider:-s3://fixture/data/}benchmark-$lake_id/"
        export DUCKLAKE_S3_SETTINGS_HOST_PATH="${lake_settings:-$lake_work/writer.json}"
    fi
    lake_active=true
    lake_compose up -d --wait object-store
    if [ "$lake_mode" = bucket ] && [ -z "$lake_provider" ]; then
        lake_compose exec -T object-store mkdir -p /data/fixture
    fi
    lake_compose up --no-build -d --wait --wait-timeout 300 webserver daemon shopify-fixture
    echo "Testing $lake_mode at $DUCKLAKE_DATA_PATH"
    lake_run settle
    lake_start=$(date +%s)
    lake_run run shopify_orders_load 2026-01-01
    lake_loaded=$(date +%s)
    lake_run run dbt_build
    lake_built=$(date +%s)
    printf '%s load_seconds=%s build_seconds=%s\n' "$lake_mode" \
        "$((lake_loaded - lake_start))" "$((lake_built - lake_loaded))"
    lake_run check "$lake_ref"
    lake_run run lake_maintenance
    lake_compose exec -T ingestion python - < scripts/lake_storage_probe.py
    if [ "$lake_mode" = bucket ] && [ -z "$lake_provider" ]; then
        # Exercise deletes only after measuring the same files in both modes.
        lake_compose exec -T transformations python - warm < packages/transformations/tests/lake_cache_probe.py
        lake_compose exec -T ingestion python - < packages/ingestion/tests/lake_cache_probe.py
        lake_compose exec -T transformations python - verify < packages/transformations/tests/lake_cache_probe.py
        echo "Verified DuckLake cache hits and deletes across dbt and ingestion."
        for lake_service in ingestion transformations; do
            lake_compose exec -T "$lake_service" python - "$lake_service" < scripts/lake_error_probe.py
        done
    fi
    if [ "$lake_mode" = bucket ] && [ -n "$lake_provider" ]; then
        lake_compose run --rm -T --no-deps -v "$lake_reader:/run/secrets/lake_reader:ro" \
            --entrypoint python ingestion - < scripts/lake_reader_probe.py
    fi
    lake_down
    lake_active=
done
echo "DuckLake storage rehearsal passed on disk and in the bucket."
