# shellcheck shell=sh
drill_dir=$(mktemp -d)
FIXTURE=$(cd "$drill_dir" && pwd -P)
id=$(openssl rand -hex 8)
project="lake-${drill_kind:?}-$id"
candidate=${BACKUP_DRILL_IMAGE:-}
export FIXTURE BACKUP_DRILL_IMAGE="${candidate:-lake-backup-drill:$id}"
dc() {
    if [ "$drill_kind" = move ]; then set -- -f deploy/compose/move-drill.yaml "$@"; fi
    docker compose --env-file /dev/null -p "$project" -f deploy/compose/backup-drill.yaml "$@"
}
cleanup() {
    status=$?
    trap - EXIT
    dc down -v >/dev/null || status=1
    [ -n "$candidate" ] || docker image rm "$BACKUP_DRILL_IMAGE" >/dev/null || :
    # rclone writes files as root on Linux. Remove only this fixture's bind data.
    docker run --rm --network none -v "$FIXTURE:/fixture" --entrypoint sh postgres:16.16-alpine3.23@sha256:9cd3f3bf488bc5b8baa92709d87b7dfd903e6f479bddc87052ffc34adcedfa06 \
        -c 'rm -rf /fixture/work /fixture/objects /fixture/archives' || status=1
    rm -rf "$FIXTURE"
    exit "$status"
}
export DUCKLAKE_DATA_PATH=/fixture/lake DRILL_RECOVERY_PARENT=/fixture/recovery
DRILL_PASSWORD=$(openssl rand -hex 24)
export DRILL_PASSWORD
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [ -z "$candidate" ]; then
    docker build --build-arg PROJECT_DIR=packages/ingestion --target runtime -t "$BACKUP_DRILL_IMAGE" -f deploy/compose/Dockerfile.python .
fi
mkdir -p "$FIXTURE/work" "$FIXTURE/objects/live" "$FIXTURE/archives/archive"
chmod 777 "$FIXTURE/work"
cp deploy/compose/ducklake-catalog.sql "$FIXTURE/bootstrap.sql"
cp examples/sample-client/client.yaml "$FIXTURE/client.yaml"
printf '%s\n' "$DRILL_PASSWORD" > "$FIXTURE/password"
openssl rand -hex 24 > "$FIXTURE/reader-password"
cp "$FIXTURE/password" "$FIXTURE/work/password"
cp "$FIXTURE/reader-password" "$FIXTURE/work/reader-password"
for role in live backup reader; do
    case "$role" in live) port=9000 ;; backup) port=9001 ;; reader) port=9002 ;; esac
    printf '{"endpoint_url":"http://object-store:%s","region":"us-east-1","access_key_id":"fixture%s","secret_access_key":"fixture%spassword"}' \
        "$port" "$role" "$role" > "$FIXTURE/work/$role.json"
done
chmod a+r "$FIXTURE"/*.sql "$FIXTURE"/*.yaml "$FIXTURE"/*password "$FIXTURE/work"/*
# Read as a reader outside the stack does: a fresh DuckDB connection, the
# read-only catalog login and, in a bucket, the read-only key.
check_reader() {
    dc run --rm --no-deps --entrypoint python drill /reader-drill.py "$1" "${expected_rows:-5000}"
}
