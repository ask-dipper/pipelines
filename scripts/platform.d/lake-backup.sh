# shellcheck shell=sh
# summary: Time a synthetic DuckLake recovery from disk and bucket through a Cube read
# targets: local ci

DIPPER_DIR=$(cd "${DIPPER_DIR:-../dipper}" && pwd -P) || exit 2
[ -f "$DIPPER_DIR/stack/cube/dipper.js" ] || { echo "Set DIPPER_DIR to a Dipper checkout with the bucket reader." >&2; exit 2; }
drill_dir=$(mktemp -d)
FIXTURE=$(cd "$drill_dir" && pwd -P)
id=$(openssl rand -hex 8)
project="lake-backup-$id"
cube_image=dipper-cube-lake:v1.8.15
candidate=${BACKUP_DRILL_IMAGE:-}
export FIXTURE BACKUP_DRILL_IMAGE="${candidate:-lake-backup-drill:$id}"
dc() { docker compose --env-file /dev/null -p "$project" -f deploy/compose/backup-drill.yaml "$@"; }
cleanup() {
    status=$?
    trap - EXIT
    dc down -v >/dev/null || status=1
    [ -n "$candidate" ] || docker image rm "$BACKUP_DRILL_IMAGE" >/dev/null || :
    # rclone writes files as root on Linux. Remove only this fixture's bind data.
    docker run --rm --network none -v "$FIXTURE:/fixture" --entrypoint sh postgres:16.10-alpine@sha256:029660641a0cfc575b14f336ba448fb8a75fd595d42e1fa316b9fb4378742297 \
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
if ! docker image inspect "$cube_image" >/dev/null 2>&1; then docker build -t "$cube_image" "$DIPPER_DIR/stack/cube"; fi
mkdir -p "$FIXTURE/work" "$FIXTURE/objects/live" "$FIXTURE/archives/archive"
chmod 777 "$FIXTURE/work"
cp deploy/compose/ducklake-catalog.sql "$FIXTURE/bootstrap.sql"
cp "$DIPPER_DIR/stack/cube/dipper.js" "$FIXTURE/dipper.js"
chmod a+r "$FIXTURE/dipper.js"
cp examples/sample-client/client.yaml "$FIXTURE/client.yaml"
printf '%s\n' "$DRILL_PASSWORD" > "$FIXTURE/password"
openssl rand -hex 24 > "$FIXTURE/reader-password"
cp "$FIXTURE/password" "$FIXTURE/work/password"
for role in live backup reader; do
    case "$role" in live) port=9000 ;; backup) port=9001 ;; reader) port=9002 ;; esac
    printf '{"endpoint_url":"http://object-store:%s","region":"us-east-1","access_key_id":"fixture%s","secret_access_key":"fixture%spassword"}' \
        "$port" "$role" "$role" > "$FIXTURE/work/$role.json"
done
chmod a+r "$FIXTURE"/*.sql "$FIXTURE"/*.yaml "$FIXTURE"/*password "$FIXTURE/work"/*
for mode in disk bucket; do
    if [ "$mode" = bucket ]; then
        export DUCKLAKE_DATA_PATH=s3://live/source/ DRILL_RECOVERY_PARENT=s3://live/recovery/
    fi
    dc up -d --wait catalog object-store archive reader
    dc run --rm --no-deps drill
    db=$(cat "$FIXTURE/work/database")
    root=$(cat "$FIXTURE/work/root")
    if [ "$mode" = bucket ]; then
        set -- -v "$FIXTURE/work/root:/run/dipper-lake-root:ro" -v "$FIXTURE/work/reader.json:/run/secrets/ducklake-reader.json:ro"
    else
        set -- -v "$FIXTURE/work/${root#/fixture/}:/lake/data:ro"
    fi
    docker run --rm --network "${project}_default" "$@" \
        -v "$FIXTURE/dipper.js:/cube/conf/dipper.js:ro" \
        -e PGHOST=catalog -e PGPORT=5432 -e PGDATABASE="$db" -e PGUSER=ducklake_reader \
        -e PGPASSWORD="$(cat "$FIXTURE/reader-password")" -e CUBEJS_DB_TYPE=duckdb \
        -e CUBEJS_DB_DUCKDB_EXTENSIONS=ducklake,postgres,httpfs --entrypoint node "$cube_image" -e '
        const { lakeDriver } = require("/cube/conf/dipper.js");
        const Driver = require("@cubejs-backend/duckdb-driver");
        const config = lakeDriver();
        const driver = config.type ? new Driver(config) : config;
        driver.installExtensions = async () => {};
        (async () => {
          const [row] = await driver.query("SELECT count(*) AS n FROM lake.main.orders");
          if (Number(row.n) !== 5000) throw Error("wrong restored order count");
          await driver.release();
        })().catch(e => { console.error(e); process.exit(1); });'
    python3 -c 'import sys,time; print(f"{sys.argv[1]} restore_through_cube_seconds={time.time()-float(sys.argv[2]):.2f}")' "$mode" "$(cat "$FIXTURE/work/restore-start")"
    dc down -v
done
