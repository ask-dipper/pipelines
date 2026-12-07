# shellcheck shell=sh
# summary: Activate a verified bucket copy, or roll the current lake back to disk
# targets: development

[ "$#" -eq 1 ] || { echo 'Usage: scripts/platform development lake-cutover bucket|disk' >&2; exit 2; }
case "$1" in bucket|disk) side=$1 ;; *) exit 2 ;; esac
: "${repo_root:?}" "${env_file:?}"
[ "${warehouse:?}" = ducklake ] || { echo 'Cutover requires DuckLake.' >&2; exit 2; }
: "${DIPPER_DIR:?Select the Dipper release checkout}" "${DIPPER_CLIENT_DIR:?Select the Dipper client checkout}"
export DIPPER_CLIENT_DIR
# Serialize multi-command deployment changes, including a restart after host failure.
if [ "${LAKE_CUTOVER_LOCKED:-}" != "$$" ]; then
    exec python3 -c 'import fcntl, os, sys
lock = os.open(sys.argv[1], os.O_CREAT | os.O_RDWR, 0o600)
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
os.set_inheritable(lock, True)
os.environ["LAKE_CUTOVER_LOCKED"] = str(os.getpid())
os.execv(sys.argv[2], sys.argv[2:])' "$env_file.lake-move.lock" "$repo_root/scripts/platform" development lake-cutover "$side"
fi
# Always resolve the stored deployment selection, including after a retry.
unset DUCKLAKE_DATA_PATH DIPPER_LAKE_READER_SETTINGS_HOST_PATH DIPPER_LAKE_VOLUME
lc_tool() { compose exec -T ingestion python -m analytics_ingestion.kit.lake_relocation "$@"; }
lc_dipper() { "$DIPPER_DIR/stack/client.sh" "$@"; }
lc_field() { python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }
lc_mount() { docker inspect --format "{{range .Mounts}}{{if eq .Destination \"$2\"}}{{.$3}}{{end}}{{end}}" "$1"; }
id=$(compose ps -q ingestion)
[ -n "$id" ] || { echo 'Start the configured ingestion service first.' >&2; exit 1; }
volume=$(lc_mount "$id" /var/lib/analytics/lake Name)
reader=$(compose config --format json | python3 -c 'import json,sys
print(next(v["source"] for v in json.load(sys.stdin)["services"]["ingestion"]["volumes"]
           if v["target"]=="/run/secrets/ducklake_move_reader"))')
if [ -z "$volume" ] || [ ! -f "$reader" ]; then
    echo 'Configure the disk volume and bucket reader settings.' >&2
    exit 1
fi
# shellcheck disable=SC2016 # The container shell expands this.
network=$(lc_dipper sh -c 'printf "%s" "${DIPPER_LAKE_NETWORK:?}"')
catalog_id=$(compose ps -q postgres)
catalog_ip=$(docker inspect "$catalog_id" | python3 -c 'import json,sys
print(json.load(sys.stdin)[0]["NetworkSettings"]["Networks"][sys.argv[1]]["IPAddress"])' "$network")
catalog_db=$(compose exec -T ingestion printenv DUCKLAKE_CATALOG_DATABASE)
bucket=$(compose exec -T ingestion printenv DUCKLAKE_MOVE_BUCKET)
lc_identity() {
    cube=$(lc_dipper docker compose ps -q cube)
    docker exec "$cube" node -e '
        const e = process.env;
        if (e.PGDATABASE !== process.argv[1] || e.PGUSER !== "ducklake_reader" ||
            (e.PGPORT || "5432") !== "5432" || !e.DIPPER_READY_QUERY || !e.PGHOST) process.exit(1);
        require("dns").lookup(e.PGHOST, {all:true}, (err, records) => {
          if (err || !records.length || records.some(r => r.address !== process.argv[2])) process.exit(1);
        });' "$catalog_db" "$catalog_ip" || { echo 'Cube must use the selected catalog and a readiness query.' >&2; return 1; }
    cube_volume=$(lc_mount "$cube" /lake/data Name)
    if [ -n "$cube_volume" ]; then [ "$cube_volume" = "$volume" ]; else
        [ "$(docker exec "$cube" cat /run/dipper-lake-root)" = "$bucket" ]; fi
}
lc_env() {
    python3 scripts/lake_cutover_env.py "$@" pipelines "$env_file" "$root" "$reader" "$volume"
    python3 scripts/lake_cutover_env.py "$@" dipper "$DIPPER_CLIENT_DIR/.env" "$root" "$reader" "$volume"
}
client_project=$(lc_dipper printenv COMPOSE_PROJECT_NAME)
deployment=$(python3 -c 'import hashlib,json,os,sys
names = [os.path.realpath(p) for p in sys.argv[1:4]] + sys.argv[4:]
print(hashlib.sha256(json.dumps(names).encode()).hexdigest())'     "$env_file" "$DIPPER_CLIENT_DIR" "$CLIENT_DIR" "$client_project" "$ANALYTICS_PROJECT" "$network" "$volume")
record=$(lc_tool prepare "$side" "$deployment")
owner=$(echo "$record" | lc_field id)
stage=$(echo "$record" | lc_field stage)
root=$(echo "$record" | lc_field "$side")
echo "Lake migration $owner: $stage"
[ "$stage" != complete ] || exit 0
lc_env --check
if [ "$(echo "$record" | lc_field deployment)" = None ]; then lc_identity; fi
running=no
web=no
[ -z "$(compose ps --status running -q daemon)" ] || running=yes
[ -z "$(compose ps --status running -q webserver)" ] || web=yes
record=$(lc_tool pause "$owner" "$running" "$web" "$deployment")
if [ "$stage" != released ]; then
    compose stop webserver
    if [ "$stage" = prepared ]; then
        # Let the original daemon consume already queued runs before taking its lane.
        if [ "$(echo "$record" | lc_field resume_daemon)" = True ]; then compose up -d --no-deps --wait daemon; fi
        lc_tool drain-runs
    fi
    compose stop daemon
    lc_tool drain-runs
    lc_tool switch "$owner"
    lc_env
    compose up -d --no-deps --force-recreate --wait ingestion transformations
    for service in ingestion transformations; do
        [ "$(compose exec -T "$service" printenv DUCKLAKE_DATA_PATH)" = "$root" ] || { echo "$service did not activate the requested root" >&2; exit 1; }
    done
    lc_dipper docker compose up -d --no-deps --force-recreate --wait cube
    lc_identity
    if [ "$side" = bucket ]; then
        [ "$(docker exec "$cube" cat /run/dipper-lake-root)" = "$root" ] || exit 1
    else
        [ "$(lc_mount "$cube" /lake/data Name)" = "$volume" ] || exit 1
        disk_keys=$(lc_tool disk-files "$owner")
        reader_check=$(cat scripts/lake_disk_reader.cjs)
        [ -n "$reader_check" ] || { echo 'Disk reader check is empty.' >&2; exit 1; }
        printf '%s\n' "$disk_keys" | docker exec -i "$cube" node -e "$reader_check" /lake/data
    fi
    lc_tool finish "$owner"
fi
if [ "$(echo "$record" | lc_field resume_daemon)" = True ]; then compose up -d --no-deps --wait daemon; fi
if [ "$(echo "$record" | lc_field resume_webserver)" = True ]; then compose up -d --no-deps --wait webserver; fi
lc_tool complete "$owner"
