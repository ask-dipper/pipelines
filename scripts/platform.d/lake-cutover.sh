# shellcheck shell=sh
# summary: Switch the lake's writers to a verified bucket copy or back to disk, then finish
# targets: development

[ "$#" -eq 1 ] || { echo 'Usage: scripts/platform development lake-cutover bucket|disk|finish' >&2; exit 2; }
case "$1" in bucket|disk|finish) action=$1 ;; *) exit 2 ;; esac
: "${repo_root:?}" "${env_file:?}"
[ "${warehouse:?}" = ducklake ] || { echo 'Cutover requires DuckLake.' >&2; exit 2; }
# Serialize multi-command deployment changes, including a restart after host failure.
if [ "${LAKE_CUTOVER_LOCKED:-}" != "$$" ]; then
    exec python3 -c 'import fcntl, os, sys
lock = os.open(sys.argv[1], os.O_CREAT | os.O_RDWR, 0o600)
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
os.set_inheritable(lock, True)
os.environ["LAKE_CUTOVER_LOCKED"] = str(os.getpid())
os.execv(sys.argv[2], sys.argv[2:])' "$env_file.lake-move.lock" "$repo_root/scripts/platform" development lake-cutover "$action"
fi
# Always resolve the stored deployment selection, including after a retry.
unset DUCKLAKE_DATA_PATH
lc_tool() { compose exec -T ingestion python -m analytics_ingestion.kit.lake_relocation "$@"; }
lc_field() { python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }
id=$(compose ps -q ingestion)
[ -n "$id" ] || { echo 'Start the configured ingestion service first.' >&2; exit 1; }
volume=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/var/lib/analytics/lake"}}{{.Name}}{{end}}{{end}}' "$id")
reader=$(compose config --format json | python3 -c 'import json,sys
print(next(v["source"] for v in json.load(sys.stdin)["services"]["ingestion"]["volumes"]
           if v["target"]=="/run/secrets/ducklake_move_reader"))')
if [ -z "$volume" ] || [ ! -f "$reader" ]; then
    echo 'Configure the disk volume and bucket reader settings.' >&2
    exit 1
fi
deployment=$(python3 -c 'import hashlib,json,os,sys
names = [os.path.realpath(p) for p in sys.argv[1:3]] + sys.argv[3:]
print(hashlib.sha256(json.dumps(names).encode()).hexdigest())' "$env_file" "$CLIENT_DIR" "$ANALYTICS_PROJECT" "$volume")
if [ "$action" = finish ]; then
    record=$(lc_tool status)
    [ "$record" != null ] || { echo 'No lake migration is recorded. Run lake-cutover bucket or disk first.' >&2; exit 1; }
else
    record=$(lc_tool prepare "$action" "$deployment")
fi
owner=$(echo "$record" | lc_field id)
stage=$(echo "$record" | lc_field stage)
side=$(echo "$record" | lc_field desired)
root=$(echo "$record" | lc_field "$side")
echo "Lake migration $owner to $side: $stage"
[ "$stage" != complete ] || exit 0
if [ "$action" = finish ]; then
    case "$stage" in deploying|testing|released) ;; *)
        echo "Run lake-cutover $side first: the catalog has not switched." >&2
        exit 1 ;;
    esac
fi
python3 scripts/lake_cutover_env.py --check "$env_file" "$root"
running=no
web=no
[ -z "$(compose ps --status running -q daemon)" ] || running=yes
[ -z "$(compose ps --status running -q webserver)" ] || web=yes
record=$(lc_tool pause "$owner" "$running" "$web" "$deployment")
if [ "$action" != finish ]; then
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
        python3 scripts/lake_cutover_env.py "$env_file" "$root"
        compose up -d --no-deps --force-recreate --wait ingestion transformations
        for service in ingestion transformations; do
            [ "$(compose exec -T "$service" printenv DUCKLAKE_DATA_PATH)" = "$root" ] || { echo "$service did not activate the requested root" >&2; exit 1; }
        done
    fi
    # Readers belong to whoever runs them. The writer stays fenced and launches
    # stay paused until their owner has moved them and runs finish.
    echo "The catalog and the code locations use $root. Dagster launches stay paused."
    echo "Point every reader at $root, check that it reads, then run:"
    echo '  scripts/platform development lake-cutover finish'
    exit 0
fi
lc_tool finish "$owner"
if [ "$(echo "$record" | lc_field resume_daemon)" = True ]; then compose up -d --no-deps --wait daemon; fi
if [ "$(echo "$record" | lc_field resume_webserver)" = True ]; then compose up -d --no-deps --wait webserver; fi
lc_tool complete "$owner"
