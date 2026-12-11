#!/bin/sh
# lake-cutover moves only what Pipelines owns: it switches the catalog and its
# own code locations and stops with the writer fenced, and `finish` releases
# the writer after the readers' owner has moved them. Compose and Docker are
# stubbed; the relocation tool's stages follow the real state machine.
set -eu
cutover_fixture=$(mktemp -d)
trap 'rm -rf "$cutover_fixture"' EXIT
unset DIPPER_DIR DIPPER_CLIENT_DIR
log=$cutover_fixture/log
env_file=$cutover_fixture/deployment.env
repo_root=$(pwd)
warehouse=ducklake
CLIENT_DIR=$cutover_fixture
ANALYTICS_PROJECT=cutover-test
export LAKE_CUTOVER_LOCKED=$$
: "$repo_root" "$warehouse" "$CLIENT_DIR" "$ANALYTICS_PROJECT"
: > "$cutover_fixture/reader.json"

record() {
    printf '{"id":"00000000-0000-0000-0000-000000000001","stage":"%s","desired":"bucket","bucket":"s3://lake/client/","disk":"/var/lib/analytics/lake","resume_daemon":true,"resume_webserver":true}\n' \
        "$1" > "$cutover_fixture/record"
}
compose() {
    echo "compose $*" >> "$log"
    case "$*" in
        'ps -q ingestion'|'ps --status running -q '*) echo container ;;
        'config --format json')
            printf '{"services":{"ingestion":{"volumes":[{"target":"/run/secrets/ducklake_move_reader","source":"%s"}]}}}' \
                "$cutover_fixture/reader.json" ;;
        *'printenv DUCKLAKE_DATA_PATH') sed -n 's/^DUCKLAKE_DATA_PATH=//p' "$env_file" ;;
        *'lake_relocation switch '*) record deploying ;;
        *'lake_relocation finish '*) record released ;;
        *'lake_relocation complete '*) record complete ;;
    esac
    case "$*" in *lake_relocation*) cat "$cutover_fixture/record" ;; esac
}
docker() {
    echo "docker $*" >> "$log"
    echo lake-volume
}
cutover() {
    : > "$log"
    (
        set -- "$1"
        # shellcheck source=scripts/platform.d/lake-cutover.sh
        . scripts/platform.d/lake-cutover.sh
    ) > "$cutover_fixture/out" 2> "$cutover_fixture/err"
}
fail() {
    echo "test-lake-cutover: $*" >&2
    cat "$log" "$cutover_fixture/out" "$cutover_fixture/err" >&2
    exit 1
}

# Finishing before the catalog switched is refused and releases nothing.
printf 'TOKEN=fixture\nDUCKLAKE_DATA_PATH=/var/lib/analytics/lake\n' > "$env_file"
record prepared
if cutover finish; then fail 'finish ran before the switch'; fi
! grep -q 'lake_relocation finish' "$log" || fail 'finish released the writer before the switch'

# The switch needs no Dipper checkout and stops with the writer still fenced.
cutover bucket || fail 'bucket cutover failed without a Dipper checkout'
grep -q 'lake_relocation switch' "$log" || fail 'the catalog did not switch'
grep -q '^DUCKLAKE_DATA_PATH=s3://lake/client/$' "$env_file" || fail 'the new root was not saved'
grep -q 'up -d --no-deps --force-recreate --wait ingestion transformations' "$log" \
    || fail 'the code locations were not recreated'
! grep -q 'lake_relocation finish\|lake_relocation complete' "$log" || fail 'the writer was released before the readers moved'
[ "$(grep ' daemon$' "$log" | tail -n 1)" = 'compose stop daemon' ] || fail 'the daemon resumed before finish'
grep -q 'lake-cutover finish' "$cutover_fixture/out" || fail 'the next step was not printed'
! grep -qi 'dipper\|cube' "$log" "$cutover_fixture/out" || fail 'the cutover touched a reader'

# Repeating the switch after an interruption changes nothing more.
cutover bucket || fail 'a repeated cutover failed'
! grep -q 'lake_relocation finish' "$log" || fail 'a repeated cutover released the writer'

# finish releases the writer and restores the services that were running.
cutover finish || fail 'finish failed'
grep -q 'lake_relocation finish' "$log" || fail 'finish did not release the writer'
grep -q 'up -d --no-deps --wait daemon' "$log" || fail 'the daemon did not resume'
grep -q 'up -d --no-deps --wait webserver' "$log" || fail 'the webserver did not resume'
grep -q '"stage":"complete"' "$cutover_fixture/record" || fail 'the move did not complete'
echo 'test-lake-cutover: passed'
