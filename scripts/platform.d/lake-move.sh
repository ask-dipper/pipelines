# shellcheck shell=sh
# summary: Rehearse disk-to-bucket cutover and both rollback paths
# targets: local ci

case "${1:-small}" in
    small) MOVE_DRILL_BYTES=33554432 ;;
    --lola-size) MOVE_DRILL_BYTES=48700000000 ;;
    *) echo 'Usage: scripts/platform local lake-move [--lola-size]' >&2; exit 2 ;;
esac
[ "$#" -le 1 ] || exit 2
export MOVE_DRILL_BYTES
drill_kind=move
. scripts/lake-drill-common.sh
cp "$FIXTURE/reader-password" "$FIXTURE/work/reader-password"
chmod a+r "$FIXTURE/work/reader-password"
dc up -d --wait catalog object-store reader
phase() { dc run --rm --no-deps drill "$@"; }
trial() {
    phase switch "$@"
    check_cube "$1"
    phase finish "$expected_rows"
}
phase seed
expected_rows=5000
trial bucket conflict
trial disk
trial bucket
phase commit
expected_rows=5001
trial disk
phase load
echo 'Lake move passed both rollbacks, retained history, Cube reads and a resumed load.'
