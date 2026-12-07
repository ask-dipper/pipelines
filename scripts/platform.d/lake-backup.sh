# shellcheck shell=sh
# summary: Time a synthetic DuckLake recovery from disk and bucket through a Cube read
# targets: local ci

drill_kind=backup
. scripts/lake-drill-common.sh
for mode in disk bucket; do
    if [ "$mode" = bucket ]; then
        export DUCKLAKE_DATA_PATH=s3://live/source/ DRILL_RECOVERY_PARENT=s3://live/recovery/
    fi
    dc up -d --wait catalog object-store archive reader
    dc run --rm --no-deps drill
    check_cube "$mode"
    dc down -v
done
