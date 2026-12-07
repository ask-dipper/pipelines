#!/bin/sh
# Keep the PostgreSQL clients and their own loader/libraries together so they
# also run in the Python image. Both stages select the build's architecture.
set -eu
mkdir -p /opt/catalog-tools
cp /usr/local/bin/pg_dump /usr/local/bin/pg_restore /opt/catalog-tools/
cp -L /lib/ld-musl-*.so.1 /opt/catalog-tools/loader
ldd /usr/local/bin/pg_dump /usr/local/bin/pg_restore |
    awk '$2 == "=>" && $3 ~ /^\// {print $1, $3}' | sort -u |
    while read -r name path; do cp -L "$path" "/opt/catalog-tools/$name"; done
for tool in pg_dump pg_restore; do
    /opt/catalog-tools/loader --library-path /opt/catalog-tools "/opt/catalog-tools/$tool" --version >/dev/null
done
