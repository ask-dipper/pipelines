# shellcheck shell=sh
# summary: Check code locations and the docs site, then launch scaffold runs
# targets: local ci

# Mounted secret files are readable only by UID 10001.
for smoke_service in ingestion transformations webserver daemon; do
    smoke_uid=$(compose exec -T "$smoke_service" id -u)
    if [ "$smoke_uid" != 10001 ]; then
        echo "$smoke_service runs as UID $smoke_uid; services must run as UID 10001" >&2
        exit 1
    fi
done
for smoke_control in webserver daemon; do
    compose exec -T "$smoke_control" python /opt/dagster/check-concurrency.py
done
# The fixture password matches DOCS_PASSWORD_HASH in .env.local.example.
compose exec -T -e DOCS_SMOKE_PASSWORD=local-fixture-docs-password \
    webserver python /opt/dagster/smoke-dagster.py
# DuckLake runs load DuckDB's extensions from the image, never downloading them.
for smoke_service in ingestion transformations; do
    compose exec -T "$smoke_service" python -c "
import duckdb
connection = duckdb.connect(config={'autoinstall_known_extensions': False})
for extension in ('ducklake', 'postgres', 'httpfs'):
    connection.load_extension(extension)
if '$smoke_service' == 'transformations':
    connection.load_extension('cache_httpfs')"
done
