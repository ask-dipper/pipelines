#!/bin/sh
# Every exact pin (name==version) that more than one Python project declares
# must name the same version everywhere: runtime, development and build pins.
# Arguments replace the default list of pyproject.toml files.
set -eu

if [ "$#" -eq 0 ]; then
    set -- packages/ingestion/pyproject.toml packages/transformations/pyproject.toml \
        packages/client-config/pyproject.toml deploy/dagster/pyproject.toml
fi
for versions_file do
    if [ ! -f "$versions_file" ]; then
        echo "Missing $versions_file" >&2
        exit 2
    fi
done

# One "name version file" line per quoted pin. Names are compared in their
# normalized form (PEP 503), without extras.
for versions_file do
    grep -oE '"[A-Za-z0-9][A-Za-z0-9._-]*(\[[^]"]*\])?==[^"]+"' "$versions_file" |
        tr -d '"' |
        sed -e 's/\[[^]]*\]//' -e 's/==/ /' |
        awk -v file="$versions_file" '{
            name = tolower($1)
            gsub(/[-_.]+/, "-", name)
            print name, $2, file
        }'
done | sort | awk '
    {
        if (($1 in version) && version[$1] != $2) {
            printf "%s differs: %s in %s, %s in %s\n", $1, version[$1], where[$1], $2, $3 > "/dev/stderr"
            failed = 1
        }
        version[$1] = $2
        where[$1] = $3
    }
    END { exit failed }
'
echo 'Pins shared by Python projects match.'
