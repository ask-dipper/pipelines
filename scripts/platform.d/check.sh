# shellcheck shell=sh
# summary: Run the offline checks a change needs: check [<package>|sample-client] [--base REV] [--no-build]
# targets: local ci

sh scripts/check-versions.sh || exit $?
# Raw column names in ingestion and the dbt sources change together.
python3 scripts/raw_columns.py || exit $?
# Ingestion's shared-staging sources and dbt's meta.connections sources agree.
python3 scripts/staging_agreement.py || exit $?
# contract.json, what users may rely on, equals the packages' contract records.
python3 scripts/contract.py || exit $?
# The table of records in docs/adrs/README.md equals the records.
python3 scripts/adr_index.py || exit $?
# Each Dagster instance file equals the template with its run limits.
python3 scripts/dagster_instances.py || exit $?
# No tracked file names a client; fixtures use made-up values.
python3 scripts/client_identifiers.py || exit $?
# Code imports each run tag from run_tags.py instead of spelling it again.
python3 scripts/run_tag_spellings.py || exit $?
# Every lint or type suppression names its rule and gives a reason.
python3 scripts/check_suppressions.py || exit $?
# Each agent guide stays within 80 lines, with a CLAUDE.md link beside it.
python3 scripts/agents_md.py || exit $?
# Every tracked test_*.py or *_test.py is collected by a test run.
python3 scripts/uncollected_tests.py || exit $?
# Each file's excess over the size limits stays within size-limits.json.
sh scripts/check-size.sh || exit $?

# A package is a folder of packages/ with a pyproject.toml, so none is listed.
check_package=
case "${1:-}" in
    ''|-*) ;;
    sample-client) check_package=$1; shift ;;
    */*|.*) check_package=/ ;;
    *)
        [ -f "packages/$1/pyproject.toml" ] || check_package=/
        [ -n "$check_package" ] || { check_package=$1; shift; }
        ;;
esac
if [ "$check_package" = / ]; then
    echo "Unknown check: $1 (expected sample-client or one of:$(
        for check_known in packages/*/pyproject.toml; do
            check_known=${check_known%/pyproject.toml}
            printf ' %s' "${check_known#packages/}"
        done))" >&2
    exit 2
fi

check_base=
if [ "${1:-}" = --base ]; then
    if [ "$#" -lt 2 ]; then
        echo '--base needs a commit, such as origin/main' >&2
        exit 2
    fi
    check_base=$2
    shift 2
fi

# Every package with every dbt test is the full check, and it runs only in CI,
# which sets CI: on a developer machine it leaves the machine too slow to use.
# There, a local check compares with where the checkout left main, and a ci
# check needs a base.
check_changes=1
if [ -z "${CI:-}" ]; then
    if [ -z "$check_base" ]; then
        if [ "${ANALYTICS_ENVIRONMENT:-}" != local ]; then
            echo 'The full check runs only in CI. Here, name a base: check --base main' >&2
            exit 2
        fi
        check_base=$(git merge-base HEAD main) || {
            echo 'Found no commit shared with main; name a base: check --base REV' >&2
            exit 2
        }
    fi
    git rev-parse --verify --quiet "$check_base^{commit}" >/dev/null || {
        echo "Unknown base: $check_base" >&2
        exit 2
    }
    # The router reads an empty change as an unknown one and selects everything.
    if [ -z "$(git diff --no-renames --name-only "$check_base" &&
        git ls-files --others --exclude-standard)" ]; then
        check_changes=0
    fi
fi

# One decision for the whole check (ADR 0026). The router compares the base
# commit with the working tree; it checks changed documentation links and
# chooses the packages and the dbt tests to run. Without a base, which only CI
# allows, everything runs.
# shellcheck disable=SC2086 # The base is one word or absent.
check_route=$(python3 scripts/ci_docs.py ${check_base:+"$check_base"}) || exit $?
check_dbt=${ANALYTICS_DBT_CHECKS:-$(printf '%s\n' "$check_route" | sed -n 's/^dbt_checks=//p')}
if [ -n "$check_package" ]; then
    check_packages=$check_package
elif [ "$check_changes" -eq 0 ]; then
    check_packages=
else
    check_packages=$(printf '%s\n' "$check_route" | sed -n 's/^packages=//p' | tr -d '[]",')
fi
# Every dbt test runs only in a full check (no base) or when asked for. With
# a base, here or in CI, a change that selects them all runs the changed ones,
# so a range that also touches tooling still tests the models it changes.
if [ -z "${CI:-}" ] && [ "$check_changes" -eq 0 ]; then
    echo "Nothing differs from $check_base."
    check_dbt=none
elif [ "$check_dbt" = all ] && [ -n "$check_base" ] && [ -z "${ANALYTICS_DBT_CHECKS:-}" ]; then
    case " $check_packages " in
        *" transformations "*)
            echo 'Every dbt test runs only in a full check; this run checks the changed dbt tests.'
            ;;
    esac
    check_dbt=changed
fi
printf 'Checking packages: %s; dbt tests: %s\n' "${check_packages:-none}" "$check_dbt"
if [ -n "$check_base" ] && printf '%s\n' "$check_route" | grep -qx 'integration=true'; then
    echo "This change also needs integration checks: ./scripts/platform ci verify --base $check_base"
fi
# Each package has a check service. The sample-client lane runs the sample
# client's own check script (examples/sample-client/check) on toolkit images
# built from this checkout, as a client repository runs it on pinned images.
check_services=
check_builds=
for check_package in $check_packages; do
    if [ "$check_package" = sample-client ]; then
        check_builds="$check_builds transformations-toolkit"
    else
        check_services="$check_services $check_package-check"
        check_builds="$check_builds $check_package-check"
    fi
done
[ -n "$check_builds" ] || exit 0

if [ "${1:-}" = --no-build ]; then
    shift
    if [ "$#" -ne 0 ]; then
        echo '--no-build cannot be combined with build arguments' >&2
        exit 2
    fi
else
    # Word splitting is intended: check_builds is a service list.
    # shellcheck disable=SC2086
    compose --profile checks --profile toolkit build $check_builds "$@" || exit $?
fi

# Compose run can implicitly build a missing image. Require all images first,
# so --no-build cannot silently fall back to a different builder or pull a tag.
# The sample client check builds only its client layer, FROM the toolkit image.
# shellcheck disable=SC2086
check_images=$(compose --profile checks --profile toolkit config --images $check_builds) || exit $?
for check_image in $check_images; do
    docker image inspect "$check_image" >/dev/null || exit $?
done

# Package logs and the extracted base project.
check_work=$(mktemp -d)
check_running=
check_failed=0
trap 'rm -rf "$check_work"' EXIT
mkdir "$check_work/base"
# Called by signal traps rather than directly.
# shellcheck disable=SC2317,SC2329
check_interrupt() {
    for check_job in $check_running; do
        kill "${check_job%%:*}" 2>/dev/null || :
    done
    for check_job in $check_running; do
        wait "${check_job%%:*}" 2>/dev/null || :
    done
    # Stop only check services; a local runtime stack may still be in use.
    # shellcheck disable=SC2086
    [ -z "$check_services" ] || compose --profile checks --profile toolkit rm --stop --force $check_services || :
    exit "$1"
}
trap 'check_interrupt 130' INT
trap 'check_interrupt 143' TERM

# Waits for the next lane to finish, then prints its output. The shell keeps
# each finished lane's exit status for wait. While lanes run one at a time,
# this returns early when the machine's runs end, so another lane can start.
check_next() {
    check_polls=0
    while :; do
        for check_job in $check_running; do
            kill -0 "${check_job%%:*}" 2>/dev/null && continue
            check_name=${check_job#*:}
            check_rc=0
            wait "${check_job%%:*}" || check_rc=$?
            check_left=
            for check_other in $check_running; do
                [ "$check_other" = "$check_job" ] || check_left="$check_left $check_other"
            done
            check_running=$check_left
            printf '\n--- %s (exit %s) ---\n' "$check_name" "$check_rc"
            cat "$check_work/$check_name.log"
            [ "$check_rc" -eq 0 ] || check_failed=1
            return
        done
        sleep 1
        check_polls=$((check_polls + 1))
        if [ "$check_free" -lt 2 ] && [ $((check_polls % 15)) -eq 0 ] &&
            [ "$(check_slots)" -gt "$check_free" ]; then
            return
        fi
    done
}

# Lanes still running.
check_count() {
    # Word splitting is intended: one job per word.
    # shellcheck disable=SC2086
    set -- $check_running
    echo "$#"
}

# Lanes run two at a time, using at most 8 GiB combined: each check service has
# a 4 GiB limit or less (ingestion and transformations run four test workers
# each), and the sample client's one check has 2 GiB. While a stack on this
# machine runs real work (scripts/active_runs.py), they run one at a time. A
# lane starts when a place frees, in lane order. Wait for every result, even
# when one fails.
check_slots() {
    if [ -n "${CI:-}" ] || [ "${HEAVY_CHECKS_FULL_SPEED:-0}" = 1 ] ||
        [ "$(python3 scripts/active_runs.py --seconds 0)" != busy ]; then
        echo 2
    else
        echo 1
    fi
}

# Changed dbt tests compare with the base commit's packages/transformations.
case " $check_services " in
    *" transformations-check "*)
        if [ "$check_dbt" = changed ]; then
            git archive -o "$check_work/base.tar" "$check_base" packages/transformations || exit $?
            tar -xf "$check_work/base.tar" -C "$check_work/base" || exit $?
        fi
        ;;
esac

# Avoid 2x CPU oversubscription when ingestion and transformations run side by
# side on 4 CPUs: split 4 workers evenly (2 + 2) instead of 4 + 4. The checks
# run in Docker, whose CPU count is lower than the host's when Docker Desktop
# is capped.
check_pytest_workers=
case " $check_services " in
    *" ingestion-check "*)
        case " $check_services " in
            *" transformations-check "*)
                check_cpus=$(docker info --format '{{.NCPU}}' 2>/dev/null ||
                    nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)
                if [ "$check_cpus" -le 4 ]; then
                    check_pytest_workers=2
                fi
                ;;
        esac
        ;;
esac

check_lanes=$check_services
case " $check_packages " in
    *" sample-client "*) check_lanes="$check_lanes sample-client-check" ;;
esac
check_alone=
for check_service in $check_lanes; do
    # Runs can start while lanes run, so count the places again after each wait.
    while :; do
        check_free=$(check_slots)
        if [ "$check_free" -eq 1 ] && [ -z "$check_alone" ]; then
            echo 'Runs are active on this machine, so checks run one at a time.'
            check_alone=1
        fi
        [ "$(check_count)" -ge "$check_free" ] || break
        check_next
    done
    printf 'Starting %s\n' "$check_service"
    if [ "$check_service" = sample-client-check ]; then
        TOOLKIT_VERSION=local sh examples/sample-client/check \
            > "$check_work/$check_service.log" 2>&1 &
    else
        set --
        if [ -n "$check_pytest_workers" ] && {
            [ "$check_service" = ingestion-check ] || [ "$check_service" = transformations-check ]
        }; then
            set -- "$@" -e "PYTEST_WORKERS=$check_pytest_workers"
        fi
        if [ "$check_service" = transformations-check ]; then
            set -- "$@" -e "DBT_CHECKS=$check_dbt"
            if [ "$check_dbt" = changed ]; then
                set -- "$@" -e DBT_BASE_PROJECT=/base -v "$check_work/base/packages/transformations:/base:ro"
            fi
        fi
        # The toolkit profile is named because Compose 5 validates every service,
        # and the transformations service builds from the toolkit service.
        compose --profile checks --profile toolkit run --rm --no-deps --pull never -T "$@" "$check_service" \
            > "$check_work/$check_service.log" 2>&1 &
    fi
    check_running="$check_running $!:$check_service"
done
while [ "$(check_count)" -gt 0 ]; do
    check_next
done
exit "$check_failed"
