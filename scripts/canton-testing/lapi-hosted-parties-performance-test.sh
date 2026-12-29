#!/usr/bin/env bash
#
# Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates.
# Proprietary code. All rights reserved.
#
###############################################################################
# Runs the hosted parties performance test (HostedPartiesPerfTest) against the
# PostgreSQL service of the machine, like lapi-performance-test.sh.
#
# usage: lapi-hosted-parties-performance-test.sh prepare
#        lapi-hosted-parties-performance-test.sh run [--runs COUNT]
#
# See LAPI_HOSTED_PARTIES_PERF_TEST_README.md.
###############################################################################

set -eu -o pipefail

export LAPI_DB_NAME="${LAPI_DB_NAME:-lapi_hosted_parties_test}"
REPORT_PATH="${LAPI_REPORT_PATH:-/tmp/lapi-hosted-parties}"
XMX="${LAPI_PERF_XMX:-32G}"
# The lock of the scheduled performance tests: they restart the same PostgreSQL.
LOCK="${HOME}/lock"

log() {
        echo "$(date +"%Y-%m-%d %H:%M:%S") $*"
}

usage() {
        echo "usage: $0 prepare"
        echo "       $0 run [--runs COUNT]"
        exit 2
}

acquire_lock() {
        echo -n "Trying to acquire lock"
        while ! mkdir "$LOCK" &>/dev/null; do
                echo -n "."
                sleep 33
        done
        echo
        # also after an interruption between the stop and the start of reset_caches
        trap 'sudo service postgresql start || true; rmdir "$LOCK"' EXIT
}

wait_for_postgres() {
        for _ in $(seq 1 120); do
                pg_isready -q -h localhost -p 5432 && return 0
                sleep 1
        done
        echo "postgres did not become ready within 120 seconds"
        exit 1
}

wait_for_postgres_stop() {
        for _ in $(seq 1 120); do
                pgrep -x postgres >/dev/null || return 0
                sleep 1
        done
        echo "postgres did not stop within 120 seconds"
        exit 1
}

# Restarts PostgreSQL with empty caches.
reset_caches() {
        sudo service postgresql stop
        wait_for_postgres_stop
        sudo sh -c 'sync && echo 3 >/proc/sys/vm/drop_caches'
        sudo service postgresql start
        wait_for_postgres
}

# usage: test_suite SUITE TARGET
# Executes the suite, with its report and its logs in the new directory TARGET.
test_suite() {
        local suite="$1" target="$2"
        rm -rf "$target" || return 1
        mkdir -p "$target" || return 1
        LAPI_REPORT_TARGET_PATH="$target" LOG_FILE_NAME="$target/canton_test.log" \
                sbt -batch "-Dperf.xmx=$XMX" "ledger-api-core/Perf/testOnly *$suite" \
                >"$target/output.log" 2>&1
}

prepare() {
        local target="$REPORT_PATH/fixture"
        sudo -u postgres createdb "$LAPI_DB_NAME"
        log "ingesting the fixture into the database $LAPI_DB_NAME, see $target/output.log"
        if ! test_suite HostedPartiesPrepareTest "$target"; then
                log "the ingestion failed. The fixture is incomplete, drop it before preparing again:"
                log "sudo -u postgres dropdb $LAPI_DB_NAME"
                exit 1
        fi
        log "running vacuum analyze"
        sudo -u postgres psql -X -d "$LAPI_DB_NAME" -c "vacuum analyze"
        log "the fixture is ready in the database $LAPI_DB_NAME"
}

# The duration in seconds and the number of hosted parties that the test reported, if any.
measurement() {
        local reports=("$REPORT_PATH/$1"/report_*.csv)
        [[ -e ${reports[0]} ]] || return 0
        awk -F, '
                $2 == "hosted_parties_fetch_time_seconds" { seconds = $3 }
                $2 == "hosted_parties_count" { parties = $3 }
                END { if (seconds != "" && parties != "") printf "%.3f,%d\n", seconds, parties }
        ' "${reports[@]}"
}

run() {
        local measurements="$REPORT_PATH/hosted-parties-runs.csv"
        local run values offset parties synchronizer participant fetch name measured

        if [[ ! -e $measurements ]]; then
                echo "offset,parties,synchronizer,participant,fetch,run,seconds,hosted_parties" >"$measurements"
        fi
        # Every variant streamed and the largest snapshot paginated; a run measures them all before the next run.
        # 1000 parties of the local participant on the rare synchronizer are left out: the fixture has fewer.
        for run in $(seq 1 "$RUNS"); do
                for values in \
                        {half,near-end,ledger-end},{1,10,all},{all,rare,main},{local,all},stream \
                        {half,near-end,ledger-end},1000,{all,main},{local,all},stream \
                        {half,near-end,ledger-end},1000,rare,all,stream \
                        ledger-end,all,all,all,paginated; do
                        IFS=, read -r offset parties synchronizer participant fetch <<<"$values"
                        name="offset=$offset,parties=$parties,synchronizer=$synchronizer,participant=$participant,fetch=$fetch,run=$run"
                        if grep -q "^$values,$run," "$measurements"; then
                                log "$name: skipped, already recorded"
                                continue
                        fi

                        log "$name: starting, resetting caches; output: $REPORT_PATH/$name/output.log"
                        reset_caches
                        export LAPI_HOSTED_PARTIES_OFFSET="$offset"
                        export LAPI_HOSTED_PARTIES_PARTIES="$parties"
                        export LAPI_HOSTED_PARTIES_SYNCHRONIZER="$synchronizer"
                        export LAPI_HOSTED_PARTIES_PARTICIPANT="$participant"
                        export LAPI_HOSTED_PARTIES_FETCH="$fetch"
                        if ! test_suite HostedPartiesPerfTest "$REPORT_PATH/$name"; then
                                log "$name: failed, see $REPORT_PATH/$name/output.log; run again to resume"
                                return 1
                        fi
                        measured=$(measurement "$name")
                        if [[ -n $measured ]]; then
                                echo "$values,$run,$measured" >>"$measurements"
                                log "$name: ${measured%,*} s, ${measured#*,} hosted parties"
                        elif grep -q '!!! CANCELED !!!' "$REPORT_PATH/$name/output.log"; then
                                log "$name: canceled, see $REPORT_PATH/$name/output.log"
                        else
                                log "$name: missing duration or hosted party count, see $REPORT_PATH/$name"
                                return 1
                        fi
                done
        done
        log "the measurements are in $measurements"
}

[[ $# -ge 1 ]] || usage
COMMAND="$1"
shift
case "$COMMAND" in
prepare)
        [[ $# -eq 0 ]] || usage
        ;;
run)
        [[ $# -eq 0 || ($# -eq 2 && $1 == --runs) ]] || usage
        RUNS="${2:-3}"
        [[ $RUNS =~ ^[1-9][0-9]*$ ]] || usage
        ;;
*)
        usage
        ;;
esac

mkdir -p "$REPORT_PATH"
# absolute: sbt runs in the repository
REPORT_PATH="$(cd "$REPORT_PATH" && pwd)"
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

# sbt needs the development environment of the repository, for example dpm
eval "$(direnv export bash)"
if ! command -v dpm >/dev/null; then
        echo "dpm is missing: the development environment is not loaded. Run 'direnv allow' in $PWD."
        exit 1
fi

acquire_lock
log "PostgreSQL $(sudo -u postgres psql -XAtc 'show server_version')"
"$COMMAND"
