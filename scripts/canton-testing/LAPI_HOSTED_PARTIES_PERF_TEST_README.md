# Hosted parties performance test

`lapi-hosted-parties-performance-test.sh` measures how long the Ledger API
takes to fetch a hosted parties snapshot (`HostedPartiesPerfTest`) from a cold
PostgreSQL. It is run by hand, on a machine that runs PostgreSQL as a service,
like the one of the scheduled tests in
[LAPI_PERF_TESTS_README.md](LAPI_PERF_TESTS_README.md). It uses that
PostgreSQL as it is configured, and needs `sudo` to restart it. The
measurements are meant for PostgreSQL 18: the script logs the version that it
finds.

The script loads the development environment of the repository with `direnv`,
so it can be started from any shell and directory. Run `direnv allow` once in
a new clone.

```bash
scripts/canton-testing/lapi-hosted-parties-performance-test.sh prepare  # once
scripts/canton-testing/lapi-hosted-parties-performance-test.sh run
```

Both commands hold the lock of the scheduled performance tests (`~/lock`),
which restart the same PostgreSQL, and wait for it while such a test is
running.

## The fixture

`prepare` creates the database `lapi_hosted_parties_test`, ingests the fixture
into it and runs `vacuum analyze`. The fixture has 10 million parties and 94
million party-to-participant events, 42 GiB.

If the database already exists, `prepare` fails without changing it. To ingest
the fixture again, drop the database first:

```bash
sudo -u postgres dropdb lapi_hosted_parties_test
```

## The measurements

A measurement fetches one snapshot, which five parameters select:

| parameter | values |
| --- | --- |
| `offset` | `half` (50% of the ledger), `near-end` (1000 offsets before the ledger end), `ledger-end` |
| `parties` | `1`, `10`, `1000`, `all`: the number of parties in the filter |
| `synchronizer` | `all`, `rare` (0.1% of the hostings), `main` (99%) |
| `participant` | `local`, `all` |
| `fetch` | `stream`, `paginated` (pages of 10000 parties) |

`run` measures 70 combinations of them:

- 69 streamed: every combination of the other four parameters, except 1000
  parties of the local participant on the rare synchronizer, because the
  fixture has fewer such parties;
- 1 paginated: the ledger end with all parties, synchronizers and
  participants.

A run measures every combination once. `run` does three runs, 210
measurements, and `run --runs COUNT` changes the number of runs.

The suite cannot restart PostgreSQL, so the script executes it once per
measurement, with `sbt`, and passes the parameters in environment variables.
Before that it stops PostgreSQL, drops the caches of the Linux kernel and
starts PostgreSQL again. Caches below the kernel remain: those of the storage
device, or of the host of a virtual machine.

## Results

The script writes to `$LAPI_REPORT_PATH` (`/tmp/lapi-hosted-parties` by default):

| file | content |
| --- | --- |
| `hosted-parties-runs.csv` | a row per measurement: its parameters, its run, the seconds it took and the number of hosted parties |
| `<parameters>,run=<run>/` | per measurement: the report of the suite (`report_*.csv`), the output of `sbt` (`output.log`) and `canton_test.log` |
| `fixture/` | the same for the ingestion of `prepare` |

The directory of a measurement is named after its parameters and its run:

```
offset=half,parties=10,synchronizer=rare,participant=all,fetch=stream,run=1
```

The script logs when each measurement starts or is skipped, and reports its
time when it completes. `run` stops at the first measurement that fails or
reports no duration or party count. It skips the measurements that
`hosted-parties-runs.csv` already has: run it again to continue after a failure
or an interruption, and a higher `--runs` only adds the further runs. Use a new
report directory to repeat measurements.

When the script ends, also on an interruption, it starts PostgreSQL in case a
restart was under way.

## Settings

| variable | default | |
| --- | --- | --- |
| `LAPI_DB_NAME` | `lapi_hosted_parties_test` | the database of the fixture |
| `LAPI_REPORT_PATH` | `/tmp/lapi-hosted-parties` | the report directory |
| `LAPI_PERF_XMX` | `32G` | the heap of the test JVM, 16G is enough |
| `LAPI_PTP_PARTIES` | `10000000` | the parties of the fixture, the same for both commands |

For a trial, set `LAPI_PTP_PARTIES=100000` and another `LAPI_DB_NAME` for both
commands: `prepare` then takes about a minute. The suite cancels the
measurements that filter for more parties than the smaller fixture has. The
script logs them and continues, and tries them again in every run.

## A single measurement

To measure once without the script, set the variable of every parameter.
Without the restart before it, the caches are not cold:

```bash
LAPI_DB_NAME=lapi_hosted_parties_test \
  LAPI_HOSTED_PARTIES_OFFSET=half \
  LAPI_HOSTED_PARTIES_PARTIES=10 \
  LAPI_HOSTED_PARTIES_SYNCHRONIZER=rare \
  LAPI_HOSTED_PARTIES_PARTICIPANT=all \
  LAPI_HOSTED_PARTIES_FETCH=stream \
  sbt "ledger-api-core/Perf/testOnly *HostedPartiesPerfTest"
```
