# CI scripts

## TLDR

- **Who gets pinged, and why.** Two alerts @-mention people, both resolving the on-duty name from the rota Google sheet via `select_rota.py` and matching a Slack ID in `roster_people.json`:
  - **Flaky/nightly alert** (`alert_slack.py`), when the same test fails on several consecutive commits on a tracked branch:
    - a **flaky streak** and a **broken nightly** both ping the **Flaky Canton** rotation (two people, three on sheet tabs up to 2026H2), since fixing a broken test is theirs.
  - **Red-main alert** (`slack_notify_failure_with_volunteer`), when a job fails on `main`: it pings the rota mapped to the failed job by `rotation_for_job` in `select_rota.py`. A red **blackduck** job pings the **Release chopper** rota (the shared **Release & Blackduck** column on tabs up to 2026H2), test jobs (matched by `TEST_JOB_PREFIXES`) ping **Flaky Canton**, and everything else pings the **CI rota**.
    - **GitHub Actions** alerts on **build or infrastructure** jobs and on `critical_test_jobs`. Other test-job failures are excluded, since the flaky/nightly alert above covers them. Which jobs count as tests is set in [`notify_job_classification.yml`](notify_job_classification.yml), kept in sync with the workflow by `check_canton_build_required_gate.py`.
    - **CircleCI** has no test/infra split, so every failed job alerts and the prefixes decide who is pinged.
- **Fallback when the lookup fails.** If the sheet cannot be read (`GCLOUD_SHEETS_SA_KEY` unset, the service account is not a Viewer), nobody is on rota that week, or the name has no Slack ID in `roster_people.json`, the alert @-mentions `fallback_pool` from `roster_people.json` instead of pinging no one. Any on-rota name with no Slack ID is also listed as a `:warning:` line in the alert, since that person is not pinged.
- **Weekly Slack topics.** A separate scheduled workflow, `update_rota_topics.yml`, runs every Monday and rewrites the team channel topics from the same rota sheet, so each channel topic always names the current on-duty person.
- **Upcoming-shift reminders.** Another scheduled workflow, `remind_upcoming_rota.yml`, runs every Monday and privately DMs the people who start a rota shift about a month (28 days) out, so they get a heads-up in time to arrange a swap.
- **When these scripts themselves break.** `notify_tooling_failure()` pages the **CI rota** instead of only logging it, and `check_guarded_excepts.py` (run in CI) blocks new silent failures from being introduced. See [below](#when-the-ci-scripts-themselves-break).

## Flaky test notification system

The flaky-test notification system tracks test failures across CI runs.
For every failing test it posts a metric to Datadog, maintains a GitHub issue on branches listed in `branches_to_report` in `flaky_common.py`, and sends a Slack alert when the same test fails on several consecutive commits.

It is split into four focused scripts that pass data via JSON artifacts in a shared directory (`FLAKY_ARTIFACT_DIR`), run in sequence by the `report_failing_tests.py` orchestrator:

| Script | Concern |
|---|---|
| `parse_failing_tests.py` | collect failing tests from `test-reports/` (+ `found_problems.txt`) → `failing_tests.json` |
| `report_to_datadog.py` | post a metric per failing test (all branches) |
| `manage_flaky_issues.py` | create/update the GitHub issue on tracked branches, post the evidence comment → `streaks.json` |
| `alert_slack.py` | post the Slack summary for any streaks |

Before the orchestrator, a separate step runs `collect_flake_evidence.py` → `evidence.json` + `flake-pkg/`, the input for the evidence comments (see [Failure evidence](#failure-evidence)).

Shared code (CI-env detection, the `gh` wrapper, formatting, project/field config, the JSON contracts) lives in `flaky_common.py`.
Each script carries its own inline self-tests, runnable with `--self-test`, which runs them and exits.

It is invoked via the `collect_failing_test_data_and_send_to_datadog` CircleCI command (and the GitHub Actions composite action of the same name), which runs `report_failing_tests.py` after every test job, always, even on failure.

### How it wires together

The pipeline decides, per failing test, whether to open or update a tracking issue and whether the failure has become a streak worth alerting on. Ordinary jobs are judged on **consecutive commits**, nightly jobs on **consecutive nightly runs**, and the streak's origin decides which rota is pinged.

```mermaid
flowchart TD
    A["Test job finishes (always, even on failure)"] --> B["collect_failing_test_data_and_send_to_datadog<br/>report_failing_tests.py orchestrator"]
    B --> C["parse_failing_tests.py<br/>test-reports + found_problems.txt -> failing_tests.json"]
    C --> D["report_to_datadog.py<br/>metric per failure, all branches"]
    C --> E{"tracked branch?"}
    E -->|no| E1["Datadog only, no GitHub issue"]
    E -->|yes| F["manage_flaky_issues.py<br/>create/reopen issue + append failure row"]

    F --> G{"is_nightly_job?<br/>name starts with nightly_<br/>or in NIGHTLY_JOBS_WITHOUT_PREFIX"}
    G -->|yes| H{"nightly_streak?<br/>failed on last 3 nightly runs"}
    G -->|no| I{"are_consecutive_commits?<br/>3 distinct adjacent commits"}
    H -->|no| N["no streak, nothing written"]
    I -->|no| N
    H -->|yes| H1["label issue broken-nightly"]

    H1 --> J{"issue has an assignee?"}
    I -->|yes| J
    J -->|no| J5{"nightly, or new commit at<br/>streak 3, 6, 9, …?<br/>past 30: first today?"}
    J5 -->|no| J6["suppressed, already alerted"]
    J5 -->|yes| K["streaks.json"]
    J -->|yes| J2{"within 24h of assignment?"}
    J2 -->|yes| J1["suppressed, grace period"]
    J2 -->|no| J3{"already failed today?"}
    J3 -->|yes| J4["suppressed, daily cap"]
    J3 -->|no| K

    K --> L["alert_slack.py<br/>post to #team-canton-notifications"]
    L --> M{"nightly job?"}
    M -->|yes| M1["Broken nightly test alert<br/>@ Flaky Canton rota"]
    M -->|no| M2["Flaky test alert<br/>@ Flaky Canton rota"]
```

The separate red-main alert (`slack_notify_failure_with_volunteer`) is not shown here. It pings per failing job rather than per streak, and covers build and infrastructure failures. See the TLDR for how the two alerts divide the work.

### What do we check?

Two sources of failures are collected:

1. **Failing tests** from sbt test runs
2. **Log-based failures** from CI checks that do not produce a test report (e.g. `check-logs.sh`)

#### How failures are detected

**Failing tests:** sbt writes one XML file per test class under `<subproject>/target/test-reports/`.
CircleCI aggregates these into `test-reports/<subproject>/` via the `upload_test_reports` command.
The script walks that tree, parses each file, and extracts the class name of any `<testcase>` that contains a `<failure>` or `<error>` child element.

**Log-based failures:** some CI checks write structured problem lines to `found_problems.txt` rather than emitting a JUnit report.
If that file exists, the script picks the single most informative line from it (preferring ERROR over WARN, longer lines over shorter ones) and treats it as an additional failing test name.

### Why do we check that?

A test that fails once might be a flake or a manual retry.
The goals of the system are:

- **Visibility**: every failure, transient or not, is counted in Datadog under `canton.failed_test_grouped`.
  This powers dashboards and lets us spot trends across branches and jobs.
- **Accountability**: for tracked branches, each distinct failing test gets a GitHub issue in [DACH-NY/canton](https://github.com/DACH-NY/canton), labelled under the "Flaky Tests" milestone and tracked on [the flaky test kanban board](https://github.com/orgs/DACH-NY/projects/38/).
  The issue body keeps a table of recent failures with a link to the specific parallel run (on GHA: the failing test step of the job, `#step:<n>`), the job name, the commit, the cause, and (Evidence column) the failure's evidence comment, see [Failure evidence](#failure-evidence).
  Once the table passes 500 rows (`HISTORY_MAX_ROWS`), the oldest rows older than 90 days (`HISTORY_KEEP_DAYS`) are trimmed, as are any rows needed to keep the body under 200k (`HISTORY_MAX_CHARS`) characters. A `<!-- flaky-truncated N -->` marker above the table counts them.
  Closed issues are automatically reopened on the next failure, and archived issues on the kanban board are unarchived. The exception is a stale flake: if the failing commit predates the issue's close, the reopen is skipped, so a run on pre-fix code cannot resurrect a just-fixed issue.
- **Alerting**: on tracked branches, a Slack message is sent to `#team-canton-notifications` when a test fails on **3 distinct consecutive commits** (`CONSECUTIVE_FAILURES_THRESHOLD`).
  Multi-shard failures or manual retries on the same commit collapse to one entry for this count.
  The threshold avoids noise from one-off failures or manual retries while ensuring that a genuinely broken test gets human attention quickly.
  The message @-mentions whoever is on the relevant rota shift that week, read from the [rota Google Sheet](https://docs.google.com/spreadsheets/d/1PEmLKqoB2DpokVhao5PNxznMI5ufZZbXgUju7Npn0BU) via `select_rota.py` (falling back to the roster pool in `roster_people.json` if the sheet is unreadable).
  For an unassigned issue, an unbroken streak alerts on every threshold-th failing commit (3, 6, 9, …, or 10, 20, 30 for unstable jobs) rather than on every one, and each affected test shows its streak length ("failed on 6 consecutive commits"). A test left broken keeps resurfacing and reads as more urgent each time, without pinging the rota on every merge. Streaks are counted up to 30 commits (one GitHub API call per commit, cached for the run) and shown as "30+" beyond. If a GitHub API error cuts the count short, the alert is skipped and not sent later. The next one comes at the next alert point, the next threshold-th commit, or the next UTC day for a lower bound. An assigned issue still gets its daily alert, with the count so far as "4+". A streak that runs into rows trimmed from the history table shows the commits still in it as a lower bound ("12+"). With only a lower bound, the alert falls back to the first new failing commit of each UTC day. A rerun of a commit already in the history never alerts again.
  For the first 24 hours after an issue is assigned the alert is suppressed, to give whoever picked it up room to work without Slack noise. Past that window an assigned but still-failing test resumes alerting, capped to once per UTC calendar day rather than on every consecutive-failure streak, so a genuine breakage cannot stay silent for weeks just because someone is assigned, but a test that keeps streaking on every run does not re-page the assignee dozens of times a day either. The cap reuses the Date column already recorded in the issue's own history table, if a row from today is already there, the day's alert has already gone out.

### Nightly tests

Nightly jobs run once a night (CircleCI cron `0 22 * * 1-5`, Mon-Fri 22:00 UTC), days apart, so their failures land on non-adjacent commits and the 3-consecutive-commit check above can never fire for them.
To still catch a genuinely broken nightly test, `manage_flaky_issues.py` uses a time-based equivalent for the jobs `is_nightly_job` recognises, meaning those whose name starts with `nightly_` plus any listed in `NIGHTLY_JOBS_WITHOUT_PREFIX` in `flaky_common.py` (nightly jobs that kept their historical name, such as `postgres_conformance_test_15` and `protocol_continuity_test_all`):

- `recent_nightly_commits()` reconstructs the commits of the last `NIGHTLY_CONSECUTIVE_FAILURES` (3) nightly cron slots by walking the schedule back from now and resolving `git rev-list -1 --before=<slot> origin/main` for each. The current run always counts as the most recent slot.
- `nightly_streak()` returns true when the test has a failure row for each of those 3 nightly commits, read from the issue body (restricted to nightly jobs) plus the current commit.

When the streak fires, the issue is labelled `broken-nightly` and `alert_slack.py` posts a distinct **broken nightly test alert** to `#team-canton-notifications`, worded "failed on the last 3 nightly runs ... likely genuinely broken, not flaky", @-mentioning the **Flaky Canton** rota, like a flaky streak.
`unstable_test` runs nightly but is intentionally allowed to fail, so it is excluded and never produces this alert.

Two caveats:

- Only jobs prefixed `nightly_`, or explicitly listed in `NIGHTLY_JOBS_WITHOUT_PREFIX`, take this path. A job that runs solely in the nightly workflow but is neither prefixed nor listed falls back to the consecutive-commit check, which effectively never fires at nightly cadence, so it gets no confirmed broken-nightly signal. It still opens a tracking issue, but its only Slack signal is the per-run `slack_notify_failure_with_volunteer` ping on `main`, and on CircleCI only if the job has that step. A prefix-less nightly job that should get the escalation needs adding to `NIGHTLY_JOBS_WITHOUT_PREFIX` in `flaky_common.py`. `check_canton_nightly_job_classification.py` keeps a nightly job from landing here unnoticed: it fails CI when a job in the CircleCI or GitHub Actions `canton_nightly.yml` is neither recognised by `is_nightly_job` (or `is_unstable_job`, for the intentionally-flaky lanes) nor listed in its `EXCLUDED` allowlist of jobs that are not nightly tests, such as build, package, docs and publish steps. It also fails when a name in `NIGHTLY_JOBS_WITHOUT_PREFIX` no longer matches any job. On GitHub Actions it checks the name the job reports at run time: the `job_name` that `canton_nightly.yml` passes, or the id of the reusable workflow's inner test job when none is passed.
- On a very low-commit branch, where fewer than 3 distinct commits span the nightly window, `nightly_streak` cannot assemble 3 commits and does not fire.

The label marks a test that is broken now, not one that ever was, so `update_issue` removes it once the test no longer fails in nightly runs, for example after a fix or a move to per-commit jobs.
The check runs when an issue carrying the label gets a new non-nightly failure: the label goes if the issue has no nightly failure row since the oldest of the last 3 nightly cron slots.
Rows are matched by their UTC Date, not by commit, so a nightly dispatched late on a newer commit still counts.
Only slots at least 12 hours old (`NIGHTLY_REPORT_DELAY`) count, so a nightly that is still running is not taken as a pass.
A nightly failure never removes the label, since it shows the test still fails there.

Two limitations:

- A missing row is not proof of a pass. A cancelled nightly, one that broke before its tests ran, or a test past the first `FAILING_TESTS_MAX` (20) failures of a job leaves no row either, and the label is removed. No script reads the label, so a wrong removal costs little.
- A test that stops failing altogether never reaches `update_issue`, so its label stays until the issue is closed.

### Issue lifecycle

```
First failure on a tracked branch
  → gh issue create  (issue opened, row appended, added to kanban)

Subsequent failures
  → gh issue reopen  (if closed, unless the failing commit predates the close)
  → gh issue comment (evidence comment, see Failure evidence)
  → gh issue edit    (new row appended to the table, linking the evidence comment)
  → if 3 consecutive commits all fail AND (issue is unassigned AND the streak is at a new 3rd, 6th, 9th, … commit OR (assigned more than 24h ago AND no row from today yet)): Slack alert sent

OSS (digital-asset/canton) or other branches
  → Datadog metric only, no GitHub issue
```

The "Release Line" custom field on the kanban board is set according to the current CI
branch using the option ID configured in `branches_to_report` in `flaky_common.py`.

See [Enable flaky test reporting](../../contributing/release-process/create-release-line.md#enable-flaky-test-reporting)
for instructions on adding a new release line and cleaning up reporting when a line is ramped down.

All `gh` API calls are wrapped in `run_gh_with_retries`, which retries up to 3 times with a 5-second delay on transient 5xx errors (502, 503, 504) before giving up.

#### Linking to the delivery tracking issue

Delivery reports on flaky tests through [DACH-NY/delivery#503](https://github.com/DACH-NY/delivery/issues/503). The **Link flaky issues to delivery** workflow (`link_flaky_issues_to_delivery.py`) attaches each flaky issue to a `Canton Flaky Tests YYYY-MM` issue for the month it was created in, and the monthly issues to #503, since GitHub allows at most 100 sub-issues per parent. A month with more than 100 continues in `Canton Flaky Tests YYYY-MM (2)`. It links every open flaky issue and every one created since the start of last month that has no parent yet, and creates a missing month. It is the only writer to the delivery repo and runs one at a time, so a month is never created twice. Run it manually with `dry_run` to see what it would do. It only runs on manual dispatch for now, its daily schedule is commented out until a manual dry run and a real run on main look right. It needs the `DELIVERY_ISSUES_TOKEN` secret (Issues read and write on `DACH-NY/delivery`, Issues read on `DACH-NY/canton`) and pages the CI rota when it fails.

### Failure evidence

The issue table only says *that* a test failed. To also say *why*, every created or updated issue gets an **evidence comment** per failure:

- the failing test cases with their failure message and stack trace (framework frames and recursion collapsed, long traces cut in the middle so the root cause survives)
- the suite's lines from `found_problems.txt`
- a **CI log** link to the failing test step (`<job url>#step:<n>`). The pipeline runs inside that step, so it is the job's in-progress step, looked up in the Actions API.
- the **artifacts** of the failure, each with its `gh run download` command right below it, followed by a link to all artifacts of the run: the failing suite's [investigation package](#investigation-package) (linked directly; the browser asks to confirm the download; listed only when the issue's suite has a package in it, since the artifact holds the packages of all failing suites of the shard), and the shard bundle with the whole log (also linked directly). The package is kept 30 days, the bundle 7 days; each entry shows its expiry date.
- the trace ids (`tid:`) of the failure, to grep the logs with

How it is produced (GitHub Actions, `.github/actions/test/cleanup_test_job/action.yml`):

1. `collect_flake_evidence.py` runs as its own step before the pipeline. It reads `test-reports/`, `found_problems.txt` and `log/canton_test.log`, and writes `evidence.json` plus an [investigation package](#investigation-package) per failing suite, `flake-pkg/<Suite>/`. Its suite log is the log from the suite's first record (a line carrying its MDC marker, its test thread name, or a LogReporter line naming it) to the end of its last record, including that record's stack trace. Lines of other suites running in parallel within that range are kept. Above 256 MB (16 MB for the log of a failing test) only the head and tail are kept, and all logs of a run's packages together are bounded by 1 GB (uncompressed); beyond that, packages have no logs. Like the issues, evidence is collected for at most 20 failing tests per run (`FAILING_TESTS_MAX`). The first-attempt log of a failed-only rerun (`log/canton_test_run1_*.log`, PRs and merge queue only) is not read. After such a rerun, the bundle holds the rerun log as `log/canton_test_run2_*.log` and has no `canton_test.log`. Logs of external node processes (`log/external-*`) are named `*.run1.log` for the first attempt and `*.run2.log` for the rerun. A node of a suite that was not rerun has a `run1` log only.
2. `flake-pkg/` is uploaded as the `flake-pkg-*` artifact, and later the shard bundle as usual. The pipeline itself (`report_failing_tests.py`) runs after both uploads, so it can link both: their names, ids and URLs are passed as `FLAKE_PKG_ARTIFACT_NAME`/`_ID`/`_URL` and `SHARD_BUNDLE_ARTIFACT_NAME`/`_ID`/`_URL`. All names include the leg name (`job_name`), like the shard bundle, so legs that share `github.job` don't collide.
3. `manage_flaky_issues.py` renders one comment per issue title and posts it with `gh issue comment`, then appends the table row with a link to it in the Evidence column, named after what it holds (`2 failing tests`, `log problems`). Below the artifacts, the comment shows a `/investigate-flaky-test <artifact URL> <package directory>` command per investigation package of the issue, to paste into Claude Code (see [Investigating a flaky test](#investigating-a-flaky-test)). (A new issue has to exist before it can be commented on, so its first row gets the link in a second edit.) It is a comment rather than part of the body, because the body table is parsed by the streak logic and `close_stale_flake_issues.py`. A comment is posted at most once per (commit, job, shard), and failing to post it never fails the pipeline. After posting, all but the newest 10 evidence comments of the issue are deleted (`EVIDENCE_MAX_COMMENTS`), and the rows linking to them keep their label without the link. The cap is on the count, not the age, so for a test that fails often the artifacts of a deleted comment may not have expired yet. Only comments with the marker below are deleted, never human ones, and a failed deletion is only a warning.

Each comment starts with a machine-readable marker, `<!-- flaky-evidence v1 {...json...} -->`, parsed by `collect_flake_evidence.parse_evidence_marker`. Comments stay below GitHub's 65536-character limit. CircleCI does not run step 1, so its failures get no evidence comments.

#### Investigation package

Everything known about one suite's failure, in one directory, so that it can be investigated from the download alone, without access to the issue (for example by an AI assistant that is given only the package and the code). `flake-pkg/<Suite>/` holds:

| File | Content |
|---|---|
| `README.md` | what failed, where and at which commit, the file index, and how to read the logs |
| `manifest.json` | the same, machine-readable: `format` (`flake-pkg`), `version`, `suite`, `tests` (one per failing test: `name`, `types`: its JUnit failure types, `log`: its file under `tests/` or `null`), `problem_count`, `tids`, `ci` (`sha`, `branch`, `job`, `shard`, `protocol_version`, `run_url`, `run_id`, `run_attempt`, `runner`, `date`), `files`, and `truncated` (the logs of which only head and tail are kept) |
| `suite.log.gz` | the suite's part of `canton_test.log`, as described above |
| `tests/<test>.log` | per failing test, from its LogReporter `Starting '<Suite>/<test>'...` record to the end of its `Test failed: '<Suite>/<test>'` record, stack trace included; lines of other suites in between are kept |
| `junit/*.xml` | the JUnit reports with the suite's test cases, unmodified: full failure messages, stack traces and test output |
| `problems.txt` | the suite's lines from `found_problems.txt`. Only there for log-only failures: CI runs `checkErrors` after the tests in the same sbt command, so it does not run when a test fails. The suite's WARN/ERROR records are always in `suite.log.gz`. |

Files without content are left out (a suite that failed on log problems only has no test logs, a suite not found in the log has no logs). Readers should check `format` and `version`: the version (`PACKAGE_FORMAT_VERSION`) is bumped when a field or file is renamed or removed, not when one is added.

#### Testing the pipeline

Besides the inline self-tests (`python3 scripts/ci/report_failing_tests.py --self-test`), the pipeline can be run locally on real test output with `FLAKY_DRY_RUN=1`. It then makes no GitHub or Datadog calls, on any branch, and writes the evidence comments to `$FLAKY_ARTIFACT_DIR/comments/` (and the job summary, if `GITHUB_STEP_SUMMARY` is set) instead of posting them. Run it from an empty working directory, with `FLAKY_ARTIFACT_DIR` pointing at the same directory for both steps:

```bash
# in the repo root: run a failing test suite, writing its log to the work directory
LOG_FILE_NAME=/tmp/flaky/work/log/canton_test.log LOG_APPEND=false \
  sbt "<project>/Test/testOnly <fully qualified suite name>"
mkdir -p /tmp/flaky/work/test-reports/<project> /tmp/flaky/artifacts
cp <project dir>/target/test-reports/TEST-*<Suite>.xml /tmp/flaky/work/test-reports/<project>/
# optional, to include log problems: what check-logs.sh would report
grep -E "(WARN|ERROR) " /tmp/flaky/work/log/canton_test.log | grep -v LogReporter > /tmp/flaky/work/found_problems.txt

cd /tmp/flaky/work
export FLAKY_DRY_RUN=1 FLAKY_ARTIFACT_DIR=/tmp/flaky/artifacts
python3 "$OLDPWD/scripts/ci/collect_flake_evidence.py"
python3 "$OLDPWD/scripts/ci/report_failing_tests.py"
# inspect /tmp/flaky/artifacts/comments/*.md and /tmp/flaky/work/flake-pkg/
```

### Required secrets

| Secret                                       | Used for                                       |
|----------------------------------------------|------------------------------------------------|
| `DATADOG_API_KEY`                            | Posting metrics                                |
| `GITHUB_FLAKY_TEST_TOKEN`                    | GitHub issue create/edit (needs project scope) |
| `SLACK_BOT_QA_NOTIFICATIONS`                 | Posting the Slack alert                        |
| `SLACK_CHANNEL_ID_TEAM_CANTON_NOTIFICATIONS` | Target channel for the alert                   |
| `GCLOUD_SHEETS_SA_KEY`                       | Reading the rota sheet to @-mention the person on duty in the alert (the service account must be a Viewer on the sheet). If unset or unreadable, the alert falls back to `fallback_pool` in `roster_people.json` |

The rota lookup also honors an optional `ROTA_SHEET_ID` variable to point at a different sheet, defaulting to the roster sheet baked into `select_rota.py`.

## Investigating a flaky test

Run the `/investigate-flaky-test` Claude Code skill with the command shown in the flaky issue's evidence comment. It downloads the investigation package (the `flake-pkg-*` artifact) itself; a run, a suite name or a downloaded package work too. See its [README](../../.claude/skills/investigate-flaky-test/README.md).

## Rota Slack channel topics

`update_rota_topics.py` keeps four channel topics in sync with the people on duty this week, reading the same [rota Google Sheet](https://docs.google.com/spreadsheets/d/1PEmLKqoB2DpokVhao5PNxznMI5ufZZbXgUju7Npn0BU) and roster (`roster_people.json`) as `select_rota.py`:

| Channel | Rotations shown |
|---|---|
| `#team-canton` | L3 and L4 support duty |
| `#team-canton-ci` | CI rota |
| `#team-canton-releases` | release calendar link (always first), then Release owner and Release chopper |
| `#team-canton-flaky-tests` | flaky rota (up to 2 Canton people plus 1 SDK person, up to 3 and 2 on tabs up to 2026H2) |

The date in each topic is the current week's Monday. It is refreshed every week even when the person on duty is unchanged, so the topic always reflects the running week.

By default the script is a **dry run**: it logs the topics it would set and writes nothing. Pass `--apply` to call `conversations.setTopic`. Any slot that cannot be resolved (unreadable sheet, missing header, unknown name, absent week) falls back to a `(nobody on rota)` placeholder, so a topic is always composed and set rather than skipped, and never renders as a broken mention. A rotation with nobody listed for the week is valid and shows the placeholder without failing the run. Any other placeholder cause (unreadable sheet, missing header, name not in the roster, absent week) exits non-zero, and the log lists the rotations to fix in the sheet.

A failed run of either rota workflow (topics or reminders) on `main` posts the standard red-main alert to `#team-canton-internal`, pinging the CI rota, via `.github/workflows/_notify.yml`. The scripts post nothing else on failure. A manual topics dry run never alerts, and a run from another branch only shows red in Actions.

It runs weekly via the `Update rota Slack topics` GitHub Actions workflow (`.github/workflows/update_rota_topics.yml`), scheduled every Monday at 04:00 UTC (06:00 CEST). The scheduled run writes topics for real. A manual dispatch defaults to a dry run so you can preview, tick the `apply` box to write from a manual run too.

### Running it manually

To trigger a run off-schedule, for example to apply topics right after fixing the sheet or to preview a dry run:

- **From the GitHub UI:** open the [Update rota Slack topics workflow](https://github.com/DACH-NY/canton/actions/workflows/update_rota_topics.yml), click **Run workflow**, pick the `main` branch, tick **Actually set the Slack topics** for a real write or leave it unchecked for a dry run, then click **Run workflow**.
- **From the `gh` CLI:**

  ```sh
  # dry run (logs only, writes nothing)
  gh workflow run "Update rota Slack topics" --ref main

  # actually set the topics
  gh workflow run "Update rota Slack topics" --ref main -f apply=true
  ```

`workflow_dispatch` runs the workflow definition from the branch you pick, so use `main` unless you are deliberately testing a change to the workflow on another branch.

### Required secrets and variables

| Name | Kind | Used for |
|---|---|---|
| `GCLOUD_SHEETS_SA_KEY` | secret | Reading the rota sheet (SA must be a Viewer on it) |
| `SLACK_BOT_QA_NOTIFICATIONS` | secret | Setting the topics (bot needs `channels:manage` for public channels or `groups:write` for private ones, and must be a member of each channel) |
| `SLACK_CHANNEL_ID_TEAM_CANTON` | variable | Target channel id |
| `SLACK_CHANNEL_ID_TEAM_CANTON_CI` | variable | Target channel id |
| `SLACK_CHANNEL_ID_TEAM_CANTON_RELEASES` | variable | Target channel id |
| `SLACK_CHANNEL_ID_TEAM_CANTON_FLAKY_TESTS` | variable | Target channel id |

## Rota upcoming-shift reminders

`remind_upcoming_rota.py` privately Slack-DMs the people who start a rota shift about a month (28 days) from now, reading the same [rota Google Sheet](https://docs.google.com/spreadsheets/d/1PEmLKqoB2DpokVhao5PNxznMI5ufZZbXgUju7Npn0BU) and roster (`roster_people.json`) as `select_rota.py`. It covers all eight rotations.

For each rotation it looks at the week 28 days ahead and DMs whoever is **newly on duty** that week, meaning present in the target week but not in the week before it, so someone in the middle of a multi-week shift is not re-pinged. Because the target week is always exactly 28 days ahead and the job runs once a week, every future shift-start Monday is the target on exactly one run, so each newly-starting person is reminded once with no persistent state to dedupe against.

Unlike the topics script, the reminder always sends. A missing `SLACK_BOT_QA_NOTIFICATIONS` token is a hard config error and the run fails fast before reading the sheet. A run that cannot read the sheet, or that hits a target-week name with no Slack ID, exits non-zero, as does a header or column-count mismatch in the target week. A failed run is reported by the workflow's failure alert (see above), the script sends no other failure message.

It runs weekly via the `Remind upcoming rota` GitHub Actions workflow (`.github/workflows/remind_upcoming_rota.yml`), scheduled every Monday at 04:00 UTC (06:00 CEST), and can also be triggered off-schedule with `gh workflow run "Remind upcoming rota" --ref main` or **Run workflow** in the GitHub UI. The tool keeps no state, so a manual dispatch in a week whose scheduled run already fired re-sends that week's reminders.

### Required secrets

| Secret | Used for |
|---|---|
| `GCLOUD_SHEETS_SA_KEY` | Reading the rota sheet (SA must be a Viewer on it) |
| `SLACK_BOT_QA_NOTIFICATIONS` | Sending the DMs (bot needs `im:write` for `conversations.open` and `chat:write` for `chat.postMessage`) |

## When the CI scripts themselves break

These scripts keep running on a non-critical failure (an unreadable sheet, one failed DM) rather than crash. `select_rota.notify_tooling_failure()` closes the resulting blind spot: it DMs the **CI rota** (falling back to `fallback_pool`) whenever one of these scripts' own plumbing fails, independent of the job's own exit status, a path can page a human and still leave the job green, or exit non-zero on top of that when nobody could be pinged at all (e.g. the fallback pool itself being unresolvable). Wired into `select_rota.py`'s rotation lookup, `alert_slack.py`'s Slack post, and `report_failing_tests.py`'s per-step crash handler.

`check_guarded_excepts.py`, run in the `yaml_lint` job on every PR, enforces this going forward: a new except-block in `scripts/ci/` (including subdirectories) must satisfy the same rule. See the script's own docstring for exactly what that means. A handler that does neither can carry `# silent-ok: <reason>` when the error is genuinely ignored, or `# failure-surfaced: <where>` when the failure is reported elsewhere (an exit code set below, an error list printed later). Grepping `silent-ok` therefore lists only the places where errors are really ignored.
