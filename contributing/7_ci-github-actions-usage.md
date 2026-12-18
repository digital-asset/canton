CI Usage: GitHub Actions
========================

Canton is using Github Actions for the CI pipelines.
This page gives a practical entry point for contributors, including users who are new to GitHub Actions.

GitHub Actions workflow files in this repository live in:
`/.github/workflows`

# GitHub Actions summary

Quick glossary:
- **Pipeline**: an informal name for a full CI flow. In this document, it usually means a GitHub Actions workflow.
- **Workflow**: one CI pipeline file in `/.github/workflows`. There are two kinds:
  - **Top-level workflow**: triggered directly by events (for example `push`, `pull_request`, `workflow_dispatch`). This is what shows up in the GitHub `Actions` tab and PR checks. Example: `canton_build_required.yml`.
  - **Reusable workflow**: a workflow designed to be called by other workflows via `uses:`. It is not triggered by events directly. Files prefixed with `_` follow this convention in this repo (for example `_compile.yml`, `_test.yml`). When it fails, the failure surfaces in the calling top-level workflow. This is the closest equivalent to a reusable job or command in CircleCI.
- **Job**: one block inside a workflow (for example compile, test, docs).
- **Run**: one execution of a workflow.
- **Check**: the status shown on a PR.

Common GitHub Actions job results:
- `success`
- `failure`
- `cancelled`
- `skipped`

---

# Docs-only pull requests

A pull request that changes only the files below skips Static Tests, Compile, and every test,
and `Canton Build Required` still passes. This is expected.

- `UNRELEASED.md` and `CONTRIBUTING.md` at the repository root
- `release-notes/*.md`
- `contributing/*.md` and `contributing/*.png`
- `release/*.md`
- `.claude/skills/*.md`, including Markdown in skill subdirectories

The source of truth is the `git diff-tree` path list in the
`Detect release notes and contributor docs-only changes` step of
[`_setup_and_validation.yml`](../.github/workflows/_setup_and_validation.yml).
The same check applies to the merge queue, against the whole queue candidate.
Any other changed file, or a failed comparison, runs full CI.
Pushes to `main`, release lines, and tags always run full CI.

---

## How to trigger manually

1. Open repository `Actions`.
2. Select `Canton Build Required`.
3. Click `Run workflow`.
4. Select branch and start the run.
5. Open failed job logs/artifacts if debugging is needed.

Example view of the manual trigger for `Canton Build Required`:

![GitHub Actions manual run for Canton Build Required](7_gha_manual_run_canton_build_required.png)

### Manual workflows

Other `manual_*.yml` workflows run one job group on a branch, for example `Manual Smoke Test` or `Manual Test Many Times`.

A manual run shows in the checks list of the PR for that commit as `manual/<workflow name>`.
For workflows with a protocol version input, the version is part of the name.
The `report_manual_run_status.yml` workflow posts this status.

When you add a `manual_*.yml` workflow, add its `name:` to the `workflows:` list in `report_manual_run_status.yml`.
CI fails if the name is missing.
If the workflow takes a `protocol_version` input, add `run-name: ${{ github.workflow }} ${{ inputs.protocol_version }}` under `name:`.

---

# Draft pull requests

On a draft pull request, `Canton Build Required` runs only compile, `Test Protocol Version 37`,
and `Crash Recovery Test 37`, and reports the result as `Canton Draft Build Gate`.
That check does not satisfy branch protection, which requires `Canton Build Required Gate`.
Marking the pull request ready for review starts the full run, which reuses passed
protocol version 37 results from an earlier completed run of the same head commit
instead of running those tests again.
If the draft run is still in progress when you mark the pull request ready, it is
cancelled and the full run runs every test, including protocol version 37: results are
reused only from a draft run that has finished.
Converting a pull request back to draft starts no run; the next push gets a draft run.

To get full CI on a draft, add the `ci:full` label and then push a commit.
CI reads the label only when a run starts: adding it starts nothing, and rerunning an
existing run does not see it, because a rerun reuses the original event.
If there is nothing to push, use an empty commit:

```bash
git commit --allow-empty -m "Run full CI"
```

With `ci:full`, marking the pull request ready also skips the reuse and reruns every test.

---

# Tests added in a pull request

On a pull request, `Canton Build Required` also checks the test classes declared in test
files that the pull request adds. Changed or renamed test files do not count.

- `Added Tests: Select` picks the classes. Its summary lists them, and any classes left
  out over the limit.
- `Added Tests: Flakiness` runs up to 3 of them (integration tests first) 50 times
  (10 runners × 5 repetitions), on the same protocol version and with the same tests as the
  PR-gating test job. It catches flaky tests before they reach `main`.
- `Added Tests: PV Dev` runs up to 10 of them once on protocol version dev, which
  pull requests do not test otherwise. It runs only on pull requests to `main`.

Both checks block the pull request, and a failure of either is not rerun automatically: an
added test that fails there is flaky or broken, and a rerun would only hide it. Fix the test.
Other failed jobs of the same run then need a manual rerun.

To reproduce a failure, run the test with the `Manual Test Many Times` workflow, see
[Run a Test Many Times](5_ci-usage.md#run-a-test-many-times).

---

# How to inspect auto-rerun attempts

When a workflow is rerun, GitHub keeps attempts under the same run.

1. Open the workflow run page in `Actions`.
2. In the run header, find the attempt selector (for example `Attempt #1`, `Latest attempt #2`).
3. Switch between attempts and compare failed jobs.
4. For each attempt, open the same job name and check:
   - error message
   - failing step
   - timestamps
5. Use the latest attempt for final status, but keep earlier attempts for diagnosis.

![GitHub Actions attempt selector for rerun workflow](7_gha_attempt_selector.png)

Tip: if attempt 1 failed and attempt 2 passed, treat this as a possible flake.

---

# How to find failed tests quickly

Use the workflow run summary:

1. Open the workflow run page.
2. Scroll down to the GitHub summary section.
3. Find the test summary blocks (table + failed-tests list) appended by test jobs.
4. Use that list as the primary source of failed test names.

![Github Actions workflow run summary with failed tests](7_gha_failed_tests_summary.png)

Note: stack traces are being added to failed-test reporting, but this may depend on whether the related PR has already merged.

---

# How to find test logs

To inspect detailed test logs:

1. Open the workflow run.
2. Open the specific failed test job (or the shard you want).
3. Expand the test step, usually named one of:
   - `Run Ordinary Tests`
   - `Run Data Continuity Tests`
   - or a similar test-run step name
4. Inside that step, expand:
   - `Run SBT Tests`
   - or `Run SBT Tests (Failed-only Rerun)`
5. Then expand:
   - `Display and execute SBT command`

If the run failed in that area, GitHub usually auto-expands the failing section.

Raw log files are also available as artifacts. Open the same workflow run, go to `Artifacts`,
download the shard bundle for the job/shard you need, and inspect files under `log/`.

![GitHub Actions failed test logs](7_gha_failed_test_logs.png)

---

# How to find artifacts

1. Open the workflow run page.
2. Scroll to the `Artifacts` section.
3. Download the artifact for the job/shard you need.
4. Common examples:
   - `test-full-class-names` (test list from compile)
   - `<job>-shard-bundle-<run_id>-<shard>` (logs, summary, timings, test reports)
   - `<job>-timings-latest` (merged timings for future shard balancing)

Tip: for test debugging, start with the shard bundle and inspect `log/`, `summary/`, and `timings/`.

---

# How to inspect historic runs

Use historic runs when you need to compare behavior over time.

1. Open `Actions` and select the workflow (for example `Canton Build Required`).
2. Browse older runs for the same branch or PR.
3. Compare:
   - failed jobs
   - failed tests
   - whether a rerun recovered the failure
4. Use this to distinguish a stable failure from a flaky one.

Tip: combine this with the attempt selector described above. Attempts show retries within one run, historic runs show behavior across different commits.

---

# How to rerun failed tests

For the full picture of when and how often failed tests are retried automatically,
see [7_gha-rerun-strategy.md](7_gha-rerun-strategy.md).

There are two rerun paths:

1. **Automatic failed-jobs rerun workflow**
   - We have `Rerun Failed Jobs in Workflow`.
   - It observes selected workflows and requests one failed-jobs rerun when policy allows.

2. **Manual rerun from GitHub UI**
   - Open the workflow run.
   - Use `Re-run jobs` and choose `Re-run failed jobs`.
   - This reruns only failed jobs from that run attempt.

![GitHub Actions rerun failed jobs](7_gha_rerun_failed_jobs.png)

After rerun, use the attempt selector to compare attempt 1 and attempt 2.

---

# Related docs

- Legacy CircleCI usage and background: [5_ci-usage.md](5_ci-usage.md)
- Git and PR process: [6_github.md](6_github.md)


