# `/investigate-flaky-test`

A Claude Code skill for flaky test duty. It downloads the investigation package of a failing suite, diagnoses the failure, drafts a triage note for the flaky issue, and optionally proposes a minimal fix, verified locally with `testManyTimes`.

## Setup

Claude Code loads the skill from this directory when it runs in a canton checkout (after you accept the folder in its trust prompt). It needs `git`, `gh`, `unzip` and `zgrep`, and sbt for the optional verification.

`gh` needs read access to `DACH-NY/canton`: Actions, commit statuses, contents, merge queues, metadata and pull requests. Access to Issues is [not permitted](https://github.com/DACH-NY/ai-tools/blob/main/approved/cli-agents/claude-code.md#approved-private-repositories). In an `sbx` sandbox the proxy injects the token, so there is nothing to set up.

## Usage

1. On the flaky issue, open the evidence comment and copy the `/investigate-flaky-test <artifact link> <suite>` command under "Investigate with Claude Code".
2. Paste it into Claude Code, started in the repo root. It downloads the `flake-pkg-*` artifact and opens the suite's package.
3. Without that command (an older comment, or no issue at hand), give it what you have: `/investigate-flaky-test <argument> [suite]`, where the argument is the artifact link or name, the pasted `gh run download ...` line, a run link or run id, a downloaded zip or directory, or just the suite name. For a suite name it searches the recent failed runs on `main` and asks you to confirm the package it found. If a package holds several suites, it asks which one.
4. Review the triage note it writes next to the package (`<suite dir>/triage.md`; for a downloaded package that is a temp dir, and it prints the path), then paste it on the issue. Delete the temp dir when you are done; the skill leaves it in place.
5. If it offers a fix, it only edits the working tree. Review the change and the PR description draft, then commit and open the PR yourself.
6. If it found something `fix-patterns.md` lacks and the cause is confirmed, it proposes a catalog edit as a diff. Accepted edits land in the working tree; commit them with the fix, or on their own.

If the failure is not a flake but a real failure, it says so and names the commit that likely broke the test.

### Learning from merged fixes

`/investigate-flaky-test learn [N]` reads up to N (default 10) flake-fix commits merged to `main` since the watermark in `fix-patterns.md` (`<!-- harvested-through: ... -->`), and proposes new rows, signatures or examples as one diff. On approval it applies the diff and moves the watermark. Run it at the start of flaky duty so the catalog includes fixes your colleagues made.

## Boundaries

- It reads GitHub through `gh`, and only `DACH-NY/canton`: runs, jobs, logs and artifacts, commit statuses and pull requests. It never touches GitHub Issues and never writes to GitHub (no reruns, no comments), whatever your token allows. It may `git fetch` the failing commit.
- It never commits, pushes or opens PRs. You are the author of the PR, so it needs a single approval (`AI_POLICY.md`).
- It never adds `@UnstableTest`, never uses `utils.synchronize_topology()`, and suppresses logs or raises timeouts only with a stated reason.

## Files

| File | Content |
|---|---|
| `SKILL.md` | the workflow the agent follows |
| `fix-patterns.md` | symptom, cause and fix catalog, condensed from the Canton Flaky Tests Guide and past flake fixes. The skill proposes updates to it, applied only with your approval; edit rules are at its top |
| `triage-template.md` | the issue comment and PR description templates |

`/check-flaky-risk` (`.claude/skills/check-flaky-risk/`) also reads `fix-patterns.md` and the guardrails of step 6, to flag flake risks in a change before it is merged. It never edits them.

The package format and the pipeline that produces it are described in `scripts/ci/README.md` ("Investigation package").
