#!/usr/bin/env python3
"""Dispatch canton_nightly.yml for main and every supported release line.

The release lines come from release/supported-release-lines.txt; individual lines
can be skipped without changing the manifest. Each ref is dispatched independently,
so one failure does not skip the rest, and the script exits non-zero if any dispatch failed.

With --skip-unchanged, a ref whose head commit already had a green full nightly, or MAX_RED_RUNS
red ones, dispatches only the jobs in SKIPPED_NIGHTLY_JOBS. More reruns add cost and flaky noise.
"""

import argparse
import json
import subprocess
import sys
from collections.abc import Collection
from functools import partial
from pathlib import Path

from update_dependabot import DEFAULT_MANIFEST, parse_manifest

WORKFLOW_FILE = "canton_nightly.yml"
# The run title of a full nightly. canton_nightly.yml appends the jobs input to it for partial runs.
FULL_NIGHTLY_TITLE = "Canton Nightly Workflow"
# Runs even when the commit is unchanged.
SKIPPED_NIGHTLY_JOBS = "blackduck"
# Only these conclusions count as a nightly that ran. A cancelled run must be retried.
RAN_CONCLUSIONS = ("success", "failure")
# A red commit gets one more try, so one flaky failure does not keep a quiet line red.
MAX_RED_RUNS = 2


def nightly_refs(manifest_text: str, skip_release_lines: Collection[str] = ()) -> list[str]:
    return ["main"] + [
        f"release-line-{v}" for v in parse_manifest(manifest_text) if v not in skip_release_lines
    ]


def dispatch(repo: str, ref: str, jobs: str = "") -> None:
    jobs_args = ["-f", f"jobs={jobs}"] if jobs else []
    subprocess.run(
        [
            "gh",
            "workflow",
            "run",
            WORKFLOW_FILE,
            "--repo",
            repo,
            *jobs_args,
            "--ref",
            ref,
        ],
        check=True,
    )


def gh_output(*args: str) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


def previous_nightly_url(repo: str, ref: str) -> str | None:
    """URL of the last full nightly on the head commit of ref, if the commit needs no more runs."""
    head = gh_output("api", f"repos/{repo}/commits/{ref}", "--jq", ".sha").strip()
    runs = json.loads(
        gh_output(
            "run", "list", "--repo", repo, "--workflow", WORKFLOW_FILE, "--commit", head,
            "--status", "completed", "--json", "displayTitle,conclusion,url",
        )
    )  # fmt: skip
    ran = [
        run
        for run in runs
        if run["displayTitle"] == FULL_NIGHTLY_TITLE and run["conclusion"] in RAN_CONCLUSIONS
    ]
    if any(run["conclusion"] == "success" for run in ran) or len(ran) >= MAX_RED_RUNS:
        return ran[0]["url"]
    return None


def dispatch_all(
    repo: str, refs: list[str], dispatch=dispatch, previous_run=lambda repo, ref: None
) -> list[str]:
    """Dispatch every ref, return the refs that failed."""
    failed = []
    for ref in refs:
        try:
            try:
                url = previous_run(repo, ref)
            except Exception as err:
                # Fail safe: whatever breaks the lookup, run the full nightly and the other refs.
                print(
                    f"::warning::Lookup of the last nightly on {ref} failed ({err!r}), running all jobs"
                )
                url = None
            if url:
                print(
                    f"Commit unchanged on {ref}, same as {url}. Dispatching {SKIPPED_NIGHTLY_JOBS} only"
                )
                dispatch(repo, ref, jobs=SKIPPED_NIGHTLY_JOBS)
            else:
                dispatch(repo, ref)
            print(f"Dispatched {WORKFLOW_FILE} on {ref}")
        except subprocess.CalledProcessError:
            print(f"::error::Dispatching {WORKFLOW_FILE} on {ref} failed")
            failed.append(ref)
    return failed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, help="owner/name of the repository")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument(
        "--jobs",
        default="",
        help="comma-separated job ids for the jobs input, empty runs all",
    )
    parser.add_argument(
        "--skip-unchanged",
        action="store_true",
        help=f"for a ref with an unchanged commit, dispatch only {SKIPPED_NIGHTLY_JOBS}",
    )
    parser.add_argument(
        "--skip-release-lines",
        action="store_true",
        help="dispatch main only, skip the release lines",
    )
    parser.add_argument(
        "--skip-release-line",
        action="append",
        default=[],
        metavar="MAJOR.MINOR",
        help="skip a specific release line; may be supplied multiple times",
    )
    args = parser.parse_args(argv)
    if args.skip_unchanged and args.jobs:
        parser.error("--skip-unchanged cannot be combined with --jobs")

    try:
        skipped = parse_manifest("\n".join(args.skip_release_line))
    except SystemExit as err:
        parser.error(str(err.code))

    try:
        refs = (
            ["main"]
            if args.skip_release_lines
            else nightly_refs(args.manifest.read_text(), skipped)
        )
        manifest_ok = True
    except SystemExit as err:
        # parse_manifest exits on a bad entry. Still run main's nightly.
        print(f"::error::{err.code}")
        refs, manifest_ok = ["main"], False
    source = "--skip-release-lines" if args.skip_release_lines else args.manifest.name
    print(f"Refs from {source}: {', '.join(refs)}")
    previous_run = previous_nightly_url if args.skip_unchanged else lambda repo, ref: None
    if (
        dispatch_all(args.repo, refs, partial(dispatch, jobs=args.jobs), previous_run)
        or not manifest_ok
    ):
        sys.exit(1)


if __name__ == "__main__":
    main()
