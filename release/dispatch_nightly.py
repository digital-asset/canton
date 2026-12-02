#!/usr/bin/env python3
"""Dispatch canton_nightly.yml for main and every supported release line.

The release lines come from release/supported-release-lines.txt; individual lines
can be skipped without changing the manifest. Each ref is dispatched independently,
so one failure does not skip the rest, and the script exits non-zero if any dispatch failed.
"""

import argparse
import subprocess
import sys
from collections.abc import Collection
from functools import partial
from pathlib import Path

from update_dependabot import DEFAULT_MANIFEST, parse_manifest

WORKFLOW_FILE = "canton_nightly.yml"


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


def dispatch_all(repo: str, refs: list[str], dispatch=dispatch) -> list[str]:
    """Dispatch every ref, return the refs that failed."""
    failed = []
    for ref in refs:
        try:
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
    if dispatch_all(args.repo, refs, partial(dispatch, jobs=args.jobs)) or not manifest_ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
