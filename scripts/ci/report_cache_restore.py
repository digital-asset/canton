#!/usr/bin/env python3
"""Report how the compile, Ivy and sbt cache restores went, as the Datadog count metric
canton.ci.cache_restore.

Called by .github/actions/build/restore_compile_sbt_caches after the restores. Each run sends
one point per cache, tagged with the outcome:

  exact    the primary key matched. Expected in jobs that run after Compile in the same run,
           because the compile cache key contains the commit SHA.
  partial  a restore key matched: an older cache of this branch or of the base branch.
           The usual outcome for the Compile job on PRs.
           For Ivy and sbt, partial is the usual, complete hit. Their keys contain the build hash
           and the commit SHA, and save_sbt_cache saves a new cache only when the build hash
           changes, so the primary key rarely matches. Every restore key contains the current
           build hash, so the restored cache has the same dependencies.
  miss     nothing matched; the job compiles or resolves from scratch. For Ivy and sbt, no cache
           exists for the current build hash: the dependencies changed.
  skipped  the restore did not run. The Compile job reports this on force-recompile branches
           (.ci/branches_to_be_fully_recompiled_in_ci.txt: main, release-line-*), where it
           rebuilds cold, so main and nightly runs show skipped rather than partial for it.

The job tag is CANTON_CI_JOB_NAME when the job sets it, else GITHUB_JOB. Several nightly jobs
call the same reusable workflow, whose inner job id (e.g. test) would merge them into one.

Tags stay low-cardinality (no SHA, run id or URL), so the metric stays cheap. The repo tag
keeps the private and the public repository apart.
Skips silently when DATADOG_API_KEY is not set, e.g. on forks. Uses the standard library only,
so it runs with any python3, outside the Nix shell, and sends all points in one request.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

METRIC = "canton.ci.cache_restore"
CACHES = ("compile", "ivy", "sbt")


def outcome(hit: str, matched_key: str, restored: bool = True) -> str:
    """Classifies one restore from the actions/cache outputs (strings, "" when unset)."""
    if not restored:
        return "skipped"
    if hit == "true":
        return "exact"
    if matched_key:
        return "partial"
    return "miss"


def branch_kind(event: str, ref_name: str) -> str:
    if event in ("pull_request", "pull_request_target"):
        return "pr"
    if event == "merge_group":
        return "merge-queue"
    if ref_name == "main":
        return "main"
    if ref_name.startswith("release-line-"):
        return "release-line"
    return "other"


def points(env: dict) -> list[tuple[str, list[str]]]:
    """(metric, tags) for each cache, read from the environment the action sets."""
    common = [
        f"repo:{env.get('GITHUB_REPOSITORY', '')}",
        f"workflow:{env.get('GITHUB_WORKFLOW', '')}",
        f"job:{env.get('CANTON_CI_JOB_NAME') or env.get('GITHUB_JOB', '')}",
        f"event:{env.get('GITHUB_EVENT_NAME', '')}",
        f"branch_kind:{branch_kind(env.get('GITHUB_EVENT_NAME', ''), env.get('GITHUB_REF_NAME', ''))}",
    ]
    result = []
    for cache in CACHES:
        prefix = cache.upper()
        restored = cache != "compile" or env.get("COMPILE_NETWORK_RESTORE") == "true"
        result.append(
            (
                METRIC,
                [
                    f"cache:{cache}",
                    f"outcome:{outcome(env.get(f'{prefix}_HIT', ''), env.get(f'{prefix}_MATCHED_KEY', ''), restored)}",
                    *common,
                ],
            )
        )
    return result


def series_request(to_send: list[tuple[str, list[str]]], now: int) -> dict:
    """Body for POST /api/v2/series: one count of 1 per point. Type 1 is count."""
    return {
        "series": [
            {
                "metric": metric,
                "type": 1,
                "interval": 10,
                "points": [{"timestamp": now, "value": 1}],
                "tags": tags,
            }
            for metric, tags in to_send
        ]
    }


def main() -> int:
    api_key = os.environ.get("DATADOG_API_KEY", "").strip()
    to_send = points(dict(os.environ))
    for metric, tags in to_send:
        print(f"{metric} +1 {' '.join(tags)}")
    if not api_key:
        print("DATADOG_API_KEY is not set, not sending.")
        return 0

    req = urllib.request.Request(
        "https://api.datadoghq.com/api/v2/series",
        data=json.dumps(series_request(to_send, int(time.time()))).encode(),
        headers={"DD-API-KEY": api_key, "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            print(f"Datadog answered {resp.status}.")
    except urllib.error.HTTPError as e:
        # failure-surfaced: printed and exit 1; the step is continue-on-error, so the job goes on
        print(f"Datadog rejected the points: HTTP {e.code} {e.read()[:500]!r}", file=sys.stderr)
        return 1
    return 0


def test_outcome():
    assert outcome("true", "compile-os=Linux-...-sha=abc") == "exact"
    assert outcome("false", "compile-os=Linux-...-sha=old") == "partial"
    assert outcome("", "compile-os=Linux-...-sha=old") == "partial"
    assert outcome("false", "") == "miss"
    assert outcome("", "") == "miss"
    assert outcome("", "", restored=False) == "skipped"


def test_branch_kind():
    assert branch_kind("pull_request", "39265/merge") == "pr"
    assert branch_kind("merge_group", "gh-readonly-queue/main/pr-1-abc") == "merge-queue"
    assert branch_kind("push", "main") == "main"
    assert branch_kind("workflow_dispatch", "release-line-3.8") == "release-line"
    assert branch_kind("push", "some-branch") == "other"


def test_points_cover_every_cache_with_low_cardinality_tags():
    env = {
        "GITHUB_REPOSITORY": "DACH-NY/canton",
        "GITHUB_WORKFLOW": "Canton Build Required",
        "GITHUB_JOB": "compile",
        "GITHUB_EVENT_NAME": "push",
        "GITHUB_REF_NAME": "main",
        "GITHUB_SHA": "deadbeef",
        "GITHUB_RUN_ID": "123",
        "COMPILE_NETWORK_RESTORE": "true",
        "COMPILE_HIT": "false",
        "COMPILE_MATCHED_KEY": "compile-os=Linux-branch=x-hash=h-sha=old",
        "IVY_HIT": "true",
        "IVY_MATCHED_KEY": "sbt-ivy-os=Linux-branch=x-hash=h-sha=deadbeef",
        "SBT_HIT": "",
        "SBT_MATCHED_KEY": "",
    }
    by_cache = {tags[0]: tags for _, tags in points(env)}
    assert set(by_cache) == {"cache:compile", "cache:ivy", "cache:sbt"}
    assert "outcome:partial" in by_cache["cache:compile"]
    assert "outcome:exact" in by_cache["cache:ivy"]
    assert "outcome:miss" in by_cache["cache:sbt"]
    assert "branch_kind:main" in by_cache["cache:compile"]
    assert "repo:DACH-NY/canton" in by_cache["cache:compile"]
    all_tags = " ".join(t for _, tags in points(env) for t in tags)
    assert "deadbeef" not in all_tags and "123" not in all_tags
    assert "job:compile" in by_cache["cache:compile"]


def test_job_tag_prefers_the_logical_job_name():
    env = {"GITHUB_JOB": "test", "CANTON_CI_JOB_NAME": "test_postgres"}
    assert all("job:test_postgres" in tags for _, tags in points(env))
    # Workflows that pass an empty job_name fall back to the job id.
    env["CANTON_CI_JOB_NAME"] = ""
    assert all("job:test" in tags for _, tags in points(env))


def test_series_request_sends_every_point_as_a_count():
    body = series_request(points({"GITHUB_JOB": "compile"}), 1_800_000_000)
    assert [s["metric"] for s in body["series"]] == [METRIC] * 3
    assert all(
        s["type"] == 1 and s["points"] == [{"timestamp": 1_800_000_000, "value": 1}]
        for s in body["series"]
    )
    assert body["series"][0]["tags"][0] == "cache:compile"


def test_skipped_compile_restore():
    by_cache = {tags[0]: tags for _, tags in points({"COMPILE_NETWORK_RESTORE": "false"})}
    assert "outcome:skipped" in by_cache["cache:compile"]
    # Ivy and sbt restores always run, so missing outputs mean a miss, not a skip.
    assert "outcome:miss" in by_cache["cache:ivy"]


if __name__ == "__main__":
    sys.exit(main())
