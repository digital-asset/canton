#!/usr/bin/env python3
"""Close flaky-test GitHub issues that have not recorded a failure in the last N days."""

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

from todo_refs import has_todo_reference

REPO = "DACH-NY/canton"
DEFAULT_STALE_DAYS = 30
MIN_STALE_DAYS = 7
MAX_STALE_DAYS = 5 * 365
SKIP_LABELS = frozenset({"ignored", "disabled"})
_TRANSIENT_HTTP_CODES = frozenset({"502", "503", "504"})
_RETRY_ATTEMPTS = 3
_RETRY_DELAY_SECONDS = 5

# Inline paginated variant of scripts/list-flaky-test-issues.graphql.
# The original query is kept unchanged since other scripts depend on it.
_QUERY = """
query($after: String) {
  repository(owner: "DACH-NY", name: "canton") {
    milestone(number: 31) {
      issues(first: 100, states: [OPEN], after: $after) {
        pageInfo { hasNextPage endCursor }
        nodes {
          ... on Issue { title number body assignees(first: 10) { nodes { login } } labels(first: 20) { nodes { name } } }
        }
      }
    }
  }
}
"""


def run_gh(*args: str, retries: int = _RETRY_ATTEMPTS) -> subprocess.CompletedProcess:
    result = subprocess.run(["gh", *args], capture_output=True, text=True)
    if result.returncode != 0:
        if retries > 0 and any(c in result.stderr + result.stdout for c in _TRANSIENT_HTTP_CODES):
            print(f"Transient gh error, retrying in {_RETRY_DELAY_SECONDS}s... ({retries} left)")
            time.sleep(_RETRY_DELAY_SECONDS)
            return run_gh(*args, retries=retries - 1)
        raise subprocess.CalledProcessError(
            result.returncode, result.args, result.stdout, result.stderr
        )
    return result


def list_open_flake_issues() -> list[dict]:
    issues: list[dict] = []
    after: str | None = None
    while True:
        args = ["api", "graphql", "-F", f"query={_QUERY}"]
        if after:
            args += ["-F", f"after={after}"]
        result = run_gh(*args)
        payload = json.loads(result.stdout)
        if payload.get("errors"):
            raise RuntimeError(f"GraphQL error: {payload['errors']}")
        milestone = payload["data"]["repository"]["milestone"]
        if milestone is None:
            raise RuntimeError("Milestone not found; check the milestone number in _QUERY.")
        page = milestone["issues"]
        issues.extend(page["nodes"])
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    return issues


def last_flake_date(body: str | None) -> datetime | None:
    if not body:
        return None
    # New table format:  | 2026-03-01 10:23:45 | job | node | build | commit |
    new_fmt = re.findall(r'^\|\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s*\|', body, re.MULTILINE)
    # Old format:        2024-05-10 13:34:53 job:sequential_test node_index:3 url:...
    old_fmt = re.findall(r'^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s+job:', body, re.MULTILINE)
    dates = new_fmt + old_fmt
    if not dates:
        return None
    parsed = [datetime.strptime(d, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc) for d in dates]
    return max(parsed)


def close_issue(
    number: int, last_date: datetime, assignees: list[str], stale_days: int, dry_run: bool
) -> None:
    mention = ""
    if assignees:
        handles = " ".join(f"@{a}" for a in assignees)
        mention = (
            f"({handles}: you are assigned to this issue. "
            f"If you are still investigating, feel free to reopen it.) "
        )
    comment = (
        f"Closing automatically: no flake recorded in the last {stale_days} days "
        f"(last failure: {last_date.date()}). {mention}"
        f"If this test flakes again it will be reopened by the CI system."
    )
    if dry_run:
        print(f"    [dry-run] would close with comment: {comment}")
        if assignees:
            print(f"    [dry-run] would unassign: {', '.join(assignees)}")
        return
    if assignees:
        run_gh(
            "issue",
            "edit",
            str(number),
            "--repo",
            REPO,
            "--remove-assignee",
            ",".join(assignees),
        )
    run_gh(
        "issue",
        "close",
        str(number),
        "--repo",
        REPO,
        "--reason",
        "not planned",
        "--comment",
        comment,
    )


def main(stale_days: int, dry_run: bool) -> None:
    cutoff = datetime.now(tz=timezone.utc) - timedelta(days=stale_days)
    issues = list_open_flake_issues()
    print(f"{len(issues)} open flake issues. Cutoff: {cutoff.date()} ({stale_days} days ago).")

    closed: list[str] = []
    skipped_label: list[str] = []
    skipped_no_date: list[str] = []
    skipped_todo: list[str] = []
    kept_open = 0
    for issue in issues:
        number = issue["number"]
        title = issue["title"]
        labels = {label["name"] for label in issue.get("labels", {}).get("nodes", [])}
        skip_matches = labels & SKIP_LABELS
        if skip_matches:
            print(f"  #{number} {title}: has label(s) {sorted(skip_matches)}, skipping")
            skipped_label.append(f"#{number} {title}")
            continue

        last_date = last_flake_date(issue["body"])

        if last_date is None:
            print(f"  #{number}: no failure date in body, skipping")
            skipped_no_date.append(f"#{number} {title}")
            continue

        age = (datetime.now(tz=timezone.utc) - last_date).days
        if last_date < cutoff:
            if has_todo_reference(number):
                print(
                    f"  #{number} {title}: last flake {last_date.date()} ({age}d ago) → skipping (TODO reference found)"
                )
                skipped_todo.append(f"#{number} {title}")
            else:
                assignees = [a["login"] for a in issue.get("assignees", {}).get("nodes", [])]
                assignee_note = f" (assigned to: {', '.join(assignees)})" if assignees else ""
                print(
                    f"  #{number} {title}: last flake {last_date.date()} ({age}d ago) → closing{assignee_note}"
                )
                close_issue(number, last_date, assignees, stale_days, dry_run)
                closed.append(
                    f"#{number} {title} (last flake {last_date.date()}, {age}d ago){assignee_note}"
                )
        else:
            print(f"  #{number} {title}: last flake {last_date.date()} ({age}d ago) → keeping open")
            kept_open += 1

    action = "Would close" if dry_run else "Closed"
    total_skipped = len(skipped_label) + len(skipped_no_date) + len(skipped_todo)
    print(
        f"\n{action} {len(closed)}/{len(issues)} issues. "
        f"Skipped {total_skipped} (skip label, no date, or active TODO reference). "
        f"Kept open {kept_open}."
    )

    def print_section(header: str, items: list[str]) -> None:
        print(f"\n=== {header} ({len(items)}) ===")
        for item in items or ["(none)"]:
            print(f"  {item}")

    print_section("Would close" if dry_run else "Closed", closed)
    print_section("Skipped: skip label", skipped_label)
    print_section("Skipped: no failure date in body", skipped_no_date)
    print_section("Skipped: active TODO reference", skipped_todo)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stale-days",
        type=int,
        default=DEFAULT_STALE_DAYS,
        help=f"close issues with no failure in this many days, between {MIN_STALE_DAYS} and {MAX_STALE_DAYS} "
        "(default: %(default)s)",
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if not MIN_STALE_DAYS <= args.stale_days <= MAX_STALE_DAYS:
        parser.error(f"--stale-days must be between {MIN_STALE_DAYS} and {MAX_STALE_DAYS}")
    return args


def _issue(number: int, last_flake: datetime) -> dict:
    row = f"| {last_flake:%Y-%m-%d %H:%M:%S} | job | node | build | commit |"
    # Fail here, not in a confusing assertion later, if the table format drifts from the parser.
    assert last_flake_date(row) is not None
    return {
        "title": "T",
        "number": number,
        "body": row,
        "labels": {"nodes": []},
        "assignees": {"nodes": []},
    }


def _run_main(monkeypatch, stale_days: int, days_since_flake: int) -> None:
    last_flake = datetime.now(tz=timezone.utc) - timedelta(days=days_since_flake)
    monkeypatch.setattr(
        sys.modules[__name__], "list_open_flake_issues", lambda: [_issue(1, last_flake)]
    )
    monkeypatch.setattr(sys.modules[__name__], "has_todo_reference", lambda _n: False)

    def no_gh(*_args, **_kwargs):
        raise AssertionError("dry run must not call gh")

    monkeypatch.setattr(sys.modules[__name__], "run_gh", no_gh)
    main(stale_days=stale_days, dry_run=True)


def test_default_is_30_days():
    assert parse_args([]).stale_days == 30


def test_stale_days_flag_is_parsed():
    assert parse_args(["--stale-days", "14"]).stale_days == 14


def test_stale_days_below_minimum_is_rejected():
    # A tiny threshold would mass-close issues that are still flaking.
    import pytest

    with pytest.raises(SystemExit):
        parse_args(["--stale-days", str(MIN_STALE_DAYS - 1)])


def test_stale_days_above_maximum_is_rejected():
    # A huge value can overflow timedelta and is never a real threshold.
    import pytest

    with pytest.raises(SystemExit):
        parse_args(["--stale-days", str(MAX_STALE_DAYS + 1)])


def test_non_integer_stale_days_is_rejected():
    import pytest

    with pytest.raises(SystemExit):
        parse_args(["--stale-days", "7.5"])


def test_cutoff_follows_stale_days(monkeypatch, capsys):
    # Last flake 20 days ago: stale at a 14 day threshold, still active at 30.
    _run_main(monkeypatch, stale_days=14, days_since_flake=20)
    assert "Would close 1/1" in capsys.readouterr().out
    _run_main(monkeypatch, stale_days=30, days_since_flake=20)
    assert "Would close 0/1" in capsys.readouterr().out


def test_closing_comment_states_the_threshold_used(monkeypatch, capsys):
    _run_main(monkeypatch, stale_days=14, days_since_flake=20)
    assert "no flake recorded in the last 14 days" in capsys.readouterr().out


if __name__ == "__main__":
    args = parse_args()
    main(stale_days=args.stale_days, dry_run=args.dry_run)
