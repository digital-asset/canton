"""Tests for check_manual_workflows_report_status.py.

The guard exists so a new manual workflow cannot be left out of the PR status listener.
Each test names a way a workflow could silently stop being reported.
"""

import check_manual_workflows_report_status as guard


def _manual(tmp_path, *names):
    for i, name in enumerate(names):
        (tmp_path / f"manual_{i}.yml").write_text(f"name: {name}\non:\n  workflow_dispatch:\n")


def _listener(workflows, types=("requested", "completed")):
    # PyYAML parses the key `on` as True, so the test builds the dict the same way.
    return {True: {"workflow_run": {"workflows": list(workflows), "types": list(types)}}}


def test_listener_that_covers_every_manual_workflow_passes(tmp_path):
    _manual(tmp_path, "Manual A", "Manual B")
    assert guard.check(_listener(["Manual A", "Manual B"]), tmp_path) == []


def test_new_manual_workflow_missing_from_listener_is_never_reported(tmp_path):
    _manual(tmp_path, "Manual A", "Manual New")
    problems = guard.check(_listener(["Manual A"]), tmp_path)
    assert len(problems) == 1 and "Manual New" in problems[0]


def test_renamed_workflow_leaves_a_dead_entry_in_the_listener(tmp_path):
    _manual(tmp_path, "Manual Renamed")
    problems = guard.check(_listener(["Manual Old"]), tmp_path)
    assert any("Manual Renamed" in p for p in problems)
    assert any("Manual Old" in p for p in problems)


def test_two_workflows_with_one_name_would_share_one_status(tmp_path):
    _manual(tmp_path, "Manual A", "Manual A")
    problems = guard.check(_listener(["Manual A"]), tmp_path)
    assert len(problems) == 1 and "share one status" in problems[0]


def test_listener_without_requested_never_shows_a_pending_status(tmp_path):
    _manual(tmp_path, "Manual A")
    problems = guard.check(_listener(["Manual A"], types=["completed"]), tmp_path)
    assert any("requested" in p for p in problems)


def test_listener_without_completed_never_shows_a_result(tmp_path):
    _manual(tmp_path, "Manual A")
    problems = guard.check(_listener(["Manual A"], types=["requested"]), tmp_path)
    assert any("completed" in p for p in problems)


def test_repo_workflows_are_all_reported():
    assert guard.main() == 0
