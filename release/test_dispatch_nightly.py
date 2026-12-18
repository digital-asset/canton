"""Tests for release/dispatch_nightly.py."""

import json
import subprocess

import pytest

import dispatch_nightly as dn


def test_refs_are_main_plus_supported_lines_only():
    # Ramped-down lines are absent from the manifest, so they must not get a nightly.
    manifest = "# comment\n3.8\n\n3.7  # trailing comment\n"
    assert dn.nightly_refs(manifest) == ["main", "release-line-3.7", "release-line-3.8"]


def test_real_manifest_parses():
    # A bad entry would cancel every release-line nightly.
    assert dn.nightly_refs(dn.DEFAULT_MANIFEST.read_text())[0] == "main"


def test_bad_manifest_still_dispatches_main_and_fails(tmp_path, monkeypatch):
    # A typo in the release-line list must not cost main its nightly, but must stay visible.
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.7\nrelease-line-3.8\n")
    dispatched = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: dispatched.append(cmd[-1]))
    with pytest.raises(SystemExit) as exit_info:
        dn.main(["--repo", "o/r", "--manifest", str(manifest)])
    assert dispatched == ["main"]
    assert exit_info.value.code == 1


def test_one_failing_ref_does_not_skip_the_rest():
    dispatched = []

    def dispatch(repo, ref):
        if ref == "release-line-3.7":
            raise subprocess.CalledProcessError(1, "gh")
        dispatched.append(ref)

    failed = dn.dispatch_all("o/r", ["main", "release-line-3.7", "release-line-3.8"], dispatch)
    assert dispatched == ["main", "release-line-3.8"]
    assert failed == ["release-line-3.7"]


def test_failed_dispatch_turns_the_scheduler_red(tmp_path, monkeypatch):
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.7\n")

    def run(cmd, check):
        if "release-line-3.7" in cmd:
            raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(dn.subprocess, "run", run)
    with pytest.raises(SystemExit) as exit_info:
        dn.main(["--repo", "o/r", "--manifest", str(manifest)])
    assert exit_info.value.code == 1


def test_jobs_are_passed_as_the_jobs_input_before_the_ref(monkeypatch):
    cmds = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: cmds.append(cmd))
    dn.dispatch("o/r", "main", "a,b")
    dn.dispatch("o/r", "main")
    assert cmds[0][-4:] == ["-f", "jobs=a,b", "--ref", "main"]
    assert "-f" not in cmds[1]


def test_skip_release_lines_skips_the_release_lines(tmp_path, monkeypatch):
    # The weekly CILR job exists on main only, release lines would reject the unknown job id.
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.7\n3.8\n")
    dispatched = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: dispatched.append(cmd[-1]))
    dn.main(["--repo", "o/r", "--manifest", str(manifest), "--skip-release-lines"])
    assert dispatched == ["main"]


def test_skip_specific_release_line_keeps_other_refs_and_jobs(tmp_path, monkeypatch):
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.7\n3.8\n")
    commands = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: commands.append(cmd))
    dn.main(
        [
            "--repo",
            "o/r",
            "--manifest",
            str(manifest),
            "--skip-release-line",
            "3.7",
            "--jobs",
            "weekly",
        ]
    )
    assert [cmd[-1] for cmd in commands] == ["main", "release-line-3.8"]
    assert all(cmd[-4:-2] == ["-f", "jobs=weekly"] for cmd in commands)


def test_skip_multiple_specific_release_lines(tmp_path, monkeypatch):
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.7\n3.8\n3.9\n")
    commands = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: commands.append(cmd))
    dn.main(
        [
            "--repo",
            "o/r",
            "--manifest",
            str(manifest),
            "--skip-release-line",
            "3.7",
            "--skip-release-line",
            "3.8",
        ]
    )
    assert [cmd[-1] for cmd in commands] == ["main", "release-line-3.9"]


def test_invalid_skipped_release_line_fails_without_dispatch(tmp_path, monkeypatch):
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.7\n3.8\n")
    commands = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: commands.append(cmd))
    with pytest.raises(SystemExit) as exit_info:
        dn.main(["--repo", "o/r", "--manifest", str(manifest), "--skip-release-line", "3-7"])
    assert exit_info.value.code == 2
    assert commands == []


def fake_gh(head, runs, calls=None):
    """A fake gh: the commits API returns head, run list returns runs."""

    def gh(*args):
        if calls is not None:
            calls.append(args)
        return head if args[0] == "api" else json.dumps(runs)

    return gh


def nightly_run(title=dn.FULL_NIGHTLY_TITLE, conclusion="failure"):
    return {"displayTitle": title, "conclusion": conclusion, "url": "u"}


def test_full_nightly_title_matches_the_workflow_name():
    # A rename of the workflow would make every lookup miss and silently end the savings.
    workflow = dn.Path(__file__).parent.parent / ".github" / "workflows" / dn.WORKFLOW_FILE
    assert workflow.read_text().splitlines()[0] == f"name: {dn.FULL_NIGHTLY_TITLE}"


def test_lookup_is_scoped_to_the_head_commit(monkeypatch):
    # Without --commit, many newer runs on the branch would push the match out of the page.
    calls = []
    monkeypatch.setattr(dn, "gh_output", fake_gh("abc", [nightly_run()], calls))
    dn.previous_nightly_url("o/r", "main")
    run_list = calls[1]
    assert run_list[run_list.index("--commit") + 1] == "abc"


def test_skip_unchanged_with_jobs_is_rejected(monkeypatch):
    # Skipping would replace the requested jobs with blackduck.
    commands = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: commands.append(cmd))
    with pytest.raises(SystemExit) as exit_info:
        dn.main(["--repo", "o/r", "--skip-unchanged", "--jobs", "a"])
    assert exit_info.value.code == 2
    assert commands == []


def test_any_lookup_error_still_dispatches_every_ref():
    # gh missing or odd JSON must not stop the other refs from getting their nightly.
    dispatched = []

    def previous_run(repo, ref):
        raise OSError("gh not found") if ref == "main" else TypeError("null")

    dn.dispatch_all(
        "o/r",
        ["main", "release-line-3.8"],
        lambda repo, ref, jobs="": dispatched.append(ref),
        previous_run,
    )
    assert dispatched == ["main", "release-line-3.8"]


@pytest.mark.parametrize(
    "runs",
    [
        [nightly_run(conclusion="success")],
        # A red commit gets one retry, so only the second red run ends the reruns.
        [nightly_run(), nightly_run()],
        [nightly_run(), nightly_run(conclusion="success")],
    ],
)
def test_commit_that_needs_no_more_runs_is_found(monkeypatch, runs):
    monkeypatch.setattr(dn, "gh_output", fake_gh("abc", runs))
    assert dn.previous_nightly_url("o/r", "main") == "u"


@pytest.mark.parametrize(
    "runs",
    [
        # One flaky red run must not keep a quiet release line red until the next commit.
        [nightly_run()],
        [nightly_run(conclusion="cancelled")],
        # A cancelled run is not a try, so one red run plus a cancelled run still gets a retry.
        [nightly_run(), nightly_run(conclusion="cancelled")],
        # A blackduck-only run on the same commit must not hide the missing full nightly.
        [nightly_run(title=dn.FULL_NIGHTLY_TITLE + " (blackduck)")],
        [nightly_run(), nightly_run(title=dn.FULL_NIGHTLY_TITLE + " (blackduck)")],
    ],
)
def test_commit_that_needs_another_run_is_not_found(monkeypatch, runs):
    monkeypatch.setattr(dn, "gh_output", fake_gh("abc", runs))
    assert dn.previous_nightly_url("o/r", "main") is None


def test_unchanged_ref_dispatches_only_blackduck_and_changed_ref_dispatches_all():
    dispatched = []
    dn.dispatch_all(
        "o/r",
        ["main", "release-line-3.8"],
        lambda repo, ref, jobs="": dispatched.append((ref, jobs)),
        lambda repo, ref: "u" if ref == "main" else None,
    )
    assert dispatched == [("main", "blackduck"), ("release-line-3.8", "")]


def test_failed_lookup_runs_the_full_nightly():
    # Fail safe: a broken gh call must not cost a ref its nightly.
    dispatched = []

    def previous_run(repo, ref):
        raise subprocess.CalledProcessError(1, "gh")

    dn.dispatch_all(
        "o/r", ["main"], lambda repo, ref, jobs="": dispatched.append(jobs), previous_run
    )
    assert dispatched == [""]


def test_lookup_only_runs_with_skip_unchanged(tmp_path, monkeypatch):
    manifest = tmp_path / "lines.txt"
    manifest.write_text("3.8\n")
    monkeypatch.setattr(dn, "gh_output", fake_gh("abc", [nightly_run(conclusion="success")]))
    commands = []
    monkeypatch.setattr(dn.subprocess, "run", lambda cmd, check: commands.append(cmd))
    dn.main(["--repo", "o/r", "--manifest", str(manifest)])
    dn.main(["--repo", "o/r", "--manifest", str(manifest), "--skip-unchanged"])
    assert ["-f" in cmd for cmd in commands] == [False, False, True, True]
