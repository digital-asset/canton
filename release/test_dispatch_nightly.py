"""Tests for release/dispatch_nightly.py."""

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
