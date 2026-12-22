import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class DamlUpgradePrTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "scripts/ci").mkdir(parents=True)
        (self.root / "project/project").mkdir(parents=True)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        for path in ("scripts/daml.sh", "scripts/ci/common.sh", "scripts/ci/daml_upgrade_pr.sh"):
            shutil.copy(ROOT / path, self.root / path)
        (self.root / "project/project/DamlVersions.scala").write_text(
            'val version = "3.9.0-snapshot.1.vabc"\nval dpm_registry = "test-registry"\n'
        )
        (self.root / "version.sbt").write_text(
            'ThisBuild / version := sys.env.getOrElse("RELEASE_SUFFIX", "3.9.0-SNAPSHOT")\n'
        )
        self.output = self.root / "output"
        self.output.touch()
        self.trace = self.root / "trace"
        self.write_command(
            "git",
            r"""
echo "git $*" >> "$TRACE"
if [[ "$1" == "--no-pager" ]]; then shift; fi
case "$1" in
  ls-remote)
    if [[ "$LS_REMOTE_FAIL" == "true" ]]; then exit 1; fi
    branch="${4#refs/heads/}"
    if [[ "$branch" == "$EXISTING_BRANCH" || "$branch" == "$OTHER_EXISTING_BRANCH" ]] || [[ -f "$MOCK_STATE_DIR/pushed-$branch" ]]; then
      echo "hash refs/heads/$branch"
    fi
    ;;
  diff-index) exit 1 ;;
  clone) mkdir -p "${@: -1}" ;;
  log) if [[ "$LOG_FAIL" == "true" ]]; then exit 1; fi; echo "abc123 Author: change" ;;
  push) touch "$MOCK_STATE_DIR/pushed-$3" ;;
  rev-parse) echo "fallback-branch" ;;
esac
""",
        )
        self.write_command(
            "gh",
            r"""
echo "gh $*" >> "$TRACE"
if [[ "$GH_FAIL" == "true" ]]; then exit 1; fi
case "$1" in
  repo) echo "example/canton" ;;
  api)
    if [[ "$GH_REPO" != "example/canton" ]]; then exit 1; fi
    if [[ "$GH_API_FAIL" == "true" ]]; then exit 1; fi
    if [[ " $* " == *" head=example:$PR_BRANCH "* && " $* " == *" base=$PR_BASE "* && ( " $* " == *" state=all "* || " $* " == *" state=$PR_STATE "* ) ]]; then
      echo "https://github.com/example/canton/pull/42"
    fi
    ;;
  *) exit 1 ;;
esac
""",
        )
        self.write_command(
            "hub",
            r"""
echo "hub $*" >> "$TRACE"
if [[ "$HUB_FAIL" == "true" ]]; then exit 1; fi
if [[ "$HUB_EMPTY" == "true" ]]; then exit 0; fi
echo "https://github.com/example/canton/pull/42"
""",
        )
        self.write_command("dpm", 'echo "3.9.0-snapshot.2.vdef"\n')
        self.write_command("amm", 'echo "$COMPARISON_RESULT"\n')
        self.write_command(
            "mktemp",
            r"""
directory=$("$REAL_MKTEMP" "$@") || exit $?
echo "mktemp $directory" >> "$TRACE"
echo "$directory"
""",
        )
        self.write_command(
            "sed",
            r"""
if [[ "$1" == "-i" ]]; then exit 0; fi
exec /usr/bin/sed "$@"
""",
        )

    def write_command(self, name, body):
        path = self.bin / name
        path.write_text("#!/usr/bin/env bash\n" + body)
        path.chmod(0o755)

    def run_upgrade(self, **overrides):
        env = {
            **os.environ,
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "TRACE": str(self.trace),
            "RUNNER_TEMP": str(self.root),
            "MOCK_STATE_DIR": str(self.root),
            "REAL_MKTEMP": shutil.which("mktemp"),
            "EXISTING_BRANCH": "",
            "OTHER_EXISTING_BRANCH": "",
            "PR_BRANCH": "",
            "PR_BASE": "",
            "PR_STATE": "open",
            "GH_FAIL": "false",
            "GH_API_FAIL": "false",
            "LS_REMOTE_FAIL": "false",
            "LOG_FAIL": "false",
            "HUB_FAIL": "false",
            "HUB_EMPTY": "false",
            "COMPARISON_RESULT": "1",
            "GITHUB_ACTIONS": "true",
            "GITHUB_OUTPUT": str(self.output),
            "BASE_BRANCH": "release-line-3.9",
        }
        env.update(overrides)
        return subprocess.run(
            ["bash", "scripts/ci/daml_upgrade_pr.sh"],
            cwd=self.root,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )

    def assert_temp_dir_cleaned(self, parent):
        directories = [
            Path(line.removeprefix("mktemp "))
            for line in self.trace.read_text().splitlines()
            if line.startswith("mktemp ")
        ]
        self.assertEqual(len(directories), 1)
        self.assertEqual(directories[0].parent.resolve(), parent.resolve())
        self.assertFalse(directories[0].exists())

    def test_creates_pr_and_exports_github_outputs(self):
        result = self.run_upgrade()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            self.output.read_text().splitlines(),
            [
                "pr_url=https://github.com/example/canton/pull/42",
                "from_version=3.9.0-snapshot.1.vabc",
                "to_version=3.9.0-snapshot.2.vdef",
            ],
        )
        trace = self.trace.read_text()
        self.assertIn(
            "git push origin upstream-upgrade-release-line-3.9-3.9.0-snapshot.2.vdef", trace
        )
        self.assertLess(trace.index("git --no-pager log"), trace.index("git push"))
        self.assertIn("hub pull-request --base release-line-3.9", trace)
        self.assert_temp_dir_cleaned(self.root)

    def test_uses_tmpdir_when_runner_temp_is_unset(self):
        fallback = self.root / "fallback"
        fallback.mkdir()
        result = self.run_upgrade(RUNNER_TEMP="", TMPDIR=str(fallback))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_temp_dir_cleaned(fallback)

    def test_existing_branch_with_matching_pr_does_not_create_pr(self):
        for branch in (
            "upstream-upgrade-3.9.0-snapshot.2.vdef",
            "upstream-upgrade-release-line-3.9-3.9.0-snapshot.2.vdef",
        ):
            for gha, pr_state in (
                ("true", "open"),
                ("true", "closed"),
                ("false", "open"),
                ("false", "closed"),
            ):
                with self.subTest(branch=branch, gha=gha, pr_state=pr_state):
                    self.trace.write_text("")
                    result = self.run_upgrade(
                        EXISTING_BRANCH=branch,
                        PR_BRANCH=branch,
                        PR_BASE="release-line-3.9",
                        PR_STATE=pr_state,
                        GITHUB_ACTIONS=gha,
                        BASH_ENV=str(self.output),
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("Daml upgrade PR found; skipping:", result.stderr)
                    self.assertEqual(self.output.read_text(), "")
                    trace = self.trace.read_text()
                    self.assertNotIn("hub ", trace)
                    self.assertEqual(trace.count("gh api "), 1)
                    self.assertIn("state=all", trace)
                    self.assertIn("per_page=1", trace)

    def test_legacy_branch_without_matching_pr_creates_base_specific_pr(self):
        legacy = "upstream-upgrade-3.9.0-snapshot.2.vdef"
        branch = "upstream-upgrade-release-line-3.9-3.9.0-snapshot.2.vdef"
        for gha in ("true", "false"):
            for pr_base, pr_state in (("main", "open"), ("main", "closed"), ("", "open")):
                with self.subTest(gha=gha, pr_base=pr_base, pr_state=pr_state):
                    (self.root / f"pushed-{branch}").unlink(missing_ok=True)
                    self.trace.write_text("")
                    self.output.write_text("")
                    result = self.run_upgrade(
                        EXISTING_BRANCH=legacy,
                        PR_BRANCH=legacy if pr_base else "",
                        PR_BASE=pr_base,
                        PR_STATE=pr_state,
                        GITHUB_ACTIONS=gha,
                        BASH_ENV=str(self.output),
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("No PR for legacy branch", result.stderr)
                    trace = self.trace.read_text()
                    self.assertIn(f"git push origin {branch}", trace)
                    self.assertIn("hub pull-request --base release-line-3.9", trace)

    def test_existing_base_specific_branch_without_matching_pr_fails(self):
        legacy = "upstream-upgrade-3.9.0-snapshot.2.vdef"
        branch = "upstream-upgrade-release-line-3.9-3.9.0-snapshot.2.vdef"
        for gha in ("true", "false"):
            for pr_state in ("open", "closed"):
                with self.subTest(gha=gha, pr_state=pr_state):
                    result = self.run_upgrade(
                        EXISTING_BRANCH=legacy,
                        OTHER_EXISTING_BRANCH=branch,
                        PR_BRANCH=legacy,
                        PR_BASE="main",
                        PR_STATE=pr_state,
                        GITHUB_ACTIONS=gha,
                        BASH_ENV=str(self.output),
                    )
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(
                        f"Branch {branch} exists without a PR targeting release-line-3.9",
                        result.stderr,
                    )
                    self.assertEqual(self.output.read_text(), "")
                    self.assertNotIn("hub ", self.trace.read_text())

    def test_legacy_branch_without_matching_pr_checks_base_specific_pr(self):
        legacy = "upstream-upgrade-3.9.0-snapshot.2.vdef"
        branch = "upstream-upgrade-release-line-3.9-3.9.0-snapshot.2.vdef"
        for gha in ("true", "false"):
            for pr_state in ("open", "closed"):
                with self.subTest(gha=gha, pr_state=pr_state):
                    self.trace.write_text("")
                    result = self.run_upgrade(
                        EXISTING_BRANCH=legacy,
                        OTHER_EXISTING_BRANCH=branch,
                        PR_BRANCH=branch,
                        PR_BASE="release-line-3.9",
                        PR_STATE=pr_state,
                        GITHUB_ACTIONS=gha,
                        BASH_ENV=str(self.output),
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("No PR for legacy branch", result.stderr)
                    self.assertIn("Daml upgrade PR found; skipping:", result.stderr)
                    self.assertEqual(self.output.read_text(), "")
                    self.assertNotIn("hub ", self.trace.read_text())

    def test_main_and_release_line_use_distinct_branch_names(self):
        for base in ("main", "release-line-3.9"):
            with self.subTest(base=base):
                result = self.run_upgrade(BASE_BRANCH=base)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(
                    f"git push origin upstream-upgrade-{base}-3.9.0-snapshot.2.vdef",
                    self.trace.read_text(),
                )

    def test_failed_pr_creation_followed_by_retry_fails_with_existing_branch(self):
        for gha in ("true", "false"):
            with self.subTest(gha=gha):
                pushed = (
                    self.root / "pushed-upstream-upgrade-release-line-3.9-3.9.0-snapshot.2.vdef"
                )
                pushed.unlink(missing_ok=True)
                result = self.run_upgrade(
                    HUB_FAIL="true", GITHUB_ACTIONS=gha, BASH_ENV=str(self.output)
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertTrue(pushed.exists())
                retry = self.run_upgrade(GITHUB_ACTIONS=gha, BASH_ENV=str(self.output))
                self.assertNotEqual(retry.returncode, 0)
                self.assertIn("without a PR targeting release-line-3.9", retry.stderr)

    def test_lookup_failures_do_not_report_success(self):
        for overrides in (
            {"LS_REMOTE_FAIL": "true"},
            {"EXISTING_BRANCH": "upstream-upgrade-3.9.0-snapshot.2.vdef", "GH_FAIL": "true"},
            {"EXISTING_BRANCH": "upstream-upgrade-3.9.0-snapshot.2.vdef", "GH_API_FAIL": "true"},
        ):
            with self.subTest(overrides=overrides):
                result = self.run_upgrade(**overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("hub ", self.trace.read_text())

    def test_changelog_failure_does_not_push(self):
        result = self.run_upgrade(LOG_FAIL="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("git push", self.trace.read_text())

    def test_current_version_does_not_create_pr(self):
        result = self.run_upgrade(COMPARISON_RESULT="0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), "")
        self.assertNotIn("hub ", self.trace.read_text())

    def test_circleci_exports_shell_variables(self):
        result = self.run_upgrade(
            GITHUB_ACTIONS="false",
            BASE_BRANCH="",
            CIRCLE_BRANCH="circle-branch",
            BASH_ENV=str(self.output),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(
            'export PR_URL="https://github.com/example/canton/pull/42"', self.output.read_text()
        )
        self.assertIn('export CANTON_DAML_VERSION="3.9.0-snapshot.1.vabc"', self.output.read_text())
        self.assertIn('export NEWEST_DAML_VERSION="3.9.0-snapshot.2.vdef"', self.output.read_text())
        self.assertIn("hub pull-request --base circle-branch", self.trace.read_text())

    def test_pr_creation_failure_is_not_reported_as_success(self):
        result = self.run_upgrade(HUB_FAIL="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.output.read_text(), "")
        self.assert_temp_dir_cleaned(self.root)

    def test_empty_pr_url_is_not_reported_as_success(self):
        result = self.run_upgrade(HUB_EMPTY="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Pull request creation returned no URL.", result.stderr)
        self.assertEqual(self.output.read_text(), "")
        self.assert_temp_dir_cleaned(self.root)


if __name__ == "__main__":
    unittest.main()
