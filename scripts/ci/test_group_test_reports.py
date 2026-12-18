"""The GHA step that groups JUnit reports into ./test-reports must reach every subproject.

The flaky pipeline (parse_failing_tests.py) only reads ./test-reports. A subproject whose sbt
target is not the default, such as daml-lf-snapshot with target/scala, was never copied there, so
its failing tests never produced a flaky issue even though Datadog saw them.
"""

import subprocess
import tempfile
from pathlib import Path

import yaml

from parse_failing_tests import iterate_through_test_reports

ACTION = Path(__file__).parents[2] / ".github/actions/test/cleanup_test_job/action.yml"

PASSING = '<testsuite name="s"><testcase classname="pkg.PassingTest" name="t"/></testsuite>'
FAILING = (
    '<testsuite name="s"><testcase classname="pkg.GetAndSetLikeTest" name="t">'
    '<failure type="Error">boom</failure></testcase></testsuite>'
)


def _group_step_script() -> str:
    steps = yaml.safe_load(ACTION.read_text())["runs"]["steps"]
    return next(s["run"] for s in steps if s.get("name") == "Group test reports by subproject")


def _write(root: Path, relative: str, xml: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(xml)


def test_report_two_levels_below_target_still_reaches_flaky_parser():
    # The step strips only one directory below target/, so a deeper layout keeps part of its path
    # in the output folder. The parser walks ./test-reports recursively, so the failure must
    # still be found.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, "community/a/target/test-reports/TEST-pkg.PassingTest.xml", PASSING)
        _write(
            root,
            "community/b/target/scala-2.13/x/test-reports/TEST-pkg.GetAndSetLikeTest.xml",
            FAILING,
        )

        subprocess.run(["bash", "-c", _group_step_script()], cwd=root, check=True)

        assert iterate_through_test_reports(root / "test-reports") == {
            "GetAndSetLikeTest": "regular"
        }


def test_failure_in_subproject_with_moved_target_reaches_flaky_parser():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, "community/app/target/test-reports/TEST-pkg.PassingTest.xml", PASSING)
        _write(
            root,
            "community/daml-lf/snapshot/target/scala/test-reports/TEST-pkg.GetAndSetLikeTest.xml",
            FAILING,
        )
        # Snapshots of earlier runs must never be picked up a second time.
        _write(root, ".ci-test-results/first-run/target/test-reports/TEST-old.xml", FAILING)

        subprocess.run(["bash", "-c", _group_step_script()], cwd=root, check=True)

        grouped = root / "test-reports"
        assert (grouped / "community/app/TEST-pkg.PassingTest.xml").is_file()
        assert (grouped / "community/daml-lf/snapshot/TEST-pkg.GetAndSetLikeTest.xml").is_file()
        assert not (grouped / ".ci-test-results").exists()
        assert iterate_through_test_reports(grouped) == {"GetAndSetLikeTest": "regular"}
