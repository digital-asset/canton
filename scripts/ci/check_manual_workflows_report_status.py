#!/usr/bin/env python3
"""Guard that keeps every `manual_*.yml` workflow reported on the PR.

GitHub lists a `workflow_dispatch` run only in the Actions tab. The `report_manual_run_status`
workflow listens to manual runs through `workflow_run` and posts a commit status, so they show
in the PR checks list. It lists the workflows by `name:`, so a new manual workflow is silent
until its name is added there.

This script fails when:

  - the name of a `manual_*.yml` workflow is missing from the listener
  - the listener names a workflow that is not a `manual_*.yml` workflow
  - two `manual_*.yml` workflows share a `name:`, so their runs would share one status
  - the listener does not react to both `requested` (pending) and `completed` (result)

Run locally with:  python3 scripts/ci/check_manual_workflows_report_status.py
"""

import sys
from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).parents[2] / ".github/workflows"
LISTENER = WORKFLOWS / "report_manual_run_status.yml"
REQUIRED_TYPES = {"requested", "completed"}


def _load(path):
    return yaml.safe_load(path.read_text())


def manual_workflow_names(workflows_dir):
    """Map the `name:` of every manual workflow to the file names that use it."""
    names = {}
    for path in sorted(workflows_dir.glob("manual_*.yml")):
        names.setdefault(_load(path)["name"], []).append(path.name)
    return names


def check(listener, workflows_dir):
    """Return the problems found between the listener and the manual workflows."""
    # PyYAML reads the key `on` as the boolean True.
    trigger = (listener.get("on") or listener.get(True) or {}).get("workflow_run") or {}
    listed = set(trigger.get("workflows") or [])
    manual = manual_workflow_names(workflows_dir)
    problems = [
        f"`{name}` ({', '.join(files)}) is not in the workflows list of {LISTENER.name}"
        for name, files in manual.items()
        if name not in listed
    ]
    problems += [
        f"`{name}` is the name of {', '.join(files)}, so their runs share one status"
        for name, files in manual.items()
        if len(files) > 1
    ]
    problems += [
        f"{LISTENER.name} lists `{name}`, which is not a manual_*.yml workflow"
        for name in sorted(listed - set(manual))
    ]
    missing_types = REQUIRED_TYPES - set(trigger.get("types") or [])
    if missing_types:
        problems.append(f"{LISTENER.name} must react to: {', '.join(sorted(missing_types))}")
    return problems


def main():
    problems = check(_load(LISTENER), WORKFLOWS)
    if problems:
        print("Manual workflows must be reported on the PR:")
        print("\n".join(f"  - {p}" for p in problems))
        print(f"Add the `name:` of each new manual workflow to {LISTENER.name}.")
        return 1
    print("Every manual workflow is reported on the PR.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
