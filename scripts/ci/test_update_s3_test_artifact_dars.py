import hashlib
import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

SCRIPT = Path(__file__).with_name("update-s3-test-artifact-dars.sh").resolve()
DAR_PATHS = (
    "community/daml-lf/core-test-lib/archive/src/test/resources/DarReaderTest-v115.dar",
    "community/daml-lf/transaction-tests/src/test/resources/InterfaceTestPackage-v1.dar",
)


@pytest.fixture
def upload_env(tmp_path):
    repo = tmp_path / "source"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    aws = bin_dir / "aws"
    aws.write_text(
        '#!/usr/bin/env bash\n'
        'if [[ "$1" == "--version" ]]; then exit 0; fi\n'
        'printf "%s\\n" "$*" >> "$AWS_TRACE"\n'
        'cp "$3" "$AWS_CAPTURE"\n'
    )
    aws.chmod(0o755)
    env = os.environ | {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "DAR_SOURCE_REPOSITORY": str(repo),
        "AWS_TRACE": str(tmp_path / "aws-trace"),
        "AWS_CAPTURE": str(tmp_path / "aws-capture"),
    }
    return repo, env


def commit(repo):
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "test"], check=True)


def run_upload(repo, env):
    return subprocess.run(
        ["bash", str(SCRIPT)], cwd=repo.parent, env=env, text=True, capture_output=True
    )


def test_uploads_committed_blob_not_worktree(upload_env):
    repo, env = upload_env
    dar = repo / DAR_PATHS[0]
    dar.parent.mkdir(parents=True)
    dar.write_bytes(b"committed DAR")
    commit(repo)
    dar.write_bytes(b"uncommitted change")

    result = run_upload(repo, env)

    assert result.returncode == 0, result.stderr
    assert Path(env["AWS_CAPTURE"]).read_bytes() == b"committed DAR"
    digest = hashlib.sha1(b"committed DAR").hexdigest()
    assert f"test-artifacts/DarReaderTest-v115-{digest}.dar" in Path(env["AWS_TRACE"]).read_text()


def test_rejects_symlink_before_upload(upload_env):
    repo, env = upload_env
    regular = repo / DAR_PATHS[0]
    regular.parent.mkdir(parents=True)
    regular.write_bytes(b"valid")
    link = repo / DAR_PATHS[1]
    link.parent.mkdir(parents=True)
    link.symlink_to("/etc/passwd")
    commit(repo)

    result = run_upload(repo, env)

    assert result.returncode != 0
    assert "Expected a regular Git file" in result.stderr
    assert not Path(env["AWS_TRACE"]).exists()


def test_fails_when_no_dars_are_present(upload_env):
    repo, env = upload_env
    (repo / "unrelated").write_text("no DARs")
    commit(repo)

    result = run_upload(repo, env)

    assert result.returncode != 0
    assert "No test artifact DARs found" in result.stderr
    assert not Path(env["AWS_TRACE"]).exists()


def test_local_upload_remains_supported(upload_env):
    repo, env = upload_env
    dar = repo.parent / DAR_PATHS[0]
    dar.parent.mkdir(parents=True)
    dar.write_bytes(b"local DAR")
    del env["DAR_SOURCE_REPOSITORY"]

    result = run_upload(repo, env)

    assert result.returncode == 0, result.stderr
    assert Path(env["AWS_CAPTURE"]).read_bytes() == b"local DAR"


def test_fails_when_upload_fails(upload_env):
    repo, env = upload_env
    dar = repo / DAR_PATHS[0]
    dar.parent.mkdir(parents=True)
    dar.write_bytes(b"valid")
    commit(repo)
    aws = Path(env["PATH"].split(os.pathsep)[0]) / "aws"
    aws.write_text('#!/usr/bin/env bash\n[[ "$1" == "--version" ]]\n')

    result = run_upload(repo, env)

    assert result.returncode != 0
    assert "copy a test dar to s3 failed" in result.stderr


def test_sparse_checkout_matches_upload_paths():
    root = SCRIPT.parents[2]
    workflow = yaml.safe_load(
        (root / ".github/workflows/manual_upload_new_test_artifact_dars.yml").read_text()
    )
    steps = workflow["jobs"]["upload_new_test_artifact_dars"]["steps"]
    checkout = next(step for step in steps if step.get("name") == "Checkout DAR source")
    checkout_paths = {
        line.strip().removeprefix("/")
        for line in checkout["with"]["sparse-checkout"].splitlines()
        if line.strip()
    }
    script_paths = set(re.findall(r'^\s*"(community/[^"]+\.dar)"', SCRIPT.read_text(), re.M))
    assert checkout_paths == script_paths == set(DAR_PATHS)
