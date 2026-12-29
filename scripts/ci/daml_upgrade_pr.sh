#!/usr/bin/env bash
set -eo pipefail

# get the full path to this directory
ABSDIR="$(cd "$(dirname "${BASH_SOURCE[0]}" )" > /dev/null 2>&1 && pwd )"
# shellcheck source=./common.sh
source "$ABSDIR/../daml.sh"
source "$ABSDIR/common.sh"

DEBUG=1
_CURL=curl

CANTON_DAML_VERSION=$(fetch_daml_version $PWD)
info "Current Daml version: \"$CANTON_DAML_VERSION\""
DPM_REGISTRY=$(fetch_dpm_registry $PWD)

NEWEST_DAML_VERSION=$(fetch_newest_daml_version) || exit 1
info "Newest Daml version: \"$NEWEST_DAML_VERSION\""

# The PR targets the branch the job runs on (main or a release line).
BASE_BRANCH="${BASE_BRANCH:-${CIRCLE_BRANCH:-$($_GIT rev-parse --abbrev-ref HEAD)}}"
BRANCH_NAME="upstream-upgrade-$BASE_BRANCH-$NEWEST_DAML_VERSION"
LEGACY_BRANCH_NAME="upstream-upgrade-$NEWEST_DAML_VERSION"

for candidate in "$LEGACY_BRANCH_NAME" "$BRANCH_NAME"; do
  if ! remote_branch=$($_GIT ls-remote --heads origin "refs/heads/$candidate"); then
    err "Failed to check whether branch $candidate exists."
    exit 1
  fi
  if [[ -n "$remote_branch" ]]; then
    if ! repository=$(gh repo view --json nameWithOwner --jq .nameWithOwner) ||
      [[ "$repository" != */* ]]; then
      err "Failed to identify the repository for the Daml upgrade PR."
      exit 1
    fi
    if ! existing_pr=$(GH_REPO="$repository" gh api --method GET 'repos/{owner}/{repo}/pulls' \
      -f state=all -f "head=${repository%/*}:$candidate" -f "base=$BASE_BRANCH" \
      -f per_page=1 --jq '.[0].html_url // ""'); then
      err "Failed to look up an existing PR for $candidate targeting $BASE_BRANCH."
      exit 1
    fi
    if [[ -n "$existing_pr" ]]; then
      info "Daml upgrade PR found; skipping: $existing_pr"
      exit 0
    fi
    if [[ "$candidate" == "$LEGACY_BRANCH_NAME" ]]; then
      info "No PR for legacy branch $candidate targeting $BASE_BRANCH; checking $BRANCH_NAME."
      continue
    fi
    err "Branch $candidate exists without a PR targeting $BASE_BRANCH. Inspect it before retrying."
    exit 1
  fi
done

info "Check out $BRANCH_NAME (base: $BASE_BRANCH)"
$_GIT checkout -b "$BRANCH_NAME"

update_daml_project_versions "$CANTON_DAML_VERSION" "$NEWEST_DAML_VERSION"

PR_URL=$(create_daml_upgrade_pull_request "$NEWEST_DAML_VERSION")

if [[ "${GITHUB_ACTIONS:-}" == "true" ]]; then
  {
    echo "pr_url=$PR_URL"
    echo "from_version=$CANTON_DAML_VERSION"
    echo "to_version=$NEWEST_DAML_VERSION"
  } >> "$GITHUB_OUTPUT"
fi

# Check after creating the PR so the upgrade can still be reviewed on failure.
check_canton_version_is_not_smaller_than_daml_version "$NEWEST_DAML_VERSION"

if [[ "${GITHUB_ACTIONS:-}" != "true" ]]; then
  echo "export PR_URL=\"$PR_URL\"" >> "$BASH_ENV"
  echo "export CANTON_DAML_VERSION=\"$CANTON_DAML_VERSION\"" >> "$BASH_ENV"
  echo "export NEWEST_DAML_VERSION=\"$NEWEST_DAML_VERSION\"" >> "$BASH_ENV"
fi
