#!/usr/bin/env bash

# Helpers to create pull requests

hub_installed() {
  command -v "${_HUB}" >/dev/null 2>&1
}

discover_open_command() {
  # attempt xdg-open first as a open command likely exists on linux but does something very different from what we'd like
  if command -v xdg-open >/dev/null 2>&1; then
    echo "xdg-open" # probably on Linux
  elif command -v open >/dev/null 2>&1; then
    echo "open" # probably on MacOS
  else
    exit 1 # you're on your own
  fi
}

try_open_url() {
  local -r url=$1
  local open_command

  if open_command=$(discover_open_command); then
    if ! "$open_command" "$url"; then
      warn "Opening url with [$open_command] failed. Please open the following url in a browser [$url]."
    fi
  else
    info "Please open [$url]"
  fi
}

# 'gh' reads GH_TOKEN, so reuse GITHUB_TOKEN when only that one is set.
if [[ -z "${GH_TOKEN:-}" && -n "${GITHUB_TOKEN:-}" ]]; then
  export GH_TOKEN="$GITHUB_TOKEN"
fi

# 'gh' is only usable when it is installed and has credentials, otherwise we fall back on 'hub'.
gh_usable() {
  command -v gh >/dev/null 2>&1 || return 1
  [[ -n "${GH_TOKEN:-}" ]] || run_non_interactive gh auth status >/dev/null 2>&1
}

# Run a command without stdin so it cannot wait on a prompt, and kill it after 60s when a timeout tool exists.
run_non_interactive() {
  local timeout_cmd
  timeout_cmd=$(command -v timeout || command -v gtimeout || true)
  if [[ -n "$timeout_cmd" ]]; then
    "$timeout_cmd" 60 "$@" < /dev/null
  else
    "$@" < /dev/null
  fi
}

# Prints the URL of an open PR for the branch, if any.
existing_pull_request_url() {
  local -r branch=$1
  if gh_usable ; then
    run_non_interactive gh pr list -R "${OWNER}/${REPO}" --head "$branch" --state open --json url --jq '.[0].url // empty' 2>/dev/null || true
  elif hub_installed ; then
    run_non_interactive "$_HUB" pr list --state open --head "$branch" --format '%U%n' 2>/dev/null | head -n 1 || true
  fi
}

create_pull_request() {
  local -r branch="$1"
  local -r labels="$2"        # comma separated list of labels to apply to the PR
  local -r description="$3"   # description to use for the PR in Github. The first line will automatically become the title.
  local -r base=$4
  local -r review_team="${OWNER}/canton-release-owners"
  local url tool

  if gh_usable ; then
    tool="gh"
    debug "Creating PR for [$branch] with labels [$labels] using 'gh'"
    local -a label_args=()
    [[ -n "$labels" ]] && label_args=(--label "$labels")
    local title body
    title=$(head -n 1 <<< "$description")
    body=$(tail -n +2 <<< "$description" | sed '/./,$!d')

    url=$(run_non_interactive gh pr create -R "${OWNER}/${REPO}" -B "$base" -H "$branch" -r "$review_team" \
      ${label_args[@]+"${label_args[@]}"} --title "$title" --body "$body") || url=""
  elif hub_installed ; then
    tool="hub"
    debug "Creating PR for [$branch] with labels [$labels] using 'hub'"
    url=$(run_non_interactive "$_HUB" pull-request -b "$base" -h "$branch" -r "$review_team" -l "$labels" --message="$description") || url=""
  else
    suggest_pull_request "$branch" "$base"
    err "Neither a logged in 'gh' nor 'hub' is available. The branch [$branch] is already pushed. Create the pull request with the compare URL above and do not rerun the script."
    exit 1
  fi

  if [[ -n "$url" ]]; then
    info "Created pull request [$url]"
  else
    # The PR may exist even if the tool failed, e.g. on a timeout or a failed reviewer request.
    url=$(existing_pull_request_url "$branch")
    if [[ -n "$url" ]]; then
      warn "'$tool' reported a failure but a pull request exists for [$branch]."
      info "Using existing pull request [$url]"
    else
      err "Failed to create the pull request with '$tool' (it may have timed out or lacks GitHub credentials)."
      err "The branch [$branch] is already pushed. Check for an existing PR before rerunning."
      suggest_pull_request "$branch" "$base"
      exit 1
    fi
  fi

  try_open_url "$url"
}

create_release_pull_request() {
  local -r release_version=$1
  local -r next_version=$2
  local -r branch=$3
  local -r description=$(cat <<-EOM
release: canton $release_version

This change:
 - Creates a release commit for \`$release_version\`
 - Then the following commit prepares \`$BASE\` for development on \`$next_version\`.

This pull request **MUST** be merged with the _Rebase and Merge_ strategy in GitHub so the commits are not combined.

Release Checklist:
 - [ ] Code freeze is announced in #team-canton.
 - [ ] The release notes are clean and properly written.
 - [ ] The database migrations for this version have been merged into VXX_upgrade_schema_to_X.Y
 - [ ] Steps in https://github.com/DACH-NY/canton/blob/main/contributing/release-process.md#reviewing-and-merging-the-pr is followed.
EOM
  )

  create_pull_request "$branch" "release,Standard-Change" "$description" "$BASE"
}

create_snapshot_pull_request() {
  local -r release_version=$1
  local -r branch=$2
  local -r description=$(cat <<-EOM
snapshot release: canton $release_version

This change:
 - Creates a release commit for \`$release_version\`
 - Then the following commit returns \`$BASE\` to continue on the snapshot version

This pull request **MUST** be merged with the _Rebase and Merge_ strategy in GitHub so the commits are not combined.

_Pull request automatically created by [release/propose.sh](https://github.com/DACH-NY/canton/blob/$BASE/release/propose.sh)_.

Release Checklist:
 - [ ] Yes, I understand that this release will only appear in artifactory as $release_version
EOM
  )

  create_pull_request "$branch" "release,Standard-Change" "$description" "$BASE"
}

create_deployment_pull_request() {
  local -r release_version=$1
  local -r branch=$2

  local -r description=$(cat <<-EOM
deployment: approve deploy of $release_version to canton.global

This change:
  - Adds a production deployment approval file allowing \`deployment/google-cloud.sh\` to deploy to production.

_Pull request automatically created by [release/propose.sh](https://github.com/DACH-NY/canton/blob/$BASE/release/propose.sh)_.
EOM
  )

  create_pull_request "$branch" "Standard-Change" "$description" "$BASE"
}

suggest_pull_request() {
  local -r branch=$1
  local -r base=$2
  local -r review_team="${OWNER}/canton-release-owners"

  warn "Install and log in to 'gh' (https://cli.github.com/) to create the pull request automatically."

  local -r compare_url="https://github.com/${OWNER}/${REPO}/compare/$base...$branch?expand=1"
  info "Please create the pull request yourself and include the release owner group as a reviewer (${review_team}): ${compare_url}"
  try_open_url "$compare_url"
}

create_update_pr_on_main() {
  local -r release_version=$1
  local -r branch=$2
  push_to_remote "$branch"
  # create a new PR
  local -r description=$(cat <<-EOM
Release wrap-up: adding $release_version notes and checksums for DB migrations

- Add the notes of the release line release $release_version to main such that
it is included in the documentation and download page.

_Pull request automatically created by [release/propose.sh](https://github.com/DACH-NY/canton/blob/$BASE/release/propose.sh)_.

EOM
    )
    create_pull_request "$branch" "" "$description" "main"
}
