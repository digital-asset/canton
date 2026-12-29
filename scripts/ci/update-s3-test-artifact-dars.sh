#!/usr/bin/env bash
set -eo pipefail

ABSDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
# shellcheck source=./common.sh
source "$ABSDIR/common.sh"

if [ -x "$(command -v aws)" ]; then
  aws --version
else
  echo "Missing tool required: aws"
  exit 1
fi

# Upload each available DAR in this list to S3 with its hash.
declare -a test_dars
test_dars=(
  "community/daml-lf/core-test-lib/archive/src/test/resources/DarReaderTest-v115.dar" # Build this DAR by running `daml build --target=1.15` in `daml-lf/core-test-lib/src/test/daml/archive/DarReaderTest` with the most recent 2.x compiler and placing the output on this path
  "community/daml-lf/transaction-tests/src/test/resources/InterfaceTestPackage-v1.dar" # Build this DAR by running `daml build --target=1.15` in `daml-lf/transaction-tests/src/.../InterfaceTestPackage` with the most recent 2.x compiler and placing the output on this path
)

if [[ -n "${DAR_SOURCE_REPOSITORY:-}" ]]; then
  source_commit=$(git -C "$DAR_SOURCE_REPOSITORY" rev-parse --verify 'HEAD^{commit}')
  work_dir=$(mktemp -d)
  trap 'rm -rf -- "$work_dir"' EXIT
  found=0
  for test_dar in "${test_dars[@]}"; do
    entry=$(git -C "$DAR_SOURCE_REPOSITORY" ls-tree "$source_commit" -- "$test_dar")
    if [[ -z "$entry" ]]; then
      echo "Can't find '$test_dar' in $source_commit, not updating."
      continue
    fi
    if [[ ! "$entry" =~ ^100(644|755)[[:space:]]blob[[:space:]] ]]; then
      echo "Expected a regular Git file for '$test_dar', got: $entry" >&2
      exit 1
    fi
    mkdir -p "$work_dir/$(dirname "$test_dar")"
    git -C "$DAR_SOURCE_REPOSITORY" cat-file blob "$source_commit:$test_dar" > "$work_dir/$test_dar"
    found=$((found + 1))
  done
  if [[ "$found" -eq 0 ]]; then
    echo "No test artifact DARs found in $source_commit." >&2
    exit 1
  fi
  cd "$work_dir"
fi

for test_dar in "${test_dars[@]}"; do
  if [[ -e "$test_dar" ]]; then
    hash=$(sha1sum "$test_dar" | cut -f1 -d' ')
    dar_name="${test_dar##*/}"
    dar_name="${dar_name%.dar}"

    run " copy a test dar to s3" aws s3 cp "$test_dar" "s3://canton-public-releases/test-artifacts/$dar_name-$hash.dar"
  else
    echo "Can't find '$test_dar', not updating."
  fi
done
