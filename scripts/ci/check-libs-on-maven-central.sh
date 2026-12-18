#!/usr/bin/env bash
set -eo pipefail

# Exits 0 if the Canton libraries of a release are public on Maven Central, 1 otherwise.
# All libraries go in one bundle. Two independent modules must be public, so a partial publish does not pass.
#
# Usage: check-libs-on-maven-central.sh <version>

version="${1:?Usage: check-libs-on-maven-central.sh <version>}"

# Only stable releases and release candidates go to Maven Central, like in publishToSonatype.
# Snapshot and nightly versions can never be there, so do not ask.
if ! [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[Rr][Cc][0-9]{1,3})?$ ]]; then
  echo "Version ${version} is not a stable release or release candidate, so it is not on Maven Central"
  exit 1
fi

for module in util-observability_2.13 daml-lf-ide-ledger_2.13; do
  url="https://repo1.maven.org/maven2/com/daml/${module}/${version}/${module}-${version}.pom"
  code=000
  for _ in 1 2 3; do
    code=$(curl -sI --max-time 30 -o /dev/null -w '%{http_code}' "$url" || true)
    echo "Maven Central check for ${url}: HTTP ${code}"
    [[ "$code" == "000" || "$code" == 5* ]] || break
    sleep 5
  done
  [[ "$code" == "200" ]] || exit 1
done
