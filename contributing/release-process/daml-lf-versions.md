# Daml-LF versions: change procedures

This document tells you how to change Daml-LF versions in canton and daml. Protocol versions are not in scope, except where they limit LF versions.

## Terms
- **Stable version** `2.N`: its semantics never change (at least within a single
  PV).
- **Staging version** `2.N-rcK`: the release candidate for the next stable
  version. `K` is the revision. The damlc target `2.N-staging` selects the
  latest staging revision.
  The target names `N` on purpose. Packages compiled for `2.4-staging` do not
  silently change to `2.5` when 2.5 becomes the staging version. When canton
  drops the revisions of `2.4-rcK`, these packages stop working. This is
  intended.
- **Revision**: a numbered snapshot of a staging version. Canton names it
  `v2_N_K`, for example `v2_5_1` for `2.5-rc1`. A breaking change to staging
  creates the next revision (rule 8). The **latest staging revision** is the
  newest revision of the staging version. `stagingLfVersion` names it,
  `--target=2.N-staging` selects it, and the alias `v2_N` points to it. Older
  revisions are discontinued. Only the staging version has revisions. A stable
  version has no revisions.
- **Dev version** `2.dev`: contains all features, also work-in-progress
  features. It has no guarantees.
- **Latest stable version** (`latestStableLfVersion`): the newest stable
  version.
- **Default version** (`defaultLfVersion`): the version that damlc uses if you
  do not give `--target`.
- **Ingest**: pin a release of the other repo (canton or daml).
- **Breaking change**: a change that makes a package compiled for the latest
  staging revision fail or behave differently. All other changes are
  non-breaking, for example a new builtin.

Example set, used below: stable 2.1 to 2.4, staging 2.5-rc1 (`2.5-staging`),
dev 2.dev, discontinued 2.4-rc1. The latest stable version is 2.4. The default
version is 2.3.

## Rules

### Repos

1. Canton is the source of truth for the version configuration: in canton we
   configure what versions exist, and which names (e.g. `latestStableLfVersion`) are
   bound to which version. Change versions and features only in
   `DamlLfVersion.scala` and `DamlLfFeature.scala`. Canton exports these as a
   JSON file included in the daml-lf-language jar. Daml ingests this file from
   the canton release.
2. Each repo (`daml` and `canton`) pins a release from the main branch of the
   other repo. Canton uses daml only to build DARs. Thus, just for canton,
   canton main can pin a daml branch release for a short time (see "Exception:
   branch releases"). Canton should pin a daml main release again before a
   release-line is cut. For daml, there are no exceptions: a daml release ships
   canton code (the engine, the libraries and the canton jar).
3. Do not disable tests on main.
4. Add before you remove. If you require an updated canton (e.g. when you need
   to case on a to-be-added feature), use two canton PRs. The first PR adds the
   new version. Daml ingests it. The second PR switches to the new version and
   removes the old version. Reason: canton builds its test DARs and generated
   code with damlc, codegen and daml-script from the pinned daml release
   (`daml.yaml` projects, ExternalCall codegen, `DamlScriptIT`). If canton
   targets a version before it pins a daml release that knows the version, these
   test DARs and the generated code do not compile.
5. Ingest the other repo through a bot when you can. The daily bot does this in
   daml. The "Upstream upgrade" bot does this in canton. To go faster, trigger
   the release by hand and pin it yourself. This takes less time for canton than
   for daml.

### Features

6. Develop a new feature in dev (`From(v2_dev)`). Dev has no guarantees. Thus,
   you can merge, test and fix a dev feature in steps, in both repos.
7. Move a feature to staging only when it is complete and tested in both repos.
   A staging feature is a release candidate: no more changes are planned.
8. A breaking change to staging needs a new revision. A non-breaking change goes
   into the latest staging revision.

### Versions

9. A stable version never changes.
10. In feature ranges, use the explicit revision (`v2_5_1`), not the alias
    (`v2_5`). The alias moves. The suffix `_1` is the revision (see "Terms").
    Feature ranges are in `DamlLfFeature.scala` (see "Reference: files").
11. `defaultLfVersion` is one release behind. If release 3.n makes 2.N stable,
    release 3.(n+1) makes 2.N the default.
12. Make a staging version stable on main immediately before the release-line
    cut. If the cut is already done, backport the change.

## Protocol versions
This document does not describe how to manage or cut a new PV.

- Each synchronizer protocol version (PV) has a set of LF versions that
  transactions can use.
- The set of a stable PV is frozen. Do not change it.
- Alpha and dev PVs accept all LF versions.
- Thus, a new stable LF version works only on:
  - a new PV that includes it, or
  - PV=dev (or an alpha PV), until that new PV is stable.

## What do you want to do?

| You want to                                                                          | Use         |
|--------------------------------------------------------------------------------------|-------------|
| Develop a new feature                                                                | Procedure 1 |
| Move a finished feature from dev to staging                                          | Procedure 2 |
| Change a feature that is already in staging                                          | Procedure 3 |
| Prepare the staging version for the next release                                     | Procedure 4 |
| Make the staging version stable and open the next staging version (release-line cut) | Procedure 5 |
| Make the latest stable version the default (the release after procedure 5)           | Procedure 6 |

In all procedures, the current staging version is `2.N-rcK`. The examples use
the example set from "Terms" (N=5, K=1).

## Procedure 1: Develop a feature in dev
1. Canton main:
   - Add the feature to `DamlLfFeature.scala` with the range `From(v2_dev)`.
   - Add the engine change. Gate it on the feature (using, for example,
     `Feature.enabledIn`).
   - Add tests. Most unit tests and other tests that show that the feature is
     correct do not need a new damlc, because they unit-test the feature
     directly and/or use Remy syntax. Add them in this step. Add integration
     tests in step 3. If you need tests that use a new damlc, consider ad-hoc
     releases from feature branches.
2. Daml main:
   - Ingest the canton release.
   - Add the compiler change. Gate it on the feature (using, for example,
     `VersionUtil.supports`).
   - Add damlc and daml-script tests with `--target=2.dev`. The daml-script
     tests run against the pinned canton jar.
3. Canton main:
   - Ingest the daml release from step 2.
   - Add integration tests with DARs that compile with `--target=2.dev`. These
     tests run on PV=dev.
4. If a test finds a bug, fix it on main in the applicable repo. You do not need
   a new revision.

Example: 2.dev gets the feature. The versions do not change.

## Procedure 2: Move a feature from dev to staging
Precondition: the feature is complete and tested in both repos (procedure 1).

First, find out if the move is breaking. The move is breaking if the feature
changes the behavior of something that rcK packages can already use. Example:
2.3-rc2 changed the result type of `lookupByKey` to `Optional`. A new builtin or
new syntax is not breaking.

If the move is not breaking:
1. Canton main: change the range of the feature from `From(v2_dev)` to
   `From(v2_N_K)`.
2. Daml main: ingest the canton release. Fix the tests that expect the feature
   only in dev.
3. Canton main: ingest the daml release from step 2. You can now add tests with
   `--target=2.N-staging`.

Example: 2.5-rc1 gets the feature. The versions do not change.

If the move is breaking, add a new revision in the same procedure:
1. Canton main (add):
   - Add `v2_N_(K+1) = Staging(N, K+1)` to `explicitVersions` and
     `allLfVersions`. Keep `v2_N_K`.
   - Change the range from `From(v2_dev)` to `From(v2_N_(K+1))`. Packages for
     rcK keep the old behavior.
   - Do not change `stagingLfVersion`.
2. Daml main:
   - Ingest the canton release.
   - In `VersionType.hs`, set `stagingRevision` for `N` to `K+1`.
   - Fix the tests that expect the feature only in dev.
3. Canton main (switch and remove):
   - Ingest the daml release from step 2.
   - Set `stagingLfVersion` and the alias `v2_N` to `v2_N_(K+1)`.
   - Move `v2_N_K` to `discontinuedLfVersions`.
4. Daml main: ingest the canton release.

Example: step 1 adds 2.5-rc2 with the feature. After step 3, `2.5-staging` is
2.5-rc2 and 2.5-rc1 is discontinued.

You can move more than one feature in one procedure.

## Procedure 3: Change a feature that is already in staging
Use this procedure only for a change that was not planned.
1. Develop the new behavior as a new feature in dev (procedure 1). Staging keeps
   the old behavior.
2. Move the new feature to staging (procedure 2). Usually this move is breaking,
   because rcK packages that use the old behavior change.

## Procedure 4: Prepare the staging version for a release
This procedure does not change versions. Do it before procedure 5.
1. List the features that 2.N must have.
2. For each feature, make sure that its range starts at a 2.N revision, not at
   `v2_dev`. If not, use procedure 2.
3. Make sure that canton main pins a daml release that has these ranges.
4. After this procedure, do not move more features to 2.N. They go to 2.(N+1)
   after procedure 5.
5. Procedure 5 has four ingests. Start it at least one week before the
   release-line cut, so that the bots can do the ingests. If you start later,
   trigger the releases by hand (rule 5).

## Procedure 5: Make 2.N stable and open 2.(N+1) staging
1. Canton main (add):
   - Set `v2_N = Stable(N)`. Add it to `stableLfVersions`.
   - Keep `v2_N_K` in `explicitVersions` and `allLfVersions`.
   - Add `v2_(N+1)_1 = Staging(N+1, 1)` and the alias `v2_(N+1)`. Add it to
     `allLfVersions`.
   - Do not change `stagingLfVersion` or `latestStableLfVersion`.
2. Daml main:
   - Ingest the canton release.
   - In `VersionType.hs`, add `(N+1, 1)` to `stagingRevision`.
   - Update the ordering test in `Tests.hs`.
3. Canton main (switch and remove):
   - Ingest the daml release from step 2.
   - Set `stagingLfVersion` to `v2_(N+1)_1`.
   - Set `latestStableLfVersion` to `v2_N`.
   - Move `v2_N_K` to `discontinuedLfVersions`.
   - Change the feature ranges that start at a 2.N revision (`From(v2_N_k)`) to
     `From(v2_N)`.
   - Change test targets from `2.N-staging` to `2.N` (see "Canton test
     references").
   - Add the LAPI conformance suite for 2.N.
4. Daml main:
   - Ingest the canton release.
   - Remove `N` from `stagingRevision`.
   - Rename `2.N-staging` to `2.(N+1)-staging` (see "Daml test references").
5. Canton main: ingest the daml release from step 4.
6. If the release line is already cut, backport the canton PRs to the canton
   release line and the daml PRs to the daml release branch.

Example: step 1 adds stable 2.5 and 2.6-rc1. After step 3, the latest stable
version is 2.5, `2.6-staging` is 2.6-rc1 and 2.5-rc1 is discontinued. The
default does not change.

## Procedure 6: Make 2.N the default
Do this procedure in the release after the release that made 2.N stable.

Precondition: a stable PV accepts 2.N.
1. Canton main: set `defaultLfVersion` to `v2_N`. Do this immediately after the
   release-line cut of the release that made 2.N stable.
2. Daml main: ingest the canton release. Fix the tests that use the old default.
3. Canton main: ingest the daml release from step 2.

Example: after the release-line cut of the release that made 2.4 stable, the
default changes from 2.3 to 2.4.

## Exception: branch releases
Use this only if you cannot gate the change on a dev feature and only canton
integration tests can test it.
1. Canton: make branch 1 with the engine change. Release it from the branch.
2. Daml: make a branch that pins the canton branch release. Add the compiler
   change. Release it from the branch.
3. Canton: make branch 2 from branch 1. Pin the daml branch release. Add the
   tests. Fix the bugs here.
4. Canton main: merge branch 2. Canton main now pins a daml branch release (rule
   2).
5. Daml main: change the daml branch to pin a canton main release. Merge it.
6. Canton main: ingest a daml main release.

Example: 2.3-rc2 (canton#32018, daml#22894).

## Reference: files
Canton:
- `project/DamlLfVersion.scala`: versions, named versions and version lists.
- `project/DamlLfFeature.scala`: feature ranges and `featurePV<x>`.
- `project/project/DamlVersions.scala`: the pinned daml release. Its damlc,
  codegen and daml-script build the canton test DARs.
- The build generates `daml-lf-versions.json` and `daml-lf-features.json` (and
  Scala) into the `daml-lf-language` jar.
- Canton test references: `daml.yaml` `--target`, `BuildCommon.scala`
  (`damlDarLfVersions`, codegen targets), `DamlScriptIT` suites, encoder `.lf`
  test files, `LanguageVersionSpec`, `EngineInfoTest`.
- LAPI conformance: `suites/V2_N`, `TestDars`, `AvailableTests`,
  `UseLedgerApiTestTool`, `LedgerApiConformanceTest`.

Daml (`sdk/`):
- `canton/canton_version.bzl`: the pinned canton release. The daily bot
  (`ci/refresh-canton.sh`) updates it and copies the JSON files.
- `daml-lf/daml-lf-{versions,features}.json`: copies of the canton JSON. The
  tests `daml-lf-{versions,features}-check` compare them with the canton jar.
- `compiler/daml-lf-ast/src/DA/Daml/LF/Ast/Version/VersionType.hs`:
  `stagingRevision`, the revision that `--target=2.N-staging` selects. It must
  be in the generated `acceptedStagingRevisions`.
- Daml test references: `Tests.hs` ordering test, `AbstractScriptTest`, java
  codegen `BUILD.bazel` target, `codegen.bzl` `test_exclusions`,
  `src/it/java-2.N-staging/`, `daml-script/test/BUILD.bazel` (external-call
  DAR).
- damlc gets versions from the JSON. Codegen and daml-script get versions from
  the canton jars.
