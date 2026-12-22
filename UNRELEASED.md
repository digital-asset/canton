# Release of Canton CANTON_VERSION

Canton CANTON_VERSION has been released on RELEASE_DATE.

<!--
Add each entry to the section and audience it affects. Write for application developers and node operators:
what changed, why it matters to them, and what to do. A bigger topic gets its own `####` heading with the
paragraphs Background, Specific Changes, and Impact and Migration as needed; small changes are bullets.
A breaking change also gets a bullet in the summary of breaking changes, and its column is set to `yes`.
Empty sections and these comments are removed when the release notes are polished.
-->

## Summary

_Write summary of release_

**Summary of breaking changes** (see [Breaking changes](#breaking-changes) for details and migration):

| Ledger API | Admin API and console | Protocol | Configuration |
| :--------- | :-------------------- | :------- | :------------ |
| no         | no                    | no       | no            |

## What's New

### Bug Fixes
- Fixed a race condition leading to two concurrent calls to the Logical synchronizer upgrade procedure.
  The LSU was still successful but that made the upgrade slightly slower and logs more difficult to read.
- The ACS commitments that the internal update stream (`acsUpdates`) delivers are now read in pages of
  event sequential ids instead of all at once per offset range. Two new settings control the parallelism of the queries:
  `canton.participants.<participant>.ledger-api.index-service.updates-streams.max-parallel-id-acs-commitments-queries`
  and `canton.participants.<participant>.ledger-api.index-service.updates-streams.max-parallel-payload-acs-commitments-queries`.

### New protocol version

### For application developers

#### Canton libraries on Google Artifact Registry

The Canton libraries (group id `com.daml`) of stable and release candidate versions are now hosted on the
`public-maven` repository of Google Artifact Registry, at `https://europe-maven.pkg.dev/da-images/public-maven`,
in addition to Maven Central. This is where the `canton-api` bundle is already published.

Resolving artifacts from Google Artifact Registry requires its build plugin. With Maven, add the Artifact Registry
wagon extension and the repository to your `pom.xml`:

```xml
<project>
  <repositories>
    <repository>
      <id>da-public-maven</id>
      <url>artifactregistry://europe-maven.pkg.dev/da-images/public-maven</url>
    </repository>
  </repositories>
  <build>
    <extensions>
      <extension>
        <groupId>com.google.cloud.artifactregistry</groupId>
        <artifactId>artifactregistry-maven-wagon</artifactId>
        <version>2.2.5</version>
      </extension>
    </extensions>
  </build>
</project>
```
#### External signing examples

The scripts in `examples/08-interactive-submission` take `--key-spec`
with one of `ed25519`, `p256`, `p384`, `secp256k1` or `ml-dsa-65`, and default to `ml-dsa-65` (OpenSSL 3.5 or later;
the Python scripts need `cryptography` 48 or later). The key specs are defined in `key_specs.json`.
`external_party_onboarding.sh` takes an existing key with `--private-key`; otherwise it generates `<party>_private_key.der`
instead of reusing `private_key.der`.

### All node operators

#### Transaction generation and signing (Topology Admin API)

- The `SignTransactions` endpoint of `TopologyManagerWriteService` (`<node>.topology.transactions.sign` console command)
  now also takes unsigned transactions (as a separate field).
- Added the new `<node>.topology.transactions.generate_and_sign` console command, which is a combination of `generate` and `sign`
  (`GenerateAndSignTransactions` endpoint in `TopologyManagerWriteService`).
    - The `GenerateTransactions` endpoint request now can take an optional `store` field. When non-empty, the stores of all proposals
      have to be the same as the request-level store. Also, the proposal stores have been deprecated.

#### Taking the root namespace key offline

Two new scripts in `scripts/offline-root-key` of the Canton release let you take the root namespace key of a node,
when it is stored in the node's database, offline and later revoke a compromised intermediate key without it.

Specific Changes:
- `take-root-key-offline.canton` creates an intermediate namespace key and delegates to it with the root key on
  every synchronizer the node knows, and waits until the delegations are effective. It then pre-signs a revocation
  of each delegation, written encrypted with a separate password to a separate directory, exports the root key
  encrypted with a password, and, only with `CONFIRM_DELETE=yes`, deletes the root key from the node. The script
  can be re-run: it reuses the revocations of a previous run and exports the root key again, replacing the previous export.
- `revoke-intermediate-key.canton` applies the pre-signed revocations, without the root key. If an active delegation
  has no revocation (for example because the node joined a synchronizer after the revocations were signed), it applies
  the revocations it has and then fails, listing what is still active.

Impact and Migration:
- The scripts download and delete keys through the node's admin API, so `canton.parameters.enable-key-download = true`
  is required on the node while running `take-root-key-offline.canton`. Key download is a preview console command, so
  the console config also needs `canton.features.enable-preview-commands = true`.
- Once the root key is offline, the node can no longer authorize topology changes in its Authorized store: pass
  `store = <synchronizer id>` to topology commands that default to it. A participant also cannot join a new
  synchronizer with `connect`, because that issues the synchronizer trust certificate in the Authorized store.
- Keep the root key export and the revocations apart and protected by different passwords.

### Participant node operators

#### Offline transaction generation and signing (Topology Admin API)

- `<node>.topology.transactions.sign` and `<node>.topology.transactions.generate` console commands now work
  even if the participant is not connected to the synchronizer (for emergency situations). The new console command
  `<node>.topology.generate_and_sign` also works in the same situation.

#### Remote ACS reads via Sequencer Channels

- Support for `get_remote_acs` has been enabled by default for connected synchronizers on
  protocol versions 38 and above. The source and target participants must run Canton 3.8.2 or
  later, and so must at least one sequencer that both participants use for sequencer channels,
  with sequencer channels enabled.
- A participant uses for sequencer channels only the sequencers it reached first when connecting to
  the synchronizer, at least as many as its sequencer trust threshold. If `get_remote_acs` fails with
  "No sequencers … support channels", reconnecting the participants to the synchronizer may help.
- The underlying ACS replication configuration options are enabled by default under
  `canton.participants.<participant>.parameters.acs-replication-support` and include the ACS
  replication batch sizes. Setting it to `null` disables ACS replication.
- The configuration key `alpha-acs-replication-support` is deprecated. Its settings are moved to
  `acs-replication-support`.

### Synchronizer operators

#### Sequencer channel support

- Sequencer channels have been enabled with version 3.8.2 of Canton on synchronizers running
  protocol version 38 or above.
- The sequencer channel configuration options are enabled by default under
  `canton.sequencers.<sequencer>.parameters.sequencer-channel-support` and include configurations
  to limit the maximum number of concurrently active per-member and total sequencer channels as
  well as the maximum "time-to-live" (TTL) duration the sequencer channels are kept active.
  Setting it to `null` disables sequencer channels.
- The configuration key `alpha-sequencer-channel-support` is deprecated. Its settings are moved to
  `sequencer-channel-support`.

## Breaking changes

- **Throughput cap request type is optional**: `ThroughputCapByMessageTypeConfig.requestType`, the
  argument of `<sequencer>.traffic_control.set_throughput_cap` and the result of `get_throughput_cap`,
  is now an `Option[SubmissionRequestType]`. `None` applies the cap to requests of every type. Console
  scripts must wrap the request type in `Some(...)`, for example
  `ThroughputCapByMessageTypeConfig(requestType = Some(SubmissionRequestType.ConfirmationRequest))`.
  The configuration file format is unchanged; use `request-type = "any"` to cap all requests.

### Ledger API (application developers)

### All node operators

### Participant node operators

### Synchronizer operators

### Removal of deprecated features

<!-- Features deprecated in an earlier release that this release removes: the feature, the release that deprecated
it, and its replacement. -->

### Removal of protocol versions

<!-- Protocol versions no longer supported: the versions, and how to upgrade synchronizers still on them. -->

## Deprecations

<!-- The deprecated item, its replacement, and when it will be removed. -->

- Deprecated the `canton.participants.<participant>.parameters.ledger-api-server.indexer.batching-parallelism` configuration setting, which is no longer supported.
- The traffic enforcement endpoints deprecated in 3.7 (`TrafficService.PruneEvents`, the JSON endpoint `POST /v2/traffic/events/prune` and the console command `ledger_api.traffic.prune_events`) are now disabled by default, and calls fail with `DEPRECATED_API_DISABLED`. Use `TrafficService.Prune` instead.
  Setting `canton.participants.<participant>.features.deprecated.enable-deprecated-endpoints-37 = true` re-enables them until their removal in 3.9.
- The Ledger API `EventQueryService` (`GetEventsByContractId`, and the JSON endpoint `POST /v2/events/events-by-contract-id`)
  is deprecated and being superseded by `GetUpdates` request in Update service.
- Deprecated the stores per proposal in `GenerateTransactionsRequest` (Topology Admin API). The store should be now set on the request level.

## Minor Improvements

- Upgrade unshaded Netty dependencies to 4.1.142.Final to address a security vulnerability.

### Ledger API
- Higher default limit on the total number of event format filters. The default of
  `canton.participants.<participant>.ledger-api.size-limits.event-format-total-filters-size-limit` has been raised from 1000 to 10000.

### All node operators

### Participant node operators

### Synchronizer operators

- Sequencers export metrics of their sequencer channel pool under `daml.sequencer.channels`: the gauge `call-slots` (with a `state` label: `free`, `pending`, `waiting`, `active` or `ending`), and the counters `closed` and `rejected-calls` (each with a `reason` label).

## Security Fixes

<!--
Advisories first, then the other security fixes as a bullet list, including dependency updates for security
vulnerabilities (e.g. "Dependency updates to address security vulnerabilities: jackson 2.22.4, gRPC 1.85").
Remove this section if there are no security fixes.
-->

<!--
Advisory for a bug fix with a severity, e.g. (25-012, Low). For a Critical or High security fix, only once the
fix is deployed on MainNet:

### (YY-nnn, Risk): Title

#### Issue Description

#### Affected Deployments

#### Affected Versions

#### Impact

#### Symptom

#### Workaround

#### Likeliness

#### Recommendation
-->

- Updated Jackson databind and core to 2.23.1 and Jackson annotations to 2.23 to address a security vulnerability.

## Bug Fixes

<!-- The other bug fixes as a bullet list, not split by audience. -->

- Fix a bug in the in-memory version of the TrafficConsumedStore that would return incorrect traffic values for a member.
- Fixed a race condition in `SequencerSubscriptionPoolImpl` which could leave a sequencer
  subscription broken if sequencer connection fails between being obtained and subscription created.
- CantonBFT: fixed a race condition in the ISS module that could lead to committing different blocks
  on different nodes when a view change was triggered while a very slow DB operation was still in
  progress.
- Fixed inconsistent handling of passiveness during database lock recovery on sequencer nodes, where a write could be aborted as if the node were shutting down while the node still considered itself active.
- PagedUpdatesStream Ledger API endpoint, when requested with dynamic lower page bound at the moment when pruning was running, failed if any topology transactions felt into the currently pruned range. Now just pruned transactions are simply removed and the request succeeds.
- `topology.transactions.generate_onboarding_transactions` now generates the transactions from the given `temporaryStore`.
  Previously, a participant returned the identity transactions of its authorized store instead whenever they had the
  requested protocol version, which ignored a delegation to an intermediate key provided in the temporary store when the
  root namespace key is offline.
- A participant no longer starts ACS commitment processing for synchronizers it has fully migrated away from
  (`repair.migrate_synchronizer`) or whose connection config was deleted (`repair.delete_synchronizer_config`), when
  it restarts or a replica becomes active. Previously, after `repair.purge_deactivated_synchronizer` and a restart, the
  ACS digest processor for the purged synchronizer failed to start, and the next shutdown or transition to passive
  failed with `Unable to close ... DigestProcessorManager`, which made a replica crash when going passive.
- Fixed a bug where unassignments and assignments were always rejected if the admin party of the submitting
  participant was an observer, but not a signatory, of the contract. Only the mediators need to be upgraded.


## Compatibility

The following Canton protocol versions are supported:

| Dependency                 | Version                    |
|----------------------------|----------------------------|
| Canton protocol versions   | PROTOCOL_VERSIONS          |

Canton has been tested against the following versions of its dependencies:

| Dependency                 | Version                    |
|----------------------------|----------------------------|
| Java Runtime               | JAVA_VERSION               |
| Postgres                   | POSTGRES_VERSION           |
