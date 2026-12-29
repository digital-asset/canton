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
| yes        | yes                   | no      | yes            |

- Ledger API:
  - The JSON Ledger API no longer returns the details of security sensitive errors (internal errors, authentication
    and permission failures), matching the gRPC Ledger API.
  - `SubmitAndWait*` and `ExecuteAndWait*` track a command for at most `max-tracking-timeout` (default 5 minutes),
    even if the gRPC request deadline is longer.
- Configuration:
  - The database sequencer (`sequencer.type = database`), including its high-availability configuration
    (`high-availability`), is no longer supported. Use the BFT sequencer instead.
  - A participant fails to start if `ledger-api.command-service.default-tracking-timeout` exceeds
    `max-tracking-timeout`.

## What's New

### New protocol version

- New transaction protocol limit `TransactionProtocolLimits.maxViewsPerMessage` (default 100 000) bounds the number of view trees
  (`EncryptedMultipleViewsMessage.view_trees`) and of view hashes (`EncryptedMultipleViewsMessage.view_hashes`) in an
  encrypted views message. It applies from the dev protocol version and is carried on `v33` of the proto; stable versions
  are unchanged and must keep the default. It may later be merged with `maxTransactionRootViews` and `maxTransactionSubViews`.
- Starting with protocol version 39, a batch declares the decompressed size of the content of each of its envelopes
  (`CompressedBatch.decompressed_sizes`, carried on `v33` of the proto). Sequencers reject a submission request
  whose declared sizes sum to more than the dynamic synchronizer parameter `max_request_size`. Recipients decompress the
  view trees of an encrypted views message up to the declared size only.
  A transaction whose uncompressed view trees sum to more than `max_request_size` is rejected at submission with
  `SEQUENCER_REQUEST_FAILED`, even if its compressed request fits. To submit such transactions, raise `max_request_size`.

#### Signed content wire format

From the dev protocol version on, the sequencer API uses a new wire format for signed content.

- `SignedContent` carries exactly one signature.
- The new message `AggregatedSignedContent` carries the signatures of several sequencers on a
  sequenced event. The sequencer client uses it for storage only; it is not sent over the
  sequencer API.

### New participant inspection GRPC endpoints and admin commands
Added the following admin commands for inspection/investigation purposes:
- `<participant>.commitments.lookup_computed_acs_digests` (`LookupComputedAcsDigests` GRPC endpoint)
- `<participant>.commitments.lookup_acs_commitment_states` (`LookupAcsCommitmentStates` GRPC endpoint)

### For application developers

#### JWT Tokens Scoped to API areas

The Ledger API now restricts access to API areas based on the `scope` field in JWTs.

The `scope` field should be a space-separated list of restrictions.
The available API area restrictions are currently:

| Area       | Available restrictions                                              |
| :--------- | :------------------------------------------------------------------ |
| `base`     | `base:read`                                                         |
| `ledger`   | `ledger:read`, `ledger:act`, `ledger:execute`                       |
| `packages` | `packages:write`                                                    |
| `vetting`  | `vetting:write`                                                     |
| `parties`  | `parties:allocate`, `parties:self`, `parties:read`, `parties:write` |
| `users`    | `users:self`, `users:read`, `users:write`                           |
| `idps`     | `idps:read`, `idps:write`                                           |
| `time`     | `time:write`                                                        |
| `traffic`  | `traffic:self`, `traffic:read`, `traffic:write`                     |

Unrecognized restrictions are ignored.
If there are no recognized restrictions in the `scope` field, the token remains unrestricted,
which is backwards-compatible with previous releases.

Individual endpoints document what permissions are required to access them.
Many endpoints will still require additional party-level permissions, e.g. `CanExecuteAs(p)`.

These restrictions are set up so Participant admins, IDP admins and regular
users are still able to access the same endpoints of the API as in previous
releases in a backwards-compatible way.

When trying to access an unauthorized area of the API, a more precise error
message will be logged, indicating which restriction is missing.  For example,
for non-admins who try to upload a package, rather than the previous message:

> Claims do not authorize the use of administrative services.

The following message is now logged:

> Claims do not authorize packages:write methods of the Ledger API.

#### Ledger API: hosted parties snapshot

The Ledger API adds `GetHostedParties` (streaming) and `GetHostedPartiesPage` (paged) to query which participants
host parties on which synchronizers, with their permissions and hosting states. Applications can use this snapshot
to discover party hostings or initialize their topology view without replaying the full history of topology updates.

The snapshot is taken at `hosted_at_offset`, defaulting to the current ledger end for the initial request.
Continuation and page tokens preserve that offset. To keep the view up to date, stream topology updates with
`GetUpdates` starting from the snapshot's `hosted_at_offset`.

`party_filter` and `synchronizer_id_filter` can be used to limit the results to specified parties and/or synchronizers.
Only local participant hostings are returned unless `all_participants` is true. Hosting information for other
participants may be incomplete. Hosting information is public, so the results are not restricted by the caller's
party read rights.

#### Filtering updates by contract id

A new field `filtersByContractId` of type `ContractFilter` has been added to the `EventFormat`. It is supported by the
`GetUpdates` and `GetUpdatesPage` endpoints of the `UpdateService` and returns the updates related to the given contract
ids. The filter cannot be combined with `filtersByParty` or `filtersForAnyParty`. Endpoints that do not support it reject
requests that event format field set with `INVALID_ARGUMENT`.

This replaces the `EventQueryService`, which is now deprecated (see [Deprecations](#deprecations)).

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

### All node operators

#### ML-DSA-65 signing is generally available

ML-DSA-65 is no longer experimental and can be used without `<node>.crypto.enable-experimental = true`.
In earlier versions, nodes only accepted ML-DSA-65 with that setting.

Nodes keep their default signing scheme. To use ML-DSA-65 by default, set
`<node>.crypto.signing.algorithms.default = ml-dsa-65` and `<node>.crypto.signing.keys.default = ml-dsa-65`.
A node with an encrypted private key store cannot hold ML-DSA-65 private keys, because they exceed the size that
the KMS can encrypt. Config validation rejects ML-DSA-65 as the default signing scheme of such a node, and
generating or importing an ML-DSA-65 key on it fails. The node can still verify ML-DSA-65 signatures of other
nodes. To use ML-DSA-65 with a KMS, store the keys in the KMS (`<node>.crypto.provider = kms`).

ML-DSA-65 signatures (about 3.3 KB) and public keys (about 2 KB) are much larger than their EC counterparts
(about 100 bytes or less). Members that sign with ML-DSA-65 therefore pay more traffic on synchronizers with
traffic control, and topology transactions with ML-DSA-65 keys are larger.

New synchronizers created without explicit `required-signing-algorithm-specs` and `required-signing-key-specs`
require ML-DSA-65, so every member must allow it. Members on earlier versions need
`<node>.crypto.enable-experimental = true` to connect to such a synchronizer, and nodes with an explicit
`<node>.crypto.signing.algorithms.allowed` or `<node>.crypto.signing.keys.allowed` must include `ml-dsa-65`.
Alternatively, configure the required signing specs of the synchronizer without ML-DSA-65.
The parameters of existing synchronizers do not change, but a logical synchronizer upgrade can change them.
A successor synchronizer with default static parameters (`StaticSynchronizerParameters.defaults`) requires ML-DSA-65
as well, with the same consequences for its members. To keep the signing specs of the current synchronizer, set the
required signing specs of the successor explicitly.

External parties can sign with ML-DSA-65. The Ledger API accepts `SIGNING_ALGORITHM_SPEC_ML_DSA_65` signatures
for external party onboarding and interactive submissions. In earlier versions, the Ledger API rejected them.

The built-in AWS KMS and GCP KMS support ML-DSA-65 keys and signatures. The KMS Driver API v1 also supports
ML-DSA-65 (`SigningKeySpec.MlDsa65` and `SigningAlgoSpec.MlDsa65`). A node with a KMS driver can use ML-DSA-65 if
its driver reports these specs as supported. In earlier versions, nodes with a KMS driver could not use ML-DSA-65.
Existing drivers built against an earlier version of the API load and work without changes. Driver
authors who add ML-DSA-65 can check their driver with the conformance tests in `kms-driver-testing`, which cover
ML-DSA-65 if the driver reports it as supported. Drivers that match on the signing specs must handle the new
cases when they are recompiled against the new API. A driver that uses the ML-DSA-65 specs does not work on Canton
versions whose KMS Driver API lacks them, because these classes do not exist there. Nodes of earlier minor
versions that use such a driver must first upgrade to a patch release of their minor version in which ML-DSA-65 is
generally available.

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

#### Contract store batch writer
The contract store batch reader and writer parameters have been cleaned up.
The read setting moved from `canton.participants.par.parameters.batching.contract-store-aggregator` to
`canton.participants.par.parameters.batching.contract-store-read-aggregator`. The
write parameters are now under `contract-store-write-aggregator` instead of
the default `aggregator` that is used in other places. An additional parameter
`canton.participants.par.parameters.batching.contract-store-write-max-batch-size-bytes`
allows to limit the maximum size of a batch in bytes. The default is 4 MiB.

### Synchronizer operators

#### Rate limiting of requests on the sequencer public api

The sequencer public api can now reject requests that arrive faster than a configured rate, per gRPC method and
per client IP. This protects a sequencer from a client that sends far more requests than it needs to, whether by
accident or on purpose, before those requests reach the database. A rejected request fails with
`SERVER_OVERLOADED` and the gRPC status `ABORTED`, and is retryable after five seconds.

Rate limiting is off unless configured. A minimal configuration limits every method to a shared rate:

```
canton.sequencers.<sequencer>.public-api.rate-limiting {
  global.rate-per-second = 200
  default.rate-per-second = 100
}
```

Per client IP limits are off by default for `default` and for the entries of `rate-limiters`, and they are enabled
per limiter. They are also off for `global` as soon as the `global` section is written out, as in the example above.
Leaving `global` out entirely is different: its own default caps every client IP at 10 requests per second across
all methods, on top of the overall 200 per second. Every limit that applies has to pass, so that cap also constrains
the per method and per network overrides below. Setting `global.rate-per-second` is enough to switch it off.

Overrides for a single client or network are keyed by an IP network in CIDR notation:

```
canton.sequencers.<sequencer>.public-api.rate-limiting {
  global.rate-per-second = 200
  default {
    rate-per-second = 100
    per-client-ip {
      enabled = true
      limit.rate-per-second = 10
      attribute-overrides {
        "10.0.0.0/8".rate-per-second = 50
      }
    }
  }
  rate-limiters {
    "com.digitalasset.canton.sequencer.api.v30.SequencerService/SendAsync".rate-per-second = 50
  }
}
```

Note the quotes. The keys of `rate-limiters` and of `attribute-overrides` contain dots and slashes, which HOCON
reads as path separators.

Rejections are logged at a throttled rate, `throttle-logging-rate-per-second` (default 10), named and defaulted
like `limits.throttle-logging-rate-per-second`, so that a flood of rejected requests cannot become a flood of logs.

A client IP is taken from the headers named in `client-ip-headers`, which defaults to `x-forwarded-for` and
`x-real-ip`, and falls back to the TCP socket address. Those headers are set by the client, so they can be trusted
only if a proxy the client cannot bypass overwrites them. Clients are limited per IPv6 `/64` rather than per
address, because a single client is typically assigned a whole `/64` and could otherwise get a fresh budget for
every request. For the same reason an `attribute-overrides` key for IPv6 has to be a `/64` or wider, and the node
refuses to start if it is not.


## Breaking changes

### Moved from Scalaz to Cats in daml-lf-api-type-signature

The `daml-lf-api-type-signature` library no longer depends on Scalaz and instead
uses Cats - this is part of a long ongoing migration away from Scalaz. The
changes are highly mechanical, so those depending on daml-lf-api-type-signature
should find migrating their code comparatively simple, but it is a breaking change for those depending on this library.

### `JoseService.GetJwks` changes `alg` for Ed25519 keys

The `JoseService.GetJwks` endpoint, and its JSON API counterpart, now return
`alg=Ed25519` for Ed25519 keys, as specified and recommended by
<https://datatracker.ietf.org/doc/html/rfc9864>.
Previously it reported `alg=EdDSA`, the polymorphic identifier from
<https://datatracker.ietf.org/doc/html/rfc8037>, which RFC 9864 deprecates.

The key itself is unchanged: `kid`, `kty`, `crv` and `x` keep their values.
Only clients that select keys from the JWKS by `alg == "EdDSA"` must now also
accept `"Ed25519"`. For authentication, we accept Party JWTs signed with either
`alg` value (`EdDSA` or `Ed25519`).

## Minor Improvements
Minimum release versions can now be specified for each protocol version.
This allows to force binary upgrades (by)locking out older versions in case
of security issues or serious in-compatibilities.

The setting is available as
```
canton.sequencers.mysequencer.parameters.minimum-client-binary-version = {
    "36" : "3.6.2"
}
```

### Ledger API (application developers)

- **Bounded command tracking timeout**: `CommandService.SubmitAndWait*` and `InteractiveSubmissionService.ExecuteAndWait*`
  now track a command for at most
  `canton.participants.<participant>.ledger-api.command-service.max-tracking-timeout` (default 5 minutes), even if the
  gRPC request deadline is longer. Afterward, the call fails with `REQUEST_TIME_OUT`, while the command may still
  complete. Requests without a deadline still use `default-tracking-timeout`.
- **Key specs in the external signing examples**: the scripts in `examples/08-interactive-submission` take `--key-spec`
  with one of `ed25519`, `p256`, `p384`, `secp256k1` or `ml-dsa-65`, and default to `ml-dsa-65` (OpenSSL 3.5 or later;
  the Python scripts need `cryptography` 48 or later). The key specs are defined in `key_specs.json`.
  `external_party_onboarding.sh` takes an existing key with `--private-key`; otherwise it generates `<party>_private_key.der`
  instead of reusing `private_key.der`.
- **Traffic cost reservations for in-flight submissions**: Traffic enforcement now reserves the cost
  of each submission until it's charged or released, or until two minutes after its max sequencing
  time. Balance checks use `balance - reserved`, so concurrent submissions can't pass using funds
  already reserved by another submission.

  For transactions that need reassignments, the participant reserves the total estimated request cost
  before the first reassignment and uses that amount for the individual send reservations. As with
  other estimated cost checks, the estimate is multiplied by
  `canton.participants.<participant>.traffic-accounting.estimate-multiplier` (default `1.0`).
  The balance can go negative if the actual cost is higher than estimated, so increase the multiplier
  if this happens.

  `TrafficService.GetAccount`, `ListAccounts` and `UpdateAccount` (including their JSON endpoints)
  now return a `reserved` field. `balance` still means credits minus debits.

  The balance checks during `PrepareSubmission` and before the first reassignment now count only
  estimated request costs, since TEA doesn't charge for confirmation responses. The estimates in
  the prepare response are unchanged.

### All node operators
- The `sequencer_connection.modify` and `synchronizers.modify` commands fail if an attempt is made
  to modify a sequencer connection with unknown sequencer alias. Previously, the command would have
  succeeded without making any modifications which is unexpected behavior. Failing explicitly
  ensures that the caller fixes the sequencer alias.
- `SequencerConnections.modify` and `SequencerConnections.withCertificates` methods now return
  `Either`. Also, the `modify`, `addEndpoints` and `withCertificates` methods of
  `SequencerConnections` now return `Either.Left` if the provided sequencer alias is not found
  among the sequencer connections.

### Participant node operators

- **Default tracking timeout must not exceed the max tracking timeout**: a participant now fails to start if
  `ledger-api.command-service.default-tracking-timeout` is greater than the new
  `ledger-api.command-service.max-tracking-timeout` (default 5 minutes). If you have set `default-tracking-timeout`
  above 5 minutes, also set `max-tracking-timeout` to at least the same value.
- **Indexer reconnect warns later while it waits for synchronizer processing to drain**: when a participant
  reconnects to a synchronizer, the indexer waits until the processing of the previous connection has drained. That
  wait now retries with backoff and only escalates to WARN after about 10 seconds of waiting, instead of after 2
  seconds.
- **Self-funded traffic purchases (experimental)**: with traffic enforcement and `daml-credit` top-ups enabled, a
  submission whose account balance doesn't cover its traffic cost can now be paid for by the traffic that its own
  transaction credits to the same account. Enable it with
  `traffic-accounting.traffic-enforcement-server.top-up.self-funded-purchases.enabled = true`. The account's available
  balance minus the cost may then go below zero by at most `self-funded-purchases.max-overdraft` (default 100000);
  beyond that, the submission fails with `TRAFFIC_ACCOUNT_OVERDRAFT_LIMIT_EXCEEDED`. The estimated-cost checks during
  interactive preparation and before the first send of a transaction that needs reassignments apply the same rule.
- **Traffic account synchronizer permissions (experimental)**: With traffic accounting enabled,
  operators can restrict which synchronizers each account can use, with an `allowlist` or
  `denylist` of logical synchronizer IDs per account:

  ```
  canton.participants.<participant>.traffic-accounting.account-synchronizer-permissions {
    # Only the listed synchronizers.
    "canton.network/payments" { mode = allowlist, synchronizers = ["da::1220..."] }
    # Every synchronizer except the listed ones.
    "canton.network/ops" { mode = denylist, synchronizers = ["acme::1220..."] }
    # No synchronizer with traffic control enabled.
    "canton.network/blocked" { mode = allowlist, synchronizers = [] }
  }
  ```

  Quote account IDs, because HOCON splits unquoted keys at dots and colons. Accounts without a rule
  can use every synchronizer. Rules match exact IDs, so a mistyped account ID or denylisted
  synchronizer ID leaves the account unrestricted.
  A transaction fails with `TRAFFIC_ACCOUNT_SYNCHRONIZER_PERMISSION_DENIED` if the account isn't
  allowed to use the target synchronizer or any reassignment source that has traffic control enabled.
  Interactive preparation and execution each check the account named in their own request.
  Manual reassignments are checked separately: unassignments on the source synchronizer and
assignments on the target. An unassignment can succeed even if the account isn't allowed to
use the target synchronizer, in which case the subsequent assignment with that account can fail.
  If the participant can't check whether traffic control is enabled, the submission fails with
  `TRAFFIC_CONTROL_LOOKUP_FAILED`.

### Synchronizer operators

- BFT sequencers now reject availability batches and proofs of availability with an epoch number
  below the bootstrap epoch (-1), logging a warning instead of failing.

### Removal of deprecated features

<!-- Features deprecated in an earlier release that this release removes: the feature, the release that deprecated
it, and its replacement. -->

### Removal of protocol versions

<!-- Protocol versions no longer supported: the versions, and how to upgrade synchronizers still on them. -->

Protocol version 36 is no longer supported. Upgrade synchronizers on protocol version 36 to a supported protocol version
with a Canton 3.8 release before upgrading the nodes to this release.

## Deprecations

<!-- The deprecated item, its replacement, and when it will be removed. -->

- Deprecated the `canton.participants.<participant>.parameters.ledger-api-server.indexer.batching-parallelism` configuration setting, which is no longer supported.
- The traffic enforcement endpoints deprecated in 3.7 (`TrafficService.PruneEvents`, the JSON endpoint `POST /v2/traffic/events/prune` and the console command `ledger_api.traffic.prune_events`) are now disabled by default, and calls fail with `DEPRECATED_API_DISABLED`. Use `TrafficService.Prune` instead.
  Setting `canton.participants.<participant>.features.deprecated.enable-deprecated-endpoints-37 = true` re-enables them until their removal in 3.9.
- The Ledger API `EventQueryService` (`GetEventsByContractId`, and the JSON endpoint `POST /v2/events/events-by-contract-id`)
  is deprecated and being superseded by `GetUpdates` request in Update service.

## Minor Improvements
- The representative package id set by `repair.rollback_unassignment` will be the source validation package used in the unassign.
- The default sychronizer transaction tree depth limit has been set to 64
- Upgraded "com.auth0:jwks-rsa" from 0.21.2 to 0.24.2
- If the `FutureSupervisor` is enabled (`canton.monitoring.logging.log-slow-futures = true`), setting
  `canton.monitoring.logging.cap-slow-futures-logging-at-info = true` (default `false`) will cap the log level of slow futures at `INFO`
  instead of `ERROR`.
- Party JWTs now support tokens signed by keys using the secp256k1 curve (as defined in <https://datatracker.ietf.org/doc/html/rfc8812>),
  as well as post-quantum ML-DSA-65 keys (as defined in <https://datatracker.ietf.org/doc/html/rfc9964>).
  Note that ML-DSA-65-based JWTs have particularly large signatures (3309 bytes) so they may be unsuitable when
  your infrastructure uses HTTP proxies that do not support large headers.
- Party JWTs now support the fully-specified `alg=Ed25519`
  (as defined in <https://datatracker.ietf.org/doc/html/rfc9864>) in addition
  to the deprecated, polymorphic `alg=EdDSA`.
- **Consolidated `com.daml` base libraries**: the small base libraries are merged into four published artifacts.
  Package names and classes are unchanged, so only the dependency coordinates need updating:
  - `com.daml:base-util`: `scala-utils`, `nonempty`, `nameof` and `logging-entries`.
  - `com.daml:base-observability`: `contextualized-logging`, `observability-metrics`, `observability-tracing`, `executors`,
    `base-errors`, `util-external`, `util-observability` and `daml-grpc-utils`.
  - `com.daml:base-runtime`: `ports`, `rs-grpc-bridge`, `rs-grpc-pekko`, `daml-resources`,
    `resources-pekko`, `resources-grpc` and `ledger-resources`.
  - `com.daml:base-security`: `daml-tls`, `daml-jwt` and `base-validation`.
  - `crypto` is merged into `com.daml:daml-lf-data`. Its classes move from `com.daml.crypto` to
    `com.digitalasset.daml.lf.data.support.crypto`.

  The base libraries are now compiled to Java 17 bytecode instead of Java 8, so they require Java 17 or later at runtime.

### Ledger API

- The repair service operations are now stored as dedicated event types in the indexer DB. This change has no impact neither on the repair service API nor the Ledger API update/ACS serving.

### All node operators

- New console command `keys.secret.download_signing_private_key_pkcs8_encrypted` downloads the private key of a
  signing key pair as an encrypted PKCS#8 PEM, which standard tools such as `openssl` read with the password. It
  lets an operator keep a key, such as the root namespace key of a node, on a machine without Canton. The key is
  never in clear text on the wire or in the result. It needs `canton.parameters.enable-key-download = yes`.

- The `sequencer-client.traffic-control.extra-traffic-purchased` metric is now set when the node connects to a
  synchronizer, using the traffic state returned by the sequencer. Previously it stayed at 0 after a restart until
  the next traffic top-up.

- An overloaded version of the `sequencer_connection.modify` command was added that accepts
  a `SequencerId` instead of a `SequencerAlias` to select the specific sequencer connection to
  modify. The command fails if no sequencer connection matches the given id, or if several sequencer
  connections have the given id. The rest of the synchronizer connection config is left unchanged.

- `crypto.parallelism.signature-verification-parallelism` (default 10) now also limits topology signing: how many keys
  sign one topology transaction at once, and how many topology transactions one sign request processes at once.
  A higher value allows more signing operations to run at the same time, a lower one fewer; `1` signs one at a time.
  The default is suitable unless you have a specific reason to change it.

### Participant node operators

- `LOCAL_VERDICT_FAILED_MODEL_CONFORMANCE_CHECK` rejections caused by unvetted packages are now logged at `INFO` instead
  of `WARN` when the package was vetted at submission time within `topologyChangeWarnDelay`.
- New console command `synchronizers.modify_sequencer_connection` modifies a single
  sequencer connection of an existing synchronizer connection. The sequencer connection to modify is
  identified by the given sequencer alias or sequencer id. The command fails if no sequencer
  connection matches the given alias or id, or if several sequencer connections have the given
  sequencer id. The rest of the synchronizer connection config is left unchanged.
- Result of the `synchronizers.list_connected` command now contains the sequencer connections
  of each synchronizer.
- `repair.delete_synchronizer_config` (and `ParticipantRepairService.DeleteSynchronizerConnectionConfig`) has a new
  optional parameter `unregister`. With `unregister = true`, the command also removes the synchronizer from the
  participant's registered synchronizers, so that its stores are no longer loaded on restart and pruning no longer
  considers it. Use it to clean up a synchronizer after `repair.migrate_synchronizer` and
  `repair.purge_deactivated_synchronizer`. It requires the participant to be disconnected from the synchronizer, and
  also works if the config was already deleted. Without the parameter, the command behaves as before.
- Pruning a participant that still has a registered synchronizer without a connection config (e.g. after
  `repair.delete_synchronizer_config` without `unregister`) now fails with `UNSAFE_TO_PRUNE`, naming the
  synchronizer and the command to remove its registration, instead of `INTERNAL_PRUNING_ERROR`.
- The `daml.participant.sync.reassignments.submitted` metric has a new label `origin`, which shows why a reassignment
  was submitted: `manual` for explicit reassignment commands, `automatic` for the reassignments needed to submit a
  transaction, and `automatic-assignment` for the assignments that the participant submits on its own after an
  unassignment. Queries that expect a single time series per type and synchronizer pair must aggregate over `origin`.
- The new histogram `daml.participant.sync.reassignments.duration` shows how long reassignments take, in milliseconds:
  the time from the record time of the unassignment to the finalization of the assignment. The value is approximate,
  because the two timestamps come from different synchronizers. A negative value is recorded as zero.

- The behavior of the Ledger API contract cache is adapted to invalidate contract entries
  for incoming Ledger API updates archiving contracts on the write-back path,
  leaving more room for active contracts. Archived contracts are still cached when looked up (i.e. on read-through).
  This significantly improves the cache hit rate for workflows that mostly read active contracts. To restore the previous
  behavior, for example when commands frequently contend on the same contracts, set
  `canton.participants.<participant>.ledger-api.index-service.invalidate-contract-state-cache-on-archival-write-back = false`.

### Synchronizer operators

## Security Fixes

* Starting with protocol version 39, the hash over the initial topology state will cover additional fields of the
  topology transaction to be able to detect deviations from the expected state by the sequencer that serves the state.

### JDK Base Image Critical Fixes
- JDK base image has been upgraded to 21.0.13.1_2, incorporating several key security patches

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

## Bug Fixes

<!-- The other bug fixes as a bullet list, not split by audience. -->

- The JSON Ledger API leaked the details of errors whose category requires redaction (internal errors, security
  alerts, authentication and permission failures, unimplemented operations) when they were raised inside the JSON
  API itself. They are now redacted as on the gRPC Ledger API, see
  [JSON Ledger API redacts security sensitive errors](#json-ledger-api-redacts-security-sensitive-errors).
- The JSON Ledger API now bounds the size of each inbound websocket message by its `max-inbound-message-size`
  (default 10 MiB), as it already did for HTTP request bodies. A message above the limit, including one split into
  many fragments, is rejected with the new error code `JSON_API_WEBSOCKET_MESSAGE_TOO_LARGE` before it is assembled
  in memory, and the connection is closed. Binary websocket messages, which no JSON Ledger API endpoint accepts,
  are rejected with the new error code `JSON_API_WEBSOCKET_BINARY_MESSAGE_NOT_SUPPORTED` without being read.
- The JSON Ledger API checks that the caller of `POST /v2/dars`, `POST /v2/dars/validate` and the legacy
  `POST /v2/packages` holds the admin claim for the participant before it reads the request body, and reads the body
  without blocking a thread. Previously, many slow or stalled DAR uploads, even unauthenticated ones, could occupy
  every thread of the JSON API and make it unresponsive.
- A DAR upload to the JSON Ledger API that is larger than `max-inbound-message-size` is rejected with HTTP status 413
  and the new error code `JSON_API_REQUEST_BODY_TOO_LARGE` instead of an internal error.
- The default service of the gRPC health server (`monitoring.grpc-health-server`) now reports `NOT_SERVING` instead of
  `SERVING` until database migrations and storage initialization finish, like the HTTP readiness endpoint.

  Deployments using gRPC readiness probes may need longer timeouts for tooling that waits for readiness (e.g.
  `helm install --wait`) when migrations take longer. gRPC startup probes should use the `liveness` service instead,
  to avoid failing during migrations.
- A command whose deduplication duration reaches before the earliest representable timestamp is now rejected with
  `INVALID_DEDUPLICATION_PERIOD`, reporting the longest supported duration, instead of failing with an internal
  error.
- Fixed a regression where authentication was introduced on the JSON Ledger API `/v2/version` endpoint, which
  should be public.
- When enriching contract keys use the target package id, not the creating package.
- Fixed inconsistent handling of passiveness during database lock recovery on sequencer nodes, where a write could be aborted as if the node were shutting down while the node still considered itself active.
- The console command `sequencer.traffic_control.traffic_state_of_members_at_timestamp` (and the underlying
  `TrafficControlState` request with an exact timestamp selector) now returns the traffic state at the requested timestamp.
  Previously it could return the state at a later timestamp. An empty member list returns every member (except
  sequencers) registered at the timestamp, including disabled ones and members that left the topology, which are
  returned as they were when they last consumed traffic (with full base traffic if they never did). A consumption at the timestamp is included,
  whereas a top-up sequenced at the timestamp only takes effect right after it. A timestamp the sequencer has not
  sequenced yet fails with `REQUESTED_TIMESTAMP_IN_THE_FUTURE`. A timestamp at or below the sequencer's pruning point or
  onboarding point, or before the upgrade time on the successor of an LSU, fails with the new error code
  `REQUESTED_TIMESTAMP_PRUNED`.
- Fixed a race condition during DAR uploads where packages were published to the participant's in-memory package
  metadata view one by one instead of atomically, which could cause concurrent `GetPreferredPackages` requests
  or topology package dependency resolution to fail with `INTERNAL: Missing package-id ... in package metadata view`.
- Fixed the documentation of `begin_offset_exclusive` in `GetUpdatesPageRequest` of the Ledger API. Only leaving the field unset starts from the pruning offset (or from the beginning of the ledger if the participant was not pruned yet). Setting it to zero always starts from the beginning of the ledger, and the request fails if the ledger has been pruned. The behavior is unchanged.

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
