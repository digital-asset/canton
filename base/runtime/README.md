# base-runtime

Published as `com.daml:base-runtime`. It sits on top of `base-observability`, next to
`base-security`:

```
base-util  <-  base-observability  <-  base-runtime
                                   <-  base-security
```

It holds the building blocks for running a service: managing resources, exposing and calling gRPC
endpoints and port handling. Its users are processes and services (Canton nodes, the
Ledger API server, client tools, test harnesses), not the Daml-LF libraries. No Daml-LF project
depends on it.

## Contents

| Package | Purpose |
|---|---|
| `com.daml.resources`, `com.daml.resources.{pekko,grpc}`, `com.daml.ledger.resources` | `ResourceOwner`: acquiring and releasing resources in order |
| `com.daml.grpc.adapter` | bridges between gRPC streams, Reactive Streams and Pekko streams |
| `com.daml.ports` | ports, free port lookup, port files and locks |

## Dependency budget

On top of `base-observability`: Netty-based gRPC transport and stubs, Reactive Streams and Pekko. This is the place for dependencies that only services and clients need.

## Rules of thumb

Put code here if:

1. **It is about running or connecting to a service**: servers, channels, stream adapters,
   ports, process lifecycle.
2. **Or it manages resources**: anything built around `ResourceOwner`, acquisition and release.
3. **It is generic**: it would make sense outside Canton (in the daml repository or another
   service). Code that knows about Canton nodes, synchronizers or the Ledger API data model belongs in
   the `community-*` or `ledger-*` projects.
4. **It needs a dependency that `base-observability` doesn't allow** (Netty, Reactive Streams, Pekko, ...).

Before adding code here, check whether it can go lower:
- it only logs, traces, records metrics or reports errors: `base-observability`;
- it is pure and the Daml-LF data model needs it: `base-util`.

Lower is better for reuse; higher is better for the footprint of consumers that don't need it.

Do **not** put here:
- TLS, JWT or API input validation (use `base-security`);
- Canton protocol or node logic (use the `community-*` projects);
- test helpers and fixtures (use `testing-utils`). `JwtSigner` (formerly in `daml-jwt`) and
  `AdjustableClock` (formerly `daml-adjustable-clock`) live there now.

## Testing

Tests use the shared `log/canton_test.log` configuration from `base/logback-test`.
