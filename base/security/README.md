# base-security

Published as `com.daml:base-security`. It sits on top of `base-observability`, next to
`base-runtime`:

```
base-util  <-  base-observability  <-  base-runtime
                                   <-  base-security
```

It holds the code that authenticates peers and checks untrusted input: TLS configuration, JWT
handling and validation of strings received through an API. Its users are Canton nodes, the Ledger
API server and the JSON API, client tools and test harnesses. Neither `base-runtime` nor any Daml-LF
project depends on it, so the auth0 JWT library and circe stay off their classpath.

## Contents

| Package | Purpose |
|---|---|
| `com.daml.tls` | TLS configuration, protocol versions, revocation checking |
| `com.daml.jwt` | JWT parsing, verification and key handling (see `src/main/scala/com/daml/jwt/README.md`) |
| `com.digitalasset.base.validation` | string validation for API input |

The test resources contain the certificates used by the TLS tests here and in other projects
(`test-certificates/`, regenerated with `gen-test-certificates.sh`). Projects that need them depend on
`base-security % "test->test"`.

## Dependency budget

On top of `base-observability`: the auth0 JWT library, circe (core and parser), Netty-based gRPC
transport (for its TLS support) and scopt (for the TLS command line options). Add a dependency here
only if the security code itself uses it.

## Rules of thumb

Put code here if:

1. **It is about trust**: TLS, certificates, authentication tokens, key handling, or validating
   input that comes from outside the process.
2. **It is generic**: it would make sense outside Canton (in the daml repository or another
   service). Canton-specific authorization (Ledger API claims, user management, participant
   admin rights) belongs in the `community-*` or `ledger-*` projects.
3. **It needs a dependency that `base-observability` doesn't allow** (JWT libraries, circe, ...).

Do **not** put here:
- networking, gRPC stream adapters, resource management or port handling (use `base-runtime`);
- code that only logs, traces, records metrics or reports errors (use `base-observability`);
- test helpers and fixtures (use `testing-utils`). `JwtSigner` (formerly in `daml-jwt`) lives there.

## Testing

Tests use the shared `log/canton_test.log` configuration from `base/logback-test`.
