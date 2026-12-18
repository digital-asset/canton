# base-observability

Published as `com.daml:base-observability`. The middle layer of the base libraries:

```
base-util  <-  base-observability  <-  base-runtime
                                   <-  base-security
```

It holds the cross-cutting concerns that almost every Canton and Daml component uses: logging,
tracing, metrics, error codes and the execution contexts they run on. The Daml-LF interpreter and
engine depend on it (for `NamedLoggerFactory`, `TraceContext`, `ErrorLoggingContext` and the metrics
API), as do the Ledger API, admin API and traffic enforcement projects. It does not depend on any
networking stack, so the engine can use it without pulling in Netty, TLS or JWT libraries.

## Contents

| Package | Purpose |
|---|---|
| `com.daml.logging`, `com.digitalasset.canton.logging` | loggers, logging contexts, the rewriting appender |
| `com.daml.tracing`, `com.digitalasset.canton.tracing`, `com.digitalasset.canton.telemetry` | `TraceContext`, W3C propagation, OpenTelemetry setup |
| `com.daml.metrics` | the metrics API, OpenTelemetry and no-op implementations, gRPC and stream instrumentation |
| `com.digitalasset.base.error` | error codes, error categories and their gRPC representation |
| `com.daml.grpc` | gRPC status and exception helpers (no transport) |
| `com.daml.executors` | instrumented execution contexts and executor services |
| `com.digitalasset.canton.{config,util,concurrent,lifecycle,discard,time}` | small utilities that the above need |

The resources `rewrite-appender.xml` and `rewrite-async-appender.xml` are included by the logback
configurations of Canton nodes and of the tests (see `base/logback-test`).

## Dependency budget

Compile dependencies include logback, slf4j, OpenTelemetry, gRPC API (not a transport), protobuf and
ScalaPB runtime, Pekko streams, pureconfig, cats, shapeless and monocle (Jackson and OkHttp come in
transitively through logstash and the OTLP exporter). The gRPC Netty transport, TLS and JWT
libraries and circe are not allowed here.

## Rules of thumb

Put code here if:

1. **It is about observing or reporting**: logging, tracing, metrics, error codes, error
   classification, or turning errors into gRPC statuses.
2. **Or it is needed by such code**: execution contexts that are instrumented, configuration value
   types used by logging or telemetry configuration, small utilities they share.
3. **The Daml-LF engine (or another non-networked component) could need it.** If only servers or
   clients need it, it belongs in `base-runtime`.
4. **It doesn't open sockets, bind ports, load certificates or verify tokens.** Those belong in
   `base-runtime` or `base-security`.
5. **It doesn't depend on Canton domain types** (topology, synchronizers, protocol messages). Those
   belong in `community-base` or higher.

Also check whether the code could go down to `base-util`: if it is pure, needs none of the
dependencies above and the Daml-LF data model needs it, put it there instead.

Do **not** put here:
- networking, gRPC servers and channels, port allocation (use `base-runtime`);
- TLS, JWT and API input validation (use `base-security`);
- resource management (`ResourceOwner` and friends, use `base-runtime`);
- Canton protocol or node logic (use the `community-*` projects);
- test helpers (use `testing-utils`).

New third-party dependencies here reach the Daml-LF engine and every Canton component. Prefer adding
them to `base-runtime`, `base-security` or a higher project when possible.
