# base-util

Published as `com.daml:base-util`. The lowest of the base libraries:

```
base-util  <-  base-observability  <-  base-runtime
                                   <-  base-security
```

It is the only base library that the Daml-LF data model (`daml-lf-data`, `daml-lf-language`,
`daml-lf-archive`, `daml-lf-transaction`, `daml-lf-parser`, ...) depends on. Everything in it ends up on
the classpath of every Daml-LF consumer, including the targets in the daml repository. Keeping this
library small is therefore the main design goal.

## Contents

| Package | Purpose |
|---|---|
| `com.daml.scalautil` | small Scala language helpers (`Statement`, `ImplicitPreference`, ...) |
| `com.digitalasset.nonempty` | the `NonEmpty` collection wrapper and its cats instances |
| `com.daml.nameof` | the `nameOf` macro |
| `com.daml.logging.entries` | structured logging values, independent of any logging backend |

## Dependency budget

Compile dependencies are limited to the Scala library and reflection (for macros), cats
and slf4j-api. There is no logging backend, no gRPC, no protobuf, no Pekko, no
OpenTelemetry and no configuration library.

## Rules of thumb

Put code here if **all** of the following hold:

1. **A Daml-LF data model project needs it.** If only canton or the engine needs it, it belongs in
   `base-observability` or higher. This library is not a general place for helpers.
2. **It is pure.** No I/O, no threads or execution contexts, no logging calls, no clocks, no
   configuration loading. Values and functions only.
3. **It needs no new third-party dependency.** Adding a jar here adds it to every Daml-LF user. If the
   code needs something beyond the budget above, it doesn't belong here.
4. **It depends on nothing else in the build** (except `wartremover-annotations`). This library is a
   leaf.

Typical examples: collection wrappers and type classes, small syntax extensions, macros, value types
used to describe (not perform) logging, wrappers around plain JDK APIs.

Do **not** put here:
- anything that logs, traces or records metrics (use `base-observability`);
- error codes and gRPC status handling (use `base-observability`);
- anything that opens sockets, files or servers, or manages resources (use `base-runtime`);
- test helpers (use `scalatest-utils` or `testing-utils`).

When in doubt, start in a higher library. Moving code down later is easy; removing a dependency from
every Daml-LF consumer is not.
