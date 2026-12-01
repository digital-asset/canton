// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// NOTE: This is in a ZIO package because ZIOSpecAbstract.runSpecWithSharedRuntimeLayer and TestArgs
// are private[zio].
package zio.test.quiet

import zio.*
import zio.test.*

/** Keeps the ZIO Test reporter from printing passing tests when running on CI; failures are still
  * printed.
  */
trait QuietTestReporter extends ZIOSpecAbstract:

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  override def runSpecWithSharedRuntimeLayer(
      fullyQualifiedName: String,
      spec: Spec[Environment & TestEnvironment & Scope, Any],
      testArgs: TestArgs,
      runtime: Runtime[?],
      eventHandlerZ: ZTestEventHandler,
      console: Console,
  )(implicit trace: Trace): UIO[Summary] =
    val reportingRuntime =
      if QuietTestReporter.onCi then
        runtime
          .asInstanceOf[Runtime[TestOutput]]
          .mapEnvironment(env =>
            env.add[TestOutput](new QuietTestReporter.PassingFilterOutput(env.get[TestOutput]))
          )
      else runtime
    super.runSpecWithSharedRuntimeLayer(
      fullyQualifiedName,
      spec,
      testArgs,
      reportingRuntime,
      eventHandlerZ,
      console,
    )

object QuietTestReporter:

  private val onCi: Boolean = sys.env.contains("CI")

  /** Drops the events of passing tests before they reach the printer. */
  private[quiet] final class PassingFilterOutput(underlying: TestOutput) extends TestOutput:

    override def print(executionEvent: ExecutionEvent): UIO[Unit] =
      executionEvent match
        case test: ExecutionEvent.Test[?] if test.test.isRight => ZIO.unit
        case other => underlying.print(other)
