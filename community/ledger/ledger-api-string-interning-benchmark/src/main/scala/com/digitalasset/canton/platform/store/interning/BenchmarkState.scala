// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.daml.metrics.ExecutorServiceMetrics
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.config.StringInterningConfig
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer
import org.openjdk.jmh.annotations.*

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext}
import scala.util.Random

// The benchmarks are created with the use of the JMH harness and one can run them from the
// sbt console by running:
//    sbt:canton> ledger-api-string-interning-benchmark/Jmh/run
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.Null")
)
@State(Scope.Benchmark)
abstract class BenchmarkState extends NamedLogging {
  @Param(Array("10000", "100000", "1000000", "10000000"))
  var stringCount: Int = _

  @Param(Array("10", "100"))
  var stringLength: Int = _

  protected val perfTestTimeout: FiniteDuration = 5.minutes

  protected val loggerFactory: NamedLoggerFactory = NamedLoggerFactory.root

  protected var entries: Array[(Int, String)] = _
  protected var reader: BenchmarkRawStringInterningReader = _
  protected var interning: StringInterningImpl = _
  protected var interningEnd: Int = _

  private var actorSystem: ActorSystem = _
  protected implicit var materializer: Materializer = _
  protected implicit val executionContext: ExecutionContext = Threading.newExecutionContext(
    loggerFactory.threadName + "-env-ec",
    noTracingLogger,
    new ExecutorServiceMetrics(NoOpMetricsFactory),
  )

  protected def extraStringCount = 0

  @Setup(Level.Trial)
  def setupEntries(): Unit = {
    entries = BenchmarkState.createEntries(stringCount + extraStringCount, stringLength)
    reader = new BenchmarkRawStringInterningReader(entries)
    actorSystem = ActorSystem("string-interning-benchmark")
    materializer = Materializer(actorSystem)
  }

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    Await.result(actorSystem.terminate(), perfTestTimeout).discard

  protected def newStringInterning(): StringInterningImpl =
    new StringInterningImpl(
      stringInterningReader = reader,
      config = StringInterningConfig(),
      loggerFactory = loggerFactory,
    )
}

object BenchmarkState {

  private[this] def randomString(length: Int): String = Random.alphanumeric.take(length).mkString

  def createEntries(stringCount: Int, stringLength: Int): Array[(Int, String)] = {
    Console.print(
      s"Creating an array with $stringCount entries with string length $stringLength..."
    )

    val entries = new Array[(Int, String)](stringCount)
    (0 until stringCount).foreach(i =>
      entries(i) = (i + 1) -> (StringInterningImpl.PartyPrefix + randomString(stringLength))
    )
    Console.println(s" done.")

    Console.println(s"First few entries: ${entries(0)}, ${entries(1)}, ${entries(2)}, ...")
    entries
  }
}
