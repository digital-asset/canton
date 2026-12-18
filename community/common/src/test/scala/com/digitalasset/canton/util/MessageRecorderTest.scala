// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import com.digitalasset.canton.config.DefaultProcessingTimeouts
import com.digitalasset.canton.protocol.v30
import com.digitalasset.canton.util.MessageRecorderTest.{Data, Data2}
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.ProtoUnvalidatedString
import com.digitalasset.canton.{BaseTestWordSpec, HasTempDirectory}
import com.google.protobuf.duration.Duration as PbDuration
import com.google.protobuf.timestamp.Timestamp as PbTimestamp

import java.nio.file.Path
import scala.reflect.ClassTag

class MessageRecorderTest extends BaseTestWordSpec with HasTempDirectory {

  val testData: Seq[Data] = (0 until 3) map Data.apply

  val recordFile: Path = tempDirectory.resolve("recorded-test-data")

  val recorder = new MessageRecorder(DefaultProcessingTimeouts.testing, loggerFactory)

  "A message recorder" can {
    "record data" in {
      recorder.startRecording(recordFile)
      testData.foreach(m => recorder.record(m))
      recorder.stopRecording()
    }

    "read recorded data" in {
      val readData = MessageRecorder.load[Data](recordFile, logger)
      readData shouldBe testData
    }

    "catch type errors" in {
      a[ClassCastException] shouldBe thrownBy(MessageRecorder.load[Data2](recordFile, logger))
    }

    "round-trip an unvalidated string field" in {
      recordAndLoad("agreement", v30.ServiceAgreement(id = "id", legalText = "text"))
    }

    "round-trip a repeated unvalidated string field" in {
      recordAndLoad(
        "recipients",
        v30.RecipientsTree(
          recipients = Seq("alice", "bob").map(_.toProtoUnvalidated),
          children = Seq(
            v30.RecipientsTree(
              recipients = Seq.empty[ProtoUnvalidatedString],
              children = Seq.empty[v30.RecipientsTree],
            )
          ),
        ),
      )
    }

    "round-trip unvalidated timestamp and duration fields" in {
      recordAndLoad(
        "vetted-package",
        v30.VettedPackages.VettedPackage(
          packageId = "packageId",
          validFromInclusive = Some(PbTimestamp(seconds = 1, nanos = 2)),
          validUntilExclusive = None,
        ),
      )
      recordAndLoad(
        "deduplication-period",
        v30.DeduplicationPeriod(
          v30.DeduplicationPeriod.Period.Duration(PbDuration(seconds = 90, nanos = 0))
        ),
      )
    }
  }

  private def recordAndLoad[A <: Serializable: ClassTag](name: String, message: A): Unit = {
    val file = tempDirectory.resolve(s"recorded-$name")
    val messageRecorder = new MessageRecorder(DefaultProcessingTimeouts.testing, loggerFactory)

    messageRecorder.startRecording(file)
    messageRecorder.record(message)
    messageRecorder.stopRecording()

    MessageRecorder.load[A](file, logger) shouldBe List(message)
  }
}

object MessageRecorderTest {
  final case class Data(i: Int)
  final case class Data2(s: String)
}
