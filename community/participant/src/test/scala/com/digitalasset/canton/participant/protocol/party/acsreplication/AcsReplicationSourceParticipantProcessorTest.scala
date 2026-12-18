// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.party.acsreplication

import cats.data.EitherT
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, NonNegativeLong}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelProtocolProcessor.SendPayloadError
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelProtocolProcessor.SendPayloadError.{
  Failed,
  PayloadTooLarge,
}
import com.digitalasset.canton.util.EitherTUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{BaseTest, HasExecutionContext, ProtocolVersionChecksAnyWordSpec}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AnyWordSpec

import scala.collection.mutable

/** Ensure that contract ordinals requested by an untrusted target participant are rejected
  * gracefully instead of throwing and thereby failing the source participant's execution queue,
  * that ACS batches are split to fit the channel's limit per message, and that the source
  * participant stops at an ACS batch above the channel's size limits with a reason that fits.
  */
class AcsReplicationSourceParticipantProcessorTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext
    with ProtocolVersionChecksAnyWordSpec {

  private def sendUpToExclusive(currentExclusive: Long, requestedMaxInclusive: Long) =
    AcsReplicationSourceParticipantProcessor.contractOrdinalToSendUpToExclusive(
      NonNegativeLong.tryCreate(currentExclusive),
      NonNegativeLong.tryCreate(requestedMaxInclusive),
    )

  "AcsReplicationSourceParticipantProcessor.contractOrdinalToSendUpToExclusive" should {
    "convert a strictly increasing inclusive ordinal to an exclusive ordinal" in {
      sendUpToExclusive(0L, 0L).value shouldBe NonNegativeLong.one
      sendUpToExclusive(10L, 19L).value shouldBe NonNegativeLong.tryCreate(20L)
      sendUpToExclusive(0L, Long.MaxValue - 1).value shouldBe NonNegativeLong.maxValue
    }

    "reject an ordinal that is not strictly increasing" in {
      sendUpToExclusive(10L, 9L).left.value should include("not strictly increasing 9")
      sendUpToExclusive(10L, 0L).left.value should include("compared to previous ordinal 9")
    }

    "reject the maximum ordinal instead of overflowing" in {
      sendUpToExclusive(0L, Long.MaxValue).left.value should include("require a non-negative value")
      sendUpToExclusive(Long.MaxValue, Long.MaxValue).left.value should include(
        "require a non-negative value"
      )
    }
  }

  "AcsReplicationSourceParticipantProcessor.splitToFit" should {
    // The elements are their own sizes.
    def split(sizes: Int*)(limit: Long): Seq[Seq[Int]] =
      AcsReplicationSourceParticipantProcessor
        .splitToFit(NonEmpty.from(sizes).value, (size: Int) => size.toLong, limit)
        .map(_.forgetNE)

    "keep a batch that fits" in {
      split(1, 2, 3)(6) shouldBe Seq(Seq(1, 2, 3))
    }

    "split into the fewest consecutive batches that fit" in {
      split(3, 3, 3, 3)(7) shouldBe Seq(Seq(3, 3), Seq(3, 3))
      split(5, 2, 2, 5)(6) shouldBe Seq(Seq(5), Seq(2, 2), Seq(5))
    }

    "keep an element above the limit in a batch of its own" in {
      split(2, 9, 2)(6) shouldBe Seq(Seq(2), Seq(9), Seq(2))
      split(9)(6) shouldBe Seq(Seq(9))
    }
  }

  "AcsReplicationSourceParticipantProcessor.sendBatchesOrStop" should {
    // Runs on batches named by numbers and returns the result and the calls in order.
    def run(
        batches: Seq[Int],
        rejections: Map[Int, SendPayloadError],
    ): (Either[String, Boolean], Seq[String]) = {
      val calls = mutable.Buffer[String]()
      val result = AcsReplicationSourceParticipantProcessor
        .sendBatchesOrStop[Int](
          batches,
          batch => {
            calls += s"send $batch"
            EitherT.fromEither[FutureUnlessShutdown](rejections.get(batch).toLeft(()))
          },
          (batch, rejection) => {
            calls += s"reason $batch: $rejection"
            EitherTUtil.unitUS
          },
          () => {
            calls += "end"
            EitherTUtil.unitUS
          },
        )
        .value
        .futureValueUS
      (result, calls.toSeq)
    }

    // The channel decides, so that a contract above the limit per message is sent if it compresses.
    "send every batch that the channel accepts" in {
      run(Seq(1, 2), Map.empty) shouldBe (Right(false), Seq("send 1", "send 2"))
    }

    "stop at the first batch above the channel's size limits with the reason, then end the channel" in {
      run(Seq(1, 2, 3), Map(2 -> PayloadTooLarge("too large"))) shouldBe (
        Right(true),
        Seq("send 1", "send 2", "reason 2: too large", "end"),
      )
    }

    "fail on another send failure" in {
      run(Seq(1, 2), Map(1 -> Failed("broken"))) shouldBe (Left("broken"), Seq("send 1"))
    }
  }

  "AcsReplicationSourceParticipantProcessor.errorWithinLimit" should {
    def reason(cause: String, limit: Int): Option[String] =
      AcsReplicationSourceParticipantProcessor
        .errorWithinLimit(cause, NonNegativeInt.tryCreate(limit), testedProtocolVersion)
        .map { error =>
          error.toByteString.size should be <= limit
          inside(error.dataOrStatus) { case AcsReplicationSourceParticipantMessage.Error(reason) =>
            reason
          }
        }

    "keep the cause up to the maximum length if it fits" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      reason("a" * 2000, 1_000_000).value shouldBe "a" * 1000
    }

    "shorten the cause to fit the channel's limit per message" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      // The message adds 11 bytes to the reason.
      reason("a" * 2000, 256).value shouldBe "a" * 245
    }

    "omit the error if not even one character fits" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      reason("a" * 2000, 5) shouldBe None
    }
  }

  "AcsReplicationSourceParticipantProcessor.contractOrdinalRanges" should {
    "number consecutive batches of different sizes" in {
      AcsReplicationSourceParticipantProcessor.contractOrdinalRanges(
        NonNegativeLong.tryCreate(5L),
        Seq(2, 1, 3),
      ) shouldBe Seq(5L -> 6L, 7L -> 7L, 8L -> 10L).map { case (from, to) =>
        NonNegativeLong.tryCreate(from) -> NonNegativeLong.tryCreate(to)
      }
    }
  }
}
