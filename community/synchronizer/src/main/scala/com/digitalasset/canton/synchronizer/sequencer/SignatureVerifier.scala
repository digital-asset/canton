// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer

import cats.data.EitherT
import com.digitalasset.canton.crypto.{HashPurpose, SynchronizerCryptoClient}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.protocol.{
  AcknowledgeRequest,
  SignedContent,
  SubmissionRequest,
}
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil}
import com.digitalasset.canton.version.ProtocolVersion

import scala.concurrent.ExecutionContext

trait SignatureVerifier {

  /** Verifies the signature on a [[com.digitalasset.canton.sequencing.protocol.SubmissionRequest]].
    *
    * @param estimatedSequencingTimestamp
    *   The estimated current sequencing timestamp.
    */
  def verifySubmissionRequestSignature(
      signedSubmissionRequest: SignedContent[SubmissionRequest],
      hashPurpose: HashPurpose,
      estimatedSequencingTimestamp: CantonTimestamp,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Unit]

  /** Verifies the signature on an
    * [[com.digitalasset.canton.sequencing.protocol.AcknowledgeRequest]]. Uses the acknowledged
    * timestamp for verification.
    *
    * @param timestampToVerify
    *   Override the timestamp to use for verification. This parameter exists only to preserve the
    *   behavior for PV <= 34, where the signature must be verified with the sequencing timestamp.
    */
  def verifyAcknowledgeRequestSignature(
      signedAcknowledgeRequest: SignedContent[AcknowledgeRequest],
      hashPurpose: HashPurpose,
      timestampToVerify: Option[CantonTimestamp],
      protocolVersion: ProtocolVersion,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Unit]
}

object SignatureVerifier {
  def apply(
      cryptoApi: SynchronizerCryptoClient,
      loggerFactory: NamedLoggerFactory,
  )(implicit executionContext: ExecutionContext): SignatureVerifier = {
    val loggerFactory0 = loggerFactory
    new SignatureVerifier with NamedLogging {
      override protected val loggerFactory: NamedLoggerFactory = loggerFactory0
      private def verifySignatureInternal[A <: ProtocolVersionedMemoizedEvidence](
          signedContent: SignedContent[A],
          hashPurpose: HashPurpose,
          sender: Member,
          timestampToVerify: CantonTimestamp,
          requestTypeStr: String,
          useSnapshotApproximation: Boolean,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, String, Unit] = {
        val headSnapshotTs = cryptoApi.headSnapshot.ipsSnapshot.timestamp
        for {
          // If the current time is later than the head snapshot, create a hypothetical snapshot
          // (i.e., one referencing a timestamp possibly in the future) so that signature verification
          // uses the correct timestamp. This is necessary because submission requests are signed
          // using the local clock, so verification must be aligned accordingly.
          snapshotTuple <- EitherTUtil.fromFuture(
            if (timestampToVerify > headSnapshotTs)
              cryptoApi
                .hypotheticalSnapshot(
                  headSnapshotTs,
                  timestampToVerify,
                )
                .map((_, true))
            else if (useSnapshotApproximation)
              cryptoApi.currentSnapshotApproximation.map((_, false))
            else
              cryptoApi.snapshot(timestampToVerify).map((_, false)),
            err => s"Could not obtain a snapshot to verify the signature on [$requestTypeStr]: $err",
          )
          (snapshot, usingHypotheticalSnapshot) = snapshotTuple
          _ <- signedContent
            .verifySignature(
              snapshot,
              sender,
              hashPurpose,
            )
            .leftMap { error =>
              val errMsg =
                s"Sequencer could not verify client's signature ${signedContent.timestampOfSigningKey
                    .fold("")(ts => s"at $ts ")}on [$requestTypeStr] with sequencer's "
              if (usingHypotheticalSnapshot)
                errMsg + s"hypothetical snapshot (timestamp = $headSnapshotTs, " +
                  s"desiredTimestamp =$timestampToVerify). Error: $error"
              else
                errMsg + s"current snapshot at $timestampToVerify. Error: $error"
            }
        } yield ()
      }

      override def verifySubmissionRequestSignature(
          signedSubmissionRequest: SignedContent[SubmissionRequest],
          hashPurpose: HashPurpose,
          estimatedSequencingTimestamp: CantonTimestamp,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, String, Unit] =
        for {
          timestampToVerify <- EitherT.right[String](
            ErrorUtil.invalidStateOnLeftAsyncShutdown(
              estimatedSequencingTimestamp.safeImmediateSuccessor
            )("Cannot determine the time after the estimated sequencing timestamp")
          )
          _ <- verifySignatureInternal(
            signedSubmissionRequest,
            hashPurpose,
            signedSubmissionRequest.content.sender,
            timestampToVerify,
            "SubmissionRequest",
            // TODO(#29607): Disable when `getTime` is fixed.
            useSnapshotApproximation = true,
          )
        } yield ()

      override def verifyAcknowledgeRequestSignature(
          signedAcknowledgeRequest: SignedContent[AcknowledgeRequest],
          hashPurpose: HashPurpose,
          timestampToVerify: Option[CantonTimestamp],
          protocolVersion: ProtocolVersion,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, String, Unit] = {
        val timestamp = signedAcknowledgeRequest.content.timestamp

        verifySignatureInternal(
          signedAcknowledgeRequest,
          hashPurpose,
          signedAcknowledgeRequest.content.member,
          timestamp,
          "AcknowledgeRequest",
          useSnapshotApproximation = false,
        )
      }

    }
  }
}
