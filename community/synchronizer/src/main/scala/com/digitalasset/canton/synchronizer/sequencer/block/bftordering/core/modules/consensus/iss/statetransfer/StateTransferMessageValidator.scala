// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.IssConsensusModuleMetrics.emitNonCompliance
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer.StateTransferMessageValidator.StateTransferValidationResult.{
  DropResult,
  InvalidResult,
  ValidResult,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.validation.{
  ConsensusCertificateValidator,
  IssConsensusSignatureVerifier,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.Env
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.CommitCertificate
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.EpochInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  OrderingTopologyInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.StateTransferMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.StateTransferMessage.{
  BlockTransferRequest,
  BlockTransferResponse,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.ProtocolVersion

import scala.util.{Failure, Success}

final class StateTransferMessageValidator[E <: Env[E]](
    metrics: BftOrderingMetrics,
    override val loggerFactory: NamedLoggerFactory,
)(implicit mc: MetricsContext, synchronizerProtocolVersion: ProtocolVersion)
    extends NamedLogging {

  private val signatureVerifier = new IssConsensusSignatureVerifier[E](metrics)

  def validateUnverifiedStateTransferNetworkMessage(
      msg: SignedMessage[StateTransferMessage.StateTransferNetworkMessage],
      latestLocallyCompletedEpoch: EpochNumber,
      orderingTopologyInfo: OrderingTopologyInfo[E],
  )(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): StateTransferMessageResult = {

    val validationResult =
      msg.message match {
        case request: StateTransferMessage.BlockTransferRequest =>
          validateBlockTransferRequest(request) match {
            case Left(error) =>
              val reqError = s"Invalid block transfer request: $error, dropping..."
              InvalidResult(reqError, request.from)
            case Right(()) => ValidResult
          }
        case response: StateTransferMessage.BlockTransferResponse =>
          // All commit certificates in a single correct response share the same epoch,
          //  so checking the first one is enough.
          response.commitCertificates.headOption.map(
            _.prePrepare.message.blockMetadata.epochNumber
          ) match {
            case Some(epochNumber) if epochNumber <= latestLocallyCompletedEpoch =>
              val respReason =
                s"Old block transfer response from epoch $epochNumber, " +
                  s"we have completed epoch $latestLocallyCompletedEpoch, dropping..."
              DropResult(respReason)
            case _ =>
              validateBlockTransferResponse(
                response,
                latestLocallyCompletedEpoch,
                orderingTopologyInfo.currentMembership,
              ) match {
                case Left(error) =>
                  val respError = s"Invalid block transfer response: $error, dropping..."
                  InvalidResult(respError, response.from)
                case Right(()) => ValidResult
              }
          }
      }

    validationResult match {
      case ValidResult =>
        verifyStateTransferMessage(
          msg,
          orderingTopologyInfo.currentMembership,
          orderingTopologyInfo.currentCryptoProvider,
        )
      case InvalidResult(error, from) =>
        logger.warn(error)
        emitNonCompliance(metrics)(
          from,
          metrics.security.noncompliant.labels.violationType.values.StateTransferInvalidMessage,
        )
      case DropResult(reason) =>
        logger.info(reason)
    }

    StateTransferMessageResult.Continue
  }

  // Note: we skip explicitly checking that `request.from` is a peer in the active topology.
  // The next step (verify) first checks that the source is active in the topology
  // before trying to verify the provided cryptographic signature(s)
  def validateBlockTransferRequest(
      request: BlockTransferRequest
  ): Either[String, Unit] =
    for {
      _ <- Either.cond(
        request.epoch > Bootstrap.BootstrapEpochNumber,
        (),
        s"state transfer is supported only after genesis, but start epoch ${request.epoch} received",
      )
    } yield ()

  // Note: we don't need to verify that `response.from` is a peer in the active topology.
  // The BlockTransferResponse message is designed such that the sender of it can be
  // from a future topology. However, the contained CommitCertificates must be from peers
  // in the active topology, and this is already checked in the next step (verify).
  def validateBlockTransferResponse(
      response: BlockTransferResponse,
      latestLocallyCompletedEpoch: EpochNumber,
      membership: Membership,
  ): Either[String, Unit] = {
    val from = response.from
    val commitCerts = response.commitCertificates
    val currentEpoch = EpochNumber(latestLocallyCompletedEpoch + 1)
    lazy val consensusCertificateValidator = new ConsensusCertificateValidator(
      membership.orderingTopology.strongQuorum
    )
    for {
      _ <- Either.cond(
        commitCerts.forall(_.prePrepare.message.blockMetadata.epochNumber === currentEpoch),
        (), {
          val unexpectedEpochs = commitCerts
            .map(_.prePrepare.message.blockMetadata.epochNumber)
            .filterNot(_ === currentEpoch)
            .distinct
          s"received a block transfer response from '$from' containing pre-prepare(s) with unexpected epoch(s) " +
            s"$unexpectedEpochs, expected $currentEpoch"
        },
      )
      _ <- commitCerts
        .traverse(cert => consensusCertificateValidator.validateConsensusCertificate(cert))
        .leftMap(error =>
          s"received a block transfer response from '$from' containing a commit certificate with the following issue: $error"
        )
        .map(_ => ())
    } yield ()
  }

  def verifyStateTransferMessage(
      unverifiedMessage: SignedMessage[Consensus.StateTransferMessage.StateTransferNetworkMessage],
      activeMembership: Membership,
      activeCryptoProvider: CryptoProvider[E],
  )(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    unverifiedMessage.message match {
      case response: BlockTransferResponse =>
        // Block transfer responses are signed for uniformity/simplicity. They are either empty, in which case they mean
        // nothing to state transfer (and we verify them). Or it is just commit certificates, which themselves
        // contain signed data that is then verified. As long as there's no other
        //  data than commit certs included in the responses, the signature verification can be safely skipped.
        //  As a result, any node can help with state transfer (as long as it provides valid commit certs), even when
        //  its responses are signed with a new/rotated key.

        if (response.commitCertificates.nonEmpty) {
          context.self.asyncSend(
            Consensus.StateTransferMessage.VerifiedStateTransferMessage(response)
          )
        } else {
          val from = unverifiedMessage.from
          if (activeMembership.orderingTopology.nodes.contains(from)) {

            context.pipeToSelf(
              activeCryptoProvider.verifySignedMessage(
                unverifiedMessage,
                AuthenticatedMessageType.BftSignedStateTransferMessage,
              )
            ) {
              case Failure(exception) =>
                logger.error(
                  s"Block transfer response $response from $from could not be verified, dropping",
                  exception,
                )
                None
              case Success(Left(errors)) =>
                logger.warn(
                  s"Block transfer response $response from $from failed verified, dropping: $errors"
                )
                emitNonCompliance(metrics)(
                  from,
                  metrics.security.noncompliant.labels.violationType.values.StateTransferInvalidMessage,
                )
                None
              case Success(Right(())) =>
                Some(Consensus.StateTransferMessage.VerifiedStateTransferMessage(response))
            }

          } else {
            logger.info(
              s"Got block transfer response from $from which is not in active membership, dropping"
            )
          }
        }

      case request: BlockTransferRequest =>
        val from = unverifiedMessage.from
        if (activeMembership.orderingTopology.nodes.contains(from)) {
          context.pipeToSelf(
            activeCryptoProvider
              .verifySignedMessage(
                unverifiedMessage,
                AuthenticatedMessageType.BftSignedStateTransferMessage,
              )
          ) {
            case Failure(exception) =>
              logger.error(
                s"Block transfer request $request from $from could not be verified, dropping",
                exception,
              )
              None
            case Success(Left(errors)) =>
              logger.warn(
                s"Block transfer request $request from $from failed verified, dropping: $errors"
              )
              emitNonCompliance(metrics)(
                from,
                metrics.security.noncompliant.labels.violationType.values.StateTransferInvalidMessage,
              )
              None
            case Success(Right(())) =>
              Some(Consensus.StateTransferMessage.VerifiedStateTransferMessage(request))
          }
        } else {
          logger.info(
            s"Got block transfer request from $from which is not in active membership, dropping"
          )
        }
    }

  def verifyCommitCertificateSignatures(
      commitCertificate: CommitCertificate,
      from: BftNodeId,
      orderingTopologyInfo: OrderingTopologyInfo[E],
      currentEpochInfo: EpochInfo,
      isForFutureEpoch: Boolean,
  )(implicit context: E#ActorContextT[Consensus.Message[E]], traceContext: TraceContext): Unit =
    context.pipeToSelf(
      signatureVerifier.verifyConsensusCertificate(commitCertificate, orderingTopologyInfo)
    ) {
      case Success(Right(())) =>
        Some(
          StateTransferMessage.BlockVerified(
            commitCertificate,
            currentEpochInfo,
            from,
            isForFutureEpoch,
          )
        )
      case Success(Left(errors)) =>
        if (!isForFutureEpoch) {
          val blockMetadata = commitCertificate.prePrepare.message.blockMetadata
          logger.warn(
            s"Commit certificate ($blockMetadata) from '$from' failed signature verification, dropping: $errors"
          )
          emitNonCompliance(metrics)(
            from,
            metrics.security.noncompliant.labels.violationType.values.StateTransferInvalidMessage,
          )
        } else {
          val blockMetadata = commitCertificate.prePrepare.message.blockMetadata
          logger.info(
            s"Future Commit certificate ($blockMetadata) from '$from' failed signature verification, potentially due to future topology change."
              + s"We will not early fetch instead we are dropping: $errors"
          )
        }
        None
      case Failure(exception) =>
        logger.warn(s"Commit certificate from '$from' could not be verified, dropping", exception)
        None
    }
}

object StateTransferMessageValidator {
  sealed trait StateTransferValidationResult extends Product with Serializable
  object StateTransferValidationResult {
    case object ValidResult extends StateTransferValidationResult
    final case class InvalidResult(
        error: String,
        from: BftNodeId,
    ) extends StateTransferValidationResult
    final case class DropResult(
        reason: String
    ) extends StateTransferValidationResult
  }
}
