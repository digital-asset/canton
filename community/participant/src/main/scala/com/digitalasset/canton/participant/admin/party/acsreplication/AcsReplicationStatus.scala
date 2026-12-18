// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.party.acsreplication

import cats.Eq
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.crypto.Hash
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.{
  AcsReplicationError,
  AcsReplicationFailed,
  AcsReplicationParameters,
  AcsReplicationProgress,
  AgreementStatus,
  Disconnected,
  EphemeralSequencerChannelProgress,
  PartyToParticipantTopologyTransaction,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicator.AcsReplicationRequestId
import com.digitalasset.canton.participant.protocol.party.PartyReplicationFileImporter
import com.digitalasset.canton.participant.protocol.party.acsreplication.AcsReplicationProcessor
import com.digitalasset.canton.participant.protocol.v30
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.processing.EffectiveTime
import com.digitalasset.canton.util.HexString
import com.digitalasset.canton.version.*
import com.digitalasset.canton.{ProtoDeserializationError, RepairCounter}
import com.google.protobuf.ByteString
import io.scalaland.chimney.dsl.*

import java.io.OutputStream as JOutputStream

/** Internal state representation of the ACS replication process. Refer to acs_replication.proto
  * AcsReplicationStatus for the semantics.
  *
  * @param partyToParticipantTopologyTransaction
  *   used only for status reporting
  */
final case class AcsReplicationStatus(
    params: AcsReplicationParameters,
    agreementStatus: AgreementStatus,
    partyToParticipantTopologyTransaction: Option[PartyToParticipantTopologyTransaction],
    replicationO: Option[AcsReplicationProgress],
    hasCompleted: Boolean,
    errorO: Option[AcsReplicationError],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      AcsReplicationStatus.type
    ]
) extends HasProtocolVersionedWrapper[AcsReplicationStatus]
    with PrettyPrintingFromCompanion {
  @transient override protected lazy val companionObj: AcsReplicationStatus.type =
    AcsReplicationStatus

  def setProcessor(
      processor: AcsReplicationProcessor
  ): AcsReplicationStatus = modifyReplication {
    case None => AcsReplicationProgress.initialize(Some(processor))
    case Some(previous) =>
      EphemeralSequencerChannelProgress(
        previous.processedContractCount,
        previous.nextPersistenceCounter,
        previous.acsHashO,
        previous.fullyProcessedAcs,
        Some(processor),
      )
  }

  def setAgreementStatus(newAgreementStatus: AgreementStatus): AcsReplicationStatus =
    copy(agreementStatus = newAgreementStatus)(representativeProtocolVersion)
  def setTopologyTransaction(
      newTopologyTransaction: PartyToParticipantTopologyTransaction
  ): AcsReplicationStatus =
    copy(partyToParticipantTopologyTransaction = Some(newTopologyTransaction))(
      representativeProtocolVersion
    )
  def modifyReplication(
      modify: Option[AcsReplicationProgress] => AcsReplicationProgress
  ): AcsReplicationStatus =
    copy(replicationO = Some(modify(replicationO)))(representativeProtocolVersion)
  def setReplication(newReplication: Option[AcsReplicationProgress]): AcsReplicationStatus =
    copy(replicationO = newReplication)(representativeProtocolVersion)
  def setCompleted(): AcsReplicationStatus =
    copy(hasCompleted = true)(representativeProtocolVersion)
  def modifyErrorO(
      modify: Option[AcsReplicationError] => Option[AcsReplicationError]
  ): AcsReplicationStatus = copy(errorO = modify(errorO))(representativeProtocolVersion)

  def ensureCanSetAgreement(paramsReceived: AcsReplicationParameters): Either[String, Unit] = for {
    _ <- Either.cond(
      agreementStatus.isEmpty,
      (),
      s"ACS replication ${params.requestId} already has an agreement $agreementStatus",
    )
    _ <- Either.cond(
      paramsReceived === params,
      (),
      s"The ACS replication ${params.requestId} agreement parameters received $paramsReceived do not match the locally stored agreement parameters $params",
    )
  } yield ()

  /** Indicates whether ACS replication is active and expected to be progressing, i.e. whether
    * monitoring for progress and initiating state transitions are needed in contrast to having
    * completed or having failed in such a way that requires operator intervention.
    */
  def isProgressExpected: Boolean = !hasCompleted && !errorO.exists {
    case AcsReplicationFailed(_) => true
    case Disconnected(_) => false
  }

  /** Checks whether the ACS needs to be replicated from beginning in case of restart, by resetting
    * the replication progress and any error.
    *
    * ACS replication has to be restarted from beginning if the following conditions are met:
    *   - replicated ACS contracts are not persisted (replication destination is OutputStream)
    *   - ACS replication has not completed yet
    *   - The sequencer channel agreement has not been archived yet
    *
    * If the sequencer channel agreement exists and the ACS contract transfer already started, it
    * will start from the beginning. If the sequencer channel agreement hasn't been created yet, the
    * replication will be picked up at a point where the previous attempt ended.
    *
    * @return
    *   whether ACS replication restart requires replication from beginning
    */
  def restartRequiresReplicationFromBeginning: Boolean =
    !hasCompleted && agreementStatus =!= AgreementStatus.Archived &&
      params.acsReplicationDestination.restartNeedsReplicationFromBeginning

  /** Resets the ACS replication progress, removes an existing error and sets a new output stream.
    * Callers must check [[restartRequiresReplicationFromBeginning]].
    */
  def resetProgress(destination: AcsReplicationDestination.OutputStream): AcsReplicationStatus =
    copy(
      params = params.copy(acsReplicationDestination = destination),
      replicationO = None,
      errorO = None,
    )(representativeProtocolVersion)

  def toProtoV30: v30.AcsReplicationStatus = v30.AcsReplicationStatus(
    Some(params.toProtoV30),
    agreementStatus.toProtoV30,
    partyToParticipantTopologyTransaction.map(_.toProtoV30),
    replicationO.map(_.toProtoV30),
    hasCompleted = hasCompleted,
    errorO.map(_.toProtoV30),
  )

  override def prettyCompanion: PrettyPrintingCompanion[AcsReplicationStatus] =
    AcsReplicationStatus
}

object AcsReplicationStatus
    extends VersioningCompanion[AcsReplicationStatus]
    with PrettyPrintingCompanion[AcsReplicationStatus] {

  override val name: String = "AcsReplicationStatus"

  override val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(-1) -> UnsupportedProtoCodec(),
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.v38)(
      v30.AcsReplicationStatus
    )(
      supportedProtoVersion(_)(fromProtoV30),
      _.toProtoV30,
    ),
  )

  override protected val pretty: Pretty[AcsReplicationStatus] = {
    import com.digitalasset.canton.logging.pretty.PrettyInstances.*
    prettyOfClass(
      param("params", _.params),
      param("agreement", _.agreementStatus),
      paramIfDefined("topology transaction", _.partyToParticipantTopologyTransaction),
      paramIfDefined("replication", _.replicationO),
      paramIfDefined("error", _.errorO),
      paramIfTrue("complete", _.hasCompleted),
    )
  }

  def fromProtoV30(
      proto: v30.AcsReplicationStatus
  ): ParsingResult[AcsReplicationStatus] = for {
    rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
    parametersP <- ProtoConverter.required("parameters", proto.parameters)
    parameters <- AcsReplicationParameters.fromProtoV30(parametersP)
    agreement <- AgreementStatus.fromProtoV30(proto.agreementStatus)
    ptpTopologyTransaction <- proto.ptpTopologyTransaction.traverse(
      PartyToParticipantTopologyTransaction.fromProtoV30
    )
    replicationO <- proto.replication.traverse(AcsReplicationProgress.fromProtoV30)
    hasCompleted = proto.hasCompleted
    errorO <- proto.errorMessage.traverse(AcsReplicationError.fromProtoV30)
  } yield AcsReplicationStatus(
    parameters,
    agreement,
    ptpTopologyTransaction,
    replicationO,
    hasCompleted,
    errorO,
  )(rpv)

  def apply(
      params: AcsReplicationParameters,
      pv: ProtocolVersion,
      agreementStatus: AgreementStatus = AgreementStatus.NotProposed,
      authorizationO: Option[PartyToParticipantTopologyTransaction] = None,
      replicationO: Option[AcsReplicationProgress] = None,
      hasCompleted: Boolean = false,
      errorO: Option[AcsReplicationError] = None,
  ): AcsReplicationStatus = AcsReplicationStatus(
    params,
    agreementStatus,
    authorizationO,
    replicationO,
    hasCompleted,
    errorO,
  )(
    protocolVersionRepresentativeFor(pv)
  )

  final case class AcsReplicationParameters(
      requestId: AcsReplicationRequestId,
      partyId: PartyId,
      synchronizerId: SynchronizerId,
      sourceParticipantId: ParticipantId,
      targetParticipantId: ParticipantId,
      timestamp: CantonTimestamp,
      // Only needed on TP side but there it's required
      // because TP needs to know how to process the replicated contracts.
      acsReplicationDestination: AcsReplicationDestination = AcsReplicationDestination.Persistence,
  ) extends PrettyPrintingFromCompanion {
    def toProtoV30: v30.AcsReplicationStatus.AcsReplicationParameters =
      v30.AcsReplicationStatus.AcsReplicationParameters(
        requestId.toHexString,
        partyId.toProtoPrimitive,
        synchronizerId.uid.toProtoPrimitive,
        sourceParticipantId.uid.toProtoPrimitive,
        targetParticipantId.uid.toProtoPrimitive,
        Some(timestamp.toProtoPrimitive),
        acsReplicationDestination.toProtoV30,
      )

    override def prettyCompanion: PrettyPrintingCompanion[AcsReplicationParameters] =
      AcsReplicationParameters
  }

  object AcsReplicationParameters extends PrettyPrintingCompanion[AcsReplicationParameters] {

    implicit val eqAcsReplicationParameters: Eq[AcsReplicationParameters] = Eq.fromUniversalEquals

    def fromProtoV30(
        proto: v30.AcsReplicationStatus.AcsReplicationParameters
    ): ParsingResult[AcsReplicationParameters] = for {
      requestIdBytes <- HexString
        .parseToByteString(proto.requestId)
        .toRight(
          ProtoDeserializationError
            .ValueDeserializationError(s"not a hex string \"${proto.requestId}\"", "request_id")
        )
      requestId <- Hash.fromProtoPrimitive(requestIdBytes)
      partyId <- PartyId.fromProtoPrimitive(proto.partyId, "party_id")
      synchronizerId <- SynchronizerId.fromProtoPrimitive(
        proto.synchronizerId,
        "synchronizer_id",
      )
      sourceParticipantId <- UniqueIdentifier
        .fromProtoPrimitive(
          proto.sourceParticipantUid,
          "source_participant_uid",
        )
        .map(ParticipantId(_))
      targetParticipantId <- UniqueIdentifier
        .fromProtoPrimitive(
          proto.targetParticipantUid,
          "target_participant_uid",
        )
        .map(ParticipantId(_))
      timestampProto <- ProtoConverter.required("timestamp", proto.timestamp)
      timestamp <- CantonTimestamp.fromProtoPrimitive(timestampProto)
      acsReplicationDestination <- AcsReplicationDestination.fromProtoV30(
        proto.acsReplicationDestination
      )
    } yield AcsReplicationParameters(
      requestId,
      partyId,
      synchronizerId,
      sourceParticipantId,
      targetParticipantId,
      timestamp,
      acsReplicationDestination,
    )

    def fromAgreementParams(agreement: AcsReplicationAgreementParams): AcsReplicationParameters =
      agreement
        .into[AcsReplicationParameters]
        // Agreement parameters don't contain the replication destination because it's TP-specific property
        // therefore a random value is set. It should NOT be used in the SP-specific logic
        // TODO (#36508) separate SP/TP-specific ACS replication status data
        .withFieldConst(_.acsReplicationDestination, AcsReplicationDestination.Persistence)
        .transform

    override protected val pretty: Pretty[AcsReplicationParameters] = {
      import com.digitalasset.canton.logging.pretty.PrettyInstances.*
      prettyOfClass(
        param("request", _.requestId),
        param("party", _.partyId),
        param("synchronizer", _.synchronizerId),
        param("source participant", _.sourceParticipantId),
        param("target participant", _.targetParticipantId),
        param("timestamp", _.timestamp),
        param("acs replication destination", _.acsReplicationDestination),
      )
    }

    /** Determines where the replicated contracts are stored on target participant.
      *
      * Also plays a role in deciding whether the [[AcsReplicationStatus]] is persisted in pending
      * operations store in
      * [[com.digitalasset.canton.participant.store.AcsReplicationStateManager]].
      */
    sealed trait AcsReplicationDestination
        extends PrettyPrintingFromCompanion
        with Product
        with Serializable {

      /** Whether the ACS must be replicated from zero in case of restart.
        */
      def restartNeedsReplicationFromBeginning: Boolean

      def toProtoV30: v30.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination
    }

    object AcsReplicationDestination {

      implicit val eqAcsReplicationDestination: Eq[AcsReplicationDestination] =
        Eq.fromUniversalEquals

      import v30.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination as ReplicationDestinationProto

      /** Replicated contracts are persisted to DB and the ACS replication can be resumed after TP
        * restart.
        *
        * Contract handler is created by the ACS replication component.
        */
      case object Persistence extends AcsReplicationDestination {
        override def restartNeedsReplicationFromBeginning: Boolean = false

        override def toProtoV30: ReplicationDestinationProto =
          ReplicationDestinationProto.ACS_REPLICATION_DESTINATION_PERSISTENCE

        override def prettyCompanion: PrettyPrintingCompanion[Persistence.this.type] =
          PersistencePrettyPrintingCompanion
      }

      private object PersistencePrettyPrintingCompanion
          extends PrettyPrintingCompanion[Persistence.type] {
        override protected val pretty: Pretty[Persistence.type] = prettyOfObject[Persistence.type]
      }

      /** Replicated contracts are sent to an output stream. ACS replication cannot be resumed after
        * TP restart but has to be started from scratch.
        *
        * Contract handler is created by the ACS replication component.
        *
        * @param abort
        *   unblocks and fails any write to `destination` that blocks on a slow consumer, so that a
        *   superseded ACS replication processor can be shut down on restart. Must not block itself.
        */
      final case class OutputStream(destination: JOutputStream)(val abort: () => Unit)
          extends AcsReplicationDestination {
        override def restartNeedsReplicationFromBeginning: Boolean = true

        override def toProtoV30: ReplicationDestinationProto =
          ReplicationDestinationProto.ACS_REPLICATION_DESTINATION_OUTPUT_STREAM

        override def prettyCompanion: PrettyPrintingCompanion[OutputStream.this.type] =
          OutputStream
      }

      object OutputStream extends PrettyPrintingCompanion[OutputStream] {
        override protected val pretty: Pretty[OutputStream] = prettyOfClass()
      }

      def fromProtoV30(
          proto: ReplicationDestinationProto
      ): ParsingResult[AcsReplicationDestination] =
        ProtoConverter.parseEnum[AcsReplicationDestination, ReplicationDestinationProto](
          {
            case ReplicationDestinationProto.ACS_REPLICATION_DESTINATION_PERSISTENCE =>
              Right(Some(Persistence))
            case ReplicationDestinationProto.ACS_REPLICATION_DESTINATION_OUTPUT_STREAM =>
              Left(
                ProtoDeserializationError.InvariantViolation(
                  "acs_replication_destination",
                  "output stream destination cannot be deserialized",
                )
              )
            case ReplicationDestinationProto.ACS_REPLICATION_DESTINATION_UNSPECIFIED =>
              Left(ProtoDeserializationError.FieldNotSet("acs_replication_destination"))
            case ReplicationDestinationProto.Unrecognized(unknown) =>
              Left(
                ProtoDeserializationError.UnrecognizedEnum("acs_replication_destination", unknown)
              )
          },
          "acs_replication_destination",
          proto,
        )
    }
  }

  sealed trait AgreementStatus extends PrettyPrintingFromCompanion with Product with Serializable {
    def toProtoV30: v30.AcsReplicationStatus.AgreementStatus
    def isEmpty: Boolean
  }

  object AgreementStatus {

    implicit val eqAgreementStatus: Eq[AgreementStatus] = Eq.fromUniversalEquals

    case object NotProposed extends AgreementStatus {
      override def toProtoV30: v30.AcsReplicationStatus.AgreementStatus.NotProposed =
        v30.AcsReplicationStatus.AgreementStatus.NotProposed(
          v30.AcsReplicationStatus.AgreementNotProposed()
        )

      override val isEmpty: Boolean = true

      override def prettyCompanion: PrettyPrintingCompanion[NotProposed.this.type] =
        NotProposedPrettyPrintingCompanion
    }

    private object NotProposedPrettyPrintingCompanion
        extends PrettyPrintingCompanion[NotProposed.type] {
      override protected val pretty: Pretty[NotProposed.type] = prettyOfObject[NotProposed.type]
    }

    case object ProposalSent extends AgreementStatus {

      override def toProtoV30: v30.AcsReplicationStatus.AgreementStatus.ProposalSent =
        v30.AcsReplicationStatus.AgreementStatus.ProposalSent(
          v30.AcsReplicationStatus.AgreementProposalSent()
        )

      override val isEmpty: Boolean = true

      override def prettyCompanion: PrettyPrintingCompanion[ProposalSent.this.type] =
        ProposalSentPrettyPrintingCompanion
    }

    private object ProposalSentPrettyPrintingCompanion
        extends PrettyPrintingCompanion[ProposalSent.type] {
      override protected val pretty: Pretty[ProposalSent.type] = prettyOfObject[ProposalSent.type]
    }

    final case class Proposed(
        // daml proposal contract id to be archived upon acceptance or rejection
        damlProposalContractId: LfContractId
    ) extends AgreementStatus {
      override def toProtoV30: v30.AcsReplicationStatus.AgreementStatus.Proposed =
        v30.AcsReplicationStatus.AgreementStatus.Proposed(
          v30.AcsReplicationStatus.AgreementProposed(damlProposalContractId.coid)
        )

      override val isEmpty: Boolean = true

      override def prettyCompanion: PrettyPrintingCompanion[Proposed] =
        Proposed
    }

    object Proposed extends PrettyPrintingCompanion[Proposed] {
      override protected val pretty: Pretty[Proposed] = {
        import com.digitalasset.canton.logging.pretty.PrettyInstances.*
        prettyOfClass(
          param("contract id", _.damlProposalContractId)
        )
      }
    }

    final case class Exists(
        // daml agreement contract id to be archived upon completion or disruptions
        damlAgreementContractId: LfContractId,
        agreedAt: CantonTimestamp,
        sequencerId: SequencerId,
    ) extends AgreementStatus {
      override def toProtoV30: v30.AcsReplicationStatus.AgreementStatus.Exists =
        v30.AcsReplicationStatus.AgreementStatus.Exists(
          v30.AcsReplicationStatus.AgreementExists(
            damlAgreementContractId.coid,
            Some(agreedAt.toProtoPrimitive),
            sequencerId.uid.toProtoPrimitive,
          )
        )

      override val isEmpty: Boolean = false

      override def prettyCompanion: PrettyPrintingCompanion[Exists] =
        Exists
    }

    object Exists extends PrettyPrintingCompanion[Exists] {
      override protected val pretty: Pretty[Exists] = {
        import com.digitalasset.canton.logging.pretty.PrettyInstances.*
        prettyOfClass(
          param("contract id", _.damlAgreementContractId),
          param("agreed at", _.agreedAt),
          param("sequencer", _.sequencerId),
        )
      }
    }

    case object Archived extends AgreementStatus {
      override def toProtoV30: v30.AcsReplicationStatus.AgreementStatus.Archived =
        v30.AcsReplicationStatus.AgreementStatus.Archived(
          v30.AcsReplicationStatus.AgreementArchived()
        )

      override val isEmpty: Boolean = true

      override def prettyCompanion: PrettyPrintingCompanion[Archived.this.type] =
        ArchivedPrettyPrintingCompanion
    }

    private object ArchivedPrettyPrintingCompanion extends PrettyPrintingCompanion[Archived.type] {
      override protected val pretty: Pretty[Archived.type] = prettyOfObject[Archived.type]
    }

    def fromProtoV30(
        proto: v30.AcsReplicationStatus.AgreementStatus
    ): ParsingResult[AgreementStatus] =
      proto match {
        case v30.AcsReplicationStatus.AgreementStatus.NotProposed(_) =>
          Right(AgreementStatus.NotProposed)
        case v30.AcsReplicationStatus.AgreementStatus.ProposalSent(_) =>
          Right(AgreementStatus.ProposalSent)
        case v30.AcsReplicationStatus.AgreementStatus.Proposed(proposed) =>
          for {
            contractId <- ProtoConverter.parseLfContractId(proposed.contractId)
          } yield AgreementStatus.Proposed(contractId)
        case v30.AcsReplicationStatus.AgreementStatus.Exists(exists) =>
          for {
            contractId <- ProtoConverter.parseLfContractId(exists.contractId)
            agreedAt <- ProtoConverter.parseRequired(
              CantonTimestamp.fromProtoPrimitive,
              "agreed_at",
              exists.agreedAt,
            )
            sequencerId <- UniqueIdentifier
              .fromProtoPrimitive(exists.sequencerUid, "sequencer_uid")
              .map(SequencerId(_))
          } yield Exists(contractId, agreedAt, sequencerId)
        case v30.AcsReplicationStatus.AgreementStatus.Archived(_) =>
          Right(AgreementStatus.Archived)
        case v30.AcsReplicationStatus.AgreementStatus.Empty =>
          Left(ProtoDeserializationError.FieldNotSet("agreement_status"))
      }

  }

  final case class PartyToParticipantTopologyTransaction(
      validFrom: EffectiveTime,
      isOnboarding: Boolean,
  ) extends PrettyPrintingFromCompanion {
    def toProtoV30: v30.AcsReplicationStatus.PartyToParticipantTopologyTransaction =
      v30.AcsReplicationStatus.PartyToParticipantTopologyTransaction(
        Some(validFrom.value.toProtoPrimitive),
        isOnboarding,
      )

    override def prettyCompanion: PrettyPrintingCompanion[PartyToParticipantTopologyTransaction] =
      PartyToParticipantTopologyTransaction
  }

  object PartyToParticipantTopologyTransaction
      extends PrettyPrintingCompanion[PartyToParticipantTopologyTransaction] {
    def fromProtoV30(
        proto: v30.AcsReplicationStatus.PartyToParticipantTopologyTransaction
    ): ParsingResult[PartyToParticipantTopologyTransaction] =
      for {
        onboardingAtP <- ProtoConverter.required("valid_from", proto.validFrom)
        validFrom <- CantonTimestamp.fromProtoPrimitive(onboardingAtP)
      } yield PartyToParticipantTopologyTransaction(
        EffectiveTime(validFrom),
        proto.isOnboarding,
      )

    override protected val pretty: Pretty[PartyToParticipantTopologyTransaction] = {
      import com.digitalasset.canton.logging.pretty.PrettyInstances.*
      prettyOfClass(
        param("valid from", _.validFrom.value),
        paramIfTrue("is onboarding", _.isOnboarding),
      )
    }
  }

  sealed trait AcsReplicationProgress extends PrettyPrintingFromCompanion {
    def processedContractCount: NonNegativeLong
    def nextPersistenceCounter: RepairCounter
    def acsHashO: Option[ByteString]
    def fullyProcessedAcs: Boolean
    def processorO: Option[AcsReplicationProcessor]

    def toProtoV30: v30.AcsReplicationStatus.AcsReplicationProgress =
      v30.AcsReplicationStatus.AcsReplicationProgress(
        processedContractCount.unwrap,
        nextPersistenceCounter.unwrap,
        acsHashO,
        fullyProcessedAcs,
      )

    override def prettyCompanion: PrettyPrintingCompanion[AcsReplicationProgress] =
      AcsReplicationProgress
  }

  /** PersistentProgress contains the db-persisted portion of the ACS replication progress. Before
    * the progress needs to be updated, this case class needs to be turned into one of the ephemeral
    * AcsReplicationProgress case classes.
    *
    * @param processedContractCount
    *   how many ACS contracts have been replicated so far
    * @param nextPersistenceCounter
    *   the next unique repair counter to use for the subsequent ACS batch
    * @param acsHashO
    *   the homomorphic hash bytes of the portion of the ACS replicated so far, None if ACS
    *   replication hasn't started
    * @param fullyProcessedAcs
    *   whether the ACS has been fully replicated yet
    */
  final case class PersistentProgress(
      processedContractCount: NonNegativeLong,
      nextPersistenceCounter: RepairCounter,
      acsHashO: Option[ByteString],
      fullyProcessedAcs: Boolean,
  ) extends AcsReplicationProgress {
    override def processorO: Option[AcsReplicationProcessor] = None
  }

  /** EphemeralSequencerChannelProgress holds the ephemeral sequencer channel based ACS replication
    * status of a party replication source or target participant processor.
    */
  final case class EphemeralSequencerChannelProgress(
      processedContractCount: NonNegativeLong,
      nextPersistenceCounter: RepairCounter,
      acsHashO: Option[ByteString],
      fullyProcessedAcs: Boolean,
      processor: Option[AcsReplicationProcessor],
  ) extends AcsReplicationProgress {
    override def processorO: Option[AcsReplicationProcessor] = processor
  }

  /** EphemeralFileImporterProgress holds the ephemeral file-based ACS import status of a party
    * replication target participant.
    */
  // TODO (#35267) remove from here because it doesn't belong to SequencerChannel-based ACS replication
  final case class EphemeralFileImporterProgress(
      processedContractCount: NonNegativeLong,
      nextPersistenceCounter: RepairCounter,
      acsHashO: Option[ByteString],
      fullyProcessedAcs: Boolean,
      fileImporter: PartyReplicationFileImporter,
  ) extends AcsReplicationProgress {
    override def processorO: Option[AcsReplicationProcessor] = None
  }

  object AcsReplicationProgress extends PrettyPrintingCompanion[AcsReplicationProgress] {
    def fromProtoV30(
        proto: v30.AcsReplicationStatus.AcsReplicationProgress
    ): ParsingResult[PersistentProgress] = for {
      replicatedContractCount <- ProtoConverter.parseNonNegativeLong(
        "replicated_contract_count",
        proto.processedContractCount,
      )
      nextPersistenceCounter <- ProtoConverter.parseNonNegativeLong(
        "next_persistence_counter",
        proto.nextPersistenceCounter,
      )
    } yield PersistentProgress(
      replicatedContractCount,
      RepairCounter(nextPersistenceCounter.unwrap),
      proto.acsHash,
      proto.fullyProcessedAcs,
    )

    def initialize(processor: Option[AcsReplicationProcessor]): AcsReplicationProgress =
      EphemeralSequencerChannelProgress(
        NonNegativeLong.zero,
        RepairCounter.Genesis,
        acsHashO = None,
        fullyProcessedAcs = false,
        processor,
      )

    def initialize(fileImporter: PartyReplicationFileImporter): AcsReplicationProgress =
      EphemeralFileImporterProgress(
        NonNegativeLong.zero,
        RepairCounter.Genesis,
        acsHashO = None,
        fullyProcessedAcs = false,
        fileImporter,
      )

    override protected val pretty: Pretty[AcsReplicationProgress] = {
      import com.digitalasset.canton.logging.pretty.PrettyInstances.*
      prettyOfClass(
        param("contracts", _.processedContractCount),
        param("next counter", _.nextPersistenceCounter),
        paramIfDefined("acs hash", _.acsHashO),
        paramIfTrue("fully replicated", _.fullyProcessedAcs),
        paramIfDefined("processor", _.processorO.map(_.showType)),
      )
    }
  }

  sealed trait AcsReplicationError extends PrettyPrintingFromCompanion {
    def message: String
    def toProtoV30: v30.AcsReplicationStatus.AcsReplicationError
    override def prettyCompanion: PrettyPrintingCompanion[AcsReplicationError] =
      AcsReplicationError
  }

  final case class Disconnected(message: String) extends AcsReplicationError {
    def toProtoV30: v30.AcsReplicationStatus.AcsReplicationError =
      v30.AcsReplicationStatus.AcsReplicationError(
        v30.AcsReplicationStatus.AcsReplicationError.ErrorType.ERROR_TYPE_DISCONNECTED,
        message,
      )
  }

  final case class AcsReplicationFailed(message: String) extends AcsReplicationError {
    def toProtoV30: v30.AcsReplicationStatus.AcsReplicationError =
      v30.AcsReplicationStatus.AcsReplicationError(
        v30.AcsReplicationStatus.AcsReplicationError.ErrorType.ERROR_TYPE_FAILED,
        message,
      )
  }

  object AcsReplicationError extends PrettyPrintingCompanion[AcsReplicationError] {
    def fromProtoV30(
        proto: v30.AcsReplicationStatus.AcsReplicationError
    ): ParsingResult[AcsReplicationError] = {
      import v30.AcsReplicationStatus.AcsReplicationError.ErrorType
      ProtoConverter.parseEnum[AcsReplicationError, ErrorType](
        {
          case ErrorType.ERROR_TYPE_DISCONNECTED =>
            Right(Some(Disconnected(proto.errorMessage)))
          case ErrorType.ERROR_TYPE_FAILED =>
            Right(Some(AcsReplicationFailed(proto.errorMessage)))
          case ErrorType.ERROR_TYPE_UNSPECIFIED => Right(None)
          case ErrorType.Unrecognized(unknown) =>
            Left(ProtoDeserializationError.UnrecognizedEnum("error_type", unknown))
        },
        "error_type",
        proto.errorType,
      )
    }

    override protected val pretty: Pretty[AcsReplicationError] = prettyOfString(_.message)
  }
}
