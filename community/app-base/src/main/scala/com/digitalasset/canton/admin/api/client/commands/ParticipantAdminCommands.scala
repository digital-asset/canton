// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.commands

import cats.syntax.either.*
import cats.syntax.option.*
import cats.syntax.traverse.*
import com.digitalasset.canton.admin.api.client.commands.GrpcAdminCommand.{
  DefaultUnboundedTimeout,
  ServerEnforcedTimeout,
  TimeoutType,
}
import com.digitalasset.canton.admin.api.client.data as admin
import com.digitalasset.canton.admin.api.client.data.PackageDescription.PackageContents
import com.digitalasset.canton.admin.api.client.data.{
  ConfiguredPhysicalSynchronizerId,
  PendingOperationMetadata,
  RegisteredSynchronizer,
  SynchronizerConnectionConfig,
  SynchronizerPredecessor,
}
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.admin.participant.v30.PackageServiceGrpc.PackageServiceStub
import com.digitalasset.canton.admin.participant.v30.ParticipantInspectionServiceGrpc.ParticipantInspectionServiceStub
import com.digitalasset.canton.admin.participant.v30.ParticipantRepairServiceGrpc.ParticipantRepairServiceStub
import com.digitalasset.canton.admin.participant.v30.ParticipantReplicationServiceGrpc.ParticipantReplicationServiceStub
import com.digitalasset.canton.admin.participant.v30.ParticipantStatusServiceGrpc.ParticipantStatusServiceStub
import com.digitalasset.canton.admin.participant.v30.PartyManagementServiceGrpc.PartyManagementServiceStub
import com.digitalasset.canton.admin.participant.v30.PingServiceGrpc.PingServiceStub
import com.digitalasset.canton.admin.participant.v30.PruningServiceGrpc.PruningServiceStub
import com.digitalasset.canton.admin.participant.v30.ResourceManagementServiceGrpc.ResourceManagementServiceStub
import com.digitalasset.canton.admin.participant.v30.SynchronizerConnectivityServiceGrpc.SynchronizerConnectivityServiceStub
import com.digitalasset.canton.admin.participant.v30.UnvetDarRequest.UnvetScope
import com.digitalasset.canton.admin.participant.v30.{
  PerformManualLsuRequest,
  RepairCommitmentsUsingAcsRequest,
  RepairCommitmentsUsingAcsResponse,
}
import com.digitalasset.canton.admin.pruning
import com.digitalasset.canton.admin.pruning.v30.WaitCommitmentsSetup
import com.digitalasset.canton.config.NonNegativeDuration
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, NonNegativeLong, PositiveInt}
import com.digitalasset.canton.data.{CantonTimestamp, CantonTimestampSecond}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{ErrorLoggingContext, TracedLogger}
import com.digitalasset.canton.participant.admin.ResourceLimits
import com.digitalasset.canton.participant.admin.data.{
  AcsReplicationStatus,
  ContractImportMode,
  ImportPartyAcsForceFlag,
  LsuForceFlag,
  PartyReplicationStatus,
  RepresentativePackageIdOverride,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.PartyParticipantPermission
import com.digitalasset.canton.participant.admin.traffic.TrafficStateAdmin
import com.digitalasset.canton.participant.commitment.DigestConsistencyCheckProcessor
import com.digitalasset.canton.participant.protocol.messages.{
  AcsCommitmentState,
  ComputedAcsDigest,
  TimeRange as TimeRangeMessage,
}
import com.digitalasset.canton.participant.pruning.AcsCommitmentProcessor.{
  ReceivedCmtState,
  SentCmtState,
}
import com.digitalasset.canton.participant.synchronizer.SynchronizerConnectionConfig as InternalSynchronizerConnectionConfig
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.protocol.messages.{Digest, LegacyCommitmentPeriod}
import com.digitalasset.canton.scheduler.SafeToPruneCommitmentState
import com.digitalasset.canton.sequencing.SequencerConnectionValidation
import com.digitalasset.canton.sequencing.protocol.TrafficState
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.time.PositiveSeconds
import com.digitalasset.canton.topology.transaction.{
  GrpcConnection,
  ParticipantPermission,
  SignedTopologyTransaction,
  TopologyChangeOp,
  TopologyMapping,
}
import com.digitalasset.canton.topology.{
  ParticipantId,
  PartyId,
  PhysicalSynchronizerId,
  SequencerId,
  Synchronizer,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{BinaryFileUtil, GrpcStreamingUtils, OptionUtil, PathUtils}
import com.digitalasset.canton.validation.ProtoUnvalidated.chimney.*
import com.digitalasset.canton.{ReassignmentCounter, SequencerCounter, SynchronizerAlias, config}
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import io.grpc.Context.CancellableContext
import io.grpc.stub.StreamObserver
import io.grpc.{Context, ManagedChannel}
import io.scalaland.chimney.dsl.*

import java.io.{File, FileInputStream, IOException}
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future}

object ParticipantAdminCommands {

  /** Daml Package Management Commands
    */
  object Package {

    sealed trait PackageCommand[Req, Res, Result] extends GrpcAdminCommand[Req, Res, Result] {
      override type Svc = PackageServiceStub

      override def createService(channel: ManagedChannel): PackageServiceStub =
        v30.PackageServiceGrpc.stub(channel)
    }

    final case class List(filterName: String, limit: PositiveInt)
        extends PackageCommand[v30.ListPackagesRequest, v30.ListPackagesResponse, Seq[
          admin.PackageDescription
        ]] {
      override protected def createRequest() = Right(
        v30.ListPackagesRequest(limit = limit.value, filterName = filterName)
      )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.ListPackagesRequest,
      ): Future[v30.ListPackagesResponse] =
        service.listPackages(request)

      override protected def handleResponse(
          response: v30.ListPackagesResponse
      ): Either[String, Seq[admin.PackageDescription]] =
        response.packageDescriptions
          .traverse(admin.PackageDescription.fromProto)
          .leftMap(_.toString)
    }

    final case class GetContents(packageId: String)
        extends PackageCommand[
          v30.GetPackageContentsRequest,
          v30.GetPackageContentsResponse,
          PackageContents,
        ] {
      override protected def createRequest() = Right(v30.GetPackageContentsRequest(packageId))

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.GetPackageContentsRequest,
      ): Future[v30.GetPackageContentsResponse] =
        service.getPackageContents(request)

      override protected def handleResponse(
          response: v30.GetPackageContentsResponse
      ): Either[String, PackageContents] = {
        val v30.GetPackageContentsResponse(
          descriptionP,
          modulesP,
          isUtilityPackage,
          languageVersion,
        ) =
          response
        (for {
          desc <- ProtoConverter.parseRequired(
            admin.PackageDescription.fromProto,
            "description",
            descriptionP,
          )
        } yield PackageContents(
          description = desc,
          modules = modulesP.map(_.name).toSet,
          isUtilityPackage = isUtilityPackage,
          languageVersion = languageVersion,
        )).leftMap(_.toString)

      }
    }

    final case class GetReferences(packageId: String)
        extends PackageCommand[
          v30.GetPackageReferencesRequest,
          v30.GetPackageReferencesResponse,
          Seq[admin.DarDescription],
        ] {
      override protected def createRequest() = Right(v30.GetPackageReferencesRequest(packageId))

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.GetPackageReferencesRequest,
      ): Future[v30.GetPackageReferencesResponse] =
        service.getPackageReferences(request)

      override protected def handleResponse(
          response: v30.GetPackageReferencesResponse
      ): Either[String, Seq[admin.DarDescription]] = {
        val v30.GetPackageReferencesResponse(darsP) =
          response
        (for {
          dars <- darsP.traverse(admin.DarDescription.fromProtoV30)
        } yield dars).leftMap(_.toString)
      }
    }

    final case class DarData(darPath: String, description: String, expectedMainPackageId: String)
    final case class UploadDar(
        dars: Seq[DarData],
        synchronizerId: Option[SynchronizerId],
        vetAllPackages: Boolean,
        synchronizeVetting: Boolean,
        requestHeaders: Map[String, String],
        logger: TracedLogger,
    ) extends PackageCommand[v30.UploadDarRequest, v30.UploadDarResponse, Seq[String]] {
      override protected def createRequest(): Either[String, v30.UploadDarRequest] =
        dars
          .traverse(dar =>
            for {
              _ <- Either.cond(dar.darPath.nonEmpty, (), "Provided DAR path is empty")
              filenameAndDarData <- loadDarData(dar.darPath)
              (filename, darData) = filenameAndDarData
              descriptionOrFilename =
                if (dar.description.isEmpty)
                  PathUtils.getFilenameWithoutExtension(Path.of(filename))
                else dar.description
            } yield v30.UploadDarRequest.UploadDarData(
              darData,
              Some(descriptionOrFilename),
              OptionUtil.emptyStringAsNone(dar.expectedMainPackageId.trim),
            )
          )
          .map(
            v30.UploadDarRequest(
              _,
              synchronizeVetting = synchronizeVetting,
              vetAllPackages = vetAllPackages,
              synchronizerId = synchronizerId.map(_.toProtoPrimitive),
            )
          )

      /** Reads the dar data from a path:
        *   - If the path is a URL (`darPath` starts with http), it downloads the file to a
        *     temporary file and reads the data from there.
        *   - Otherwise, it reads the data from the file at the given path.
        *
        * @return
        *   Name of the local file and the dar data.
        */
      private def loadDarData(darPath: String): Either[String, (String, ByteString)] = if (
        darPath.startsWith("http")
      ) {
        val file = Files.createTempFile("cantonTempDar", ".dar").toFile
        file.deleteOnExit()
        for {
          _ <- BinaryFileUtil.downloadFile(darPath, file.toString, requestHeaders)
          darData <- BinaryFileUtil.readByteStringFromFile(file.toString)
        } yield (darPath, darData)
      } else {
        val filename = Paths.get(darPath).getFileName.toString
        for {
          darData <- BinaryFileUtil.readByteStringFromFile(darPath)
        } yield (filename, darData)
      }

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.UploadDarRequest,
      ): Future[v30.UploadDarResponse] =
        service.uploadDar(request)

      override protected def handleResponse(
          response: v30.UploadDarResponse
      ): Either[String, Seq[String]] = Right(response.darIds)

      // file can be big. checking & vetting might take a while
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    object UploadDar {
      def apply(
          darPath: String,
          synchronizerId: Option[SynchronizerId],
          vetAllPackages: Boolean,
          synchronizeVetting: Boolean,
          description: String,
          expectedMainPackageId: String,
          requestHeaders: Map[String, String],
          logger: TracedLogger,
      ): UploadDar = UploadDar(
        Seq(DarData(darPath, description, expectedMainPackageId)),
        synchronizerId,
        vetAllPackages = vetAllPackages,
        synchronizeVetting = synchronizeVetting,
        requestHeaders,
        logger,
      )

    }

    final case class ValidateDar(
        darPath: Option[String],
        synchronizerId: Option[SynchronizerId],
        logger: TracedLogger,
    ) extends PackageCommand[v30.ValidateDarRequest, v30.ValidateDarResponse, String] {

      override protected def createRequest(): Either[String, v30.ValidateDarRequest] =
        for {
          pathValue <- darPath.toRight("DAR path not provided")
          nonEmptyPathValue <- Either.cond(
            pathValue.nonEmpty,
            pathValue,
            "Provided DAR path is empty",
          )
          filename = Paths.get(nonEmptyPathValue).getFileName.toString
          darData <- BinaryFileUtil.readByteStringFromFile(nonEmptyPathValue)
        } yield v30.ValidateDarRequest(
          darData,
          filename,
          synchronizerId = synchronizerId.map(_.toProtoPrimitive),
        )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.ValidateDarRequest,
      ): Future[v30.ValidateDarResponse] =
        service.validateDar(request)

      override protected def handleResponse(
          response: v30.ValidateDarResponse
      ): Either[String, String] =
        response match {
          case v30.ValidateDarResponse(hash) => Right(hash)
        }

      // file can be big. checking & vetting might take a while
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class RemovePackage(
        packageId: String,
        force: Boolean,
    ) extends PackageCommand[v30.RemovePackageRequest, v30.RemovePackageResponse, Unit] {

      override protected def createRequest() = Right(v30.RemovePackageRequest(packageId, force))

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.RemovePackageRequest,
      ): Future[v30.RemovePackageResponse] =
        service.removePackage(request)

      override protected def handleResponse(
          response: v30.RemovePackageResponse
      ): Either[String, Unit] =
        response.success match {
          case None => Left("unexpected empty response")
          case Some(_success) => Right(())
        }

    }

    final case class GetDar(
        mainPackageId: String,
        destinationDirectory: String,
        logger: TracedLogger,
    ) extends PackageCommand[v30.GetDarRequest, v30.GetDarResponse, Path] {
      override protected def createRequest(): Either[String, v30.GetDarRequest] =
        for {
          _ <- Either.cond(
            destinationDirectory.nonEmpty,
            destinationDirectory,
            "DAR destination directory not provided",
          )
          dest = (new File(destinationDirectory))
          _ <- Either.cond(
            dest.exists() && dest.isDirectory && dest.canWrite,
            (),
            s"$destinationDirectory is not a writable directory",
          )
          hash <- Either.cond(
            mainPackageId.nonEmpty,
            mainPackageId,
            "The main package-id not provided",
          )
        } yield v30.GetDarRequest(hash)

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.GetDarRequest,
      ): Future[v30.GetDarResponse] =
        service.getDar(request)

      override protected def handleResponse(response: v30.GetDarResponse): Either[String, Path] = {
        val v30.GetDarResponse(payloadP, dataP) = response
        for {
          payload <- if (payloadP.isEmpty) Left("DAR was not found") else Right(payloadP)
          response <- dataP.toRight("Response is missing context information")
          path <-
            try {
              val path =
                Paths.get(destinationDirectory, s"${response.name}-${response.version}.dar")
              Files.write(path, payload.toByteArray)
              Right(path)
            } catch {
              case ex: IOException =>
                // the trace context for admin commands is started by the submit-request call
                // however we can't get at it here
                logger.debug(s"Error saving DAR to $destinationDirectory: $ex")(TraceContext.empty)
                Left(s"Error saving DAR to $destinationDirectory")
            }
        } yield path
      }

      // might be a big file to download
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class GetDarContents(mainPackageId: String)
        extends PackageCommand[
          v30.GetDarContentsRequest,
          v30.GetDarContentsResponse,
          admin.DarContents,
        ] {
      override protected def createRequest() = Right(v30.GetDarContentsRequest(mainPackageId))

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.GetDarContentsRequest,
      ): Future[v30.GetDarContentsResponse] =
        service.getDarContents(request)

      override protected def handleResponse(
          response: v30.GetDarContentsResponse
      ): Either[String, admin.DarContents] =
        admin.DarContents.fromProtoV30(response).leftMap(_.toString)

    }

    final case class RemoveDar(
        darHash: String
    ) extends PackageCommand[v30.RemoveDarRequest, v30.RemoveDarResponse, Unit] {

      override protected def createRequest(): Either[String, v30.RemoveDarRequest] = Right(
        v30.RemoveDarRequest(darHash)
      )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.RemoveDarRequest,
      ): Future[v30.RemoveDarResponse] =
        service.removeDar(request)

      override protected def handleResponse(
          response: v30.RemoveDarResponse
      ): Either[String, Unit] = Right(())

    }

    final case class VetDar(
        darDash: String,
        synchronize: Boolean,
        synchronizer: Option[SynchronizerId],
    ) extends PackageCommand[v30.VetDarRequest, v30.VetDarResponse, Unit] {
      override protected def createRequest(): Either[String, v30.VetDarRequest] = Right(
        v30.VetDarRequest(darDash, synchronize, synchronizer.map(_.toProtoPrimitive))
      )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.VetDarRequest,
      ): Future[v30.VetDarResponse] = service.vetDar(request)

      override protected def handleResponse(response: v30.VetDarResponse): Either[String, Unit] =
        Either.unit
    }

    // TODO(#14432): Add `synchronize` flag which makes the call block until the unvetting operation
    //               is observed by the participant on all connected synchronizers.
    final case class UnvetDar(
        mainPackageId: String,
        synchronizerId: Option[SynchronizerId],
        unvetScope: UnvetScope,
    ) extends PackageCommand[v30.UnvetDarRequest, v30.UnvetDarResponse, Unit] {

      override protected def createRequest(): Either[String, v30.UnvetDarRequest] = Right(
        v30.UnvetDarRequest(
          mainPackageId,
          synchronizerId.map(_.toProtoPrimitive),
          unvetScope,
        )
      )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.UnvetDarRequest,
      ): Future[v30.UnvetDarResponse] = service.unvetDar(request)

      override protected def handleResponse(response: v30.UnvetDarResponse): Either[String, Unit] =
        Either.unit
    }

    final case class ListDars(filterName: String, limit: PositiveInt)
        extends PackageCommand[
          v30.ListDarsRequest,
          v30.ListDarsResponse,
          Seq[admin.DarDescription],
        ] {
      override protected def createRequest(): Either[String, v30.ListDarsRequest] = Right(
        v30.ListDarsRequest(limit = limit.value, filterName = filterName)
      )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: v30.ListDarsRequest,
      ): Future[v30.ListDarsResponse] =
        service.listDars(request)

      override protected def handleResponse(
          response: v30.ListDarsResponse
      ): Either[String, Seq[admin.DarDescription]] =
        response.dars.traverse(admin.DarDescription.fromProtoV30).leftMap(_.toString)
    }

  }

  object PartyManagement {

    final case class AddPartyAsync(
        party: PartyId,
        synchronizerId: SynchronizerId,
        sourceParticipant: ParticipantId,
        serial: PositiveInt,
        participantPermission: ParticipantPermission,
    ) extends GrpcAdminCommand[
          v30.AddPartyAsyncRequest,
          v30.AddPartyAsyncResponse,
          String,
        ] {
      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.AddPartyAsyncRequest] =
        Right(
          v30.AddPartyAsyncRequest(
            Some(
              v30.AddPartyArguments(
                partyId = party.toProtoPrimitive,
                synchronizerId = synchronizerId.toProtoPrimitive,
                sourceParticipantUid = sourceParticipant.uid.toProtoPrimitive,
                topologySerial = serial.value,
                participantPermission =
                  PartyParticipantPermission.toProtoPrimitive(participantPermission),
              )
            )
          )
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.AddPartyAsyncRequest,
      ): Future[v30.AddPartyAsyncResponse] = service.addPartyAsync(request)

      override protected def handleResponse(
          response: v30.AddPartyAsyncResponse
      ): Either[String, String] = Right(response.addPartyRequestId)
    }

    final case class AddPartyWithAcsAsync(
        importFile: File,
        party: PartyId,
        synchronizerId: SynchronizerId,
        sourceParticipant: ParticipantId,
        serial: PositiveInt,
        participantPermission: ParticipantPermission,
    )(implicit ec: ExecutionContext, loggingContext: ErrorLoggingContext)
        extends GrpcAdminCommand[
          Unit,
          v30.AddPartyWithAcsAsyncResponse,
          String,
        ] {

      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, Unit] =
        Right(())

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: Unit,
      ): Future[v30.AddPartyWithAcsAsyncResponse] = {
        val isFirstChunk = new AtomicBoolean(true)
        GrpcStreamingUtils.streamToServer(
          service.addPartyWithAcsAsync,
          bytes => {
            val isFirst = isFirstChunk.getAndSet(false)
            v30.AddPartyWithAcsAsyncRequest(
              bytes,
              arguments = Option.when(isFirst)(
                v30.AddPartyArguments(
                  partyId = party.toProtoPrimitive,
                  synchronizerId = synchronizerId.toProtoPrimitive,
                  sourceParticipantUid = sourceParticipant.uid.toProtoPrimitive,
                  topologySerial = serial.value,
                  participantPermission =
                    PartyParticipantPermission.toProtoPrimitive(participantPermission),
                )
              ),
            )
          },
          new FileInputStream(importFile),
        )
      }

      override protected def handleResponse(
          response: v30.AddPartyWithAcsAsyncResponse
      ): Either[String, String] = Right(response.addPartyRequestId)
    }

    final case class GetAddPartyStatus(requestId: String)
        extends GrpcAdminCommand[
          v30.GetAddPartyStatusRequest,
          v30.GetAddPartyStatusResponse,
          PartyReplicationStatus,
        ] {
      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.GetAddPartyStatusRequest] =
        Right(v30.GetAddPartyStatusRequest(requestId))

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.GetAddPartyStatusRequest,
      ): Future[v30.GetAddPartyStatusResponse] = service.getAddPartyStatus(request)

      override protected def handleResponse(
          response: v30.GetAddPartyStatusResponse
      ): Either[String, PartyReplicationStatus] =
        ProtoConverter
          .required("status", response.status)
          .flatMap(PartyReplicationStatus.fromProtoV30)
          .leftMap(_.toString)
    }

    final case class GetAcsReplicationStatus(requestId: String)
        extends GrpcAdminCommand[
          v30.GetAcsReplicationStatusRequest,
          v30.GetAcsReplicationStatusResponse,
          AcsReplicationStatus,
        ] {
      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.GetAcsReplicationStatusRequest] =
        Right(v30.GetAcsReplicationStatusRequest(requestId))

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.GetAcsReplicationStatusRequest,
      ): Future[v30.GetAcsReplicationStatusResponse] = service.getAcsReplicationStatus(request)

      override protected def handleResponse(
          response: v30.GetAcsReplicationStatusResponse
      ): Either[String, AcsReplicationStatus] =
        ProtoConverter
          .parseRequired(AcsReplicationStatus.fromProtoV30, "status", response.status)
          .leftMap(_.toString)
    }

    final case class GetHighestOffsetByTimestamp(
        synchronizerId: SynchronizerId,
        timestamp: Instant,
        force: Boolean,
    ) extends GrpcAdminCommand[
          v30.GetHighestOffsetByTimestampRequest,
          v30.GetHighestOffsetByTimestampResponse,
          Long,
        ] {
      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest()
          : Either[String, v30.GetHighestOffsetByTimestampRequest] =
        Right(
          v30.GetHighestOffsetByTimestampRequest(
            synchronizerId.toProtoPrimitive,
            Some(Timestamp(timestamp)),
            force,
          )
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.GetHighestOffsetByTimestampRequest,
      ): Future[v30.GetHighestOffsetByTimestampResponse] =
        service.getHighestOffsetByTimestamp(request)

      override protected def handleResponse(
          response: v30.GetHighestOffsetByTimestampResponse
      ): Either[String, Long] = Right(response.ledgerOffset)
    }

    final case class ExportPartyAcs(
        party: PartyId,
        synchronizerId: SynchronizerId,
        targetParticipantId: ParticipantId,
        beginOffsetExclusive: Long,
        waitForActivationTimeout: Option[config.NonNegativeFiniteDuration],
        observer: StreamObserver[v30.ExportPartyAcsResponse],
    ) extends GrpcAdminCommand[
          v30.ExportPartyAcsRequest,
          CancellableContext,
          CancellableContext,
        ] {

      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.ExportPartyAcsRequest] =
        Right(
          v30.ExportPartyAcsRequest(
            party.toProtoPrimitive,
            synchronizerId.toProtoPrimitive,
            targetParticipantId.uid.toProtoPrimitive,
            beginOffsetExclusive,
            waitForActivationTimeout.map(_.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.ExportPartyAcsRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.exportPartyAcs(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] = Right(response)

      override def timeoutType: GrpcAdminCommand.TimeoutType =
        GrpcAdminCommand.DefaultUnboundedTimeout
    }

    final case class ImportPartyAcs(
        file: File,
        synchronizerId: SynchronizerId,
        workflowIdPrefix: String,
        contractImportMode: ContractImportMode,
        representativePackageIdOverride: RepresentativePackageIdOverride,
        party: Option[PartyId],
        forceFlags: Set[ImportPartyAcsForceFlag] = Set.empty,
    )(implicit ec: ExecutionContext, loggingContext: ErrorLoggingContext)
        extends GrpcAdminCommand[
          Unit,
          v30.ImportPartyAcsResponse,
          Unit,
        ] {

      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, Unit] =
        Right(())

      @SuppressWarnings(Array("com.digitalasset.canton.ProtobufToByteString"))
      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: Unit,
      ): Future[v30.ImportPartyAcsResponse] = {
        val isFirstChunk = new AtomicBoolean(true)
        GrpcStreamingUtils.streamToServer(
          service.importPartyAcs,
          bytes => {
            val isFirst = isFirstChunk.getAndSet(false)
            v30.ImportPartyAcsRequest(
              bytes,
              synchronizerId = Option.when(isFirst)(synchronizerId.toProtoPrimitive),
              workflowIdPrefix =
                if (isFirst) OptionUtil.emptyStringAsNone(workflowIdPrefix) else None,
              contractImportMode = Option.when(isFirst)(contractImportMode.toProtoV30),
              representativePackageIdOverride =
                Option.when(isFirst)(representativePackageIdOverride.toProtoV30),
              partyId = Option.when(isFirst)(party.map(_.toProtoPrimitive)).flatten,
              forceFlags = if (isFirst) forceFlags.toSeq.map(_.toProtoV30) else Seq.empty,
            )
          },
          new FileInputStream(file),
        )
      }

      override protected def handleResponse(
          response: v30.ImportPartyAcsResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class ClearPartyOnboardingFlag(
        party: PartyId,
        synchronizerId: SynchronizerId,
        beginOffsetExclusive: NonNegativeLong,
        waitForActivationTimeout: Option[config.NonNegativeFiniteDuration],
    ) extends GrpcAdminCommand[
          v30.ClearPartyOnboardingFlagRequest,
          v30.ClearPartyOnboardingFlagResponse,
          admin.PartyOnboardingFlagStatus,
        ] {

      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.ClearPartyOnboardingFlagRequest] =
        Right(
          v30.ClearPartyOnboardingFlagRequest(
            party.toProtoPrimitive,
            synchronizerId.toProtoPrimitive,
            beginOffsetExclusive.unwrap,
            waitForActivationTimeout.map(_.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.ClearPartyOnboardingFlagRequest,
      ): Future[v30.ClearPartyOnboardingFlagResponse] = service.clearPartyOnboardingFlag(request)

      override protected def handleResponse(
          response: v30.ClearPartyOnboardingFlagResponse
      ): Either[String, admin.PartyOnboardingFlagStatus] =
        admin.PartyOnboardingFlagStatus.fromProtoV30(response).leftMap(_.message)
    }

    final case class GetRemoteAcs(
        parties: Seq[PartyId],
        synchronizerId: SynchronizerId,
        sourceParticipantId: ParticipantId,
        asOf: CantonTimestamp,
        observer: StreamObserver[v30.GetRemoteAcsResponse],
    ) extends GrpcAdminCommand[
          v30.GetRemoteAcsRequest,
          CancellableContext,
          CancellableContext,
        ] {

      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.GetRemoteAcsRequest] =
        Right(
          v30.GetRemoteAcsRequest(
            parties.map(_.toProtoPrimitive),
            synchronizerId.toProtoPrimitive,
            sourceParticipantId.uid.toProtoPrimitive,
            Some(asOf.toProtoTimestamp),
          )
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.GetRemoteAcsRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.getRemoteAcs(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] = Right(response)

      override def timeoutType: GrpcAdminCommand.TimeoutType =
        GrpcAdminCommand.DefaultUnboundedTimeout
    }

    final case class GetPartyFreezingTime(
        party: PartyId,
        synchronizerId: SynchronizerId,
    ) extends GrpcAdminCommand[
          v30.GetPartyFreezingTimeRequest,
          v30.GetPartyFreezingTimeResponse,
          CantonTimestamp,
        ] {
      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        v30.PartyManagementServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.GetPartyFreezingTimeRequest] =
        Right(
          v30.GetPartyFreezingTimeRequest(party.toProtoPrimitive, synchronizerId.toProtoPrimitive)
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: v30.GetPartyFreezingTimeRequest,
      ): Future[v30.GetPartyFreezingTimeResponse] = service.getPartyFreezingTime(request)

      override protected def handleResponse(
          response: v30.GetPartyFreezingTimeResponse
      ): Either[String, CantonTimestamp] = for {
        tsP <- response.timestamp.toRight("Expected timestamp")
        ts <- CantonTimestamp.fromProtoTimestamp(tsP).leftMap(_.message)
      } yield ts

    }
  }

  object ParticipantRepairManagement {

    final case class ListPendingOperations(
        operationName: Option[String],
        synchronizerId: Option[Synchronizer],
        operationKey: Option[String],
    ) extends GrpcAdminCommand[
          v30.ListPendingOperationsRequest,
          v30.ListPendingOperationsResponse,
          Seq[PendingOperationMetadata],
        ] {

      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.ListPendingOperationsRequest] =
        Right(
          v30.ListPendingOperationsRequest(
            operationName,
            synchronizerId.map(_.toProtoV30),
            operationKey,
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.ListPendingOperationsRequest,
      ): Future[v30.ListPendingOperationsResponse] =
        service.listPendingOperations(request)

      override protected def handleResponse(
          response: v30.ListPendingOperationsResponse
      ): Either[String, Seq[PendingOperationMetadata]] =
        response.pendingOperations
          .traverse(PendingOperationMetadata.fromProtoV30)
          .leftMap(_.toString)
    }

    final case class DeletePendingOperation(
        operationName: String,
        synchronizerId: Synchronizer,
        operationKey: String,
    ) extends GrpcAdminCommand[
          v30.DeletePendingOperationRequest,
          v30.DeletePendingOperationResponse,
          Unit,
        ] {

      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.DeletePendingOperationRequest] =
        Right(
          v30.DeletePendingOperationRequest(
            operationName,
            Some(synchronizerId.toProtoV30),
            operationKey,
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.DeletePendingOperationRequest,
      ): Future[v30.DeletePendingOperationResponse] =
        service.deletePendingOperation(request)

      override protected def handleResponse(
          response: v30.DeletePendingOperationResponse
      ): Either[String, Unit] =
        Right(())
    }

    final case class ExportAcs(
        parties: Set[PartyId],
        filterSynchronizerId: Option[SynchronizerId],
        offset: Long,
        observer: StreamObserver[v30.ExportAcsResponse],
        contractSynchronizerRenames: Map[SynchronizerId, SynchronizerId],
        excludedStakeholders: Set[PartyId],
    ) extends GrpcAdminCommand[
          v30.ExportAcsRequest,
          CancellableContext,
          CancellableContext,
        ] {

      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.ExportAcsRequest] =
        Right(
          v30.ExportAcsRequest(
            parties.map(_.toProtoPrimitive).toSeq,
            filterSynchronizerId.map(_.toProtoPrimitive).getOrElse(""),
            offset,
            contractSynchronizerRenames.map { case (source, targetSynchronizerId) =>
              val target = v30.ExportAcsTargetSynchronizer(
                targetSynchronizerId.toProtoPrimitive
              )

              (source.toProtoPrimitive, target)
            },
            excludedStakeholders.map(_.toProtoPrimitive).toSeq,
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.ExportAcsRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.exportAcs(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] = Right(response)

      override def timeoutType: GrpcAdminCommand.TimeoutType =
        GrpcAdminCommand.DefaultUnboundedTimeout
    }

    final case class ImportAcs(
        importFilePath: File,
        workflowIdPrefix: String,
        contractImportMode: ContractImportMode,
        representativePackageIdOverride: RepresentativePackageIdOverride,
        excludedStakeholders: Set[PartyId],
        synchronizerId: SynchronizerId,
        forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean,
    )(implicit ec: ExecutionContext, loggingContext: ErrorLoggingContext)
        extends GrpcAdminCommand[
          Unit,
          v30.ImportAcsResponse,
          Unit,
        ] {

      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, Unit] =
        Right(())

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: Unit,
      ): Future[v30.ImportAcsResponse] = {
        val isFirstChunk = new AtomicBoolean(true)
        GrpcStreamingUtils.streamToServer(
          service.importAcs,
          (bytes: ByteString) => {
            val isFirst = isFirstChunk.getAndSet(false)
            v30.ImportAcsRequest(
              bytes,
              Option.when(isFirst)(workflowIdPrefix),
              Option.when(isFirst)(contractImportMode.toProtoV30),
              excludedStakeholders.map(_.toProtoPrimitive).toSeq,
              Option.when(isFirst)(representativePackageIdOverride.toProtoV30),
              Option.when(isFirst)(synchronizerId.toProtoPrimitive),
              forceRepairWhenTopologyTransactionAtLedgerEnd,
            )
          },
          new FileInputStream(importFilePath),
        )
      }

      override protected def handleResponse(
          response: v30.ImportAcsResponse
      ): Either[String, Unit] = Right(())
    }

    final case class PurgeContracts(
        synchronizerAlias: SynchronizerAlias,
        contracts: Seq[LfContractId],
        ignoreAlreadyPurged: Boolean,
        forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean,
    ) extends GrpcAdminCommand[v30.PurgeContractsRequest, v30.PurgeContractsResponse, Unit] {

      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.PurgeContractsRequest] =
        Right(
          v30.PurgeContractsRequest(
            synchronizerAlias = synchronizerAlias.toProtoPrimitive,
            contractIds = contracts.map(_.coid),
            ignoreAlreadyPurged = ignoreAlreadyPurged,
            forceRepairWhenTopologyTransactionAtLedgerEnd =
              forceRepairWhenTopologyTransactionAtLedgerEnd,
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.PurgeContractsRequest,
      ): Future[v30.PurgeContractsResponse] = service.purgeContracts(request)

      override protected def handleResponse(
          response: v30.PurgeContractsResponse
      ): Either[String, Unit] =
        Either.unit
    }

    final case class MigrateSynchronizer(
        sourceSynchronizerAlias: SynchronizerAlias,
        targetSynchronizerConfig: InternalSynchronizerConnectionConfig,
        force: Boolean,
        forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean,
    ) extends GrpcAdminCommand[
          v30.MigrateSynchronizerRequest,
          v30.MigrateSynchronizerResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.MigrateSynchronizerRequest,
      ): Future[v30.MigrateSynchronizerResponse] = service.migrateSynchronizer(request)

      override protected def createRequest(): Either[String, v30.MigrateSynchronizerRequest] =
        Right(
          v30.MigrateSynchronizerRequest(
            sourceSynchronizerAlias.toProtoPrimitive,
            Some(targetSynchronizerConfig.toProtoV30),
            force = force,
            forceRepairWhenTopologyTransactionAtLedgerEnd =
              forceRepairWhenTopologyTransactionAtLedgerEnd,
          )
        )

      override protected def handleResponse(
          response: v30.MigrateSynchronizerResponse
      ): Either[String, Unit] =
        Either.unit

      // migration command will potentially take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class ChangeAssignation(
        sourceSynchronizerAlias: SynchronizerAlias,
        targetSynchronizerAlias: SynchronizerAlias,
        skipInactive: Boolean,
        contracts: Seq[(LfContractId, Option[ReassignmentCounter])],
        forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean,
    ) extends GrpcAdminCommand[v30.ChangeAssignationRequest, v30.ChangeAssignationResponse, Unit] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.ChangeAssignationRequest,
      ): Future[v30.ChangeAssignationResponse] = service.changeAssignation(request)

      override protected def createRequest(): Either[String, v30.ChangeAssignationRequest] =
        Right(
          v30.ChangeAssignationRequest(
            sourceSynchronizerAlias = sourceSynchronizerAlias.toProtoPrimitive,
            targetSynchronizerAlias = targetSynchronizerAlias.toProtoPrimitive,
            skipInactive = skipInactive,
            contracts = contracts.map { case (cid, reassignmentCounter) =>
              v30.ChangeAssignationRequest.Contract(
                cid.coid,
                reassignmentCounter.map(_.toProtoPrimitive),
              )
            },
            forceRepairWhenTopologyTransactionAtLedgerEnd =
              forceRepairWhenTopologyTransactionAtLedgerEnd,
          )
        )

      override protected def handleResponse(
          response: v30.ChangeAssignationResponse
      ): Either[String, Unit] =
        Either.unit

      // migration command will potentially take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class PurgeDeactivatedSynchronizer(synchronizerAlias: SynchronizerAlias)
        extends GrpcAdminCommand[
          v30.PurgeDeactivatedSynchronizerRequest,
          v30.PurgeDeactivatedSynchronizerResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.PurgeDeactivatedSynchronizerRequest,
      ): Future[v30.PurgeDeactivatedSynchronizerResponse] =
        service.purgeDeactivatedSynchronizer(request)

      override protected def createRequest()
          : Either[String, v30.PurgeDeactivatedSynchronizerRequest] =
        Right(v30.PurgeDeactivatedSynchronizerRequest(synchronizerAlias.toProtoPrimitive))

      override protected def handleResponse(
          response: v30.PurgeDeactivatedSynchronizerResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class IgnoreEvents(
        physicalSynchronizerId: PhysicalSynchronizerId,
        fromInclusive: SequencerCounter,
        toInclusive: SequencerCounter,
        force: Boolean,
    ) extends GrpcAdminCommand[
          v30.IgnoreEventsRequest,
          v30.IgnoreEventsResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.IgnoreEventsRequest,
      ): Future[v30.IgnoreEventsResponse] =
        service.ignoreEvents(request)

      override protected def createRequest(): Either[String, v30.IgnoreEventsRequest] =
        Right(
          v30.IgnoreEventsRequest(
            physicalSynchronizerId = physicalSynchronizerId.toProtoPrimitive,
            fromInclusive = fromInclusive.toProtoPrimitive,
            toInclusive = toInclusive.toProtoPrimitive,
            force = force,
          )
        )

      override protected def handleResponse(
          response: v30.IgnoreEventsResponse
      ): Either[String, Unit] =
        Either.unit
    }

    final case class UnignoreEvents(
        physicalSynchronizerId: PhysicalSynchronizerId,
        fromInclusive: SequencerCounter,
        toInclusive: SequencerCounter,
        force: Boolean,
    ) extends GrpcAdminCommand[
          v30.UnignoreEventsRequest,
          v30.UnignoreEventsResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.UnignoreEventsRequest,
      ): Future[v30.UnignoreEventsResponse] =
        service.unignoreEvents(request)

      override protected def createRequest(): Either[String, v30.UnignoreEventsRequest] =
        Right(
          v30.UnignoreEventsRequest(
            physicalSynchronizerId = physicalSynchronizerId.toProtoPrimitive,
            fromInclusive = fromInclusive.toProtoPrimitive,
            toInclusive = toInclusive.toProtoPrimitive,
            force = force,
          )
        )

      override protected def handleResponse(
          response: v30.UnignoreEventsResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class RollbackUnassignment(
        reassignmentId: String,
        source: SynchronizerId,
        target: SynchronizerId,
        forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean,
    ) extends GrpcAdminCommand[
          v30.RollbackUnassignmentRequest,
          v30.RollbackUnassignmentResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.RollbackUnassignmentRequest] =
        Right(
          v30.RollbackUnassignmentRequest(
            reassignmentId = reassignmentId,
            sourceSynchronizerId = source.toProtoPrimitive,
            targetSynchronizerId = target.toProtoPrimitive,
            forceRepairWhenTopologyTransactionAtLedgerEnd =
              forceRepairWhenTopologyTransactionAtLedgerEnd,
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.RollbackUnassignmentRequest,
      ): Future[v30.RollbackUnassignmentResponse] =
        service.rollbackUnassignment(request)

      override protected def handleResponse(
          response: v30.RollbackUnassignmentResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class PerformLateLsu(
        currentPsid: PhysicalSynchronizerId,
        successorPsid: PhysicalSynchronizerId,
        upgradeTime: CantonTimestamp,
        successorConfig: InternalSynchronizerConnectionConfig,
        sequencerConnectionValidation: SequencerConnectionValidation,
        forceFlags: Set[LsuForceFlag] = Set.empty,
    ) extends GrpcAdminCommand[
          v30.PerformLateLsuRequest,
          v30.PerformLateLsuResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.PerformLateLsuRequest] =
        LsuForceFlag
          .checkConsecutiveSerial(currentPsid, successorPsid, forceFlags, isClientCheck = true)
          .map { _ =>
            v30.PerformLateLsuRequest(
              physicalSynchronizerId = currentPsid.toProtoPrimitive,
              successor = v30.PerformLateLsuRequest
                .Successor(
                  physicalSynchronizerId = successorPsid.toProtoPrimitive,
                  announcedUpgradeTime = upgradeTime.toProtoTimestamp.some,
                  config = successorConfig.toProtoV30.some,
                  sequencerConnectionValidation = sequencerConnectionValidation.toProtoV30,
                )
                .some,
              forceFlags = forceFlags.toSeq.map(_.toProtoV30),
            )
          }

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.PerformLateLsuRequest,
      ): Future[v30.PerformLateLsuResponse] =
        service.performLateLsu(request)

      override protected def handleResponse(
          response: v30.PerformLateLsuResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class DeleteSynchronizerConfig(
        psid: PhysicalSynchronizerId
    ) extends GrpcAdminCommand[
          v30.DeleteSynchronizerConnectionConfigRequest,
          v30.DeleteSynchronizerConnectionConfigResponse,
          Unit,
        ] {
      override type Svc = ParticipantRepairServiceStub

      override protected def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)

      override protected def createRequest()
          : Either[String, v30.DeleteSynchronizerConnectionConfigRequest] =
        Right(v30.DeleteSynchronizerConnectionConfigRequest(psid.toProtoPrimitive))

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.DeleteSynchronizerConnectionConfigRequest,
      ): Future[v30.DeleteSynchronizerConnectionConfigResponse] =
        service.deleteSynchronizerConnectionConfig(request)

      override protected def handleResponse(
          response: v30.DeleteSynchronizerConnectionConfigResponse
      ): Either[String, Unit] = Either.unit
    }
  }

  object Ping {

    final case class Ping(
        targets: Set[String],
        validators: Set[String],
        timeout: config.NonNegativeDuration,
        levels: Int,
        synchronizerId: Option[SynchronizerId],
        workflowId: String,
        id: String,
    ) extends GrpcAdminCommand[v30.PingRequest, v30.PingResponse, Either[String, Duration]] {
      override type Svc = PingServiceStub

      override def createService(channel: ManagedChannel): PingServiceStub =
        v30.PingServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.PingRequest] =
        Right(
          v30.PingRequest(
            targets.toSeq,
            validators.toSeq,
            Some(timeout.toProtoPrimitive),
            levels,
            synchronizerId.map(_.toProtoPrimitive).getOrElse(""),
            workflowId,
            id,
          )
        )

      override protected def submitRequest(
          service: PingServiceStub,
          request: v30.PingRequest,
      ): Future[v30.PingResponse] =
        service.ping(request)

      override protected def handleResponse(
          response: v30.PingResponse
      ): Either[String, Either[String, Duration]] =
        response.response match {
          case v30.PingResponse.Response.Success(v30.PingSuccess(pingTime, responder)) =>
            Right(Right(Duration(pingTime, MILLISECONDS)))
          case v30.PingResponse.Response.Failure(failure) => Right(Left(failure.reason))
          case v30.PingResponse.Response.Empty => Left("Ping client: unexpected empty response")
        }

      override def timeoutType: TimeoutType = ServerEnforcedTimeout
    }

  }

  object SynchronizerConnectivity {

    abstract class Base[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = SynchronizerConnectivityServiceStub

      override def createService(channel: ManagedChannel): SynchronizerConnectivityServiceStub =
        v30.SynchronizerConnectivityServiceGrpc.stub(channel)
    }

    final case class ReconnectSynchronizers(ignoreFailures: Boolean)
        extends Base[v30.ReconnectSynchronizersRequest, v30.ReconnectSynchronizersResponse, Unit] {

      override protected def createRequest(): Either[String, v30.ReconnectSynchronizersRequest] =
        Right(v30.ReconnectSynchronizersRequest(ignoreFailures = ignoreFailures))

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ReconnectSynchronizersRequest,
      ): Future[v30.ReconnectSynchronizersResponse] =
        service.reconnectSynchronizers(request)

      override protected def handleResponse(
          response: v30.ReconnectSynchronizersResponse
      ): Either[String, Unit] = Either.unit

      // depending on the confirmation timeout and the load, this might take a bit longer
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class ReconnectSynchronizer(synchronizerAlias: SynchronizerAlias, retry: Boolean)
        extends Base[v30.ReconnectSynchronizerRequest, v30.ReconnectSynchronizerResponse, Boolean] {

      override protected def createRequest(): Either[String, v30.ReconnectSynchronizerRequest] =
        Right(v30.ReconnectSynchronizerRequest(synchronizerAlias.toProtoPrimitive, retry))

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ReconnectSynchronizerRequest,
      ): Future[v30.ReconnectSynchronizerResponse] =
        service.reconnectSynchronizer(request)

      override protected def handleResponse(
          response: v30.ReconnectSynchronizerResponse
      ): Either[String, Boolean] =
        Right(response.connectedSuccessfully)

      // can take long if we need to wait to become active
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class GetSynchronizerId(synchronizerAlias: SynchronizerAlias)
        extends Base[
          v30.GetSynchronizerIdRequest,
          v30.GetSynchronizerIdResponse,
          PhysicalSynchronizerId,
        ] {

      override protected def createRequest(): Either[String, v30.GetSynchronizerIdRequest] =
        Right(v30.GetSynchronizerIdRequest(synchronizerAlias.toProtoPrimitive))

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.GetSynchronizerIdRequest,
      ): Future[v30.GetSynchronizerIdResponse] =
        service.getSynchronizerId(request)

      override protected def handleResponse(
          response: v30.GetSynchronizerIdResponse
      ): Either[String, PhysicalSynchronizerId] =
        PhysicalSynchronizerId
          .fromProtoPrimitive(response.physicalSynchronizerId, "synchronizer_id")
          .leftMap(_.toString)
    }

    final case class DisconnectSynchronizer(synchronizerAlias: SynchronizerAlias)
        extends Base[v30.DisconnectSynchronizerRequest, v30.DisconnectSynchronizerResponse, Unit] {

      override protected def createRequest(): Either[String, v30.DisconnectSynchronizerRequest] =
        Right(v30.DisconnectSynchronizerRequest(synchronizerAlias.toProtoPrimitive))

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.DisconnectSynchronizerRequest,
      ): Future[v30.DisconnectSynchronizerResponse] =
        service.disconnectSynchronizer(request)

      override protected def handleResponse(
          response: v30.DisconnectSynchronizerResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class DisconnectAllSynchronizers()
        extends Base[
          v30.DisconnectAllSynchronizersRequest,
          v30.DisconnectAllSynchronizersResponse,
          Unit,
        ] {

      override protected def createRequest()
          : Either[String, v30.DisconnectAllSynchronizersRequest] =
        Right(v30.DisconnectAllSynchronizersRequest())

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.DisconnectAllSynchronizersRequest,
      ): Future[v30.DisconnectAllSynchronizersResponse] =
        service.disconnectAllSynchronizers(request)

      override protected def handleResponse(
          response: v30.DisconnectAllSynchronizersResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class ListConnectedSynchronizers()
        extends Base[
          v30.ListConnectedSynchronizersRequest,
          v30.ListConnectedSynchronizersResponse,
          Seq[
            admin.ListConnectedSynchronizersResult
          ],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListConnectedSynchronizersRequest] =
        Right(
          v30.ListConnectedSynchronizersRequest()
        )

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ListConnectedSynchronizersRequest,
      ): Future[v30.ListConnectedSynchronizersResponse] =
        service.listConnectedSynchronizers(request)

      override protected def handleResponse(
          response: v30.ListConnectedSynchronizersResponse
      ): Either[String, Seq[admin.ListConnectedSynchronizersResult]] =
        response.connectedSynchronizers.traverse(
          admin.ListConnectedSynchronizersResult.fromProtoV30(_).leftMap(_.toString)
        )

    }

    final case object ListActiveRegisteredSynchronizers
        extends Base[
          v30.ListRegisteredSynchronizersRequest,
          v30.ListRegisteredSynchronizersResponse,
          Seq[
            (SynchronizerConnectionConfig, ConfiguredPhysicalSynchronizerId, Boolean)
          ],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListRegisteredSynchronizersRequest] =
        Right(
          v30.ListRegisteredSynchronizersRequest(allStatuses = false)
        )

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ListRegisteredSynchronizersRequest,
      ): Future[v30.ListRegisteredSynchronizersResponse] =
        service.listRegisteredSynchronizers(request)

      override protected def handleResponse(
          response: v30.ListRegisteredSynchronizersResponse
      ): Either[String, Seq[
        (SynchronizerConnectionConfig, ConfiguredPhysicalSynchronizerId, Boolean)
      ]] = {

        def mapRes(
            result: v30.ListRegisteredSynchronizersResponse.Result
        ): Either[
          String,
          (SynchronizerConnectionConfig, ConfiguredPhysicalSynchronizerId, Boolean),
        ] =
          for {
            configP <- result.config.toRight("Server has sent empty config")
            config <- InternalSynchronizerConnectionConfig.fromProtoV30(configP).leftMap(_.toString)
            psid <- result.physicalSynchronizerId
              .traverse(
                PhysicalSynchronizerId.fromProtoPrimitive(_, "physical_synchronizer_id")
              )
              .map(ConfiguredPhysicalSynchronizerId(_))
              .leftMap(_.toString)
          } yield (SynchronizerConnectionConfig.fromInternal(config), psid, result.connected)

        response.results.traverse(mapRes)
      }
    }

    // All registered synchronziers (including inactive ones)
    final case object ListAllRegisteredSynchronizers
        extends Base[
          v30.ListRegisteredSynchronizersRequest,
          v30.ListRegisteredSynchronizersResponse,
          Seq[RegisteredSynchronizer],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListRegisteredSynchronizersRequest] =
        Right(
          v30.ListRegisteredSynchronizersRequest(allStatuses = true)
        )

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ListRegisteredSynchronizersRequest,
      ): Future[v30.ListRegisteredSynchronizersResponse] =
        service.listRegisteredSynchronizers(request)

      override protected def handleResponse(
          response: v30.ListRegisteredSynchronizersResponse
      ): Either[String, Seq[RegisteredSynchronizer]] = {

        def mapRes(
            result: v30.ListRegisteredSynchronizersResponse.Result
        ): Either[String, RegisteredSynchronizer] =
          for {
            configP <- result.config.toRight("Server has sent empty config")
            config <- InternalSynchronizerConnectionConfig.fromProtoV30(configP).leftMap(_.toString)
            psid <- result.physicalSynchronizerId
              .traverse(
                PhysicalSynchronizerId.fromProtoPrimitive(_, "physical_synchronizer_id")
              )
              .map(ConfiguredPhysicalSynchronizerId(_))
              .leftMap(_.toString)

            predecessor <- result.synchronizerPredecessor
              .traverse(
                SynchronizerPredecessor.fromProtoV30
              )
              .leftMap(_.toString)

            status <- RegisteredSynchronizer.Status.fromProtoV30(result.status).leftMap(_.toString)
          } yield RegisteredSynchronizer(
            config = SynchronizerConnectionConfig.fromInternal(config),
            status = status,
            psid = psid,
            predecessor = predecessor,
            isConnected = result.connected,
          )

        response.results.traverse(mapRes)
      }
    }

    final case class ConnectSynchronizer(
        config: InternalSynchronizerConnectionConfig,
        sequencerConnectionValidation: SequencerConnectionValidation,
        onboardingTransactions: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]],
    ) extends Base[v30.ConnectSynchronizerRequest, v30.ConnectSynchronizerResponse, Unit] {

      override protected def createRequest(): Either[String, v30.ConnectSynchronizerRequest] =
        Right(
          v30.ConnectSynchronizerRequest(
            config = Some(config.toProtoV30),
            sequencerConnectionValidation = sequencerConnectionValidation.toProtoV30,
            onboardingTransactions = onboardingTransactions.map(_.toByteString),
          )
        )

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ConnectSynchronizerRequest,
      ): Future[v30.ConnectSynchronizerResponse] =
        service.connectSynchronizer(request)

      override protected def handleResponse(
          response: v30.ConnectSynchronizerResponse
      ): Either[String, Unit] = Either.unit

      // can take long if we need to wait to become active
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class RegisterSynchronizer(
        config: InternalSynchronizerConnectionConfig,
        performHandshake: Boolean,
        sequencerConnectionValidation: SequencerConnectionValidation,
        onboardingTransactions: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]],
    ) extends Base[v30.RegisterSynchronizerRequest, v30.RegisterSynchronizerResponse, Unit] {

      override protected def createRequest(): Either[String, v30.RegisterSynchronizerRequest] = {
        val synchronizerConnection =
          if (performHandshake)
            v30.RegisterSynchronizerRequest.SynchronizerConnection.SYNCHRONIZER_CONNECTION_HANDSHAKE
          else v30.RegisterSynchronizerRequest.SynchronizerConnection.SYNCHRONIZER_CONNECTION_NONE

        Right(
          v30.RegisterSynchronizerRequest(
            config = Some(config.toProtoV30),
            synchronizerConnection = synchronizerConnection,
            sequencerConnectionValidation = sequencerConnectionValidation.toProtoV30,
            onboardingTransactions = onboardingTransactions.map(_.toByteString),
          )
        )
      }

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.RegisterSynchronizerRequest,
      ): Future[v30.RegisterSynchronizerResponse] =
        service.registerSynchronizer(request)

      override protected def handleResponse(
          response: v30.RegisterSynchronizerResponse
      ): Either[String, Unit] = Either.unit

      // can take long if we need to wait to become active
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class ModifySynchronizerConnection(
        synchronizerId: Option[PhysicalSynchronizerId],
        config: InternalSynchronizerConnectionConfig,
        sequencerConnectionValidation: SequencerConnectionValidation,
    ) extends Base[v30.ModifySynchronizerRequest, v30.ModifySynchronizerResponse, Unit] {

      override protected def createRequest(): Either[String, v30.ModifySynchronizerRequest] =
        Right(
          v30.ModifySynchronizerRequest(
            newConfig = Some(config.toProtoV30),
            sequencerConnectionValidation = sequencerConnectionValidation.toProtoV30,
            physicalSynchronizerId = synchronizerId.map(_.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.ModifySynchronizerRequest,
      ): Future[v30.ModifySynchronizerResponse] =
        service.modifySynchronizer(request)

      override protected def handleResponse(
          response: v30.ModifySynchronizerResponse
      ): Either[String, Unit] =
        Either.unit
    }

    final case class Logout(synchronizerAlias: SynchronizerAlias)
        extends Base[v30.LogoutRequest, v30.LogoutResponse, Unit] {

      override protected def createRequest(): Either[String, v30.LogoutRequest] =
        Right(v30.LogoutRequest(synchronizerAlias.toProtoPrimitive))

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.LogoutRequest,
      ): Future[v30.LogoutResponse] =
        service.logout(request)

      override protected def handleResponse(response: v30.LogoutResponse): Either[String, Unit] =
        Either.unit
    }

    final case class PerformManualLsu(
        currentPsid: PhysicalSynchronizerId,
        successorPsid: PhysicalSynchronizerId,
        upgradeTime: Option[CantonTimestamp],
        /*
         Either the successors or the new config.
         This is abusing a bit the right-biased either but introducing a trait just for this call was overkill.
         */
        successorConnectionConfiguration: Either[
          Map[SequencerId, GrpcConnection],
          SynchronizerConnectionConfig,
        ],
        forceFlags: Set[LsuForceFlag],
    ) extends Base[v30.PerformManualLsuRequest, v30.PerformManualLsuResponse, Unit] {

      /*
      The manual LSU involves connects and disconnects, that can take quite some time (e.g., because
      of the shutdown of the ACS commitment processor). Hence, we pick a generous timeout.
       */
      override def timeoutType: GrpcAdminCommand.CustomClientTimeout =
        GrpcAdminCommand.CustomClientTimeout(NonNegativeDuration.ofMinutes(10))

      override protected def createRequest(): Either[String, v30.PerformManualLsuRequest] = {
        val confE: Either[String, PerformManualLsuRequest.SuccessorConnectionConfiguration] =
          successorConnectionConfiguration.fold(
            successors =>
              successors.toSeq
                .traverse { case (sequencerId, connection) =>
                  connection.toProtoV30
                    .transformIntoPartial[v30.PerformManualLsuRequest.SequencerConnection]
                    .toEitherString
                    .map(sequencerId.toProtoPrimitive -> _)
                }
                .map(pairs =>
                  v30.PerformManualLsuRequest.SuccessorConnectionConfiguration.SequencerSuccessors(
                    v30.PerformManualLsuRequest.SequencerSuccessors(pairs.toMap)
                  )
                ),
            newConfig =>
              Right(
                v30.PerformManualLsuRequest.SuccessorConnectionConfiguration.Config(
                  newConfig.toInternal.toProtoV30
                )
              ),
          )

        for {
          _ <- LsuForceFlag.checkConsecutiveSerial(
            currentPsid,
            successorPsid,
            forceFlags,
            isClientCheck = true,
          )
          conf <- confE
        } yield v30.PerformManualLsuRequest(
          physicalSynchronizerId = currentPsid.toProtoPrimitive,
          successorPhysicalSynchronizerId = successorPsid.toProtoPrimitive,
          upgradeTime = upgradeTime.map(_.toProtoTimestamp),
          successorConnectionConfiguration = conf,
          forceFlags = forceFlags.toSeq.map(_.toProtoV30),
        )
      }

      override protected def submitRequest(
          service: SynchronizerConnectivityServiceStub,
          request: v30.PerformManualLsuRequest,
      ): Future[v30.PerformManualLsuResponse] = service.performManualLsu(request)

      override protected def handleResponse(
          response: v30.PerformManualLsuResponse
      ): Either[String, Unit] = Either.unit
    }
  }

  object Resources {
    abstract class Base[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = ResourceManagementServiceStub

      override def createService(channel: ManagedChannel): ResourceManagementServiceStub =
        v30.ResourceManagementServiceGrpc.stub(channel)
    }

    final case class GetResourceLimits()
        extends Base[v30.GetResourceLimitsRequest, v30.GetResourceLimitsResponse, ResourceLimits] {
      override protected def createRequest(): Either[String, v30.GetResourceLimitsRequest] = Right(
        v30.GetResourceLimitsRequest()
      )

      override protected def submitRequest(
          service: ResourceManagementServiceStub,
          request: v30.GetResourceLimitsRequest,
      ): Future[v30.GetResourceLimitsResponse] =
        service.getResourceLimits(request)

      override protected def handleResponse(
          response: v30.GetResourceLimitsResponse
      ): Either[String, ResourceLimits] =
        response.currentLimits.toRight("No limits returned").flatMap { limitsP =>
          ResourceLimits
            .fromProtoV30(limitsP)
            .leftMap(err => s"Failed to parse current limits: $err")
        }
    }

    final case class SetResourceLimits(limits: ResourceLimits)
        extends Base[v30.SetResourceLimitsRequest, v30.SetResourceLimitsResponse, Unit] {
      override protected def createRequest(): Either[String, v30.SetResourceLimitsRequest] = Right(
        v30.SetResourceLimitsRequest(newLimits = Some(limits.toProtoV30))
      )

      override protected def submitRequest(
          service: ResourceManagementServiceStub,
          request: v30.SetResourceLimitsRequest,
      ): Future[v30.SetResourceLimitsResponse] =
        service.setResourceLimits(request)

      override protected def handleResponse(
          response: v30.SetResourceLimitsResponse
      ): Either[String, Unit] = Either.unit
    }
  }

  object Inspection {

    abstract class Base[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = ParticipantInspectionServiceStub

      override def createService(channel: ManagedChannel): ParticipantInspectionServiceStub =
        v30.ParticipantInspectionServiceGrpc.stub(channel)
    }

    final case class LookupOffsetByTime(ts: Timestamp)
        extends Base[
          v30.LookupOffsetByTimeRequest,
          v30.LookupOffsetByTimeResponse,
          Option[Long],
        ] {
      override protected def createRequest() = Right(v30.LookupOffsetByTimeRequest(Some(ts)))

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.LookupOffsetByTimeRequest,
      ): Future[v30.LookupOffsetByTimeResponse] =
        service.lookupOffsetByTime(request)

      override protected def handleResponse(
          response: v30.LookupOffsetByTimeResponse
      ): Either[String, Option[Long]] =
        Right(response.offset)
    }

    final case class OpenCommitment(
        observer: StreamObserver[v30.OpenCommitmentResponse],
        commitment: Digest.HashedDigestType,
        physicalSynchronizerId: PhysicalSynchronizerId,
        computedForCounterParticipant: ParticipantId,
        toInclusive: CantonTimestamp,
    ) extends Base[
          v30.OpenCommitmentRequest,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest() = Right(
        v30.OpenCommitmentRequest(
          Digest.hashedDigestTypeToProto(commitment),
          physicalSynchronizerId.toProtoPrimitive,
          computedForCounterParticipant.toProtoPrimitive,
          Some(toInclusive.toProtoTimestamp),
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.OpenCommitmentRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.openCommitment(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      //  command might take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class CommitmentContracts(
        observer: StreamObserver[v30.InspectCommitmentContractsResponse],
        contracts: Seq[LfContractId],
        expectedSynchronizerId: SynchronizerId,
        timestamp: CantonTimestamp,
        downloadPayload: Boolean,
    ) extends Base[
          v30.InspectCommitmentContractsRequest,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest() = Right(
        v30.InspectCommitmentContractsRequest(
          contracts.map(_.toBytes.toByteString),
          expectedSynchronizerId.toProtoPrimitive,
          Some(timestamp.toProtoTimestamp),
          downloadPayload,
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.InspectCommitmentContractsRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.inspectCommitmentContracts(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      //  command might take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class LookupComputedAcsDigests(
        synchronizerId: SynchronizerId,
        validity: TimeRange,
        counterparticipantId: ParticipantId,
        includeIntermediateDigests: Boolean,
    ) extends Base[
          v30.LookupComputedAcsDigestsRequest,
          v30.LookupComputedAcsDigestsResponse,
          Seq[ComputedAcsDigest],
        ] {
      override protected def createRequest(): Either[String, v30.LookupComputedAcsDigestsRequest] =
        Right(
          v30.LookupComputedAcsDigestsRequest(
            synchronizerId = synchronizerId.toProtoPrimitive,
            timeRange = validity.toProtoV30.some,
            counterparticipantId = counterparticipantId.toProtoPrimitive,
            includeIntermediateDigests = includeIntermediateDigests,
          )
        )

      override def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.LookupComputedAcsDigestsRequest,
      ): Future[v30.LookupComputedAcsDigestsResponse] = service.lookupComputedAcsDigests(request)

      override protected def handleResponse(
          response: v30.LookupComputedAcsDigestsResponse
      ): Either[String, Seq[ComputedAcsDigest]] =
        response.digests.traverse(ComputedAcsDigest.fromProtoV30)
    }

    final case class LookupAcsCommitmentStates(
        synchronizerId: SynchronizerId,
        timeRange: TimeRange,
        counterparticipantId: ParticipantId,
        limit: PositiveInt,
    ) extends Base[
          v30.LookupAcsCommitmentStatesRequest,
          v30.LookupAcsCommitmentStatesResponse,
          Seq[AcsCommitmentState],
        ] {
      override def createRequest(): Either[String, v30.LookupAcsCommitmentStatesRequest] = Right(
        v30.LookupAcsCommitmentStatesRequest(
          synchronizerId = synchronizerId.toProtoPrimitive,
          timeRange = timeRange.toProtoV30.some,
          counterparticipantId = counterparticipantId.toProtoPrimitive,
          limit = limit.value,
        )
      )

      override def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.LookupAcsCommitmentStatesRequest,
      ): Future[v30.LookupAcsCommitmentStatesResponse] = service.lookupAcsCommitmentStates(request)

      override def handleResponse(
          response: v30.LookupAcsCommitmentStatesResponse
      ): Either[String, Seq[AcsCommitmentState]] =
        response.acsCommitmentStates.traverse(AcsCommitmentState.fromProtoV30).leftMap(_.toString)
    }

    final case class LookupReceivedAcsCommitments(
        synchronizerTimeRanges: Seq[SynchronizerTimeRange],
        counterParticipants: Seq[ParticipantId],
        commitmentState: Seq[ReceivedCmtState],
        verboseMode: Boolean,
    ) extends Base[
          v30.LookupReceivedAcsCommitmentsRequest,
          v30.LookupReceivedAcsCommitmentsResponse,
          Map[SynchronizerId, Seq[ReceivedAcsCmt]],
        ] {

      override protected def createRequest() = Right(
        v30.LookupReceivedAcsCommitmentsRequest(
          synchronizerTimeRanges.map { case synchronizerTimeRange =>
            v30.SynchronizerTimeRange(
              synchronizerTimeRange.synchronizerId.toProtoPrimitive,
              synchronizerTimeRange.timeRange.map(_.toProtoV30),
            )
          },
          counterParticipants.map(_.toProtoPrimitive),
          commitmentState.map(_.toProtoV30),
          verboseMode,
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.LookupReceivedAcsCommitmentsRequest,
      ): Future[v30.LookupReceivedAcsCommitmentsResponse] =
        service.lookupReceivedAcsCommitments(request)

      override protected def handleResponse(
          response: v30.LookupReceivedAcsCommitmentsResponse
      ): Either[
        String,
        Map[SynchronizerId, Seq[ReceivedAcsCmt]],
      ] =
        if (response.received.sizeIs != response.received.map(_.synchronizerId).toSet.size)
          Left(s"Some synchronizers are not unique in the response: ${response.received}")
        else
          response.received
            .traverse(receivedCmtPerSynchronizer =>
              for {
                synchronizerId <- SynchronizerId.fromString(
                  receivedCmtPerSynchronizer.synchronizerId
                )
                receivedCmts <- receivedCmtPerSynchronizer.received
                  .map(fromProtoToReceivedAcsCmt)
                  .sequence
              } yield synchronizerId -> receivedCmts
            )
            .map(_.toMap)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    type TimeRange = TimeRangeMessage
    val TimeRange = TimeRangeMessage

    final case class SynchronizerTimeRange(
        synchronizerId: SynchronizerId,
        timeRange: Option[TimeRange],
    )

    final case class ReceivedAcsCmt(
        receivedCmtPeriod: LegacyCommitmentPeriod,
        originCounterParticipant: ParticipantId,
        receivedCommitment: Option[Digest.HashedDigestType],
        localCommitment: Option[Digest.HashedDigestType],
        state: ReceivedCmtState,
    )

    private def fromIntervalToCommitmentPeriod(
        interval: Option[v30.Interval]
    ): Either[String, LegacyCommitmentPeriod] =
      interval match {
        case None => Left("Interval is missing")
        case Some(v) =>
          for {
            from <- v.startTickExclusive
              .traverse(CantonTimestamp.fromProtoTimestamp)
              .leftMap(_.toString)
            fromSecond <- CantonTimestampSecond.fromCantonTimestamp(
              from.getOrElse(CantonTimestamp.MinValue)
            )
            to <- v.endTickInclusive
              .traverse(CantonTimestamp.fromProtoTimestamp)
              .leftMap(_.toString)
            toSecond <- CantonTimestampSecond.fromCantonTimestamp(
              to.getOrElse(CantonTimestamp.MinValue)
            )
            len <- PositiveSeconds.create(
              java.time.Duration.ofSeconds(
                toSecond.minusSeconds(fromSecond.getEpochSecond).getEpochSecond
              )
            )
          } yield LegacyCommitmentPeriod(fromSecond, len)
      }

    private def fromProtoToReceivedAcsCmt(
        cmt: v30.ReceivedAcsCommitment
    ): Either[String, ReceivedAcsCmt] =
      for {
        state <- ReceivedCmtState.fromProtoV30(cmt.state).leftMap(_.toString)
        period <- fromIntervalToCommitmentPeriod(cmt.interval)
        participantId <- ParticipantId
          .fromProtoPrimitive(cmt.originCounterParticipantUid, "")
          .leftMap(_.toString)
        receivedCommitmentO <- cmt.receivedCommitment.traverse(
          Digest.hashedDigestTypeFromByteString(_).leftMap(_.toString)
        )
        ownCommitmentO <- cmt.ownCommitment.traverse(
          Digest.hashedDigestTypeFromByteString(_).leftMap(_.toString)
        )
      } yield ReceivedAcsCmt(
        period,
        participantId,
        receivedCommitmentO,
        ownCommitmentO,
        state,
      )

    final case class LookupSentAcsCommitments(
        synchronizerTimeRanges: Seq[SynchronizerTimeRange],
        counterParticipants: Seq[ParticipantId],
        commitmentState: Seq[SentCmtState],
        verboseMode: Boolean,
    ) extends Base[
          v30.LookupSentAcsCommitmentsRequest,
          v30.LookupSentAcsCommitmentsResponse,
          Map[SynchronizerId, Seq[SentAcsCmt]],
        ] {

      override protected def createRequest() = Right(
        v30.LookupSentAcsCommitmentsRequest(
          synchronizerTimeRanges.map { case synchronizerTimeRange =>
            v30.SynchronizerTimeRange(
              synchronizerTimeRange.synchronizerId.toProtoPrimitive,
              synchronizerTimeRange.timeRange.map(_.toProtoV30),
            )
          },
          counterParticipants.map(_.toProtoPrimitive),
          commitmentState.map(_.toProtoV30),
          verboseMode,
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.LookupSentAcsCommitmentsRequest,
      ): Future[v30.LookupSentAcsCommitmentsResponse] =
        service.lookupSentAcsCommitments(request)

      override protected def handleResponse(
          response: v30.LookupSentAcsCommitmentsResponse
      ): Either[
        String,
        Map[SynchronizerId, Seq[SentAcsCmt]],
      ] =
        if (response.sent.sizeIs != response.sent.map(_.synchronizerId).toSet.size)
          Left(
            s"Some synchronizers are not unique in the response: ${response.sent}"
          )
        else
          response.sent
            .traverse(sentCmtPerSynchronizer =>
              for {
                synchronizerId <- SynchronizerId.fromString(sentCmtPerSynchronizer.synchronizerId)
                sentCmts <- sentCmtPerSynchronizer.sent.map(fromProtoToSentAcsCmt).sequence
              } yield synchronizerId -> sentCmts
            )
            .map(_.toMap)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class SentAcsCmt(
        receivedCmtPeriod: LegacyCommitmentPeriod,
        destCounterParticipant: ParticipantId,
        sentCommitment: Option[Digest.HashedDigestType],
        receivedCommitment: Option[Digest.HashedDigestType],
        state: SentCmtState,
    )

    private def fromProtoToSentAcsCmt(
        cmt: v30.SentAcsCommitment
    ): Either[String, SentAcsCmt] =
      for {
        state <- SentCmtState.fromProtoV30(cmt.state).leftMap(_.toString)
        period <- fromIntervalToCommitmentPeriod(cmt.interval)
        participantId <- ParticipantId
          .fromProtoPrimitive(cmt.destCounterParticipantUid, "")
          .leftMap(_.toString)
        ownCommitmentO <- cmt.ownCommitment.traverse(
          Digest.hashedDigestTypeFromByteString(_).leftMap(_.toString)
        )
        receivedCommitmentO <- cmt.receivedCommitment.traverse(
          Digest.hashedDigestTypeFromByteString(_).leftMap(_.toString)
        )
      } yield SentAcsCmt(
        period,
        participantId,
        ownCommitmentO,
        receivedCommitmentO,
        state,
      )

    final case class SetConfigForSlowCounterParticipants(
        configs: Seq[SlowCounterParticipantSynchronizerConfig]
    ) extends Base[
          v30.SetConfigForSlowCounterParticipantsRequest,
          v30.SetConfigForSlowCounterParticipantsResponse,
          Unit,
        ] {

      override protected def createRequest() = Right(
        v30.SetConfigForSlowCounterParticipantsRequest(
          configs.map(_.toProtoV30)
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.SetConfigForSlowCounterParticipantsRequest,
      ): Future[v30.SetConfigForSlowCounterParticipantsResponse] =
        service.setConfigForSlowCounterParticipants(request)

      override protected def handleResponse(
          response: v30.SetConfigForSlowCounterParticipantsResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class SlowCounterParticipantSynchronizerConfig(
        synchronizerIds: Seq[SynchronizerId],
        distinguishedParticipants: Seq[ParticipantId],
        thresholdDistinguished: NonNegativeInt,
        thresholdDefault: NonNegativeInt,
        individuallyMonitored: Seq[ParticipantId],
    ) {
      def toProtoV30: v30.SlowCounterParticipantSynchronizerConfig =
        v30.SlowCounterParticipantSynchronizerConfig(
          synchronizerIds.map(_.toProtoPrimitive),
          distinguishedParticipants.map(_.toProtoPrimitive),
          thresholdDistinguished.value.toLong,
          thresholdDefault.value.toLong,
          individuallyMonitored.map(_.toProtoPrimitive),
        )
    }

    object SlowCounterParticipantSynchronizerConfig {
      def fromProtoV30(
          config: v30.SlowCounterParticipantSynchronizerConfig
      ): Either[String, SlowCounterParticipantSynchronizerConfig] = {
        val thresholdDistinguished = NonNegativeInt.tryCreate(config.thresholdDistinguished.toInt)
        val thresholdDefault = NonNegativeInt.tryCreate(config.thresholdDefault.toInt)
        val distinguishedParticipants =
          config.distinguishedParticipantUids.map(ParticipantId.tryFromProtoPrimitive)
        val participantsMetrics =
          config.participantUidsMetrics.map(ParticipantId.tryFromProtoPrimitive)
        for {
          synchronizerIds <- config.synchronizerIds.map(SynchronizerId.fromString).sequence
        } yield SlowCounterParticipantSynchronizerConfig(
          synchronizerIds,
          distinguishedParticipants,
          thresholdDistinguished,
          thresholdDefault,
          participantsMetrics,
        )
      }
    }

    final case class GetConfigForSlowCounterParticipants(
        synchronizerIds: Seq[SynchronizerId]
    ) extends Base[
          v30.GetConfigForSlowCounterParticipantsRequest,
          v30.GetConfigForSlowCounterParticipantsResponse,
          Seq[SlowCounterParticipantSynchronizerConfig],
        ] {

      override protected def createRequest() = Right(
        v30.GetConfigForSlowCounterParticipantsRequest(
          synchronizerIds.map(_.toProtoPrimitive)
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.GetConfigForSlowCounterParticipantsRequest,
      ): Future[v30.GetConfigForSlowCounterParticipantsResponse] =
        service.getConfigForSlowCounterParticipants(request)

      override protected def handleResponse(
          response: v30.GetConfigForSlowCounterParticipantsResponse
      ): Either[String, Seq[SlowCounterParticipantSynchronizerConfig]] =
        response.configs.map(SlowCounterParticipantSynchronizerConfig.fromProtoV30).sequence
    }

    final case class CounterParticipantInfo(
        participantId: ParticipantId,
        synchronizerId: SynchronizerId,
        intervalsBehind: NonNegativeLong,
        asOfSequencingTimestamp: Instant,
    )

    final case class GetIntervalsBehindForCounterParticipants(
        counterParticipants: Seq[ParticipantId],
        synchronizerIds: Seq[SynchronizerId],
        threshold: NonNegativeInt,
    ) extends Base[
          v30.GetIntervalsBehindForCounterParticipantsRequest,
          v30.GetIntervalsBehindForCounterParticipantsResponse,
          Seq[CounterParticipantInfo],
        ] {

      override protected def createRequest() = Right(
        v30.GetIntervalsBehindForCounterParticipantsRequest(
          counterParticipants.map(_.toProtoPrimitive),
          synchronizerIds.map(_.toProtoPrimitive),
          Some(threshold.value.toLong),
        )
      )

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.GetIntervalsBehindForCounterParticipantsRequest,
      ): Future[v30.GetIntervalsBehindForCounterParticipantsResponse] =
        service.getIntervalsBehindForCounterParticipants(request)

      override protected def handleResponse(
          response: v30.GetIntervalsBehindForCounterParticipantsResponse
      ): Either[String, Seq[CounterParticipantInfo]] =
        response.intervalsBehind.map { info =>
          for {
            synchronizerId <- SynchronizerId.fromString(info.synchronizerId)
            participantId <- ParticipantId
              .fromProtoPrimitive(info.counterParticipantUid, "")
              .leftMap(_.toString)
            asOf <- ProtoConverter
              .parseRequired(
                CantonTimestamp.fromProtoTimestamp,
                "as_of",
                info.asOfSequencingTimestamp,
              )
              .leftMap(_.toString)
            intervalsBehind <- NonNegativeLong.create(info.intervalsBehind).leftMap(_.toString)
          } yield CounterParticipantInfo(
            participantId,
            synchronizerId,
            intervalsBehind,
            asOf.toInstant,
          )
        }.sequence
    }

    final case class CountInFlight(synchronizerId: SynchronizerId)
        extends Base[
          v30.CountInFlightRequest,
          v30.CountInFlightResponse,
          admin.InFlightCount,
        ] {

      override protected def createRequest(): Either[String, v30.CountInFlightRequest] =
        Right(v30.CountInFlightRequest(synchronizerId.toProtoPrimitive))

      override protected def submitRequest(
          service: ParticipantInspectionServiceStub,
          request: v30.CountInFlightRequest,
      ): Future[v30.CountInFlightResponse] =
        service.countInFlight(request)

      override protected def handleResponse(
          response: v30.CountInFlightResponse
      ): Either[String, admin.InFlightCount] =
        for {
          pendingSubmissions <- ProtoConverter
            .parseNonNegativeInt("CountInFlight.pending_submissions", response.pendingSubmissions)
            .leftMap(_.toString)
          pendingTransactions <- ProtoConverter
            .parseNonNegativeInt("CountInFlight.pending_transactions", response.pendingTransactions)
            .leftMap(_.toString)
        } yield {
          admin.InFlightCount(pendingSubmissions, pendingTransactions)
        }
    }

  }

  object ReinitCommitments {

    abstract class Base[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = ParticipantRepairServiceStub

      override def createService(channel: ManagedChannel): ParticipantRepairServiceStub =
        v30.ParticipantRepairServiceGrpc.stub(channel)
    }
    final case class CommitmentReinitializationInfo(
        synchronizerId: SynchronizerId,
        error: Option[String],
        acsTimestamp: Option[CantonTimestamp],
    )

    final case class ReinitializeCommitments(
        synchronizerIds: Seq[SynchronizerId],
        counterParticipants: Seq[ParticipantId],
        partyIds: Seq[PartyId],
        timeout: NonNegativeDuration,
        logger: TracedLogger,
    ) extends Base[
          v30.RepairCommitmentsUsingAcsRequest,
          v30.RepairCommitmentsUsingAcsResponse,
          Seq[CommitmentReinitializationInfo],
        ] {

      override protected def createRequest(): Right[String, RepairCommitmentsUsingAcsRequest] =
        Right(
          v30.RepairCommitmentsUsingAcsRequest(
            synchronizerIds.map(_.toProtoPrimitive),
            counterParticipants.map(_.toProtoPrimitive),
            partyIds.map(_.toProtoPrimitive),
            Some(timeout.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: RepairCommitmentsUsingAcsRequest,
      ): Future[RepairCommitmentsUsingAcsResponse] =
        service.repairCommitmentsUsingAcs(request)

      override protected def handleResponse(
          response: v30.RepairCommitmentsUsingAcsResponse
      ): Either[String, Seq[CommitmentReinitializationInfo]] = {
        response.statuses.map { response =>
          for {
            synchronizerId <- SynchronizerId.fromString(response.synchronizerId)
            err = response.status.errorMessage
            ts <- response.status.completedRepairTimestamp
              .traverse(CantonTimestamp.fromProtoTimestamp)
              .leftMap(_.toString): Either[String, Option[CantonTimestamp]]
            // explicit check that status is not empty
            _ <- Either.cond(
              // one could use response.status.isDefined, but that is not as robust if you ever add a new one of item, but forget to actually parse it
              err.nonEmpty || ts.nonEmpty,
              (),
              "Either error_message or completed_repair_timestamp must be set.",
            )
          } yield CommitmentReinitializationInfo(
            synchronizerId,
            err,
            ts,
          )
        }
      }.sequence

      override def timeoutType: TimeoutType = ServerEnforcedTimeout
    }

    final case class DigestCommitmentReinitializationInfo(
        reinitializationTimestamp: CantonTimestamp
    )

    final case class DigestCommitmentReinitializationStatusInfo(
        lastCompletedReinitializationTime: Option[CantonTimestamp]
    )

    final case class ReinitializeDigestCommitments(
        synchronizerId: SynchronizerId
    ) extends Base[
          v30.ReinitializeDigestCommitmentsRequest,
          v30.ReinitializeDigestCommitmentsResponse,
          DigestCommitmentReinitializationInfo,
        ] {

      override protected def createRequest()
          : Right[String, v30.ReinitializeDigestCommitmentsRequest] =
        Right(
          v30.ReinitializeDigestCommitmentsRequest(
            synchronizerId.toProtoPrimitive
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.ReinitializeDigestCommitmentsRequest,
      ): Future[v30.ReinitializeDigestCommitmentsResponse] =
        service.reinitializeDigestCommitments(request)

      override protected def handleResponse(
          response: v30.ReinitializeDigestCommitmentsResponse
      ): Either[String, DigestCommitmentReinitializationInfo] =
        ProtoConverter
          .parseRequired(
            CantonTimestamp.fromProtoTimestamp,
            "reinitialization_timestamp",
            response.reinitializationTimestamp,
          )
          .map(DigestCommitmentReinitializationInfo(_))
          .leftMap(_.toString)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class ReinitializeDigestCommitmentsStatus(
        synchronizerId: SynchronizerId
    ) extends Base[
          v30.ReinitializeDigestCommitmentsStatusRequest,
          v30.ReinitializeDigestCommitmentsStatusResponse,
          DigestCommitmentReinitializationStatusInfo,
        ] {

      override protected def createRequest()
          : Right[String, v30.ReinitializeDigestCommitmentsStatusRequest] =
        Right(
          v30.ReinitializeDigestCommitmentsStatusRequest(
            synchronizerId.toProtoPrimitive
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.ReinitializeDigestCommitmentsStatusRequest,
      ): Future[v30.ReinitializeDigestCommitmentsStatusResponse] =
        service.reinitializeDigestCommitmentsStatus(request)

      override protected def handleResponse(
          response: v30.ReinitializeDigestCommitmentsStatusResponse
      ): Either[String, DigestCommitmentReinitializationStatusInfo] =
        response.lastCompletedReinitializationTime
          .traverse(CantonTimestamp.fromProtoTimestamp)
          .map(DigestCommitmentReinitializationStatusInfo(_))
          .leftMap(_.toString)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class RunDigestConsistencyCheck(synchronizerId: SynchronizerId)
        extends Base[
          v30.RunDigestConsistencyCheckRequest,
          v30.RunDigestConsistencyCheckResponse,
          Unit,
        ] {

      override protected def createRequest(): Right[String, v30.RunDigestConsistencyCheckRequest] =
        Right(
          v30.RunDigestConsistencyCheckRequest(
            synchronizerId.toProtoPrimitive
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.RunDigestConsistencyCheckRequest,
      ): Future[v30.RunDigestConsistencyCheckResponse] =
        service.runDigestConsistencyCheck(request)

      override protected def handleResponse(
          response: v30.RunDigestConsistencyCheckResponse
      ): Either[String, Unit] =
        Either.unit

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class DigestConsistencyCheckStatus(synchronizerId: SynchronizerId)
        extends Base[
          v30.DigestConsistencyCheckStatusRequest,
          v30.DigestConsistencyCheckStatusResponse,
          DigestConsistencyCheckProcessor.Status,
        ] {

      override protected def createRequest()
          : Right[String, v30.DigestConsistencyCheckStatusRequest] =
        Right(
          v30.DigestConsistencyCheckStatusRequest(
            synchronizerId.toProtoPrimitive
          )
        )

      override protected def submitRequest(
          service: ParticipantRepairServiceStub,
          request: v30.DigestConsistencyCheckStatusRequest,
      ): Future[v30.DigestConsistencyCheckStatusResponse] =
        service.digestConsistencyCheckStatus(request)

      override protected def handleResponse(
          response: v30.DigestConsistencyCheckStatusResponse
      ): Either[String, DigestConsistencyCheckProcessor.Status] =
        response.lastStartedCheckTime
          .traverse(CantonTimestamp.fromProtoTimestamp)
          .map { startTime =>
            DigestConsistencyCheckProcessor.Status(response.isRunning, startTime)
          }
          .leftMap(_.toString)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }
  }

  object Pruning {
    abstract class Base[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = PruningServiceStub

      override def createService(channel: ManagedChannel): PruningServiceStub =
        v30.PruningServiceGrpc.stub(channel)
    }

    final case class GetSafePruningOffsetCommand(beforeOrAt: Instant, ledgerEnd: Long)
        extends Base[v30.GetSafePruningOffsetRequest, v30.GetSafePruningOffsetResponse, Option[
          Long
        ]] {

      override protected def createRequest(): Either[String, v30.GetSafePruningOffsetRequest] =
        for {
          beforeOrAt <- CantonTimestamp.fromInstant(beforeOrAt)
        } yield v30.GetSafePruningOffsetRequest(Some(beforeOrAt.toProtoTimestamp), ledgerEnd, None)

      override protected def submitRequest(
          service: PruningServiceStub,
          request: v30.GetSafePruningOffsetRequest,
      ): Future[v30.GetSafePruningOffsetResponse] = service.getSafePruningOffset(request)

      override protected def handleResponse(
          response: v30.GetSafePruningOffsetResponse
      ): Either[String, Option[Long]] = response.response match {
        case v30.GetSafePruningOffsetResponse.Response.Empty => Left("Unexpected empty response")

        case v30.GetSafePruningOffsetResponse.Response.SafePruningOffset(offset) =>
          Right(Some(offset))

        case v30.GetSafePruningOffsetResponse.Response.NoSafePruningOffset(_) => Right(None)
      }
    }

    final case class PruneInternallyCommand(
        pruneUpTo: Long,
        safeToPruneCommitmentState: Option[SafeToPruneCommitmentState],
    ) extends Base[v30.PruneRequest, v30.PruneResponse, Unit] {
      override protected def createRequest(): Either[String, v30.PruneRequest] =
        Right(
          v30.PruneRequest(
            pruneUpTo,
            safeToPruneCommitmentState.map(
              _.toProtoV30
            ),
          )
        )

      override protected def submitRequest(
          service: PruningServiceStub,
          request: v30.PruneRequest,
      ): Future[v30.PruneResponse] =
        service.prune(request)

      override protected def handleResponse(response: v30.PruneResponse): Either[String, Unit] =
        Either.unit
    }

    final case class SetParticipantScheduleCommand(
        cron: String,
        maxDuration: config.PositiveDurationSeconds,
        retention: config.PositiveDurationSeconds,
        pruneInternallyOnly: Boolean,
    ) extends Base[
          pruning.v30.SetParticipantScheduleRequest,
          pruning.v30.SetParticipantScheduleResponse,
          Unit,
        ] {
      override protected def createRequest()
          : Right[String, pruning.v30.SetParticipantScheduleRequest] =
        Right(
          pruning.v30.SetParticipantScheduleRequest(
            Some(
              pruning.v30.ParticipantPruningSchedule(
                Some(
                  pruning.v30.PruningSchedule(
                    cron,
                    Some(maxDuration.toProtoPrimitive),
                    Some(retention.toProtoPrimitive),
                  )
                ),
                pruneInternallyOnly,
              )
            )
          )
        )

      override protected def submitRequest(
          service: Svc,
          request: pruning.v30.SetParticipantScheduleRequest,
      ): Future[pruning.v30.SetParticipantScheduleResponse] =
        service.setParticipantSchedule(request)

      override protected def handleResponse(
          response: pruning.v30.SetParticipantScheduleResponse
      ): Either[String, Unit] =
        response match {
          case pruning.v30.SetParticipantScheduleResponse() => Either.unit
        }
    }

    final case class SetNoWaitCommitmentsFrom(
        counterParticipants: Seq[ParticipantId],
        synchronizerIds: Seq[SynchronizerId],
    ) extends Base[
          pruning.v30.SetNoWaitCommitmentsFromRequest,
          pruning.v30.SetNoWaitCommitmentsFromResponse,
          Unit,
        ] {
      override def createRequest(): Either[String, pruning.v30.SetNoWaitCommitmentsFromRequest] =
        Right(
          pruning.v30.SetNoWaitCommitmentsFromRequest(
            counterParticipants.map(_.toProtoPrimitive),
            synchronizerIds.map(_.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: Svc,
          request: pruning.v30.SetNoWaitCommitmentsFromRequest,
      ): Future[pruning.v30.SetNoWaitCommitmentsFromResponse] =
        service.setNoWaitCommitmentsFrom(request)

      override protected def handleResponse(
          response: pruning.v30.SetNoWaitCommitmentsFromResponse
      ): Either[String, Unit] = Right(())
    }

    final case class NoWaitCommitments(
        counterParticipant: ParticipantId,
        synchronizers: Seq[SynchronizerId],
    ) extends PrettyPrintingFromCompanion {
      override def prettyCompanion: PrettyPrintingCompanion[NoWaitCommitments] = NoWaitCommitments
    }

    object NoWaitCommitments extends PrettyPrintingCompanion[NoWaitCommitments] {
      override protected val pretty: Pretty[NoWaitCommitments] = prettyOfClass(
        param("no-wait counter-participant", _.counterParticipant),
        param("synchronizers", _.synchronizers),
      )

      def fromSetup(setup: Seq[WaitCommitmentsSetup]): Either[String, Seq[NoWaitCommitments]] = {
        val s = setup.map(setup =>
          for {
            synchronizers <- setup.synchronizers.traverse(
              _.synchronizerIds.traverse(SynchronizerId.fromString)
            )
            participantId <- ParticipantId
              .fromProtoPrimitive(setup.counterParticipantUid, "")
              .leftMap(_.toString)
          } yield NoWaitCommitments(
            participantId,
            synchronizers.getOrElse(Seq.empty),
          )
        )
        if (s.forall(_.isRight)) {
          Right(
            s.map(
              _.getOrElse(
                NoWaitCommitments(
                  ParticipantId.tryFromProtoPrimitive("PAR::participant::error"),
                  Seq.empty,
                )
              )
            )
          )
        } else
          Left("Error parsing response of getNoWaitCommitmentsFrom")
      }
    }

    final case class SetWaitCommitmentsFrom(
        counterParticipants: Seq[ParticipantId],
        synchronizerIds: Seq[SynchronizerId],
    ) extends Base[
          pruning.v30.ResetNoWaitCommitmentsFromRequest,
          pruning.v30.ResetNoWaitCommitmentsFromResponse,
          Unit,
        ] {
      override protected def createRequest()
          : Right[String, pruning.v30.ResetNoWaitCommitmentsFromRequest] =
        Right(
          pruning.v30.ResetNoWaitCommitmentsFromRequest(
            counterParticipants.map(_.toProtoPrimitive),
            synchronizerIds.map(_.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: Svc,
          request: pruning.v30.ResetNoWaitCommitmentsFromRequest,
      ): Future[pruning.v30.ResetNoWaitCommitmentsFromResponse] =
        service.resetNoWaitCommitmentsFrom(request)

      override protected def handleResponse(
          response: pruning.v30.ResetNoWaitCommitmentsFromResponse
      ): Either[String, Unit] = Right(())
    }

    final case class WaitCommitments(
        counterParticipant: ParticipantId,
        synchronizers: Seq[SynchronizerId],
    ) extends PrettyPrintingFromCompanion {
      override def prettyCompanion: PrettyPrintingCompanion[WaitCommitments] = WaitCommitments
    }

    object WaitCommitments extends PrettyPrintingCompanion[WaitCommitments] {
      override protected val pretty: Pretty[WaitCommitments] = prettyOfClass(
        param("wait counter-participant", _.counterParticipant),
        param("synchronizers", _.synchronizers),
      )

      def fromSetup(setup: Seq[WaitCommitmentsSetup]): Either[String, Seq[WaitCommitments]] = {
        val s = setup.map(setup =>
          for {
            synchronizers <- setup.synchronizers.traverse(
              _.synchronizerIds.traverse(SynchronizerId.fromString)
            )
          } yield WaitCommitments(
            ParticipantId.tryFromProtoPrimitive(setup.counterParticipantUid),
            synchronizers.getOrElse(Seq.empty),
          )
        )
        if (s.forall(_.isRight)) {
          Right(
            s.map(
              _.getOrElse(
                WaitCommitments(
                  ParticipantId.tryFromProtoPrimitive("PAR::participant::error"),
                  Seq.empty,
                )
              )
            )
          )
        } else
          Left("Error parsing response of getNoWaitCommitmentsFrom")
      }
    }

    final case class GetNoWaitCommitmentsFrom(
        synchronizers: Seq[SynchronizerId],
        counterParticipants: Seq[ParticipantId],
    ) extends Base[
          pruning.v30.GetNoWaitCommitmentsFromRequest,
          pruning.v30.GetNoWaitCommitmentsFromResponse,
          (Seq[NoWaitCommitments], Seq[WaitCommitments]),
        ] {

      override protected def createRequest()
          : Right[String, pruning.v30.GetNoWaitCommitmentsFromRequest] =
        Right(
          pruning.v30.GetNoWaitCommitmentsFromRequest(
            synchronizers.map(_.toProtoPrimitive),
            counterParticipants.map(_.toProtoPrimitive),
          )
        )

      override protected def submitRequest(
          service: Svc,
          request: pruning.v30.GetNoWaitCommitmentsFromRequest,
      ): Future[pruning.v30.GetNoWaitCommitmentsFromResponse] =
        service.getNoWaitCommitmentsFrom(request)

      override protected def handleResponse(
          response: pruning.v30.GetNoWaitCommitmentsFromResponse
      ): Either[String, (Seq[NoWaitCommitments], Seq[WaitCommitments])] = {
        val ignoredCounterParticipants = NoWaitCommitments.fromSetup(response.ignoredParticipants)
        val nonIgnoredCounterParticipants =
          WaitCommitments.fromSetup(response.notIgnoredParticipants)
        if (ignoredCounterParticipants.isLeft || nonIgnoredCounterParticipants.isLeft) {
          Left("Error parsing response of getNoWaitCommitmentsFrom")
        } else {
          Right(
            (
              ignoredCounterParticipants.getOrElse(Seq.empty),
              nonIgnoredCounterParticipants.getOrElse(Seq.empty),
            )
          )
        }
      }
    }

    final case class GetParticipantScheduleCommand()
        extends Base[
          pruning.v30.GetParticipantScheduleRequest,
          pruning.v30.GetParticipantScheduleResponse,
          Option[admin.ParticipantPruningSchedule],
        ] {
      override protected def createRequest()
          : Right[String, pruning.v30.GetParticipantScheduleRequest] =
        Right(
          pruning.v30.GetParticipantScheduleRequest()
        )

      override protected def submitRequest(
          service: Svc,
          request: pruning.v30.GetParticipantScheduleRequest,
      ): Future[pruning.v30.GetParticipantScheduleResponse] =
        service.getParticipantSchedule(request)

      override protected def handleResponse(
          response: pruning.v30.GetParticipantScheduleResponse
      ): Either[String, Option[admin.ParticipantPruningSchedule]] =
        response.schedule.fold(
          Right(None): Either[String, Option[admin.ParticipantPruningSchedule]]
        )(admin.ParticipantPruningSchedule.fromProtoV30(_).bimap(_.message, Some(_)))
    }
  }

  object Replication {

    final case class SetPassiveCommand()
        extends GrpcAdminCommand[v30.SetPassiveRequest, v30.SetPassiveResponse, Unit] {
      override type Svc = ParticipantReplicationServiceStub

      override def createService(
          channel: ManagedChannel
      ): ParticipantReplicationServiceStub =
        v30.ParticipantReplicationServiceGrpc.stub(channel)

      override protected def createRequest(): Either[String, v30.SetPassiveRequest] =
        Right(v30.SetPassiveRequest())

      override protected def submitRequest(
          service: ParticipantReplicationServiceStub,
          request: v30.SetPassiveRequest,
      ): Future[v30.SetPassiveResponse] =
        service.setPassive(request)

      override protected def handleResponse(
          response: v30.SetPassiveResponse
      ): Either[String, Unit] =
        response match {
          case v30.SetPassiveResponse() => Either.unit
        }
    }
  }

  object TrafficControl {
    final case class GetTrafficControlState(synchronizerId: SynchronizerId)
        extends GrpcAdminCommand[
          v30.TrafficControlStateRequest,
          v30.TrafficControlStateResponse,
          TrafficState,
        ] {
      override type Svc = v30.TrafficControlServiceGrpc.TrafficControlServiceStub

      override def createService(
          channel: ManagedChannel
      ): v30.TrafficControlServiceGrpc.TrafficControlServiceStub =
        v30.TrafficControlServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: v30.TrafficControlServiceGrpc.TrafficControlServiceStub,
          request: v30.TrafficControlStateRequest,
      ): Future[v30.TrafficControlStateResponse] =
        service.trafficControlState(request)

      override protected def createRequest(): Either[String, v30.TrafficControlStateRequest] =
        Right(
          v30.TrafficControlStateRequest(synchronizerId.toProtoPrimitive)
        )

      override protected def handleResponse(
          response: v30.TrafficControlStateResponse
      ): Either[String, TrafficState] =
        response.trafficState
          .map { trafficStatus =>
            TrafficStateAdmin
              .fromProto(trafficStatus)
              .leftMap(_.message)
          }
          .getOrElse(Left("No traffic state available"))
    }
  }

  object Health {
    final case class ParticipantStatusCommand(
        synchronizerId: Option[Synchronizer] = None
    ) extends GrpcAdminCommand[
          v30.ParticipantStatusRequest,
          v30.ParticipantStatusResponse,
          admin.NodeStatus[admin.ParticipantStatus],
        ] {

      override type Svc = ParticipantStatusServiceStub

      override def createService(channel: ManagedChannel): ParticipantStatusServiceStub =
        v30.ParticipantStatusServiceGrpc.stub(channel)

      override protected def submitRequest(
          service: ParticipantStatusServiceStub,
          request: v30.ParticipantStatusRequest,
      ): Future[v30.ParticipantStatusResponse] =
        service.participantStatus(request)

      override protected def createRequest(): Either[String, v30.ParticipantStatusRequest] = Right(
        v30.ParticipantStatusRequest(synchronizerId = synchronizerId.map(_.toProtoV30))
      )

      override protected def handleResponse(
          response: v30.ParticipantStatusResponse
      ): Either[String, admin.NodeStatus[admin.ParticipantStatus]] =
        admin.ParticipantStatus.fromProtoV30(response).leftMap(_.message)
    }
  }

}
