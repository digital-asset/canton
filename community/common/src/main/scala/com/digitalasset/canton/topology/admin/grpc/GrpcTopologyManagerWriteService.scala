// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.admin.grpc

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.parallel.*
import cats.syntax.traverse.*
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.ProtoDeserializationError.{FieldNotSet, ProtoDeserializationFailure}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil
import com.digitalasset.canton.protocol.TopologyLimitsView
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreId as AdminTopologyStoreId
import com.digitalasset.canton.topology.admin.v30
import com.digitalasset.canton.topology.admin.v30.*
import com.digitalasset.canton.topology.admin.v30.AuthorizeRequest.{Proposal, Type}
import com.digitalasset.canton.topology.store.StoredTopologyTransaction.GenericStoredTopologyTransaction
import com.digitalasset.canton.topology.store.TopologyStoreId.TemporaryStore
import com.digitalasset.canton.topology.store.{
  StoredTopologyTransaction,
  StoredTopologyTransactions,
  TopologyStoreId,
}
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyTransaction.TxHash
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil, GrpcStreamingUtils}
import com.digitalasset.canton.validation.{ProtoUnvalidatedDuration, ProtoValidation}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation, ReleaseVersion}
import com.digitalasset.canton.{ProtoDeserializationError, config}
import com.google.protobuf.ByteString
import io.grpc.stub.StreamObserver
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Sink

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

final case class BaseWriteRequest(
    clientVersion: Option[ReleaseVersion]
) {
  def toProtoV30: v30.BaseWriteRequest =
    v30.BaseWriteRequest(
      clientVersion.map(_.toProtoPrimitive)
    )
}

/** @param managers
  *   A sequence of topology managers. The type [[com.digitalasset.canton.crypto.BaseCrypto]] is
  *   used to accommodate various implementations of
  *   [[com.digitalasset.canton.topology.TopologyManager]], including
  *   [[com.digitalasset.canton.topology.LocalTopologyManager]] and
  *   [[com.digitalasset.canton.topology.SynchronizerTopologyManager]], which depend on different
  *   crypto types.
  */
class GrpcTopologyManagerWriteService(
    managers: => Seq[
      TopologyStoreInitializationStatus[TopologyStoreId, TopologyManager.Aux]
    ],
    physicalSynchronizerIdLookup: PsidLookup,
    temporaryStoreRegistry: TemporaryStoreRegistry,
    override val loggerFactory: NamedLoggerFactory,
)(implicit val ec: ExecutionContext, materializer: Materializer)
    extends v30.TopologyManagerWriteServiceGrpc.TopologyManagerWriteService
    with NamedLogging {

  override def authorize(requests: v30.AuthorizeRequest): Future[v30.AuthorizeResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val v30.AuthorizeRequest(
      requestType,
      mustFullyAuthorize,
      forceChanges,
      signedBy,
      store,
      waitToBecomeEffective,
    ) = requests

    def authorizeFromHash(txHash: TxHash) = for {
      manager <- targetManagerET(store)
      signingKeys <-
        EitherT
          .fromEither[FutureUnlessShutdown](
            ProtoValidation.validateThen(
              signedBy,
              "signed_by",
              ProtocolVersionValidation.AlwaysValidation,
              ProtoValidation.MaxCollectionSize,
            )(Fingerprint.fromProtoPrimitive)
          )
          .leftMap(ProtoDeserializationFailure.Wrap(_))
      forceFlags <- EitherT
        .fromEither[FutureUnlessShutdown](
          ProtoValidation
            .validateLength(
              forceChanges,
              "force_changes",
              ProtocolVersionValidation.AlwaysValidation,
              ProtoValidation.MaxCollectionSize,
            )
            .flatMap(ForceFlags.fromProtoV30)
            .leftMap(ProtoDeserializationFailure.Wrap(_): RpcError)
        )
      signedTopoTx <-
        manager
          .accept(
            txHash,
            signingKeys,
            forceChanges = forceFlags,
            expectFullAuthorization = mustFullyAuthorize,
          )
          .leftWiden[RpcError]
    } yield signedTopoTx

    val result = requestType match {
      case Type.Empty =>
        EitherT.leftT[FutureUnlessShutdown, GenericSignedTopologyTransaction][RpcError](
          ProtoDeserializationFailure.Wrap(FieldNotSet("AuthorizeRequest.type"))
        )

      case Type.TransactionHash(txHashP) =>
        for {
          txHash <- EitherT
            .fromEither[FutureUnlessShutdown](
              ProtoValidation.validateThen(
                txHashP,
                "transaction_hash",
                ProtocolVersionValidation.AlwaysValidation,
              )((hash, _) =>
                Hash
                  .fromHexString(hash)
                  .bimap(_.toProtoDeserializationError, TxHash.apply)
              )
            )
            .leftMap(ProtoDeserializationFailure.Wrap(_))
          signedTopoTx <- authorizeFromHash(txHash)
        } yield signedTopoTx

      case Type.Proposal(Proposal(op, serial, mapping, requestedProtocolVersionP)) =>
        val isV30Mapping = mapping.isV30
        val validatedMappingE = for {
          // we treat serial=0 as "serial was not set". negative values should be rejected by parsePositiveInt
          serial <- Option
            .when(serial =!= 0)(serial)
            .traverse(ProtoConverter.parsePositiveInt("serial", _))
          op <- ProtoConverter.parseEnum(TopologyChangeOp.fromProtoV30, "operation", op)
          signingKeys <- ProtoValidation.validateThen(
            signedBy,
            "signed_by",
            ProtocolVersionValidation.AlwaysValidation,
            ProtoValidation.MaxCollectionSize,
          )(Fingerprint.fromProtoPrimitive)
          forceFlags <- ProtoValidation
            .validateLength(
              forceChanges,
              "force_changes",
              ProtocolVersionValidation.AlwaysValidation,
              ProtoValidation.MaxCollectionSize,
            )
            .flatMap(ForceFlags.fromProtoV30)
          validatedMapping <- mapping match {
            case v30.AuthorizeRequest.Proposal.Mapping.V30(value) =>
              TopologyMapping.fromProtoV30(
                ProtocolVersionValidation.AlwaysValidation,
                TopologyLimitsView.default,
                value,
              )
            case v30.AuthorizeRequest.Proposal.Mapping.V31(value) =>
              TopologyMapping.fromProtoV31(
                ProtocolVersionValidation.AlwaysValidation,
                TopologyLimitsView.default,
                value,
              )
            case v30.AuthorizeRequest.Proposal.Mapping.Empty =>
              ProtoConverter.required("AuthorizeRequest.mapping", None)
          }
        } yield {
          validatedMapping match {
            case _: PartyToKeyMapping =>
              logger.info("PartyToKeyMapping is deprecated. Please use PartyToParticipant instead.")
            case _ => ()
          }
          (op, serial, validatedMapping, signingKeys, forceFlags)
        }

        for {
          mapping <- EitherT
            .fromEither[FutureUnlessShutdown](validatedMappingE)
            .leftMap(ProtoDeserializationFailure.Wrap(_))
          waitToBecomeEffectiveO <- EitherT
            .fromEither[FutureUnlessShutdown](
              waitToBecomeEffective
                .traverse(
                  config.NonNegativeFiniteDuration.fromProtoPrimitive(
                    ProtocolVersionValidation.AlwaysValidation,
                    "wait_to_become_effective",
                    _,
                  )
                )
                .leftMap(ProtoDeserializationFailure.Wrap(_))
            )
          (op, serial, validatedMapping, signingKeys, forceChanges) = mapping

          manager <- targetManagerET(store)
          _ <- checkV30MappingCanExpressHostingStates(
            manager,
            isV30Mapping,
            validatedMapping,
            forceChanges,
          )
          protocolVersion <- EitherT.fromEither[FutureUnlessShutdown](
            requestedProtocolVersionP
              .traverse(ProtocolVersion.fromProtoPrimitive(_))
              .flatMap(requested =>
                TopologyTransaction
                  .protocolVersionToCreate(manager.managerVersion.serialization, requested)
                  .leftMap(ProtoDeserializationError.InvariantViolation("protocol_version", _))
              )
              .leftMap(ProtoDeserializationFailure.Wrap(_): RpcError)
          )
          signedTopoTx <- manager
            .proposeAndAuthorize(
              op,
              validatedMapping,
              serial,
              signingKeys,
              namespacesToSignFor = Seq.empty,
              protocolVersion,
              expectFullAuthorization = mustFullyAuthorize,
              forceChanges = forceChanges,
              waitToBecomeEffective = waitToBecomeEffectiveO,
            )
            .leftWiden[RpcError]
        } yield signedTopoTx
    }
    CantonGrpcUtil.mapErrNewEUS(result.map(tx => v30.AuthorizeResponse(Some(tx.toProtoV30))))
  }

  private def checkV30MappingCanExpressHostingStates(
      manager: TopologyManager[TopologyStoreId, BaseCrypto],
      isV30Mapping: Boolean,
      mapping: TopologyMapping,
      forceChanges: ForceFlags,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, RpcError, Unit] =
    if (isV30Mapping)
      manager.checkV30MappingCanExpressHostingStates(mapping, forceChanges).leftWiden[RpcError]
    else EitherTUtil.unitUS

  override def signTransactions(
      requestP: v30.SignTransactionsRequest
  ): Future[v30.SignTransactionsResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val requestE = for {
      signedTxs <- ProtoValidation.validateLengthThen(
        requestP.transactions,
        "transactions",
        ProtocolVersionValidation.AlwaysValidation,
        ProtoValidation.MaxCollectionSize,
      )((tx, _) =>
        SignedTopologyTransaction.fromProtoV30(
          ProtocolVersionValidation.AlwaysValidation,
          TopologyTransactionDeserializationContext(TopologyLimitsView.default),
          tx,
        )
      )
      signingKeys <-
        ProtoValidation.validateThen(
          requestP.signedBy,
          "signed_by",
          ProtocolVersionValidation.AlwaysValidation,
          ProtoValidation.MaxCollectionSize,
        )(Fingerprint.fromProtoPrimitive)
      forceFlags <- ProtoValidation
        .validateLength(
          requestP.forceFlags,
          "force_flags",
          ProtocolVersionValidation.AlwaysValidation,
          ProtoValidation.MaxCollectionSize,
        )
        .flatMap(ForceFlags.fromProtoV30)
    } yield (signedTxs, signingKeys, forceFlags)

    val res = for {
      request <- EitherT
        .fromEither[FutureUnlessShutdown](requestE)
        .leftMap(ProtoDeserializationFailure.Wrap(_))
      (signedTxs, signingKeys, forceFlags) = request

      targetManager <- targetManagerET(requestP.store)

      extendedTransactions <- signedTxs.parTraverse(tx =>
        targetManager
          .extendSignature(tx, signingKeys, namespacesToSignFor = Seq.empty, forceFlags)
          .leftWiden[RpcError]
      )
    } yield extendedTransactions

    CantonGrpcUtil.mapErrNewEUS(res.map(txs => v30.SignTransactionsResponse(txs.map(_.toProtoV30))))
  }

  override def addTransactions(
      request: v30.AddTransactionsRequest
  ): Future[v30.AddTransactionsResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    val res = for {
      manager <- targetManagerET(request.store)
      protocolVersionValidation = manager.managerVersion.validation
      forceChanges <- EitherT.fromEither[FutureUnlessShutdown](
        ProtoValidation
          .validateLength(
            request.forceChanges,
            "force_changes",
            // Always validate the length and not dependent on the store's protocol version
            ProtocolVersionValidation.AlwaysValidation,
            ProtoValidation.MaxCollectionSize,
          )
          .flatMap(ForceFlags.fromProtoV30)
          .leftMap(ProtoDeserializationFailure.Wrap(_): RpcError)
      )
      signedTxs <- EitherT.fromEither[FutureUnlessShutdown](
        ProtoValidation
          .validateLengthThen(
            request.transactions,
            "transactions",
            // Always validate the length and not dependent on the store's protocol version
            ProtocolVersionValidation.AlwaysValidation,
            ProtoValidation.MaxCollectionSize,
          )((tx, _) =>
            SignedTopologyTransaction.fromProtoV30(
              protocolVersionValidation,
              TopologyTransactionDeserializationContext(TopologyLimitsView.default),
              tx,
            )
          )
          .leftMap(ProtoDeserializationFailure.Wrap(_): RpcError)
      )
      _ = if (signedTxs.exists(_.selectMapping[PartyToKeyMapping].isDefined)) {
        logger.info("PartyToKeyMapping is deprecated. Please use PartyToParticipant instead.")
      }
      waitToBecomeEffectiveO <- EitherT
        .fromEither[FutureUnlessShutdown](
          request.waitToBecomeEffective
            .traverse(
              config.NonNegativeFiniteDuration.fromProtoPrimitive(
                ProtocolVersionValidation.AlwaysValidation,
                "wait_to_become_effective",
                _,
              )
            )
            .leftMap(ProtoDeserializationFailure.Wrap(_))
        )
      _ <- addTransactions(signedTxs, request.store, forceChanges, waitToBecomeEffectiveO)
    } yield v30.AddTransactionsResponse()
    CantonGrpcUtil.mapErrNewEUS(res)
  }

  override def importTopologySnapshot(
      responseObserver: StreamObserver[ImportTopologySnapshotResponse]
  ): StreamObserver[ImportTopologySnapshotRequest] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    GrpcStreamingUtils
      .streamFromClient[
        ImportTopologySnapshotRequest,
        ImportTopologySnapshotResponse,
        (Option[v30.StoreId], Option[ProtoUnvalidatedDuration]),
      ](
        _.topologySnapshot,
        req => (req.store, req.waitToBecomeEffective),
        { case (topologySnapshot, (waitToBecomeEffective, store)) =>
          doImportTopologySnapshot(topologySnapshot, store, waitToBecomeEffective)
        },
        responseObserver,
      )
  }

  private def doImportTopologySnapshot(
      topologySnapshot: ByteString,
      waitToBecomeEffectiveP: Option[ProtoUnvalidatedDuration],
      store: Option[v30.StoreId],
  )(implicit traceContext: TraceContext): Future[ImportTopologySnapshotResponse] = {
    val res: EitherT[FutureUnlessShutdown, RpcError, ImportTopologySnapshotResponse] = for {
      storedTxs <- EitherT.fromEither[FutureUnlessShutdown](
        StoredTopologyTransactions
          .fromTrustedByteString(topologySnapshot)
          .leftMap(ProtoDeserializationFailure.Wrap(_): RpcError)
      )
      signedTxs = storedTxs.result.map(_.transaction)
      waitToBecomeEffectiveO <- EitherT
        .fromEither[FutureUnlessShutdown](
          waitToBecomeEffectiveP
            .traverse(
              config.NonNegativeFiniteDuration.fromProtoPrimitive(
                ProtocolVersionValidation.AlwaysValidation,
                "wait_to_become_effective",
                _,
              )
            )
            .leftMap(ProtoDeserializationFailure.Wrap(_))
        )
      _ <- addTransactions(signedTxs, store, ForceFlags.all, waitToBecomeEffectiveO)
    } yield v30.ImportTopologySnapshotResponse()
    CantonGrpcUtil.mapErrNewEUS(res)
  }

  override def importTopologySnapshotV2(
      responseObserver: StreamObserver[ImportTopologySnapshotV2Response]
  ): StreamObserver[ImportTopologySnapshotV2Request] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    GrpcStreamingUtils
      .streamChunkedFromClient[
        ImportTopologySnapshotV2Request,
        ImportTopologySnapshotV2Response,
        (Option[ProtoUnvalidatedDuration], Option[v30.StoreId]),
        StoredTopologyTransaction[TopologyChangeOp, TopologyMapping],
      ](
        responseObserver = responseObserver,
        responseIfNoRequests = Failure(
          ProtoDeserializationFailure
            .Wrap(ProtoDeserializationError.OtherError("No elements were received in stream"))
            .asGrpcError
        ),
        getBytes = _.topologySnapshot,
        parseMessage = in => StoredTopologyTransaction.parseDelimitedFromTrusted(in),
      )(req => Success((req.waitToBecomeEffective, req.store))) {
        case ((waitToBecomeEffective, store), source) =>
          FutureUnlessShutdown.outcomeF(
            source
              .runWith(Sink.seq)
              .flatMap(topologySnapshot =>
                doImportTopologySnapshotV2(topologySnapshot, waitToBecomeEffective, store)
              )
          )
      }
  }

  private def doImportTopologySnapshotV2(
      storedTxs: Seq[GenericStoredTopologyTransaction],
      waitToBecomeEffectiveP: Option[ProtoUnvalidatedDuration],
      store: Option[v30.StoreId],
  )(implicit traceContext: TraceContext): Future[ImportTopologySnapshotV2Response] = {
    val res: EitherT[FutureUnlessShutdown, RpcError, ImportTopologySnapshotV2Response] =
      for {
        waitToBecomeEffectiveO <- EitherT
          .fromEither[FutureUnlessShutdown](
            waitToBecomeEffectiveP
              .traverse(
                config.NonNegativeFiniteDuration.fromProtoPrimitive(
                  ProtocolVersionValidation.AlwaysValidation,
                  "wait_to_become_effective",
                  _,
                )
              )
              .leftMap(ProtoDeserializationFailure.Wrap(_))
          )
        _ <- addTransactions(
          storedTxs.map(_.transaction),
          store,
          ForceFlags.all,
          waitToBecomeEffectiveO,
        )
      } yield v30.ImportTopologySnapshotV2Response()
    CantonGrpcUtil.mapErrNewEUS(res)
  }

  private def addTransactions(
      signedTxs: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]],
      store: Option[v30.StoreId],
      forceChanges: ForceFlags,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Unit] =
    for {
      manager <- targetManagerET(store)
      asyncResult <- manager
        .add(
          signedTxs,
          forceChanges = forceChanges,
          expectFullAuthorization = false,
        )
        .leftWiden[RpcError]
      _ <- waitToBecomeEffective match {
        case Some(timeout) =>
          EitherT.right[RpcError](
            FutureUnlessShutdown.fromUnlessShutdown(
              timeout.awaitUS(s"addTransactions-wait-for-effective")(asyncResult.unwrap)
            )
          )
        case None => EitherTUtil.unitUS[RpcError]
      }
    } yield ()

  /** @return
    *   the appropriate [[com.digitalasset.canton.topology.TopologyManager]] corresponding to the
    *   provided store ID. The manager uses [[com.digitalasset.canton.crypto.BaseCrypto]] to
    *   abstract over different types of topology managers that rely on distinct crypto types, such
    *   as [[com.digitalasset.canton.topology.LocalTopologyManager]] or
    *   [[com.digitalasset.canton.topology.SynchronizerTopologyManager]].
    */
  private def targetManagerET(
      store: Option[v30.StoreId]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, TopologyManager[TopologyStoreId, BaseCrypto]] =
    for {
      targetStore <- EitherT.fromEither[FutureUnlessShutdown](
        ProtoConverter
          .parseRequired(
            AdminTopologyStoreId.fromProtoV30(_, "store"),
            "store",
            store,
          )
          .leftMap(ProtoDeserializationFailure.Wrap(_))
      )
      targetStoreInternal <- EitherT
        .fromEither[FutureUnlessShutdown](targetStore.toInternal(physicalSynchronizerIdLookup))
        .leftMap(TopologyManagerError.TopologyStoreUnknown.NoActiveSynchronizer(_))
      manager <- EitherT
        .fromEither[FutureUnlessShutdown](
          managers
            .find(_.storeId === targetStoreInternal)
            .toRight(TopologyManagerError.TopologyStoreUnknown.Failure(targetStoreInternal))
            .flatMap(_.toEither)
        )
        .leftWiden[RpcError]
    } yield manager

  /** RPC to generate topology transactions that can be signed
    */
  override def generateTransactions(
      request: GenerateTransactionsRequest
  ): Future[GenerateTransactionsResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val resultET = for {
      proposals <- EitherT
        .fromEither[FutureUnlessShutdown](
          ProtoValidation.validateLength(
            request.proposals,
            "proposals",
            ProtocolVersionValidation.AlwaysValidation,
            ProtoValidation.MaxCollectionSize,
          )
        )
        .leftMap(ProtoDeserializationFailure.Wrap(_): RpcError)
      txAndHashes <- proposals.parTraverse { proposal =>
        val v30.GenerateTransactionsRequest.Proposal(opP, serialP, mappingPO, store) = proposal
        val validatedMappingE = for {
          serial <- Option
            .when(serialP =!= 0)(serialP)
            .traverse(ProtoConverter.parsePositiveInt("serial", _))
          op <- ProtoConverter.parseEnum(TopologyChangeOp.fromProtoV30, "operation", opP)
          mapping <- mappingPO match {
            case v30.GenerateTransactionsRequest.Proposal.Mapping.V30(value) =>
              TopologyMapping.fromProtoV30(
                ProtocolVersionValidation.AlwaysValidation,
                TopologyLimitsView.default,
                value,
              )
            case v30.GenerateTransactionsRequest.Proposal.Mapping.V31(value) =>
              TopologyMapping.fromProtoV31(
                ProtocolVersionValidation.AlwaysValidation,
                TopologyLimitsView.default,
                value,
              )
            case v30.GenerateTransactionsRequest.Proposal.Mapping.Empty =>
              ProtoConverter.required("mapping", None)
          }
        } yield (serial, op, mapping)

        for {
          serialOpMapping <- EitherT
            .fromEither[FutureUnlessShutdown](validatedMappingE)
            .leftMap(ProtoDeserializationFailure.Wrap(_))
          (serial, op, mapping) = serialOpMapping
          manager <- targetManagerET(store)
          _ <- checkV30MappingCanExpressHostingStates(
            manager,
            mappingPO.isV30,
            mapping,
            ForceFlags.none,
          )
          existingTransaction <- manager
            .findExistingTransaction(mapping)
          transaction <- manager
            .build(
              op,
              mapping,
              serial,
              manager.managerVersion.serialization,
              existingTransaction,
            )
            .leftWiden[RpcError]
        } yield transaction.toByteStringChecked -> transaction.hash.hash.getCryptographicEvidence
      }
    } yield txAndHashes

    CantonGrpcUtil.mapErrNewEUS(
      resultET.map { txAndHashes =>
        GenerateTransactionsResponse(
          txAndHashes.map { case (serializedTransaction, hash) =>
            GenerateTransactionsResponse.GeneratedTransaction(serializedTransaction, hash)
          }
        )
      }
    )
  }

  override def createTemporaryTopologyStore(
      request: CreateTemporaryTopologyStoreRequest
  ): Future[CreateTemporaryTopologyStoreResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val res = for {
      protocolVersion <- ProtocolVersion
        .fromProtoPrimitive(request.protocolVersion)
        .leftMap(ProtoDeserializationFailure.Wrap(_))
      name <- ProtoValidation
        .validate(request.name, "name", ProtocolVersionValidation.AlwaysValidation)
        .leftMap(ProtoDeserializationFailure.Wrap(_))
      storeId <- TemporaryStore
        .create(name)
        .leftMap(err =>
          ProtoDeserializationFailure.Wrap(ProtoDeserializationError.StringConversionError(err))
        )
      _ <- temporaryStoreRegistry.createStore(storeId, protocolVersion)
    } yield {
      CreateTemporaryTopologyStoreResponse(
        Some(AdminTopologyStoreId.Temporary(storeId.name).toProtoV30.getTemporary)
      )
    }
    CantonGrpcUtil.mapErrNew(EitherT.fromEither[Future](res))
  }

  override def dropTemporaryTopologyStore(
      request: DropTemporaryTopologyStoreRequest
  ): Future[DropTemporaryTopologyStoreResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val res = for {
      grpcStore <- ProtoConverter
        .parseRequired(
          AdminTopologyStoreId.fromProtoV30(_, "store_id"),
          "store_id",
          request.storeId.map(temp => StoreId(StoreId.Store.Temporary(temp))),
        )
        .leftMap(ProtoDeserializationFailure.Wrap(_))
      tempStoreId = grpcStore match {
        case AdminTopologyStoreId.Temporary(name) => TopologyStoreId.TemporaryStore(name)
        case AdminTopologyStoreId.Synchronizer(_) | AdminTopologyStoreId.Authorized =>
          ErrorUtil.invalidArgument("Cannot drop authorized store or synchronizer stores")
      }
      _ <- temporaryStoreRegistry.dropStore(tempStoreId)
    } yield DropTemporaryTopologyStoreResponse.defaultInstance

    CantonGrpcUtil.mapErrNew(EitherT.fromEither[Future](res))
  }
}
