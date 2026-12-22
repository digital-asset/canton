// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.admin.grpc

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.base.error.{ErrorCategory, ErrorCode, Explanation, Resolution, RpcError}
import com.digitalasset.canton.ProtoDeserializationError.{
  InvariantViolation,
  ProtoDeserializationFailure,
}
import com.digitalasset.canton.ProtoSerDesUtils
import com.digitalasset.canton.ProtoSerializationError.ProtoSerializationFailure
import com.digitalasset.canton.config.CantonRequireTypes.String300
import com.digitalasset.canton.crypto.admin.v30
import com.digitalasset.canton.crypto.kms.KmsError.{KmsCannotFindKeyError, KmsKeyDisabledError}
import com.digitalasset.canton.crypto.kms.KmsKeyId
import com.digitalasset.canton.crypto.provider.kms.KmsPrivateCrypto
import com.digitalasset.canton.crypto.store.CryptoPrivateStoreError.WrapperKeyAlreadyInUse
import com.digitalasset.canton.crypto.store.{CryptoPrivateStoreError, EncryptedCryptoPrivateStore}
import com.digitalasset.canton.crypto.{v30 as cryptoproto, *}
import com.digitalasset.canton.error.{CantonBaseError, CantonError, CantonErrorGroups}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil.GrpcErrors.AbortedDueToShutdown
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{
  DefaultDeserializationError,
  DeserializationError,
  ProtoConverter,
}
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.EitherUtil.RichEither
import com.digitalasset.canton.util.{EitherTUtil, MonadUtil, OptionUtil}
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation, ReleaseVersion}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import io.grpc.Status

import scala.concurrent.{ExecutionContext, Future}

final case class BaseVaultRequest(
    clientVersion: ReleaseVersion
) {
  def toProtoV30: v30.BaseVaultRequest =
    v30.BaseVaultRequest(clientVersion.toProtoPrimitive)
}

object BaseVaultRequest {
  def fromProtoV30(proto: v30.BaseVaultRequest): ParsingResult[BaseVaultRequest] =
    ProtoValidation
      .validateThen(
        proto.clientVersion,
        "client_version",
        ProtocolVersionValidation.AlwaysValidation,
      )(
        ReleaseVersion.fromProtoPrimitive
      )
      .map(BaseVaultRequest(_))
}

class GrpcVaultService(
    crypto: Crypto,
    enableKeyDownload: Boolean,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit val ec: ExecutionContext, err: ErrorLoggingContext)
    extends v30.VaultServiceGrpc.VaultService
    with NamedLogging {

  private case class ListKeysFilter(
      fingerprint: Option[Fingerprint],
      name: String,
      purpose: Option[Seq[KeyPurpose]],
      usage: Option[NonEmpty[Set[SigningKeyUsage]]],
  )

  private def listPublicKeys(
      filter: ListKeysFilter,
      pool: Iterable[PublicKeyWithName],
  ): Seq[PublicKeyWithName] = {

    def filterFingerprint(key: PublicKeyWithName): Boolean =
      filter.fingerprint.fold(true)(f => key.publicKey.fingerprint === f)

    def filterName(key: PublicKeyWithName): Boolean =
      key.name.map(_.unwrap).getOrElse("").contains(filter.name)

    def filterPurpose(key: PublicKeyWithName): Boolean =
      filter.purpose.fold(true)(purposes => purposes.exists(_ === key.publicKey.purpose))

    def filterUsage(key: PublicKeyWithName): Boolean =
      filter.usage.fold(true)(filterUsage =>
        key match {
          case SigningPublicKeyWithName(publicSigningKey, _) =>
            SigningKeyUsage.matchesRelevantUsages(publicSigningKey.usage, filterUsage)
          case _ => true
        }
      )

    pool
      .filter(entry =>
        filterFingerprint(entry) && filterName(entry) && filterPurpose(entry) && filterUsage(entry)
      )
      .toSeq
  }

  private def parseFilters(
      filtersO: Option[v30.ListKeysFilters]
  ): ListKeysFilter = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    filtersO.fold(
      ListKeysFilter(None, "", None, None)
    ) { filters =>
      (
        for {
          fingerprintO <- ProtoValidation.validateThen(
            filters.fingerprint,
            "fingerprint",
            ProtocolVersionValidation.AlwaysValidation,
          )((fingerprint, field) =>
            OptionUtil
              .emptyStringAsNone(fingerprint)
              .traverse(Fingerprint.fromProtoPrimitive(_, field))
          )
          name <- ProtoValidation.validate(
            filters.name,
            "name",
            ProtocolVersionValidation.AlwaysValidation,
          )
          purposeO <- ProtoValidation
            .validateLengthThen(
              filters.purpose,
              "purpose",
              ProtocolVersionValidation.AlwaysValidation,
              ProtoValidation.MaxCollectionSize,
            )(KeyPurpose.fromProtoEnum)
            .map(keyPurposeList => NonEmpty.from(keyPurposeList))
          usageO <- ProtoValidation
            .validateLengthThen(
              filters.usageV30,
              "usageV30",
              ProtocolVersionValidation.AlwaysValidation,
              ProtoValidation.MaxCollectionSize,
            )(SigningKeyUsage.fromProtoEnumV30)
            .map(keyUsageList => NonEmpty.from(keyUsageList.flatten.toSet))
          _ = if (
            purposeO.exists(_.exists(_ === KeyPurpose.Encryption)) && usageO.exists(_.nonEmpty)
          )
            throw ProtoDeserializationFailure
              .WrapNoLoggingStr("Cannot specify a usage when listing encryption keys")
              .toGrpcError
        } yield ListKeysFilter(fingerprintO, name, purposeO, usageO)
      ).valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
    }
  }

  // returns public keys of which we have private keys
  override def listMyKeys(request: v30.ListMyKeysRequest): Future[v30.ListMyKeysResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val result = for {
      keys <- EitherT.right(crypto.cryptoPublicStore.publicKeysWithName)
      publicKeys <-
        // Unbounded parallelism is deliberate: an operator triggers this listing, and the keys are
        // the node's own stored keys. Each check is a call to the private key store.
        MonadUtil.parFilterAUnbounded(keys.toList)(pk =>
          crypto.cryptoPrivateStore
            .existsPrivateKey(pk.publicKey.id, pk.publicKey.purpose)
            .leftMap { err =>
              CryptoPrivateStoreError.ErrorCode
                .WrapStr(s"Failed to check key ${pk.publicKey.id}'s existence: $err")
            }
        )
      baseRequestO <- EitherT.fromEither[FutureUnlessShutdown](
        request.baseRequest
          .traverse(BaseVaultRequest.fromProtoV30)
          .leftMap(ProtoDeserializationFailure.WrapNoLogging(_))
      )
      listKeysFilters = parseFilters(request.filters)
      filteredPublicKeys = listPublicKeys(listKeysFilters, publicKeys)

      keysMetadata <-
        crypto.cryptoPrivateStore.toExtended match {
          case Some(extended) =>
            // Unbounded parallelism is deliberate: an operator triggers this listing, and the keys
            // are the node's own stored keys (narrowed by the request's filters). Each key needs at
            // most two small reads of the private key store.
            MonadUtil.parTraverseUnbounded(filteredPublicKeys) { pk =>
              for {
                encrypted <- extended
                  .encrypted(pk.publicKey.id)
                  .leftMap[CantonBaseError] { err =>
                    CryptoPrivateStoreError.ErrorCode.WrapStr(
                      s"Failed to retrieve encrypted status for key ${pk.publicKey.id}: $err"
                    )
                  }
              } yield PrivateKeyMetadata(pk, encrypted, None)
            }
          case None =>
            // Unbounded parallelism is deliberate: an operator triggers this listing, and the keys
            // are the node's own stored keys. `queryKmsKeyId` reads the KMS metadata through a
            // cache; a cache miss costs one DB query per key.
            // TODO(#39268): look up all keys with `KmsMetadataStore.getAll`. Its cache has no bulk
            // loader yet, so a miss would still cost one query per key.
            MonadUtil.parTraverseUnbounded(filteredPublicKeys) { pk =>
              crypto.cryptoPrivateStore
                .queryKmsKeyId(pk.id)
                .map(PrivateKeyMetadata(pk, None, _))
                .leftMap[CantonBaseError] { err =>
                  CryptoPrivateStoreError.ErrorCode.WrapStr(
                    s"Failed to retrieve KMS key id for key ${pk.publicKey.id}: $err"
                  )
                }
            }
        }
      serializedKeysMetadata <- EitherT.fromEither[FutureUnlessShutdown](
        keysMetadata
          .traverse(_.toProtoV30)
          .leftMap[CantonBaseError](err =>
            ProtoSerializationFailure.Wrap(
              s"Failed to serialize keys meta data for client version ${baseRequestO
                  .map(_.clientVersion)}: $err"
            )
          )
      )
    } yield v30.ListMyKeysResponse(serializedKeysMetadata)

    CantonGrpcUtil.mapErrNewEUS(result.leftMap(_.toCantonRpcError))
  }

  // allows to import public keys into the key store
  override def importPublicKey(
      request: v30.ImportPublicKeyRequest
  ): Future[v30.ImportPublicKeyResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    for {
      publicKey <-
        FutureUnlessShutdown.wrap(
          ProtoConverter
            .parse(
              cryptoproto.PublicKey.parseFrom,
              PublicKey.fromProtoPublicKeyV30(ProtocolVersionValidation.AlwaysValidation, _),
              request.publicKey,
            )
            .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
        )
      name <- FutureUnlessShutdown.wrap(
        ProtoValidation
          .validateThen(request.name, "name", ProtocolVersionValidation.AlwaysValidation)(
            KeyName.fromProtoPrimitive
          )
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )
      _ <- crypto.cryptoPublicStore
        .storePublicKey(publicKey, name.emptyStringAsNone)
    } yield v30.ImportPublicKeyResponse(fingerprint = publicKey.fingerprint.unwrap)
  }.failOnShutdownTo(AbortedDueToShutdown.Error().asGrpcError)

  override def listPublicKeys(
      request: v30.ListPublicKeysRequest
  ): Future[v30.ListPublicKeysResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    val res = for {
      baseRequestO <- ProtoSerDesUtils.toFutureUnlessShutdown(
        request.baseRequest.traverse(BaseVaultRequest.fromProtoV30)
      )
      listKeysFilters = parseFilters(request.filters)
      keys <- crypto.cryptoPublicStore.publicKeysWithName
      publicKeys = listPublicKeys(listKeysFilters, keys)
      clientVersionO = baseRequestO.map(_.clientVersion)
      serializedPublicKeysE = publicKeys.traverse(_.toProtoV30)
      serializedPublicKeys <- ProtoSerDesUtils.serializationErrorToFutureUnlessShutdown(
        serializedPublicKeysE.leftMap(err =>
          s"Failed to serialize keys meta data for client version $clientVersionO: $err"
        )
      )
    } yield v30.ListPublicKeysResponse(publicKeysV30 = serializedPublicKeys)

    res.failOnShutdownTo(AbortedDueToShutdown.Error().asGrpcError)
  }

  /** Generates a new signing key. If there is an empty usage in the request (i.e. and old key
    * request), it defaults to all.
    */
  override def generateSigningKey(
      request: v30.GenerateSigningKeyRequest
  ): Future[v30.GenerateSigningKeyResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    for {
      baseRequestO <- ProtoSerDesUtils.toFuture(
        request.baseRequest.traverse(BaseVaultRequest.fromProtoV30)
      )
      scheme <-
        if (request.keySpec.isSigningKeySpecUnspecified)
          Future.successful(crypto.privateCrypto.signingSchemes.keySpecs.default)
        else
          Future(
            SigningKeySpec
              .fromProtoEnum(request.keySpec, "key_spec")
              .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
          )
      usage <- Future(
        // for commands, we should not default to All; instead, the request should fail because usage is now a mandatory parameter.
        SigningKeyUsage
          .fromProtoListWithoutDefaultV30(
            ProtocolVersionValidation.AlwaysValidation,
            request.usageV30,
          )
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )
      name <- Future(
        ProtoValidation
          .validateThen(request.name, "name", ProtocolVersionValidation.AlwaysValidation)(
            KeyName.fromProtoPrimitive
          )
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )
      key <- CantonGrpcUtil.mapErrNewEUS(
        crypto
          .generateSigningKey(scheme, usage, name.emptyStringAsNone)
          .leftMap(err => SigningKeyGenerationError.ErrorCode.Wrap(err).toCantonRpcError)
      )
      clientVersionO = baseRequestO.map(_.clientVersion)
      serializedKeyE = key.toProtoV30
      serializedKey <- ProtoSerDesUtils.serializationErrorToFuture(
        serializedKeyE.leftMap(err =>
          s"Failed to serialize keys meta data for client version $clientVersionO: $err"
        )
      )
    } yield v30.GenerateSigningKeyResponse(
      publicKey = v30.GenerateSigningKeyResponse.PublicKey.V30(serializedKey)
    )
  }

  override def generateEncryptionKey(
      request: v30.GenerateEncryptionKeyRequest
  ): Future[v30.GenerateEncryptionKeyResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    for {
      scheme <-
        if (request.keySpec.isEncryptionKeySpecUnspecified)
          Future.successful(crypto.privateCrypto.encryptionSchemes.keySpecs.default)
        else
          Future(
            EncryptionKeySpec
              .fromProtoEnum(request.keySpec, "key_spec")
              .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
          )
      name <- Future(
        ProtoValidation
          .validateThen(request.name, "name", ProtocolVersionValidation.AlwaysValidation)(
            KeyName.fromProtoPrimitive
          )
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )
      key <- CantonGrpcUtil.mapErrNewEUS(
        crypto
          .generateEncryptionKey(scheme, name.emptyStringAsNone)
          .leftMap(err => EncryptionKeyGenerationError.ErrorCode.Wrap(err).toCantonRpcError)
      )
    } yield v30.GenerateEncryptionKeyResponse(publicKey = Some(key.toProtoV30))
  }

  private def getEncryptedPrivateStore: Future[EncryptedCryptoPrivateStore] =
    crypto.cryptoPrivateStore match {
      case encStore: EncryptedCryptoPrivateStore =>
        Future.successful(encStore)
      case _ =>
        CantonGrpcUtil.mapErrNew(
          EitherT.leftT[Future, EncryptedCryptoPrivateStore](
            GrpcVaultServiceError.NoEncryptedPrivateKeyStoreError.Failure()
          )
        )
    }

  private def getKmsPrivateApi: Either[RpcError, KmsPrivateCrypto] =
    crypto.privateCrypto match {
      case kmsCrypto: KmsPrivateCrypto =>
        Right(kmsCrypto)
      case _ =>
        Left(
          GrpcVaultServiceError.RegisterKmsKeyInternalError
            .Failure("The private crypto API in use is not backed by a KMS")
        )
    }

  private def registerKmsKey[A <: PublicKey](
      kmsKeyId: String,
      name: String,
      registerFunc: (KmsKeyId, Option[KeyName]) => EitherT[FutureUnlessShutdown, CantonBaseError, A],
  ): EitherT[FutureUnlessShutdown, CantonBaseError, A] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    for {
      keyName <- EitherT.fromEither[FutureUnlessShutdown](
        KeyName
          .fromProtoPrimitive(name, "name")
          .leftMap[CantonBaseError](ProtoDeserializationFailure.WrapNoLogging.apply)
      )
      keyId <- EitherT.fromEither[FutureUnlessShutdown](
        KmsKeyId
          .fromProtoPrimitive(kmsKeyId, "kms_key_id")
          .leftMap[CantonBaseError](err =>
            GrpcVaultServiceError.InvalidKmsKeyId.Failure(err.message)
          )
      )
      key <- registerFunc(keyId, Some(keyName))
    } yield key
  }

  override def registerKmsSigningKey(
      request: v30.RegisterKmsSigningKeyRequest
  ): Future[v30.RegisterKmsSigningKeyResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val usage = SigningKeyUsage
      .fromProtoListWithoutDefaultV30(ProtocolVersionValidation.AlwaysValidation, request.usageV30)
      .leftMap(ProtoDeserializationFailure.WrapNoLogging.apply)

    val res = for {
      _ <-
        EitherT
          .fromEither[FutureUnlessShutdown](
            request.baseRequest.traverse(BaseVaultRequest.fromProtoV30)
          )
          .leftMap(err => ProtoDeserializationFailure.WrapNoLogging(err).toCantonRpcError)

      kmsCrypto <- getKmsPrivateApi.toEitherT[FutureUnlessShutdown]
      kmsKeyId <- ProtoValidation
        .validate(request.kmsKeyId, "kms_key_id", ProtocolVersionValidation.AlwaysValidation)
        .leftMap(ProtoDeserializationFailure.WrapNoLogging(_).toCantonRpcError)
        .toEitherT[FutureUnlessShutdown]
      name <- ProtoValidation
        .validate(request.name, "name", ProtocolVersionValidation.AlwaysValidation)
        .leftMap(ProtoDeserializationFailure.WrapNoLogging(_).toCantonRpcError)
        .toEitherT[FutureUnlessShutdown]
      pubKey <- registerKmsKey[SigningPublicKey](
        kmsKeyId,
        name,
        (keyId, keyName) => {
          /* Fail the request if we end up deserializing the request from a proto version that does not
           * have any usage.
           */
          EitherT
            .fromEither[FutureUnlessShutdown](usage)
            .flatMap(usage =>
              kmsCrypto.registerSigningKey(keyId, usage, keyName).leftMap { err =>
                GrpcVaultServiceError.RegisterKmsKeyInternalError
                  .Failure(err.show)
              }
            )
        },
      ).leftMap(_.toCantonRpcError)

      serializedPubKeyE = pubKey.toProtoV30

      serializedPubKey <- EitherT
        .fromEither[FutureUnlessShutdown](serializedPubKeyE)
        .leftMap(ProtoSerializationFailure.Wrap(_).toCantonRpcError)

    } yield v30.RegisterKmsSigningKeyResponse(publicKey =
      v30.RegisterKmsSigningKeyResponse.PublicKey.V30(serializedPubKey)
    )

    CantonGrpcUtil.mapErrNewEUS(res)
  }

  override def registerKmsEncryptionKey(
      request: v30.RegisterKmsEncryptionKeyRequest
  ): Future[v30.RegisterKmsEncryptionKeyResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val res = for {
      kmsCrypto <- getKmsPrivateApi.toEitherT[FutureUnlessShutdown]
      kmsKeyId <- ProtoValidation
        .validate(request.kmsKeyId, "kms_key_id", ProtocolVersionValidation.AlwaysValidation)
        .leftMap(ProtoDeserializationFailure.WrapNoLogging(_).toCantonRpcError)
        .toEitherT[FutureUnlessShutdown]
      name <- ProtoValidation
        .validate(request.name, "name", ProtocolVersionValidation.AlwaysValidation)
        .leftMap(ProtoDeserializationFailure.WrapNoLogging(_).toCantonRpcError)
        .toEitherT[FutureUnlessShutdown]
      pubKey <- registerKmsKey[EncryptionPublicKey](
        kmsKeyId,
        name,
        (keyId, keyName) =>
          kmsCrypto.registerEncryptionKey(keyId, keyName).leftMap { err =>
            GrpcVaultServiceError.RegisterKmsKeyInternalError
              .Failure(err.show)
          },
      ).map(key => v30.RegisterKmsEncryptionKeyResponse(publicKey = Some(key.toProtoV30)))
        .leftMap(_.toCantonRpcError)
    } yield pubKey

    CantonGrpcUtil.mapErrNewEUS(res)
  }

  override def rotateWrapperKey(
      request: v30.RotateWrapperKeyRequest
  ): Future[v30.RotateWrapperKeyResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    def rotateWrapperKeyInStore(
        encStore: EncryptedCryptoPrivateStore,
        keyId: Option[KmsKeyId],
    ): Future[v30.RotateWrapperKeyResponse] =
      for {
        newWrapperKeyToUse <- CantonGrpcUtil.mapErrNewEUS {
          encStore
            .checkWrapperKeyExistsOrCreateNewOne(
              encStore.kms,
              keyId,
            )
            .leftMap {
              case KmsCannotFindKeyError(keyId, _) =>
                GrpcVaultServiceError.WrapperKeyNotExistError
                  .Failure(keyId)
              case KmsKeyDisabledError(keyId, _, _) =>
                GrpcVaultServiceError.WrapperKeyDisabledOrDeletedError
                  .Failure(keyId)
              case err =>
                GrpcVaultServiceError.WrapperKeyRotationInternalError
                  .Failure(err.show)
            }
        }
        _ <- CantonGrpcUtil.mapErrNewEUS {
          encStore
            .rotateWrapperKey(newWrapperKeyToUse)
            .leftMap {
              case _: WrapperKeyAlreadyInUse =>
                GrpcVaultServiceError.WrapperKeyAlreadyInUseError
                  .Failure(newWrapperKeyToUse)
              case err =>
                GrpcVaultServiceError.WrapperKeyRotationInternalError
                  .Failure(err.show)
            }
        }
      } yield v30.RotateWrapperKeyResponse()

    val newWrapperKeyId = ProtoValidation
      .validate(
        request.newWrapperKeyId,
        "new_wrapper_key_id",
        ProtocolVersionValidation.AlwaysValidation,
      )
      .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
    getEncryptedPrivateStore.flatMap { encStore =>
      OptionUtil
        .emptyStringAsNone(newWrapperKeyId)
        .map(x => String300.create(x)) match {
        case Some(Left(err)) =>
          val invalidIdError = GrpcVaultServiceError.InvalidKmsKeyId.Failure(err)
          CantonGrpcUtil.mapErrNew(
            EitherT.leftT[Future, v30.RotateWrapperKeyResponse](invalidIdError)
          )
        case Some(Right(key)) =>
          rotateWrapperKeyInStore(encStore, Some(KmsKeyId(key)))
        case None =>
          rotateWrapperKeyInStore(encStore, None)
      }
    }

  }

  override def getWrapperKeyId(
      request: v30.GetWrapperKeyIdRequest
  ): Future[v30.GetWrapperKeyIdResponse] =
    getEncryptedPrivateStore.map { encStore =>
      val keyId = encStore.wrapperKeyId
      v30.GetWrapperKeyIdResponse(wrapperKeyId = keyId.str.toProtoPrimitive)
    }

  override def exportKeyPair(
      request: v30.ExportKeyPairRequest
  ): Future[v30.ExportKeyPairResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    for {
      _ <-
        if (enableKeyDownload) FutureUnlessShutdown.unit
        else
          FutureUnlessShutdown.failed(
            Status.FAILED_PRECONDITION
              .withDescription("Remote export of private keys only allowed when explicitly enabled")
              .asRuntimeException()
          )
      cryptoPrivateStore <-
        FutureUnlessShutdown.wrap(
          crypto.cryptoPrivateStore.toExtended.getOrElse(
            throw Status.FAILED_PRECONDITION
              .withDescription(
                "The selected crypto provider does not support exporting of private keys."
              )
              .asRuntimeException()
          )
        )
      fingerprint <-
        FutureUnlessShutdown.wrap(
          ProtoValidation
            .validateThen(
              request.fingerprint,
              "fingerprint",
              ProtocolVersionValidation.AlwaysValidation,
            )(Fingerprint.fromProtoPrimitive)
            .valueOr(err =>
              throw ProtoDeserializationFailure
                .WrapNoLoggingStr(s"Failed to deserialize fingerprint: $err")
                .toGrpcError
            )
        )
      protocolVersion <-
        FutureUnlessShutdown.wrap(
          ProtocolVersion
            .fromProtoPrimitive(request.protocolVersion)
            .valueOr(err =>
              throw ProtoDeserializationFailure
                .WrapNoLoggingStr(s"Protocol version failure: $err")
                .toGrpcError
            )
        )
      privateKey <-
        EitherTUtil.toFutureUnlessShutdown(
          cryptoPrivateStore
            .exportPrivateKey(fingerprint)
            .leftMap(_.toString)
            .subflatMap(_.toRight(s"no private key found for [$fingerprint]"))
            .leftMap(err =>
              Status.FAILED_PRECONDITION
                .withDescription(s"Error retrieving private key [$fingerprint] $err")
                .asRuntimeException()
            )
        )
      publicKey <- EitherTUtil.toFutureUnlessShutdown(
        crypto.cryptoPublicStore
          .publicKey(fingerprint)
          .toRight(s"no public key found for [$fingerprint]")
          .leftMap(err =>
            Status.FAILED_PRECONDITION
              .withDescription(s"Error retrieving public key [$fingerprint] $err")
              .asRuntimeException()
          )
      )
      keyPair <- (publicKey, privateKey) match {
        case (pub: SigningPublicKey, pkey: SigningPrivateKey) =>
          FutureUnlessShutdown.pure(SigningKeyPair.create(pub, pkey))
        case (pub: EncryptionPublicKey, pkey: EncryptionPrivateKey) =>
          FutureUnlessShutdown.pure(EncryptionKeyPair.create(pub, pkey))
        case _ =>
          FutureUnlessShutdown.failed(
            Status.INVALID_ARGUMENT
              .withDescription(
                "public and private keys must have same purpose"
              )
              .asRuntimeException()
          )
      }

      serializedKeyPair <- FutureUnlessShutdown.wrap(
        keyPair
          .toByteString(protocolVersion)
          .valueOr(err =>
            throw ProtoSerializationFailure
              .Wrap(s"Failed to serialize key pair for PV $protocolVersion: $err")
              .toGrpcError
          )
      )

      password <- FutureUnlessShutdown.wrap(
        ProtoValidation
          .validate(request.password, "password", ProtocolVersionValidation.AlwaysValidation)
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )
      // Encrypt keypair if password is provided
      resultE = OptionUtil.emptyStringAsNone(password) match {
        case Some(password) =>
          for {
            encryptedKeyPair <- crypto.pureCrypto
              .encryptWithPassword(
                serializedKeyPair,
                password,
              )
          } yield v30.ExportKeyPairResponse(keyPair =
            encryptedKeyPair.toByteString(protocolVersion)
          )
        case None =>
          Right(v30.ExportKeyPairResponse(keyPair = serializedKeyPair))
      }

      result <- resultE.toFutureUS { err =>
        Status.FAILED_PRECONDITION
          .withDescription(s"Failed to encrypt exported keypair with password: $err")
          .asRuntimeException()
      }
    } yield result
  }.failOnShutdownTo(AbortedDueToShutdown.Error().asGrpcError)

  override def importKeyPair(
      request: v30.ImportKeyPairRequest
  ): Future[v30.ImportKeyPairResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    def parseKeyPair(
        keyPairBytes: ByteString
    ): Either[DeserializationError, CryptoKeyPair[PublicKey, PrivateKey]] =
      CryptoKeyPair
        .fromByteString(ProtocolVersionValidation.AlwaysValidation, keyPairBytes)
        .leftFlatMap {
          case InvariantViolation(Some("key_pair"), msg) =>
            // Length limit exceeded (or unsupported version) — do not fall back to legacy parser
            Left(msg)
          case firstErr =>
            // Fallback to parse the old protobuf message format
            ProtoConverter
              .parse(
                cryptoproto.CryptoKeyPair.parseFrom,
                (kp: com.digitalasset.canton.crypto.v30.CryptoKeyPair) =>
                  CryptoKeyPair.fromProtoCryptoKeyPairV30(
                    ProtocolVersionValidation.AlwaysValidation,
                    kp,
                  ),
                keyPairBytes,
              )
              .leftMap(secondErr => s"Failed to parse crypto key pair: $firstErr, $secondErr")
        }
        .leftMap(err => DefaultDeserializationError(err))

    def loadKeyPair(
        validatedName: Option[KeyName],
        keyPair: CryptoKeyPair[PublicKey, PrivateKey],
    )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
      for {
        cryptoPrivateStore <- FutureUnlessShutdown.wrap(
          crypto.cryptoPrivateStore.toExtended.getOrElse(
            throw Status.FAILED_PRECONDITION
              .withDescription(
                "The selected crypto provider does not support importing of private keys."
              )
              .asRuntimeException()
          )
        )
        _ <- crypto.cryptoPublicStore.storePublicKey(keyPair.publicKey, validatedName)
        _ = logger.info(
          s"Uploading key $validatedName with fingerprint ${keyPair.publicKey.fingerprint}"
        )
        _ <- cryptoPrivateStore
          .storePrivateKey(keyPair.privateKey, validatedName)
          .valueOr(err => throw CryptoPrivateStoreError.ErrorCode.Wrap(err).toGrpcError)
      } yield ()

    for {
      validatedName <- FutureUnlessShutdown.wrap(
        ProtoValidation
          .validateThen(request.name, "name", ProtocolVersionValidation.AlwaysValidation)(
            KeyName.fromProtoPrimitive
          )
          .map(_.emptyStringAsNone)
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )
      password <- FutureUnlessShutdown.wrap(
        ProtoValidation
          .validate(request.password, "password", ProtocolVersionValidation.AlwaysValidation)
          .valueOr(err => throw ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)
      )

      // Decrypt the keypair if a password is provided
      parsedKeyPair <-
        OptionUtil.emptyStringAsNone(password) match {
          case Some(password) =>
            val resultE = for {
              encrypted <- PasswordBasedEncrypted
                .fromTrustedByteString(request.keyPair)
                .leftMap(err => ProtoDeserializationFailure.WrapNoLogging(err).toGrpcError)

              keyPair <- crypto.pureCrypto
                .decryptWithPassword(encrypted, password)(parseKeyPair)
                .leftMap(err =>
                  Status.FAILED_PRECONDITION
                    .withDescription(s"Failed to decrypt encrypted keypair with password: $err")
                    .asRuntimeException()
                )
            } yield keyPair

            resultE.toFutureUS(identity)

          case None =>
            parseKeyPair(request.keyPair).toFutureUS { err =>
              ProtoDeserializationFailure.WrapNoLoggingStr(err.message).toGrpcError
            }
        }

      derivedKeyPair <- (parsedKeyPair.privateKey: @unchecked) match {
        case encryptionPrivateKey: EncryptionPrivateKey =>
          EncryptionKeyPair
            .create(encryptionPrivateKey)
            .toFutureUS { errMsg =>
              throw EncryptionKeyCreationError.ErrorCode.Wrap(errMsg).toGrpcError
            }
        case signingPrivateKey: SigningPrivateKey =>
          SigningKeyPair
            .create(signingPrivateKey)
            .toFutureUS { errMsg =>
              throw SigningKeyCreationError.ErrorCode.Wrap(errMsg).toGrpcError
            }
      }
      _ <- loadKeyPair(validatedName, derivedKeyPair)
    } yield v30.ImportKeyPairResponse()
  }.failOnShutdownTo(AbortedDueToShutdown.Error().asGrpcError)

  override def deleteKeyPair(
      request: v30.DeleteKeyPairRequest
  ): Future[v30.DeleteKeyPairResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    for {
      fingerprint <- FutureUnlessShutdown.wrap(
        ProtoValidation
          .validateThen(
            request.fingerprint,
            "fingerprint",
            ProtocolVersionValidation.AlwaysValidation,
          )(
            Fingerprint.fromProtoPrimitive
          )
          .valueOr { err =>
            throw ProtoDeserializationFailure
              .WrapNoLoggingStr(s"Failed to parse key fingerprint: $err")
              .toGrpcError
          }
      )
      _ <- crypto.cryptoPrivateStore
        .removePrivateKey(fingerprint)
        .valueOr { err =>
          throw Status.FAILED_PRECONDITION
            .withDescription(s"Failed to remove private key: $err")
            .asRuntimeException()
        }
      _ <- crypto.cryptoPublicStore.deleteKey(fingerprint)
    } yield v30.DeleteKeyPairResponse()
  }.failOnShutdownTo(AbortedDueToShutdown.Error().asGrpcError)
}

sealed trait GrpcVaultServiceError extends RpcError with Product with Serializable

object GrpcVaultServiceError extends CantonErrorGroups.CommandErrorGroup {

  @Explanation("Internal error emitted upon internal wrapper key rotation errors")
  @Resolution("Contact support")
  object WrapperKeyRotationInternalError
      extends ErrorCode(
        "WRAPPER_KEY_ROTATION_INTERNAL_ERROR",
        ErrorCategory.SystemInternalAssumptionViolated,
      ) {
    final case class Failure(error: String)(implicit val loggingContext: ErrorLoggingContext)
        extends CantonError.Impl(error)
        with GrpcVaultServiceError
  }

  @Explanation("Selected wrapper key id for rotation is already in use")
  @Resolution("Select a different key id and retry.")
  object WrapperKeyAlreadyInUseError
      extends ErrorCode(
        "WRAPPER_KEY_ALREADY_IN_USE_ERROR",
        ErrorCategory.InvalidGivenCurrentSystemStateResourceMissing,
      ) {
    final case class Failure(wrapperKeyId: KmsKeyId)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          s"Wrapper key id [$wrapperKeyId] selected for rotation is already being used."
        )
        with GrpcVaultServiceError
  }

  @Explanation("Selected wrapper key id for rotation does not match any existing KMS key")
  @Resolution("Specify a key id that matches an existing KMS key and retry.")
  object WrapperKeyNotExistError
      extends ErrorCode(
        "WRAPPER_KEY_NOT_EXIST_ERROR",
        ErrorCategory.InvalidGivenCurrentSystemStateResourceMissing,
      ) {
    final case class Failure(wrapperKeyId: KmsKeyId)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          s"Wrapper key id [$wrapperKeyId] selected for rotation does not match an existing KMS key id."
        )
        with GrpcVaultServiceError
  }

  @Explanation(
    "Selected wrapper key id for rotation cannot be used " +
      "because key is disabled or set to be deleted"
  )
  @Resolution("Specify a key id from an active key and retry.")
  object WrapperKeyDisabledOrDeletedError
      extends ErrorCode(
        "WRAPPER_KEY_DISABLED_OR_DELETED_ERROR",
        ErrorCategory.InvalidGivenCurrentSystemStateResourceMissing,
      ) {
    final case class Failure(wrapperKeyId: KmsKeyId)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          s"Wrapper key id [$wrapperKeyId] selected for rotation cannot be used " +
            s"because key is disabled or set to be deleted."
        )
        with GrpcVaultServiceError
  }

  @Explanation("Selected KMS key id is invalid")
  @Resolution("Specify a valid key id and retry.")
  object InvalidKmsKeyId
      extends ErrorCode(
        "INVALID_KMS_KEY_ID",
        ErrorCategory.InvalidGivenCurrentSystemStateResourceMissing,
      ) {
    final case class Failure(err: String)(implicit val loggingContext: ErrorLoggingContext)
        extends CantonError.Impl(s"Invalid KMS key id: $err")
        with GrpcVaultServiceError
  }

  @Explanation("Node is not running an encrypted private store")
  @Resolution("Verify that an encrypted store and KMS config are set for this node.")
  object NoEncryptedPrivateKeyStoreError
      extends ErrorCode(
        "NO_ENCRYPTED_PRIVATE_KEY_STORE_ERROR",
        ErrorCategory.InternalUnsupportedOperation,
      ) {
    final case class Failure()(implicit val loggingContext: ErrorLoggingContext)
        extends CantonError.Impl("Node is not running an encrypted private store")
        with GrpcVaultServiceError
  }

  @Explanation("Internal error emitted upon failing to register a KMS key in Canton")
  @Resolution("Contact support")
  object RegisterKmsKeyInternalError
      extends ErrorCode(
        "REGISTER_KMS_KEY_INTERNAL_ERROR",
        ErrorCategory.SystemInternalAssumptionViolated,
      ) {
    final case class Failure(error: String)(implicit val loggingContext: ErrorLoggingContext)
        extends CantonError.Impl(error)
        with GrpcVaultServiceError
  }

}
