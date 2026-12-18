// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.validation

import cats.implicits.{toBifunctorOps, toFoldableOps}
import com.daml.jwt.JwksUrl
import com.daml.ledger.api.v2.admin.object_meta.ObjectMeta
import com.daml.ledger.api.v2.crypto.Signature
import com.daml.ledger.api.v2.value.Identifier
import com.digitalasset.canton.LfTimestamp
import com.digitalasset.canton.ProtoDeserializationError.InvariantViolation
import com.digitalasset.canton.config.CantonRequireTypes.String36
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.ledger.api.util.TimestampConversion
import com.digitalasset.canton.ledger.api.validation.ResourceAnnotationValidator.{
  AnnotationsSizeExceededError,
  EmptyAnnotationsValueError,
  InvalidAnnotationsKeyError,
}
import com.digitalasset.canton.ledger.api.validation.ValidationErrors.*
import com.digitalasset.canton.ledger.api.validation.ValueValidator.*
import com.digitalasset.canton.ledger.api.{SubmissionId, WorkflowId}
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.canton.topology.{
  ParticipantId,
  PhysicalSynchronizerId,
  SynchronizerId,
  PartyId as TopologyPartyId,
}
import com.digitalasset.canton.user.{Audience, IdentityProviderId, Issuer, JwksUrlLengthLimited}
import com.digitalasset.canton.util.OptionUtil
import com.digitalasset.canton.validation.ProtoValidation.{validateCondition, validateLength}
import com.digitalasset.canton.validation.ValidationParam
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{Party, TypeConRef}
import com.digitalasset.daml.lf.value.Value.ContractId
import com.google.protobuf.ByteString
import com.google.protobuf.field_mask.FieldMask
import io.grpc.StatusRuntimeException
import scalapb.{GeneratedMessage, GeneratedMessageCompanion}

import scala.util.{Failure, Success, Try}

object FieldValidator {

  def requireNonEmptyString(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, String] =
    Either.cond(s.nonEmpty, s, missingField(fieldName))

  def requireParty(s: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.Party] =
    Ref.Party.fromString(s).left.map(invalidArgument)

  def requireParty(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.Party] =
    if (s.isEmpty) Left(missingField(fieldName))
    else Ref.Party.fromString(s).left.map(invalidField(fieldName, _))

  def requireAccountId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, AccountId] =
    if (s.isEmpty) Left(missingField(fieldName))
    else AccountId.create(s).left.map(invalidField(fieldName, _))

  def optionalAccountId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[AccountId]] =
    validateOptional(OptionUtil.emptyStringAsNone(s))(requireAccountId(_, fieldName))

  def requirePartyField(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.Party] =
    Ref.Party.fromString(s).left.map(invalidField(fieldName, _))

  def requireTopologyPartyIdField(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, TopologyPartyId] = for {
    lf <- requirePartyField(s, fieldName)
    id <- TopologyPartyId
      .fromLfParty(lf)
      .leftMap(err => invalidField(fieldName = fieldName, message = err))
  } yield id

  def optionalParticipantId(participantId: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[ParticipantId]] = optionalString(participantId) { s =>
    ParticipantId
      .fromProtoPrimitive("PAR::" + s, fieldName)
      .left
      .map(err => invalidField(fieldName = fieldName, message = err.message))
  }

  def requireResourceVersion(raw: String, fieldName: String)(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Long] =
    // bound the length first: toLong accepts any number of leading zeros
    String36
      .create(raw, Some(fieldName))
      .leftMap(error => invalidField(fieldName = fieldName, message = error))
      .flatMap(_ =>
        Try {
          raw.toLong
        } match {
          case Success(resourceVersionNumber) => Right(resourceVersionNumber)
          case Failure(_) =>
            Left(
              invalidField(fieldName = fieldName, message = "Invalid resource version number")
            )
        }
      )

  def requireJwksUrl(rawUnvalidated: String, fieldName: String)(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, JwksUrlLengthLimited] =
    for {
      _ <- requireNonEmptyString(rawUnvalidated, fieldName)
      raw <- JwksUrlLengthLimited
        .create(rawUnvalidated)
        .left
        .map(error => invalidField(fieldName = fieldName, message = error))
      _ <- JwksUrl.fromString(raw.unwrap).left.map { error =>
        invalidField(fieldName = fieldName, message = s"Malformed URL: $error")
      }
    } yield raw

  def requireIssuer(rawUnvalidated: String, fieldName: String)(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Issuer] =
    for {
      _ <- requireNonEmptyString(rawUnvalidated, fieldName)
      raw <- Issuer
        .create(rawUnvalidated)
        .left
        .map(error => invalidField(fieldName = fieldName, message = error))
    } yield raw

  def requireAudience(rawUnvalidated: String, fieldName: String)(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Audience] =
    Audience
      .create(rawUnvalidated)
      .left
      .map(error => invalidField(fieldName = fieldName, message = error))

  def requireParties(parties: Set[String])(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Set[Party]] =
    parties.foldLeft[Either[StatusRuntimeException, Set[Party]]](Right(Set.empty)) {
      (acc, partyTxt) =>
        for {
          parties <- acc
          party <- requireParty(partyTxt)
        } yield parties + party
    }

  def validateCardinality(
      values: Iterable[?],
      fieldName: String,
      limit: PositiveInt,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Unit] =
    validateLength(
      iterable = values,
      field = fieldName,
      pvv = ProtocolVersionValidation.AlwaysValidation,
      maxLength = ValidationParam(ProtocolVersion.minimum -> limit),
    )
      .bimap(
        protoDeserializationError =>
          cardinalityLimitExceeded(
            protoDeserializationError.message
          ),
        _ => (),
      )

  def validateByteSizeLimit(
      bytes: ByteString,
      fieldName: String,
      limit: PositiveInt,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Unit] =
    validateLength(
      bytes = bytes,
      field = fieldName,
      pvv = ProtocolVersionValidation.AlwaysValidation,
      maxLength = ValidationParam(ProtocolVersion.minimum -> limit),
    )
      .bimap(
        protoDeserializationError => sizeLimitExceeded(protoDeserializationError.message),
        _ => (),
      )

  def validateSerializedSizeLimit(
      message: GeneratedMessage,
      fieldName: String,
      limit: PositiveInt,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Unit] =
    validateCondition(
      pvv = ProtocolVersionValidation.AlwaysValidation,
      param = ValidationParam(ProtocolVersion.minimum -> limit),
    )(
      condition = max => message.serializedSize <= max.value,
      mkError = max =>
        InvariantViolation(
          fieldName,
          s"Serialized message size for $fieldName (${message.serializedSize} bytes) exceeds maximum limit of ${max.value} bytes",
        ),
    ).leftMap(protoDeserializationError => sizeLimitExceeded(protoDeserializationError.message))

  def requireUpdateMask(
      updateMask: Option[FieldMask],
      limit: PositiveInt,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, FieldMask] =
    for {
      updateMask <- requirePresence(updateMask, "update_mask")
      _ <- validateSerializedSizeLimit(
        message = updateMask,
        fieldName = "update_mask",
        limit = limit,
      )
    } yield updateMask

  def validateObjectMetaSizeLimits(objectMeta: ObjectMeta)(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, Unit] =
    validateCardinality(
      values = objectMeta.annotations,
      fieldName = "annotations",
      limit = sizeLimitsConfig.adminLapiSizeConfig.objectMeta.annotationsSizeLimit,
    )

  def validateSignaturesByteSizeLimits(signatures: Seq[Signature])(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, Unit] =
    signatures.traverse_(signature =>
      validateByteSizeLimit(
        bytes = signature.signature,
        fieldName = "signature",
        limit = sizeLimitsConfig.publicLapiSizeConfig.signature.signatureSizeLimit,
      )
    )

  def requireUserId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.UserId] =
    requireNonEmptyParsedId(Ref.UserId.fromString)(s, fieldName)

  def optionalUserId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[Ref.UserId]] =
    if (s.isEmpty) Right(None)
    else {
      Ref.UserId.fromString(s).map(Some(_)).left.map(invalidField(fieldName, _))
    }

  def requireLedgerString(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.LedgerString] =
    requireNonEmptyParsedId(Ref.LedgerString.fromString)(s, fieldName)

  def eventSequentialId(raw: String, fieldName: String, message: String)(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Long] =
    Try {
      raw.toLong
    } match {
      case Success(seqId) => Right(seqId)
      case Failure(_) =>
        // Do not mention event sequential id as this should be opaque externally
        Left(invalidField(fieldName = fieldName, message))
    }

  def requireIdentityProviderId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, IdentityProviderId.Id] =
    for {
      _ <- requireNonEmptyString(s, fieldName)
      value <- IdentityProviderId.Id.fromString(s).left.map(invalidField(fieldName, _))
    } yield value

  def optionalIdentityProviderId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, IdentityProviderId] =
    if (s.isEmpty) Right(IdentityProviderId.Default)
    else
      IdentityProviderId.Id.fromString(s).left.map(invalidField(fieldName, _))

  def requireLedgerString(s: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.LedgerString] =
    Ref.LedgerString.fromString(s).left.map(invalidArgument)

  def validateWorkflowId(s: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[WorkflowId]] =
    if (s.isEmpty) Right(None)
    else requireLedgerString(s).map(x => Some(WorkflowId(x)))

  def validateSubmissionId(s: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[SubmissionId]] =
    optionalString(s) { nonEmptyString =>
      Ref.SubmissionId
        .fromString(nonEmptyString)
        .map(SubmissionId(_))
        .left
        .map(invalidField("submission_id", _))
    }

  def requireSubmissionId(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.SubmissionId] =
    Ref.SubmissionId
      .fromString(s)
      .left
      .map(invalidField(fieldName, _))

  def requireCommandId(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.CommandId] =
    Ref.CommandId
      .fromString(s)
      .left
      .map(invalidField(fieldName, _))

  def requireWorkflowId(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.WorkflowId] =
    Ref.WorkflowId
      .fromString(s)
      .left
      .map(invalidField(fieldName, _))

  def requireSynchronizerId(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, SynchronizerId] =
    if (s.isEmpty) Left(missingField(fieldName))
    else SynchronizerId.fromString(s).left.map(invalidField(fieldName, _))

  def requirePhysicalSynchronizerId(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, PhysicalSynchronizerId] =
    if (s.isEmpty) Left(missingField(fieldName))
    else PhysicalSynchronizerId.fromString(s).left.map(invalidField(fieldName, _))

  def optionalSynchronizerId(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[SynchronizerId]] =
    if (s.isEmpty) Right(None)
    else SynchronizerId.fromString(s).left.map(invalidField(fieldName, _)).map(Some(_))

  def requirePackageName(s: String, fieldName: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Ref.PackageName] =
    if (s.isEmpty) Left(missingField(fieldName))
    else Ref.PackageName.fromString(s).left.map(invalidField(fieldName, _))

  def requireContractId(
      s: String,
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, ContractId] =
    if (s.isEmpty) Left(missingField(fieldName))
    else ContractId.fromString(s).left.map(invalidField(fieldName, _))

  def optionalPackageId(
      s: Option[String],
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[Ref.PackageId]] =
    s match {
      case None => Right(None)
      case Some(value) => requirePackageId(value, fieldName).map(Some(_))
    }

  def requireNonEmpty[M[_] <: Iterable[?], T](
      s: M[T],
      fieldName: String,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, M[T]] =
    if (s.nonEmpty) Right(s)
    else Left(missingField(fieldName))

  def validateTypeConRef(identifier: Identifier)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, TypeConRef] =
    for {
      qualifiedName <- validateTemplateQualifiedName(identifier.moduleName, identifier.entityName)
      pkgRef <- Ref.PackageRef
        .fromString(identifier.packageId)
        .left
        .map(invalidField("package reference", _))
    } yield Ref.TypeConRef(pkgRef, qualifiedName)

  def optionalString[T](s: String)(
      someValidation: String => Either[StatusRuntimeException, T]
  ): Either[StatusRuntimeException, Option[T]] =
    if (s.isEmpty) Right(None)
    else someValidation(s).map(Option(_))

  def requireEmptyString(s: String, fieldName: String)(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, String] =
    Either.cond(s.isEmpty, s, invalidArgument(s"field $fieldName must be not set"))

  def verifyMetadataAnnotations(
      annotations: Map[String, String],
      allowEmptyValues: Boolean,
      fieldName: String,
  )(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Map[String, String]] =
    ResourceAnnotationValidator.validateAnnotationsFromApiRequest(
      annotations,
      allowEmptyValues = allowEmptyValues,
    ) match {
      case Left(AnnotationsSizeExceededError) =>
        Left(
          invalidArgument(
            s"annotations from field '$fieldName' are larger than the limit of ${ResourceAnnotationValidator.MaxAnnotationsSizeInKiloBytes}kb"
          )
        )
      case Left(e: InvalidAnnotationsKeyError) => Left(invalidArgument(e.reason))
      case Left(e: EmptyAnnotationsValueError) => Left(invalidArgument(e.reason))
      case Right(_) => Right(annotations)
    }

  def validatePageSize(limit: Int, defaultPageSize: Int, value: Option[Int])(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Int] =
    value match {
      case Some(pageSize) if pageSize > 0 && pageSize <= limit => Right(pageSize)
      case Some(pageSize) if pageSize <= 0 =>
        Left(invalidArgument(s"Requested page size must be positive, but got $pageSize"))
      case Some(pageSize) =>
        Left(invalidArgument(s"Requested page size must not exceed $limit, but got $pageSize"))
      case None => Right(defaultPageSize)
    }

  def validateOptional[T, U](t: Option[T])(
      validation: T => Either[StatusRuntimeException, U]
  ): Either[StatusRuntimeException, Option[U]] =
    t.map(validation).map(_.map(Some(_))).getOrElse(Right(None))

  def requireOptional[T, U](t: Option[T], fieldName: String)(
      validation: T => Either[StatusRuntimeException, U]
  )(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, U] =
    t.map(validation).getOrElse(Left(missingField(fieldName)))

  def validateProtobufEncodedField[T <: GeneratedMessage](
      byteString: ByteString,
      companion: GeneratedMessageCompanion[T],
      fieldName: String,
      errorMessage: String,
  )(implicit errorLoggingContext: ErrorLoggingContext): Either[StatusRuntimeException, T] =
    Try(companion.parseFrom(byteString.toByteArray)).toEither.left.map(_ =>
      ValidationErrors.invalidField(
        fieldName = fieldName,
        message = errorMessage,
      )
    )

  def validateLfTime(protoTimestamp: com.google.protobuf.timestamp.Timestamp)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, LfTimestamp] = {
    val error = s"Can not represent ledger time $protoTimestamp as a Daml timestamp"
    for {
      instant <- TimestampConversion.toInstant(protoTimestamp).leftMap(_ => invalidArgument(error))
      lfTimestamp <- LfTimestamp.fromInstant(instant).leftMap(_ => invalidArgument(error))
    } yield lfTimestamp
  }
}
