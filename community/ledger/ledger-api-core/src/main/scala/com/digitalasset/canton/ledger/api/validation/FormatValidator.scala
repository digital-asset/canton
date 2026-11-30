// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.validation

import cats.instances.all.*
import cats.syntax.all.*
import com.daml.ledger.api.v2.transaction_filter.CumulativeFilter.IdentifierFilter
import com.daml.ledger.api.v2.transaction_filter.{
  Filters,
  WildcardFilter,
  ContractIdFilter as ProtoContractIdFilter,
  CumulativeFilter as ProtoCumulativeFilter,
  EventFormat as ProtoEventFormat,
  InterfaceFilter as ProtoInterfaceFilter,
  ParticipantAuthorizationTopologyFormat as ProtoParticipantAuthorizationTopologyFormat,
  TemplateFilter as ProtoTemplateFilter,
  TopologyFormat as ProtoTopologyFormat,
  TransactionFormat as ProtoTransactionFormat,
  TransactionShape as ProtoTransactionShape,
  UpdateFormat as ProtoUpdateFormat,
}
import com.daml.ledger.api.v2.value.Identifier
import com.digitalasset.canton.ledger.api.validation.ValueValidator.*
import com.digitalasset.canton.ledger.api.{
  ContractIdFilter,
  ContractIdFilters,
  CumulativeFilter,
  EventFormat,
  InterfaceFilter,
  ParticipantAuthorizationFormat,
  TemplateFilter,
  TemplateWildcardFilter,
  TopologyFormat,
  TransactionFormat,
  TransactionShape,
  UpdateFormat,
}
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.daml.lf.data.Ref.{NameTypeConRef, PackageRef, Party}
import io.grpc.StatusRuntimeException

object FormatValidator {

  import FieldValidator.*
  import ValidationErrors.*

  def validate(eventFormat: ProtoEventFormat, allowContractIdFilter: UseContractIdFilters)(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, EventFormat] =
    if (
      eventFormat.filtersByParty.isEmpty && eventFormat.filtersForAnyParty.isEmpty && eventFormat.filtersByContractId.isEmpty
    ) {
      Left(
        invalidArgument(
          "filtersByParty, filtersForAnyParty and filtersByContractId cannot be empty simultaneously"
        )
      )
    } else {
      for {
        _ <- Either.cond(
          eventFormat.filtersByContractId.isEmpty || (eventFormat.filtersByParty.isEmpty && eventFormat.filtersForAnyParty.isEmpty),
          (),
          invalidArgument("filtersByContractId cannot be used together with filtersByParty"),
        )
        _ <- validateCardinality(
          values = eventFormat.filtersByParty,
          fieldName = "filters_by_party",
          limit = sizeLimitsConfig.publicLapiSizeConfig.eventFormat.filtersByPartySizeLimit,
        )
        _ <- eventFormat.filtersByContractId.traverse_(validateContractIdFilterSize)
        _ <- validateTotalFiltersSize(numberOfFilters(eventFormat))
        convertedFilters <- eventFormat.filtersByParty.toList.traverse { case (party, filters) =>
          for {
            key <- requireParty(party)
            validatedFilters <- validateFilters(
              filters
            )
          } yield key -> validatedFilters
        }
        contractIdFilters <- allowContractIdFilter match {
          case RejectContractIdFilters =>
            Either.cond(
              eventFormat.filtersByContractId.isEmpty,
              None,
              invalidArgument("filtersByContractId not allowed for this type of request"),
            )
          case AllowContractIdFilters(readAsParties) =>
            if (eventFormat.filtersByContractId.nonEmpty) {
              eventFormat.filtersByContractId.toList
                .traverse(contractIdFilter =>
                  for {
                    contractIds <- requireNonEmpty(contractIdFilter.contractId, "contract_id")
                      .flatMap(_.traverse(requireContractId(_, "contract_id")))
                    includeInterfaceViews <- contractIdFilter.includeInterfaceViews.traverse(
                      validateNameTypeConRef
                    )
                  } yield contractIds.map(
                    cid => // TODO (#38772) reflect proto change in internal type shape
                      ContractIdFilter(
                        contractId = cid,
                        includeCreatedEventBlob = contractIdFilter.includeCreatedEventBlob,
                        includeInterfaceViews = includeInterfaceViews,
                      )
                  )
                )
                .map(filters =>
                  Some(
                    ContractIdFilters(
                      readAsParties,
                      filters.flatten,
                    )
                  )
                )
            } else {
              Right(None)
            }
        }
        filtersForAnyParty <- eventFormat.filtersForAnyParty.toList
          .traverse(validateFilters)
          .map(_.headOption)
      } yield EventFormat(
        filtersByParty = convertedFilters.toMap,
        filtersForAnyParty = filtersForAnyParty,
        verbose = eventFormat.verbose,
        filtersByContractId = contractIdFilters,
      )
    }

  def validate(
      protoParticipantAuthorizationTopologyFormat: ProtoParticipantAuthorizationTopologyFormat
  )(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, ParticipantAuthorizationFormat] =
    for {
      _ <- validateCardinality(
        values = protoParticipantAuthorizationTopologyFormat.parties,
        fieldName = "parties",
        limit =
          sizeLimitsConfig.publicLapiSizeConfig.participantAuthorizationTopologyFormat.partiesSizeLimit,
      )
      parties <- protoParticipantAuthorizationTopologyFormat.parties.toList
        .traverse(requirePartyField(_, "parties"))
    } yield ParticipantAuthorizationFormat(
      // empty means: for all parties
      if (parties.isEmpty) None
      else Some(parties.toSet)
    )

  def validate(protoTopologyFormat: ProtoTopologyFormat)(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, TopologyFormat] =
    for {
      participantAuthorizationPartiesO <- validateOptional(
        protoTopologyFormat.includeParticipantAuthorizationEvents
      )(validate)
    } yield TopologyFormat(
      participantAuthorizationFormat = participantAuthorizationPartiesO,
      synchronizerParametersFormat = false,
      synchronizerId = None,
    )

  def validate(protoTransactionShape: ProtoTransactionShape)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, TransactionShape] = protoTransactionShape match {
    case ProtoTransactionShape.TRANSACTION_SHAPE_UNSPECIFIED =>
      Left(RequestValidationErrors.MissingField.Reject("transaction_shape").asGrpcError)
    case ProtoTransactionShape.TRANSACTION_SHAPE_LEDGER_EFFECTS =>
      Right(TransactionShape.LedgerEffects)
    case ProtoTransactionShape.TRANSACTION_SHAPE_ACS_DELTA =>
      Right(TransactionShape.AcsDelta)
    case ProtoTransactionShape.Unrecognized(value) =>
      Left(
        RequestValidationErrors.InvalidArgument
          .Reject(s"transaction_shape is defined with invalid value $value")
          .asGrpcError
      )
  }

  def validate(
      protoTransactionFormat: ProtoTransactionFormat,
      allowContractIdFilter: UseContractIdFilters,
  )(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, TransactionFormat] =
    for {
      transactionShape <- validate(protoTransactionFormat.transactionShape)
      eventFormat <- requireOptional(protoTransactionFormat.eventFormat, "event_format")(
        validate(_, allowContractIdFilter)
      )
      _ <- Either.cond(
        eventFormat.filtersByContractId.isEmpty || transactionShape == TransactionShape.AcsDelta,
        (),
        invalidArgument("Contract id filter is supported only for ACS_DELTA transaction shape"),
      )
    } yield TransactionFormat(eventFormat, transactionShape)

  private def eventFormatFilterType(eventFormat: ProtoEventFormat): Option[FilterType] =
    if (
      eventFormat.filtersByContractId.isEmpty && (eventFormat.filtersByParty.nonEmpty || eventFormat.filtersForAnyParty.nonEmpty)
    )
      Some(FilterType.PartyTemplate)
    else if (
      eventFormat.filtersByContractId.nonEmpty && eventFormat.filtersByParty.isEmpty && eventFormat.filtersForAnyParty.isEmpty
    )
      Some(FilterType.ContractId)
    else if (
      eventFormat.filtersByContractId.isEmpty && eventFormat.filtersByParty.isEmpty && eventFormat.filtersForAnyParty.isEmpty
    )
      None
    else
      Some(FilterType.Invalid)

  private def validateTransactionsVsReassignmentsFilterType(
      updateFormat: ProtoUpdateFormat
  )(implicit errorLoggingContext: ErrorLoggingContext): Either[StatusRuntimeException, Unit] = {
    val reassignmentsFilterType = updateFormat.includeReassignments.flatMap(eventFormatFilterType)
    val transactionsFilterType =
      updateFormat.includeTransactions.flatMap(_.eventFormat).flatMap(eventFormatFilterType)
    (transactionsFilterType, reassignmentsFilterType).tupled.fold(
      Either.right[StatusRuntimeException, Unit](())
    )(types =>
      types match {
        case (FilterType.ContractId, FilterType.ContractId) => Right(())
        case (FilterType.PartyTemplate, FilterType.PartyTemplate) => Right(())
        case (FilterType.ContractId, _) =>
          Left(
            invalidArgument(
              "If contract id filter is used in include_transaction, no other filter types are allowed in include_reassignments"
            )
          )
        case (_, FilterType.ContractId) =>
          Left(
            invalidArgument(
              "If contract id filter is used in include_reassignments, no other filter types are allowed in include_transactions"
            )
          )
        case _ => Right(()) // This covers all Invalid combinations, that should be covered earlier
      }
    )

  }

  def validate(protoUpdateFormat: ProtoUpdateFormat, allowContractIdFilters: UseContractIdFilters)(
      implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, UpdateFormat] =
    for {
      _ <- Either.cond(
        !(protoUpdateFormat.includeTransactionsAndReassignments.isDefined &&
          protoUpdateFormat.includeTransactions.isDefined),
        (),
        invalidArgument(
          "include_transactions_and_reassignments and include_transactions cannot both be set"
        ),
      )
      _ <- Either.cond(
        !(protoUpdateFormat.includeTransactionsAndReassignments.isDefined &&
          protoUpdateFormat.includeReassignments.isDefined),
        (),
        invalidArgument(
          "include_transactions_and_reassignments and include_reassignments cannot both be set"
        ),
      )

      _ <- validateTransactionsVsReassignmentsFilterType(protoUpdateFormat)

      _ <- validateTotalFiltersSize(numberOfFilters(protoUpdateFormat))
      includeTransactionsAndReassignments <- validateOptional(
        protoUpdateFormat.includeTransactionsAndReassignments
      )(validate(_, allowContractIdFilters))
      explicitIncludeTransactions <- validateOptional(protoUpdateFormat.includeTransactions)(
        validate(_, allowContractIdFilters)
      )
      explicitIncludeReassignments <- validateOptional(protoUpdateFormat.includeReassignments)(
        validate(_, allowContractIdFilters)
      )
      // include_transactions_and_reassignments is a shorthand for including the transactions
      // and the reassignments with the same event format
      includeTransactions = includeTransactionsAndReassignments.orElse(explicitIncludeTransactions)
      includeReassignments = includeTransactionsAndReassignments
        .map(_.eventFormat)
        .orElse(explicitIncludeReassignments)
      includeTopologyEvents <- validateOptional(protoUpdateFormat.includeTopologyEvents)(validate)
    } yield UpdateFormat(
      includeTransactions = includeTransactions,
      includeReassignments = includeReassignments,
      includeTopologyEvents = includeTopologyEvents,
      includeAcsCommitments = None,
      includeAcsChanges = None,
    )

  private def validateFilters(filters: Filters)(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, CumulativeFilter] =
    for {
      _ <- validateCardinality(
        values = filters.cumulative,
        fieldName = "cumulative",
        limit = sizeLimitsConfig.publicLapiSizeConfig.filters.cumulativeSizeLimit,
      )
      cumulativeFilter <- validateCumulativeFilters(filters)
    } yield cumulativeFilter

  // Allow using deprecated Protobuf fields for backwards compatibility
  private def validateCumulativeFilters(filters: Filters)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, CumulativeFilter] = {
    val extractedFilters = filters.cumulative.map(_.identifierFilter)
    val empties = extractedFilters.filter(_.isEmpty)
    lazy val templateFilters = extractedFilters.collect { case IdentifierFilter.TemplateFilter(f) =>
      f
    }
    lazy val interfaceFilters = extractedFilters.collect {
      case IdentifierFilter.InterfaceFilter(f) =>
        f
    }
    lazy val wildcardFilters = extractedFilters.collect { case IdentifierFilter.WildcardFilter(f) =>
      f
    }

    if (empties.sizeIs == extractedFilters.size)
      Right(CumulativeFilter.templateWildcardFilter())
    else {
      for {
        _ <- validateNonEmptyFilters(
          templateFilters,
          interfaceFilters,
          wildcardFilters,
        )
        validatedTemplates <-
          templateFilters.toList.traverse(validateTemplateFilter(_))
        validatedInterfaces <-
          interfaceFilters.toList.traverse(validateInterfaceFilter(_))
        wildcardO = mergeWildcardFilters(wildcardFilters)
      } yield CumulativeFilter(
        validatedTemplates.toSet,
        validatedInterfaces.toSet,
        wildcardO,
      )
    }
  }

  private def validateTemplateFilter(filter: ProtoTemplateFilter)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, TemplateFilter] =
    for {
      templateId <- requirePresence(filter.templateId, "templateId")
      typeConRef <- validateNameTypeConRef(templateId)
    } yield TemplateFilter(
      templateTypeRef = typeConRef,
      includeCreatedEventBlob = filter.includeCreatedEventBlob,
    )

  private def validateInterfaceFilter(filter: ProtoInterfaceFilter)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, InterfaceFilter] =
    for {
      interfaceId <- requirePresence(filter.interfaceId, "interfaceId")
      typeConRef <- validateNameTypeConRef(interfaceId)
    } yield InterfaceFilter(
      interfaceTypeRef = typeConRef,
      includeView = filter.includeInterfaceView,
      includeCreatedEventBlob = filter.includeCreatedEventBlob,
    )

  private def validateNameTypeConRef(identifier: Identifier)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, NameTypeConRef] =
    for {
      typeConRef <- validateTypeConRef(identifier)
      nameTypeConRef <- typeConRef.pkg match {
        case n: PackageRef.Name => Right(NameTypeConRef(n, typeConRef.qualifiedName))
        case PackageRef.Id(id) =>
          Left(
            invalidField(
              "packageId",
              s"Received an identifier with package ID $id, but expected a package name.",
            )
          )
      }
    } yield nameTypeConRef

  private def validateNonEmptyFilters(
      templateFilters: Seq[ProtoTemplateFilter],
      interfaceFilters: Seq[ProtoInterfaceFilter],
      wildcardFilters: Seq[WildcardFilter],
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Unit] =
    Either.cond(
      !(templateFilters.isEmpty && interfaceFilters.isEmpty && wildcardFilters.isEmpty),
      (),
      RequestValidationErrors.InvalidArgument
        .Reject(
          "requests with empty template, interface and wildcard filters are not supported"
        )
        .asGrpcError,
    )

  private def mergeWildcardFilters(
      filters: Seq[WildcardFilter]
  ): Option[TemplateWildcardFilter] =
    if (filters.isEmpty) None
    else
      Some(
        TemplateWildcardFilter(
          includeCreatedEventBlob = filters.exists(_.includeCreatedEventBlob)
        )
      )

  // the calculation for the total number of decomposed filters supposes that an interface will resolve to 5 templates
  private[validation] val decomposedInterfaceFilterSize = 5

  private[validation] def filtersSize(filters: Filters): Int = {
    val identifierFilters = filters.cumulative.map(_.identifierFilter)
    // filters without any identifier filter are converted to a template wildcard filter
    if (identifierFilters.forall(_.isEmpty)) 1
    else
      identifierFilters.view.map {
        case ProtoCumulativeFilter.IdentifierFilter.TemplateFilter(_) => 1
        case ProtoCumulativeFilter.IdentifierFilter.InterfaceFilter(_) =>
          decomposedInterfaceFilterSize
        case ProtoCumulativeFilter.IdentifierFilter.WildcardFilter(_) => 1
        case ProtoCumulativeFilter.IdentifierFilter.Empty => 0
      }.sum
  }

  private[validation] def numberOfFilters(eventFormat: ProtoEventFormat): Int = {
    val filtersByParty = eventFormat.filtersByParty.valuesIterator.map(filtersSize).sum
    val wildcardFilters = eventFormat.filtersForAnyParty.fold(0)(filtersSize)
    val contractIdFilters = eventFormat.filtersByContractId.fold(0)(_.contractId.size)
    filtersByParty + wildcardFilters + contractIdFilters
  }

  private[validation] def numberOfFilters(updateFormat: ProtoUpdateFormat): Int = {
    val transactionFilters =
      updateFormat.includeTransactions.flatMap(_.eventFormat).fold(0)(numberOfFilters)
    val reassignmentFilters = updateFormat.includeReassignments.fold(0)(numberOfFilters)
    val transactionsAndReassignmentsFilters =
      updateFormat.includeTransactionsAndReassignments
        .flatMap(_.eventFormat)
        .fold(0)(numberOfFilters)
    transactionFilters + reassignmentFilters + 2 * transactionsAndReassignmentsFilters
  }

  private def validateTotalFiltersSize(totalDecomposedFilters: Int)(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, Unit] =
    Either.cond(
      totalDecomposedFilters <= sizeLimitsConfig.eventFormatTotalFiltersSizeLimit.value,
      (),
      RequestValidationErrors.EventFormatFiltersLimitExceeded
        .Reject(
          actualSize = totalDecomposedFilters.toLong,
          maxLimit = sizeLimitsConfig.eventFormatTotalFiltersSizeLimit.value.toLong,
          interfaceFilterSize = decomposedInterfaceFilterSize,
        )
        .asGrpcError,
    )

  private def validateContractIdFilterSize(contractIdFilter: ProtoContractIdFilter)(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Either[StatusRuntimeException, Unit] = {
    val limits = sizeLimitsConfig.publicLapiSizeConfig.contractIdFilter
    for {
      _ <- validateCardinality(
        values = contractIdFilter.contractId,
        fieldName = "contract_id",
        limit = limits.contractIdSizeLimit,
      )
      _ <- validateCardinality(
        values = contractIdFilter.includeInterfaceViews,
        fieldName = "include_interface_views",
        limit = limits.includeInterfaceViewsSizeLimit,
      )
    } yield ()
  }

  sealed trait UseContractIdFilters
  case object RejectContractIdFilters extends UseContractIdFilters
  final case class AllowContractIdFilters(readAsParties: Option[Seq[Party]])
      extends UseContractIdFilters

  private sealed trait FilterType
  private object FilterType {
    object ContractId extends FilterType
    object PartyTemplate extends FilterType
    object Invalid extends FilterType
  }
}
