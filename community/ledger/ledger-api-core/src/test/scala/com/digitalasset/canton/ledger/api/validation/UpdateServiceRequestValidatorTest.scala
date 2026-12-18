// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.validation

import com.daml.ledger.api.v2.transaction_filter.CumulativeFilter.IdentifierFilter
import com.daml.ledger.api.v2.transaction_filter.{
  CumulativeFilter as ProtoCumulativeFilter,
  InterfaceFilter as ProtoInterfaceFilter,
  TemplateFilter as ProtoTemplateFilter,
  *,
}
import com.daml.ledger.api.v2.update_service.{
  GetUpdateByHashRequest,
  GetUpdateByIdRequest,
  GetUpdateByOffsetRequest,
  GetUpdatesPageRequest,
  GetUpdatesRequest,
}
import com.daml.ledger.api.v2.value.Identifier
import com.daml.platform.v1.page_tokens.UpdatesPageToken
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashBuilder, HashPurpose}
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.ledger.api.sizeconfig.v2.{
  GetUpdateByHashRequestSizeConfig,
  GetUpdatesPageRequestSizeConfig,
}
import com.digitalasset.canton.ledger.api.util.{PageTokenUtils, UpdateFormatHashUtils}
import com.digitalasset.canton.ledger.api.{CumulativeFilter, InterfaceFilter, TemplateFilter}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NoLogging}
import com.digitalasset.canton.platform.apiserver.services.RequestWithReadAsParty
import com.digitalasset.canton.platform.config.UpdateServiceConfig
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.NameTypeConRef
import com.google.protobuf.ByteString
import io.grpc.Status.Code.*
import org.mockito.MockitoSugar
import org.scalatest.wordspec.AnyWordSpec

import UpdateServiceRequestValidatorTest.RequestWithReadAsPartyOps

class UpdateServiceRequestValidatorTest
    extends AnyWordSpec
    with ValidatorTestUtils
    with SizeLimitTestUtils
    with MockitoSugar {
  private implicit val noLogging: ErrorLoggingContext = NoLogging

  private val templateId =
    Identifier(Ref.PackageRef.Name(packageName).toString, includedModule, includedTemplate)

  private def getFiltersByParty(templateIdsForParty: Seq[Identifier]): Map[String, Filters] =
    Map(
      party ->
        Filters(
          templateIdsForParty
            .map(tId =>
              ProtoCumulativeFilter(
                IdentifierFilter.TemplateFilter(
                  ProtoTemplateFilter(Some(tId), includeCreatedEventBlob = false)
                )
              )
            )
            ++
              Seq(
                ProtoCumulativeFilter(
                  IdentifierFilter.InterfaceFilter(
                    ProtoInterfaceFilter(
                      interfaceId = Some(
                        Identifier(
                          packageNameRefEncoded,
                          moduleName = includedModule,
                          entityName = includedTemplate,
                        )
                      ),
                      includeInterfaceView = true,
                      includeCreatedEventBlob = true,
                    )
                  )
                )
              )
        )
    )

  private def updatesReqBuilder(
      transactionTemplateIdsO: Option[Seq[Identifier]],
      reassignmentsTemplateIdsO: Option[Seq[Identifier]] = None,
  ) =
    GetUpdatesRequest(
      beginExclusive = 0L,
      endInclusive = Some(offsetLong),
      updateFormat = buildUpdateFormat(transactionTemplateIdsO, reassignmentsTemplateIdsO),
      descendingOrder = false,
    )

  private def buildUpdateFormat(
      transactionTemplateIdsO: Option[Seq[Identifier]],
      reassignmentsTemplateIdsO: Option[Seq[Identifier]],
  ) =
    Some(
      UpdateFormat(
        includeTransactions = transactionTemplateIdsO
          .map(getFiltersByParty)
          .map(filtersByParty =>
            TransactionFormat(
              eventFormat = Some(
                EventFormat(
                  filtersByParty = filtersByParty,
                  filtersForAnyParty = None,
                  verbose = verbose,
                  filtersByContractId = None,
                )
              ),
              transactionShape = TransactionShape.TRANSACTION_SHAPE_ACS_DELTA,
            )
          ),
        includeReassignments = reassignmentsTemplateIdsO
          .map(getFiltersByParty)
          .map(filtersByParty =>
            EventFormat(
              filtersByParty = filtersByParty,
              filtersForAnyParty = None,
              verbose = false,
              filtersByContractId = None,
            )
          ),
        includeTopologyEvents = None,
        includeTransactionsAndReassignments = None,
      )
    )

  private val txReq = updatesReqBuilder(Some(Seq(templateId)))
  private val txReqWithId = updatesReqBuilder(Some(Seq(templateId.copy(packageId = packageId))))
  private val reassignmentsReq = updatesReqBuilder(
    transactionTemplateIdsO = None,
    reassignmentsTemplateIdsO = Some(Seq(templateId)),
  )

  private val txByOffsetReq =
    GetUpdateByOffsetRequest(
      offset = offsetLong,
      updateFormat = Some(
        UpdateFormat(
          includeTransactions = Some(
            TransactionFormat(
              eventFormat = Some(
                EventFormat(
                  filtersByParty = Map(party -> Filters(Nil)),
                  filtersForAnyParty = None,
                  verbose = false,
                  filtersByContractId = None,
                )
              ),
              transactionShape = TransactionShape.TRANSACTION_SHAPE_ACS_DELTA,
            )
          ),
          includeReassignments = None,
          includeTopologyEvents = None,
          includeTransactionsAndReassignments = None,
        )
      ),
    )

  private val updateByIdReq =
    GetUpdateByIdRequest(
      updateId = updateId.toHexString,
      updateFormat = Some(
        UpdateFormat(
          includeTransactions = Some(
            TransactionFormat(
              eventFormat = Some(
                EventFormat(
                  filtersByParty = Map(party -> Filters(Nil)),
                  filtersForAnyParty = None,
                  verbose = false,
                  filtersByContractId = None,
                )
              ),
              transactionShape = TransactionShape.TRANSACTION_SHAPE_ACS_DELTA,
            )
          ),
          includeReassignments = None,
          includeTopologyEvents = None,
          includeTransactionsAndReassignments = None,
        )
      ),
    )

  "UpdateRequestValidation" when {

    "validating regular requests" should {

      "accept simple requests" in {
        inside(
          UpdateServiceRequestValidator.validate(txReq.withReadAsAnyParty, ledgerEnd)
        ) { case Right(req) =>
          req.startExclusive shouldBe None
          req.endInclusive shouldBe offset
          val filtersByParty =
            req.updateFormat.includeTransactions
              .map(_.eventFormat.asTemplateParty.filter.filtersByParty)
              .value
          filtersByParty should have size 1
          hasExpectedFilters(req)
          req.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.verbose shouldEqual verbose
        }

      }

      "accept simple requests for reassignments" in {
        inside(
          UpdateServiceRequestValidator.validate(
            reassignmentsReq.withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          req.startExclusive shouldBe None
          req.endInclusive shouldBe offset
          val filtersByParty =
            req.updateFormat.includeReassignments.value.asTemplateParty.filter.filtersByParty
          filtersByParty should have size 1
          req.updateFormat.includeReassignments.value.asTemplateParty.verbose shouldEqual verbose
        }

      }

      "include no reassignments if include_transactions_and_reassignments is not set" in {
        inside(
          UpdateServiceRequestValidator.validate(txReq.withReadAsAnyParty, ledgerEnd)
        ) { case Right(req) =>
          req.updateFormat.includeReassignments shouldBe None
        }
      }

      "include transactions and reassignments if include_transactions_and_reassignments is set" in {
        val transactionFormat = txReq.updateFormat.value.includeTransactions.value
        inside(
          UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.optionalIncludeTransactions := None,
                _.updateFormat.includeTransactionsAndReassignments := transactionFormat,
              )
              .withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          inside(
            UpdateServiceRequestValidator.validate(txReq.withReadAsAnyParty, ledgerEnd)
          ) { case Right(reqWithTransactionsOnly) =>
            req.updateFormat.includeTransactions shouldBe
              reqWithTransactionsOnly.updateFormat.includeTransactions
          }
          req.updateFormat.includeReassignments shouldBe Some(
            req.updateFormat.includeTransactions.value.eventFormat
          )
        }
      }

      "return the correct error if include_transactions_and_reassignments and include_reassignments are set" in {
        val transactionFormat = txReq.updateFormat.value.includeTransactions.value
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            updatesReqBuilder(
              transactionTemplateIdsO = None,
              reassignmentsTemplateIdsO = Some(Seq(templateId)),
            ).update(_.updateFormat.includeTransactionsAndReassignments := transactionFormat)
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "INVALID_ARGUMENT(8,0): The submitted request has invalid arguments: include_transactions_and_reassignments and include_reassignments cannot both be set",
          metadata = Map.empty,
        )
      }

      "return the correct error if include_transactions_and_reassignments and include_transactions are set" in {
        val transactionFormat = txReq.updateFormat.value.includeTransactions.value
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(_.updateFormat.includeTransactionsAndReassignments := transactionFormat)
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "INVALID_ARGUMENT(8,0): The submitted request has invalid arguments: include_transactions_and_reassignments and include_transactions cannot both be set",
          metadata = Map.empty,
        )
      }

      "return the correct error without filters in the event format of transactions" in {
        mustFailWithoutFilters(
          UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty
              )
              .withReadAsAnyParty,
            ledgerEnd,
          )
        )
      }

      "return the correct error without filters in the event format of reassignments" in {
        mustFailWithoutFilters(
          UpdateServiceRequestValidator.validate(
            reassignmentsReq
              .update(
                _.updateFormat.includeReassignments.filtersByParty := Map.empty
              )
              .withReadAsAnyParty,
            ledgerEnd,
          )
        )
      }

      "return the correct error on empty interfaceId in interfaceFilter" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.eventFormat.filtersByParty.modify(_.map {
                  case (p, f) =>
                    p -> f.update(
                      _.cumulative := Seq(
                        ProtoCumulativeFilter(
                          IdentifierFilter.InterfaceFilter(
                            ProtoInterfaceFilter(
                              interfaceId = None,
                              includeInterfaceView = true,
                              includeCreatedEventBlob = false,
                            )
                          )
                        )
                      )
                    )
                })
              )
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: interfaceId",
          metadata = Map.empty,
        )
      }

      "return the correct error on empty templateId in templateFilter" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.eventFormat.filtersByParty.modify(_.map {
                  case (p, f) =>
                    p -> f.update(
                      _.cumulative := Seq(
                        ProtoCumulativeFilter(
                          IdentifierFilter.TemplateFilter(
                            ProtoTemplateFilter(templateId = None, includeCreatedEventBlob = true)
                          )
                        )
                      )
                    )
                })
              )
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: templateId",
          metadata = Map.empty,
        )
      }

      "return the correct error on unspecified transaction shape" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.transactionShape := TransactionShape.TRANSACTION_SHAPE_UNSPECIFIED
              )
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: transaction_shape",
          metadata = Map.empty,
        )
      }

      "return the correct error on unrecognized transaction shape" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.transactionShape :=
                  TransactionShape.Unrecognized(unrecognizedValue = 4)
              )
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "INVALID_ARGUMENT(8,0): The submitted request has invalid arguments: transaction_shape is defined with invalid value 4",
          metadata = Map.empty,
        )
      }

      "return the correct error on invalid party for topology events" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTopologyEvents.includeParticipantAuthorizationEvents.parties := Seq(
                  "notParseableString@"
                )
              )
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "INVALID_FIELD(8,0): The submitted command has a field with invalid value: Invalid field parties: non " +
              "expected character 0x40 in Daml-LF Party \"notParseableString@\"",
          metadata = Map.empty,
        )
      }

      "return the correct error when begin offset is after ledger end" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withBeginExclusive(ledgerEnd.value.unwrap + 10L).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = OUT_OF_RANGE,
          description =
            s"OFFSET_AFTER_LEDGER_END(12,0): Begin offset (${ledgerEnd.value.unwrap + 10L}) is after ledger end (${ledgerEnd.value.unwrap})",
          metadata = Map.empty,
        )
      }

      "return the correct error when end offset is after ledger end" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withEndInclusive(ledgerEnd.value.unwrap + 10).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = OUT_OF_RANGE,
          description =
            s"OFFSET_AFTER_LEDGER_END(12,0): End offset (${ledgerEnd.value.unwrap + 10L}) is after ledger end (${ledgerEnd.value.unwrap})",
          metadata = Map.empty,
        )
      }

      "return the correct error when begin offset is negative" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withBeginExclusive(-100L).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "NEGATIVE_OFFSET(8,0): Offset -100 in begin_exclusive is a negative integer: " +
              "the offset in begin_exclusive field has to be a non-negative integer (>=0)",
          metadata = Map.empty,
        )
      }

      "return the correct error when end offset is zero" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withEndInclusive(0L).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "NON_POSITIVE_OFFSET(8,0): Offset 0 in end_inclusive is not a positive integer: " +
              "the offset has to be either a positive integer (>0) or not defined at all",
          metadata = Map.empty,
        )
      }

      "return the correct error when end offset is negative" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withEndInclusive(-100L).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "NON_POSITIVE_OFFSET(8,0): Offset -100 in end_inclusive is not a positive integer: " +
              "the offset has to be either a positive integer (>0) or not defined at all",
          metadata = Map.empty,
        )
      }

      "return the correct error when package id is used in filters" in {
        requestMustFailWith(
          request =
            UpdateServiceRequestValidator.validate(txReqWithId.withReadAsAnyParty, ledgerEnd),
          code = INVALID_ARGUMENT,
          description =
            "INVALID_FIELD(8,0): The submitted command has a field with invalid value: Invalid field packageId: Received an identifier with package ID packageId, but expected a package name.",
          metadata = Map.empty,
        )
      }

      "tolerate missing end" in {
        inside(
          UpdateServiceRequestValidator.validate(
            txReq.update(_.optionalEndInclusive := None).withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          req.startExclusive shouldEqual None
          req.endInclusive shouldEqual None
          req.descendingOrder shouldEqual false
          val filtersByParty =
            req.updateFormat.includeTransactions
              .map(_.eventFormat.asTemplateParty.filter.filtersByParty)
              .value
          filtersByParty should have size 1
          hasExpectedFilters(req)
          req.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.verbose shouldEqual verbose
        }
      }

      "tolerate empty filters_inclusive" in {
        inside(
          UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.eventFormat.filtersByParty.modify(_.map {
                  case (p, f) =>
                    p -> f.update(_.cumulative := Seq(ProtoCumulativeFilter.defaultInstance))
                })
              )
              .withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          req.startExclusive shouldEqual None
          req.endInclusive shouldEqual offset
          val filtersByParty =
            req.updateFormat.includeTransactions
              .map(_.eventFormat.asTemplateParty.filter.filtersByParty)
              .value
          filtersByParty should have size 1
          inside(filtersByParty.headOption.value) { case (p, filters) =>
            p shouldEqual party
            filters shouldEqual CumulativeFilter.templateWildcardFilter()
          }
          req.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.verbose shouldEqual verbose
        }
      }

      "tolerate missing filters_inclusive" in {
        inside(
          UpdateServiceRequestValidator.validate(
            txReq
              .update(
                _.updateFormat.includeTransactions.eventFormat.filtersByParty.modify(_.map {
                  case (p, f) =>
                    p -> f.update(_.cumulative := Seq())
                })
              )
              .withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          req.startExclusive shouldEqual None
          req.endInclusive shouldEqual offset
          val filtersByParty =
            req.updateFormat.includeTransactions
              .map(_.eventFormat.asTemplateParty.filter.filtersByParty)
              .value
          filtersByParty should have size 1
          inside(filtersByParty.headOption.value) { case (p, filters) =>
            p shouldEqual party
            filters shouldEqual CumulativeFilter.templateWildcardFilter()
          }
          req.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.verbose shouldEqual verbose
        }
      }

      "tolerate all fields filled out" in {
        inside(UpdateServiceRequestValidator.validate(txReq.withReadAsAnyParty, ledgerEnd)) {
          case Right(req) =>
            req.startExclusive shouldEqual None
            req.endInclusive shouldEqual offset
            hasExpectedFilters(req)
            req.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.verbose shouldEqual verbose
        }
      }

      "current definition populate the right api request" in {
        val result = UpdateServiceRequestValidator.validate(
          updatesReqBuilder(Some(Seq.empty))
            .update(
              _.updateFormat.includeTransactions.eventFormat.filtersByParty :=
                Map(
                  party -> Filters(
                    Seq(
                      ProtoCumulativeFilter(
                        IdentifierFilter.InterfaceFilter(
                          ProtoInterfaceFilter(
                            interfaceId = Some(templateId),
                            includeInterfaceView = true,
                            includeCreatedEventBlob = true,
                          )
                        )
                      )
                    )
                      ++
                        Seq(
                          ProtoCumulativeFilter(
                            IdentifierFilter.TemplateFilter(
                              ProtoTemplateFilter(Some(templateId), includeCreatedEventBlob = true)
                            )
                          )
                        )
                  )
                )
            )
            .withReadAsAnyParty,
          ledgerEnd,
        )
        result.map(
          _.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.filter.filtersByParty
        ) shouldBe Right(
          Map(
            party ->
              CumulativeFilter(
                templateFilters = Set(
                  TemplateFilter(
                    NameTypeConRef.assertFromString(
                      "#somePackageName:includedModule:includedTemplate"
                    ),
                    includeCreatedEventBlob = true,
                  )
                ),
                interfaceFilters = Set(
                  InterfaceFilter(
                    interfaceTypeRef = Ref.NameTypeConRef.assertFromString(
                      "#somePackageName:includedModule:includedTemplate"
                    ),
                    includeView = true,
                    includeCreatedEventBlob = true,
                  )
                ),
                templateWildcardFilter = None,
              )
          )
        )
      }

      "allow request with missing end_offset when descending_order is false" in {
        inside(
          UpdateServiceRequestValidator.validate(
            txReq
              .update(_.optionalEndInclusive := None, _.descendingOrder := false)
              .withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          req.startExclusive shouldEqual None
          req.endInclusive shouldEqual None
          req.descendingOrder shouldEqual false
          val filtersByParty =
            req.updateFormat.includeTransactions
              .map(_.eventFormat.asTemplateParty.filter.filtersByParty)
              .value
          filtersByParty should have size 1
          hasExpectedFilters(req)
          req.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.verbose shouldEqual verbose
        }
      }

      "return correct error when end_offset is zero and descending_order is false" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withEndInclusive(0L).withDescendingOrder(false).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "NON_POSITIVE_OFFSET(8,0): Offset 0 in end_inclusive is not a positive integer: " +
              "the offset has to be either a positive integer (>0) or not defined at all",
          metadata = Map.empty,
        )
      }

      "allow descending_order true when end_offset is present and positive" in {
        inside(
          UpdateServiceRequestValidator.validate(
            txReq.update(_.descendingOrder := true).withReadAsAnyParty,
            ledgerEnd,
          )
        ) { case Right(req) =>
          req.startExclusive shouldBe None
          req.endInclusive shouldBe offset
          req.descendingOrder shouldBe true
          hasExpectedFilters(req)
        }
      }

      "return correct error when end_offset is not present and descending_order is true" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq
              .update(_.optionalEndInclusive := None)
              .update(_.descendingOrder := true)
              .withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "DESCENDING_ORDER_MISSING_END(8,0): end_inclusive is not provided when descending_order is true",
          metadata = Map.empty,
        )
      }

      "return correct error when end_offset is zero and descending_order is true" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            txReq.withEndInclusive(0L).update(_.descendingOrder := true).withReadAsAnyParty,
            ledgerEnd,
          ),
          code = INVALID_ARGUMENT,
          description =
            "NON_POSITIVE_OFFSET(8,0): Offset 0 in end_inclusive is not a positive integer: " +
              "the offset has to be a positive integer (>0)",
          metadata = Map.empty,
        )
      }

    }

    "validating the size limits of the update format" should {
      "reject event formats exceeding the total filters limit across transactions and reassignments" in {
        val maxTotalFilters = 1
        // a template wildcard per event format: each event format is within the limit on its own
        val eventFormat = EventFormat(Map(party -> Filters(Nil)), None, verbose = false, None)
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validate(
            GetUpdatesRequest(
              beginExclusive = 0L,
              endInclusive = Some(offsetLong),
              updateFormat = Some(
                UpdateFormat(
                  includeTransactions = Some(
                    TransactionFormat(
                      Some(eventFormat),
                      TransactionShape.TRANSACTION_SHAPE_ACS_DELTA,
                    )
                  ),
                  includeReassignments = Some(eventFormat),
                  includeTopologyEvents = None,
                  includeTransactionsAndReassignments = None,
                )
              ),
              descendingOrder = false,
            ).withReadAsAnyParty,
            ledgerEnd,
          )(
            noLogging,
            sizeLimitsConfig.copy(eventFormatTotalFiltersSizeLimit =
              PositiveInt.tryCreate(maxTotalFilters)
            ),
          ),
          code = INVALID_ARGUMENT,
          description =
            totalFiltersLimitExceeded(actual = maxTotalFilters + 1, limit = maxTotalFilters),
        )
      }
    }

    "validating transaction by id requests" should {

      "fail on empty updateId" in {
        requestMustFailWith(
          request =
            UpdateServiceRequestValidator.validateUpdateById(updateByIdReq.withUpdateId("")),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: update_id",
          metadata = Map.empty,
        )
      }

      "fail on empty update format" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validateUpdateById(
            updateByIdReq.clearUpdateFormat
          ),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: update_format",
          metadata = Map.empty,
        )
      }

      "return the correct error without filters in the event format of transactions" in {
        mustFailWithoutFilters(
          UpdateServiceRequestValidator.validateUpdateById(
            updateByIdReq.update(
              _.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty
            )
          )
        )
      }

      "return the correct error with contract id filters in the event format of transactions" in {
        mustRejectContractIdFilters(
          UpdateServiceRequestValidator.validateUpdateById(
            updateByIdReq.update(
              _.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty,
              _.updateFormat.includeTransactions.eventFormat.optionalFiltersByContractId := protoContractIdFilter,
            )
          )
        )
      }
    }

    "validating transaction by offset requests" should {

      "fail on zero offset" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validateUpdateByOffset(
            txByOffsetReq.withOffset(0)
          ),
          code = INVALID_ARGUMENT,
          description =
            "NON_POSITIVE_OFFSET(8,0): Offset 0 in offset is not a positive integer: the offset has to be a positive integer (>0)",
          metadata = Map.empty,
        )
      }

      "fail on negative offset" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validateUpdateByOffset(
            txByOffsetReq.withOffset(-21)
          ),
          code = INVALID_ARGUMENT,
          description =
            "NON_POSITIVE_OFFSET(8,0): Offset -21 in offset is not a positive integer: the offset has to be a positive integer (>0)",
          metadata = Map.empty,
        )
      }

      "fail on empty update format" in {
        requestMustFailWith(
          request = UpdateServiceRequestValidator.validateUpdateByOffset(
            txByOffsetReq.clearUpdateFormat
          ),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: update_format",
          metadata = Map.empty,
        )
      }

      "return the correct error without filters in the event format of transactions" in {
        mustFailWithoutFilters(
          UpdateServiceRequestValidator.validateUpdateByOffset(
            txByOffsetReq.update(
              _.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty
            )
          )
        )
      }

      "return the correct error with contract id filters in the event format of transactions" in {
        mustRejectContractIdFilters(
          UpdateServiceRequestValidator.validateUpdateByOffset(
            txByOffsetReq.update(
              _.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty,
              _.updateFormat.includeTransactions.eventFormat.optionalFiltersByContractId := protoContractIdFilter,
            )
          )
        )
      }

    }

    "validating transaction by hash requests" should {
      val maxTransactionHashBytes = 32
      val sizeLimitsConfigWithLimits = sizeLimitsConfig.copy(
        publicLapiSizeConfig = sizeLimitsConfig.publicLapiSizeConfig.copy(
          getUpdateByHashRequest = GetUpdateByHashRequestSizeConfig(
            transactionHashSizeLimit = PositiveInt.tryCreate(maxTransactionHashBytes)
          )
        )
      )

      def validateUpdateByHash(hashSize: Int) =
        UpdateServiceRequestValidator.validateUpdateByHash(
          GetUpdateByHashRequest(
            transactionHash = bytes(hashSize),
            updateFormat = updateByIdReq.updateFormat,
          )
        )(noLogging, sizeLimitsConfigWithLimits)

      byteSizeLimit("transaction_hash", limit = maxTransactionHashBytes)(validateUpdateByHash)

      "return the correct error with contract id filters in the event format of transactions" in {
        mustRejectContractIdFilters(
          UpdateServiceRequestValidator.validateUpdateByHash(
            GetUpdateByHashRequest(
              transactionHash = bytes(maxTransactionHashBytes),
              updateFormat = updateByIdReq.updateFormat,
            ).update(
              _.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty,
              _.updateFormat.includeTransactions.eventFormat.optionalFiltersByContractId := protoContractIdFilter,
            )
          )(noLogging, sizeLimitsConfigWithLimits)
        )
      }
    }
  }

  "UpdateServiceRequestValidator.validateUpdatesPageRequest" should {
    val participant = Ref.ParticipantId.assertFromString("participant")

    val invalidPageTokenErrorPrefix =
      "INVALID_UPDATES_PAGE_TOKEN(8,0): The submitted command contains an invalid page token. Tokens " +
        "used in GetUpdatesPage requests must be taken from a valid GetUpdatesPageResponse and used with " +
        "the same EventFormat settings, the same begin and end with the same Canton participant running " +
        "the same Canton version. "
    val differentVersionError =
      invalidPageTokenErrorPrefix + "Next page token was generated by a different Canton version"
    val differentParticipantError =
      invalidPageTokenErrorPrefix + "Next page token was obtained from an other participant node"
    val differentRequestError =
      invalidPageTokenErrorPrefix + "Next page token was obtained with different request parameters"

    /** Update format hash as calculated by Version = 1 (which did not include the
      * includeTransactionsAndReassignments field)
      */
    def hashUpdateFormatV1[T <: HashBuilder](hashBuilder: T)(updateFormat: UpdateFormat): T =
      hashBuilder
        .addOptional(updateFormat.includeReassignments, UpdateFormatHashUtils.hashEventFormat)
        .addOptional(updateFormat.includeTopologyEvents, UpdateFormatHashUtils.hashTopologyFormat)
        .addOptional(updateFormat.includeTransactions, UpdateFormatHashUtils.hashTransactionFormat)

    /** Request checksum as calculated by Version = 1 */
    def requestChecksumV1(request: GetUpdatesPageRequest): ByteString =
      PageTokenUtils.toChecksum(
        Hash
          .build(HashPurpose.UpdatesPageToken, HashAlgorithm.Sha256)
          .addOptional(request.beginOffsetExclusive, _.addLong)
          .addOptional(request.endOffsetInclusive, _.addLong)
          .addOptional(request.maxPageSize, _.addInt)
          .addOptional(request.updateFormat, hashUpdateFormatV1)
          .addBool(request.descendingOrder)
          .finish()
      )

    /** Page token as encoded by Version = 1 */
    def encodeV1(
        request: GetUpdatesPageRequest,
        lowestPageOffsetExclusive: Long,
        highestPageOffsetInclusive: Long,
        participantId: Ref.ParticipantId,
    ): UpdatesPageToken =
      UpdatesPageToken(
        lowestPageOffsetExclusive = lowestPageOffsetExclusive,
        highestPageOffsetInclusive = highestPageOffsetInclusive,
        version = 1,
        participantIdChecksum = com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
          .participantChecksum(participantId),
        requestChecksum = requestChecksumV1(request),
      )

    def requestWithMatchingToken(
        beginOffsetExclusive: Option[Long],
        endOffsetInclusive: Option[Long],
        maxPageSize: Option[Int],
        updateFormat: Option[UpdateFormat],
        descendingOrder: Boolean,
        tokenLowestOffsetExclusive: Long = 5,
        tokenHighestOffsetExclusive: Long = 10,
    ): (GetUpdatesPageRequest, UpdatesPageToken) = {
      val request = GetUpdatesPageRequest(
        beginOffsetExclusive = beginOffsetExclusive,
        endOffsetInclusive = endOffsetInclusive,
        maxPageSize = maxPageSize,
        updateFormat = updateFormat,
        descendingOrder = descendingOrder,
        pageToken = None,
      )
      val participantChecksum = com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
        .participantChecksum(participant)
      val requestChecksum = com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
        .requestChecksum(request)
      val token = UpdatesPageToken(
        lowestPageOffsetExclusive = tokenLowestOffsetExclusive,
        highestPageOffsetInclusive = tokenHighestOffsetExclusive,
        version = com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken.Version,
        participantIdChecksum = participantChecksum,
        requestChecksum = requestChecksum,
      )
      (request, token)
    }

    "accept request with matching page token" in {
      val (request, token) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request
          .update(
            _.pageToken := token.toByteString
          )
          .withReadAsAnyParty,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )

      result.isRight shouldBe true
    }

    "return the correct error without filters in the event format of transactions" in {
      mustFailWithoutFilters(
        UpdateServiceRequestValidator.validateUpdatesPageRequest(
          req = GetUpdatesPageRequest(
            beginOffsetExclusive = None,
            endOffsetInclusive = None,
            maxPageSize = None,
            updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
            descendingOrder = false,
            pageToken = None,
          ).update(_.updateFormat.includeTransactions.eventFormat.filtersByParty := Map.empty)
            .withReadAsAnyParty,
          ledgerEnd = Some(Offset.tryFromLong(100L)),
          participantId = participant,
          updateServiceConfig = UpdateServiceConfig(),
        )
      )
    }

    {
      val (request, token) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val tokenBytes = token.toByteString

      val sizeLimitsConfigWithPageTokenLimit =
        sizeLimitsConfig.copy(
          publicLapiSizeConfig = sizeLimitsConfig.publicLapiSizeConfig.copy(
            getUpdatesPageRequest = GetUpdatesPageRequestSizeConfig(
              pageTokenSizeLimit = PositiveInt.tryCreate(tokenBytes.size())
            )
          )
        )

      byteSizeLimit("page_token", limit = tokenBytes.size())(numberOfBytes =>
        UpdateServiceRequestValidator.validateUpdatesPageRequest(
          req = request
            .update(
              _.pageToken := tokenBytes.concat(bytes(numberOfBytes - tokenBytes.size()))
            )
            .withReadAsAnyParty,
          ledgerEnd = Some(Offset.tryFromLong(100L)),
          participantId = participant,
          updateServiceConfig = UpdateServiceConfig(),
        )(noLogging, sizeLimitsConfigWithPageTokenLimit)
      )
    }

    "reject request with pager token that cannot be parsed" in {
      val (request, _) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request
          .update(
            _.pageToken := ByteString.copyFrom(Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, 10))
          )
          .withReadAsAnyParty,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )
      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        "INVALID_FIELD(8,0): The submitted command has a field with invalid value: Invalid field page_token: Invalid page token for GetUpdatesPageRequest",
        Map.empty,
      )
    }

    "reject request with wrong version of page token" in {
      val (requestInitial, tokenInitial) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val request = requestInitial
        .update(_.pageToken := tokenInitial.update(_.version := 1024).toByteString)
        .withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )
      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        differentVersionError,
        Map.empty,
      )
    }

    "reject request with wrong participant checksum" in {
      val participant = Ref.ParticipantId.assertFromString("participant")
      val (requestInitial, tokenInitial) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val token = tokenInitial.update(
        _.participantIdChecksum := com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
          .participantChecksum(Ref.ParticipantId.assertFromString("otherparticipant"))
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )
      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        differentParticipantError,
        Map.empty,
      )
    }

    "reject request with wrong request checksum" in {
      val (requestInitial, _) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val (_, token) = requestWithMatchingToken(
        beginOffsetExclusive = Some(0),
        endOffsetInclusive = Some(200),
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )
      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        differentRequestError,
        Map.empty,
      )
    }

    "reject request with page token obtained with a different include_transactions_and_reassignments field" in {
      val updateFormat = buildUpdateFormat(Some(Seq(templateId)), None)
      val updateFormatWithReassignments =
        updateFormat.map(uf =>
          uf.copy(
            includeTransactions = None,
            includeTransactionsAndReassignments = uf.includeTransactions,
          )
        )
      val (requestInitial, _) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = updateFormatWithReassignments,
        descendingOrder = false,
      )
      val (_, token) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = updateFormat,
        descendingOrder = false,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )
      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        differentRequestError,
        Map.empty,
      )
    }

    "reject request with page token issued with a previous token version" in {
      val (requestInitial, _) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val previousVersionToken = encodeV1(
        requestInitial,
        lowestPageOffsetExclusive = 5L,
        highestPageOffsetInclusive = 10L,
        participant,
      )
      val request =
        requestInitial.update(_.pageToken := previousVersionToken.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )
      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        differentVersionError,
        Map.empty,
      )
    }

    "reject request with strict upper bound exceeding ledger end" in {
      val (requestInitial, token) = requestWithMatchingToken(
        beginOffsetExclusive = None,
        endOffsetInclusive = Some(200L),
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )

      requestMustFailWith(
        result,
        code = OUT_OF_RANGE,
        "OFFSET_AFTER_LEDGER_END(12,0): endOffsetInclusive offset (200) is after ledger end (100)",
        Map.empty,
      )
    }

    "reject request with lower bound exceeding ledger end" in {
      val (requestInitial, token) = requestWithMatchingToken(
        beginOffsetExclusive = Some(200L),
        endOffsetInclusive = None,
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )

      requestMustFailWith(
        result,
        code = OUT_OF_RANGE,
        "OFFSET_AFTER_LEDGER_END(12,0): beginOffsetExclusive offset (200) is after ledger end (100)",
        Map.empty,
      )
    }

    "reject request with begin larger than end" in {
      val (requestInitial, token) = requestWithMatchingToken(
        beginOffsetExclusive = Some(50L),
        endOffsetInclusive = Some(10L),
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      val result = UpdateServiceRequestValidator.validateUpdatesPageRequest(
        req = request,
        ledgerEnd = Some(Offset.tryFromLong(100L)),
        participantId = participant,
        updateServiceConfig = UpdateServiceConfig(),
      )

      requestMustFailWith(
        result,
        code = INVALID_ARGUMENT,
        "INVALID_ARGUMENT(8,0): The submitted request has invalid arguments: beginOffsetExclusive is after endOffsetInclusive",
        Map.empty,
      )
    }

    "generate validated output without continueStreamFromIncl for request without page token" in {
      val request = GetUpdatesPageRequest(
        beginOffsetExclusive = Some(0L),
        endOffsetInclusive = Some(20L),
        maxPageSize = None,
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
        pageToken = None,
      ).withReadAsAnyParty

      inside(
        UpdateServiceRequestValidator.validateUpdatesPageRequest(
          req = request,
          ledgerEnd = Some(Offset.tryFromLong(100L)),
          participantId = participant,
          updateServiceConfig = UpdateServiceConfig(),
        )
      ) { case Right(validated) =>
        validated.startExclusive shouldBe Some(None)
        validated.endInclusive shouldBe Some(Offset.tryFromLong(20L))
        validated.continueStreamFromIncl shouldBe None
        validated.maxPageSize shouldBe UpdateServiceConfig().defaultUpdatesPageSize.value
        validated.descendingOrder shouldBe false
        validated.requestChecksum shouldBe com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
          .requestChecksum(request.request)
        validated.participantChecksum shouldBe com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
          .participantChecksum(participant)
        validated.updateFormat.includeTransactions.value.eventFormat.asTemplateParty.filter.filtersByParty should have size 1
      }
    }

    "generate validated output for ascending request with page token and max page size" in {
      val (requestInitial, token) = requestWithMatchingToken(
        beginOffsetExclusive = Some(3L),
        endOffsetInclusive = Some(20L),
        maxPageSize = Some(17),
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = false,
        tokenLowestOffsetExclusive = 5L,
        tokenHighestOffsetExclusive = 10L,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      inside(
        UpdateServiceRequestValidator.validateUpdatesPageRequest(
          req = request,
          ledgerEnd = Some(Offset.tryFromLong(100L)),
          participantId = participant,
          updateServiceConfig = UpdateServiceConfig(),
        )
      ) { case Right(validated) =>
        validated.startExclusive shouldBe Some(Some(Offset.tryFromLong(3L)))
        validated.endInclusive shouldBe Some(Offset.tryFromLong(20L))
        validated.continueStreamFromIncl shouldBe Some(Offset.tryFromLong(11L))
        validated.maxPageSize shouldBe 17
        validated.descendingOrder shouldBe false
        validated.requestChecksum shouldBe token.requestChecksum
        validated.participantChecksum shouldBe token.participantIdChecksum
      }
    }

    "generate validated output for descending request with page token" in {
      val (requestInitial, token) = requestWithMatchingToken(
        beginOffsetExclusive = Some(3L),
        endOffsetInclusive = Some(20L),
        maxPageSize = Some(17),
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), None),
        descendingOrder = true,
        tokenLowestOffsetExclusive = 5L,
        tokenHighestOffsetExclusive = 10L,
      )
      val request =
        requestInitial.update(_.pageToken := token.toByteString).withReadAsAnyParty

      inside(
        UpdateServiceRequestValidator.validateUpdatesPageRequest(
          req = request,
          ledgerEnd = Some(Offset.tryFromLong(100L)),
          participantId = participant,
          updateServiceConfig = UpdateServiceConfig(),
        )
      ) { case Right(validated) =>
        validated.startExclusive shouldBe Some(Some(Offset.tryFromLong(3L)))
        validated.endInclusive shouldBe Some(Offset.tryFromLong(20L))
        validated.continueStreamFromIncl shouldBe Some(Offset.tryFromLong(5L))
        validated.maxPageSize shouldBe 17
        validated.descendingOrder shouldBe true
        validated.requestChecksum shouldBe token.requestChecksum
        validated.participantChecksum shouldBe token.participantIdChecksum
      }
    }

    "calculate the same checksum all the time" in {
      val request = GetUpdatesPageRequest(
        beginOffsetExclusive = Some(3L),
        endOffsetInclusive = Some(20L),
        maxPageSize = Some(17),
        updateFormat = buildUpdateFormat(Some(Seq(templateId)), Some(Seq(templateId))),
        descendingOrder = true,
        pageToken = None,
      )
      com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
        .requestChecksum(request) should equal(
        ByteString.copyFrom(Array[Byte](-63, -67, 35, 85))
      )

      val requestWithContractIdFilters = request.update(
        _.updateFormat.includeTransactions.eventFormat.optionalFiltersByContractId := protoContractIdFilter
      )
      com.digitalasset.canton.ledger.api.messages.update.UpdatesPageToken
        .requestChecksum(requestWithContractIdFilters) should equal(
        ByteString.copyFrom(Array[Byte](-19, -72, 106, -1))
      )
    }

  }
}

object UpdateServiceRequestValidatorTest {
  implicit class RequestWithReadAsPartyOps[R](val request: R) extends AnyVal {
    def withReadAsAnyParty = RequestWithReadAsParty(request, None)
  }
}
