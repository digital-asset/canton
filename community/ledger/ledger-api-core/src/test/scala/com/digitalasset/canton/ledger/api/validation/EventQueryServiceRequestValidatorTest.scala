// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.validation

import com.daml.ledger.api.v2.event_query_service
import com.daml.ledger.api.v2.transaction_filter.CumulativeFilter.IdentifierFilter
import com.daml.ledger.api.v2.transaction_filter.{Filters, WildcardFilter}
import com.digitalasset.canton.ledger.api.messages.event
import com.digitalasset.canton.ledger.api.{
  CumulativeFilter,
  EventFormat,
  TemplatePartyFilter,
  TemplateWildcardFilter,
}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NoLogging}
import io.grpc.Status.Code.*
import org.mockito.MockitoSugar
import org.scalatest.wordspec.AnyWordSpec

class EventQueryServiceRequestValidatorTest
    extends AnyWordSpec
    with ValidatorTestUtils
    with MockitoSugar {

  private implicit val noLogging: ErrorLoggingContext = NoLogging

  "EventQueryServiceRequestValidator" when {

    val someProtoEventFormat = com.daml.ledger.api.v2.transaction_filter.EventFormat(
      filtersByParty = Map(
        party -> Filters(
          Seq(
            com.daml.ledger.api.v2.transaction_filter.CumulativeFilter(
              IdentifierFilter.WildcardFilter(WildcardFilter(true))
            )
          )
        )
      ),
      filtersForAnyParty = None,
      verbose = false,
      filtersByContractId = None,
    )

    "validating event by contract id requests" should {

      val expected = event.GetEventsByContractIdRequest(
        contractId = contractId,
        eventFormat = EventFormat(
          filter = TemplatePartyFilter(
            filtersByParty = Map(
              party -> CumulativeFilter(
                templateFilters = Set.empty,
                interfaceFilters = Set.empty,
                templateWildcardFilter =
                  Some(TemplateWildcardFilter(includeCreatedEventBlob = true)),
              )
            ),
            filtersForAnyParty = None,
          ),
          verbose = false,
        ),
      )

      val req = event_query_service.GetEventsByContractIdRequest(
        contractId.coid,
        Some(someProtoEventFormat),
      )

      "pass on valid input" in {
        EventQueryServiceRequestValidator.validateEventsByContractId(req) shouldBe Right(expected)
      }

      "fail on empty contractId" in {
        requestMustFailWith(
          request =
            EventQueryServiceRequestValidator.validateEventsByContractId(req.withContractId("")),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: contract_id",
          metadata = Map.empty,
        )
      }

      "fail on empty event format" in {
        requestMustFailWith(
          request = EventQueryServiceRequestValidator.validateEventsByContractId(
            req.clearEventFormat
          ),
          code = INVALID_ARGUMENT,
          description =
            "MISSING_FIELD(8,0): The submitted command is missing a mandatory field: event_format",
          metadata = Map.empty,
        )
      }

      "fail on event format without filters" in {
        mustFailWithoutFilters(
          EventQueryServiceRequestValidator.validateEventsByContractId(
            req.update(_.eventFormat.filtersByParty := Map.empty)
          )
        )
      }

      "reject event format with contract id filters" in {
        mustRejectContractIdFilters(
          EventQueryServiceRequestValidator.validateEventsByContractId(
            req.update(
              _.eventFormat.filtersByParty := Map.empty,
              _.eventFormat.optionalFiltersByContractId := protoContractIdFilter,
            )
          )
        )
      }
    }
  }
}
