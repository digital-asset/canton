// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.validation

import com.daml.ledger.api.v2.event_query_service.GetEventsByContractIdRequest
import com.digitalasset.canton.ledger.api.messages.event
import com.digitalasset.canton.ledger.api.validation.FormatValidator.RejectContractIdFilters
import com.digitalasset.canton.logging.ErrorLoggingContext
import io.grpc.StatusRuntimeException

object EventQueryServiceRequestValidator {
  type Result[X] = Either[StatusRuntimeException, X]

  import FieldValidator.*
  import ValidationErrors.*

  def validateEventsByContractId(
      req: GetEventsByContractIdRequest
  )(implicit
      errorLoggingContext: ErrorLoggingContext,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): Result[event.GetEventsByContractIdRequest] =
    for {
      contractId <- requireContractId(req.contractId, "contract_id")
      eventFormat <- req.eventFormat match {
        case None =>
          Left(missingField("event_format"))
        case Some(protoEventFormat) =>
          FormatValidator
            .validate(protoEventFormat, RejectContractIdFilters)
      }
    } yield {
      event.GetEventsByContractIdRequest(contractId, eventFormat)
    }
}
