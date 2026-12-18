// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.participant.state.index

import com.daml.ledger.api.v2.event_query_service.GetEventsByContractIdResponse
import com.digitalasset.canton.ledger.api.{EventFormat, TemplatePartyFilter}
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.daml.lf.value.Value.ContractId

import scala.concurrent.Future

/** Serves as a backend to implement
  * [[com.daml.ledger.api.v2.event_query_service.EventQueryServiceGrpc.EventQueryService]]
  */
trait IndexEventQueryService extends LedgerEndService {

  def getEventsByContractId(
      contractId: ContractId,
      eventFormat: EventFormat[TemplatePartyFilter],
  )(implicit loggingContext: LoggingContextWithTrace): Future[GetEventsByContractIdResponse]
}
