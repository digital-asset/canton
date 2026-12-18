// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client

import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.sequencing.client.SubscriptionCloseReason.SubscriptionError

sealed trait TestSubscriptionError
    extends SubscriptionError
    with Product
    with Serializable
    with PrettyPrintingFromCompanion
object TestSubscriptionError {
  case object RetryableError extends TestSubscriptionError {
    override def prettyCompanion: PrettyPrintingCompanion[RetryableError.type] =
      RetryableErrorPrettyPrintingCompanion
  }
  private object RetryableErrorPrettyPrintingCompanion
      extends PrettyPrintingCompanion[RetryableError.type] {
    override protected val pretty: Pretty[RetryableError.type] = prettyOfObject[RetryableError.type]
  }

  case object UnretryableError extends TestSubscriptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnretryableError.type] =
      UnretryableErrorPrettyPrintingCompanion
  }
  private object UnretryableErrorPrettyPrintingCompanion
      extends PrettyPrintingCompanion[UnretryableError.type] {
    override protected val pretty: Pretty[UnretryableError.type] =
      prettyOfObject[UnretryableError.type]
  }

  case object RetryableExn extends Exception
  case object FatalExn extends Exception
}
