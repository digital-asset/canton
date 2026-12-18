// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.error

import com.digitalasset.base.error.ErrorCode
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}

trait TransactionError extends CantonBaseError {

  // Determines the value of the `definite_answer` key in the error details
  def definiteAnswer: Boolean = false

  /** Parameter has no effect at the moment, as submission ranks are not supported. Setting to false
    * for the time being.
    */
  final override def definiteAnswerO: Option[Boolean] = Some(definiteAnswer)
}

trait TransactionErrorPrettyPrinting extends TransactionError with PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[TransactionErrorPrettyPrinting] =
    TransactionErrorPrettyPrinting
}

object TransactionErrorPrettyPrinting
    extends PrettyPrintingCompanion[TransactionErrorPrettyPrinting] {
  override protected val pretty: Pretty[TransactionErrorPrettyPrinting] =
    prettyOfString(error =>
      error.code.toMsg(
        error.cause,
        correlationId = None,
        limit = None,
      ) + "; " + ErrorLoggingContext.formatContextAsString(
        error.context
      )
    )
}

/** Transaction errors are derived from BaseCantonError and need to be logged explicitly */
abstract class TransactionErrorImpl(
    override val cause: String,
    override val throwableO: Option[Throwable] = None,
    override val definiteAnswer: Boolean = false,
)(implicit override val code: ErrorCode)
    extends TransactionError

trait TransactionParentError[T <: TransactionError]
    extends TransactionError
    with ParentCantonError[T]
