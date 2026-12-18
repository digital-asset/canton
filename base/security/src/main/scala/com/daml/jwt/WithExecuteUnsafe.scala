// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.jwt

import com.auth0.jwt.exceptions.{
  AlgorithmMismatchException,
  SignatureVerificationException,
  TokenExpiredException,
}
import org.slf4j.LoggerFactory

import scala.util.Try

trait WithExecuteUnsafe {

  def executeUnsafe[T](f: => T, symbol: Symbol): Either[Error, T] =
    Try(f).toEither.left.map { e =>
      WithExecuteUnsafe.logger.debug(
        s"${symbol.name} failed with: ${e.getClass.getName}"
      )
      Error(symbol, WithExecuteUnsafe.sanitizedMessage(e))
    }
}

object WithExecuteUnsafe {
  val SanitizedMessage: String = "operation failed"
  val TokenExpiredMessage: String = "token has expired"
  val InvalidSignatureMessage: String = "token signature is invalid"
  val AlgorithmMismatchMessage: String = "token algorithm does not match the expected algorithm"

  private val logger = LoggerFactory.getLogger(classOf[WithExecuteUnsafe])

  // Never expose raw third-party messages: map well-known failures to static messages we control
  private def sanitizedMessage(e: Throwable): String = e match {
    case _: TokenExpiredException => TokenExpiredMessage
    case _: SignatureVerificationException => InvalidSignatureMessage
    case _: AlgorithmMismatchException => AlgorithmMismatchMessage
    case _ => SanitizedMessage
  }
}
