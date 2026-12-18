// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.resources

import scala.util.control.NoStackTrace

object ProgramResource {

  trait StartupException extends NoStackTrace {
    self: Exception =>
  }

}
