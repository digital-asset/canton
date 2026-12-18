// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package data

import scala.annotation.tailrec

// Trampolines for stack-safety
@deprecated("Use cats.Eval instead, see #37876", since = "3.8")
private[lf] object Trampoline {

  @deprecated("Use cats.Eval instead, see #37876", since = "3.8")
  private[lf] sealed trait Trampoline[A] {

    @tailrec
    final def bounce: A = this match {
      case Land(a) => a
      case Bounce(continue) => continue().bounce
    }

  }

  final case class Land[A](a: A) extends Trampoline[A]
  final case class Bounce[A](func: () => Trampoline[A]) extends Trampoline[A]

}
