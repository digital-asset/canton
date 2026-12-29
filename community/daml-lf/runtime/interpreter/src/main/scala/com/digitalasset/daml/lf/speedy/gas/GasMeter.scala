// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package speedy
package gas

import com.digitalasset.daml.lf.speedy.CostModel.Cost

/** Gas consumed so far. A value class, so a `var` of this type is a plain `Long` and charging
  * allocates nothing.
  */
private[lf] final class GasMeter(val total: Long) extends AnyVal {

  def charge(cost: Cost): GasMeter = new GasMeter(total + cost)
}

private[lf] object GasMeter {

  val Empty: GasMeter = new GasMeter(0L)
}
