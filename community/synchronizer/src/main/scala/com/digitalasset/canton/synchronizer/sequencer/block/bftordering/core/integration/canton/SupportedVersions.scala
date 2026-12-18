// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton

import com.digitalasset.canton.version.ProtoVersion

object SupportedVersions {
  // Each protobuf data version can work with multiple Canton protocol versions; the set of consecutive Canton
  //  protocol versions that use the same protobuf data version are designated via a representative
  //  Canton protocol version.
  val ProtoData30: ProtoVersion = ProtoVersion(30)
  val ProtoData31: ProtoVersion = ProtoVersion(31)
}
