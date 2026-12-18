// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

/** Placeholder signatures for tests. These are not valid signatures and must never be used in
  * production code, where they would be rejected by signature verification.
  */
object TestSignatures {

  val noSignature: Signature =
    Signature.create(
      SignatureFormat.Symbolic,
      ByteString.EMPTY,
      Fingerprint.tryFromString("no-fingerprint"),
      None,
    )

  val noSignatures: NonEmpty[Seq[Signature]] = NonEmpty(Seq, noSignature)
}
