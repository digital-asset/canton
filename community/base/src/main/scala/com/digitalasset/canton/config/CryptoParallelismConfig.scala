// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import com.digitalasset.canton.config.RequireTypes.{PositiveInt, PositiveNumeric}

/** Configuration for crypto-related parallelism settings.
  *
  * @param signatureVerificationParallelism
  *   Maximum number of signature verification tasks to run in parallel per signed payload (when
  *   multiple signatures are provided). Despite its name, it also bounds topology signing: the keys
  *   that sign one topology transaction, and the topology transactions that one sign request
  *   processes at once.
  * @param encryptionParallelism
  *   Maximum number of encryption or decryption tasks that one operation runs in parallel (not a
  *   node-wide limit).
  */
final case class CryptoParallelismConfig(
    // TODO(#39268): rename, as this setting also bounds signing; the key is released, so the rename
    // needs a deprecation.
    signatureVerificationParallelism: PositiveInt =
      CryptoParallelismConfig.defaultSignatureVerificationParallelism,
    encryptionParallelism: PositiveInt = CryptoParallelismConfig.defaultEncryptionParallelism,
)

object CryptoParallelismConfig {
  val defaultSignatureVerificationParallelism: PositiveInt = PositiveNumeric.tryCreate(10)
  val defaultEncryptionParallelism: PositiveInt = PositiveNumeric.tryCreate(10)
}
