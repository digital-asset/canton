// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.kms.driver.api.v1

/** An exception that must be thrown by the KMS driver from `decryptAsymmetric` if the KMS
  * positively reports that the given ciphertext is invalid, e.g., because it is malformed or was
  * not encrypted for the key.
  *
  * It must not be used for failures that depend on the KMS or its configuration, such as outages,
  * throttling, missing permissions, disabled keys, or unsupported algorithms: for those, throw a
  * [[KmsDriverException]] instead. Canton treats a failure of the former kind as a defect of the
  * message that all nodes agree on, whereas it treats the latter as a local failure of the node.
  *
  * This failure is never retried.
  *
  * @param exception
  *   The underlying exception of the KMS that lead to the failure.
  */
final case class KmsDriverInvalidCiphertextException(exception: Throwable)
    extends RuntimeException(
      s"KMS Driver rejected the ciphertext as invalid: ${exception.getMessage}",
      exception,
    )
