// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import com.digitalasset.canton.version.ProtoVersion

/** Mixin for deserialization-only versioning trait companion objects that dispatch deserialization
  * to the concrete message companions but never serialize.
  */
trait DeserializingOnlyCompanion {

  /** Serializer to use in the versioning table of a deserialization-only companion object: always
    * fails which indicates a bug.
    */
  protected def serializationNotSupported[Message, Proto](protoVersion: ProtoVersion)(
      message: Message
  ): Proto =
    throw new IllegalStateException(
      s"Deserialization-only ${this.getClass.getSimpleName} companion object cannot " +
        s"serialize $message to protobuf version $protoVersion. " +
        "This is likely a bug."
    )
}
