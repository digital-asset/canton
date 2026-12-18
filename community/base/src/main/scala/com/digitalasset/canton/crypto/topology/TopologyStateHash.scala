// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.topology

import com.digitalasset.canton.crypto.HashAlgorithm.Sha256
import com.digitalasset.canton.crypto.{Hash, HashBuilder, HashPurpose}
import com.digitalasset.canton.discard.Implicits.*
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
import com.digitalasset.canton.topology.store.StoredTopologyTransaction.GenericStoredTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyTransaction.TxHash
import com.digitalasset.canton.version.ProtocolVersion

object TopologyStateHash {
  def build(): Builder =
    new Builder(Hash.build(HashPurpose.InitialTopologyStateConsistency, Sha256))

  /** We do not use [[com.digitalasset.canton.crypto.HashBuilder]] since it is single-use only, but
    * we cache and reuse computation in this class in
    * [[com.digitalasset.canton.topology.store.db.DbTopologyStore]].
    */
  class Builder private[TopologyStateHash] (builder: HashBuilder) {
    def addHash(txHash: TxHash): this.type = {
      // No length prefix: hashes have a fixed size, and the legacy (non-extended) hash format
      // must stay byte-compatible with sequencers that predate the extended hash.
      builder.addWithoutLengthPrefix(txHash.hash.getCryptographicEvidence).discard
      this
    }

    def addTxData(
        sequenced: SequencedTime,
        validFrom: EffectiveTime,
        validUntil: Option[EffectiveTime],
        isRejected: Boolean,
        isProposal: Boolean,
        txHash: TxHash,
        hashOfSignatures: Hash,
    ): this.type = {
      builder
        .addLong(sequenced.value.toMicros)
        .addLong(validFrom.value.toMicros)
        .addOptional(validUntil.map(_.value.toMicros), _.addLong)
        .addBool(isRejected)
        .addBool(isProposal)
        .addByteString(txHash.hash.getCryptographicEvidence)
        .addByteString(hashOfSignatures.getCryptographicEvidence)
        .discard
      this
    }

    def addTransaction(
        storedTx: GenericStoredTopologyTransaction,
        protocolVersion: ProtocolVersion,
    ): this.type =
      addTxData(
        storedTx.sequenced,
        storedTx.validFrom,
        storedTx.validUntil,
        storedTx.rejectionReason.nonEmpty,
        storedTx.transaction.isProposal,
        storedTx.hash,
        storedTx.transaction.hashOfSignatures(protocolVersion),
      )

    /** Returns the resulting hash. Can be called only once. */
    def finish(): Hash = builder.finish()
  }
}
