// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.crypto.topology.TopologyStateHash
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
import com.digitalasset.canton.topology.transaction.TopologyTransaction.TxHash
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AnyWordSpec

import java.nio.ByteBuffer
import java.security.MessageDigest

class TopologyStateHashTest extends AnyWordSpec with BaseTest {

  private def txHash(i: Int): TxHash =
    TxHash(
      Hash.digest(
        HashPurpose.TestHashPurpose,
        ByteString.copyFromUtf8(s"tx$i"),
        HashAlgorithm.Sha256,
      )
    )

  private def mkHashOfSignatures(num: Int): Hash = Hash.digest(
    HashPurpose.TopologyTransactionSignature,
    ByteString.copyFromUtf8(List.tabulate(num)(i => s"signature-$i").mkString),
    HashAlgorithm.Sha256,
  )

  private val h1 = txHash(1)
  private val h2 = txHash(2)
  private val t1 = CantonTimestamp.ofEpochSecond(1)
  private val t2 = CantonTimestamp.ofEpochSecond(2)
  private val t3 = CantonTimestamp.ofEpochSecond(3)
  private val hashOfSignatures = mkHashOfSignatures(3)

  private case class Data(
      sequenced: CantonTimestamp = t1,
      validFrom: CantonTimestamp = t2,
      validUntil: Option[CantonTimestamp] = None,
      rejected: Boolean = false,
      proposal: Boolean = false,
      txHash: TxHash = h1,
      hashOfSignatures: Hash = hashOfSignatures,
  ) {
    def hash: Hash = TopologyStateHash
      .build()
      .addTxData(
        SequencedTime(sequenced),
        EffectiveTime(validFrom),
        validUntil.map(EffectiveTime(_)),
        rejected,
        proposal,
        txHash,
        hashOfSignatures,
      )
      .finish()
  }

  "TopologyStateHash" should {
    "keep the legacy hash format byte-compatible" in {
      // SHA-256 over: purpose id (4 bytes big endian) followed by the raw tx hashes, no length prefixes
      val md = MessageDigest.getInstance("SHA-256")
      md.update(
        ByteBuffer.allocate(4).putInt(HashPurpose.InitialTopologyStateConsistency.id).array()
      )
      md.update(h1.hash.getCryptographicEvidence.toByteArray)
      md.update(h2.hash.getCryptographicEvidence.toByteArray)
      val expected = Hash.tryCreate(ByteString.copyFrom(md.digest()), HashAlgorithm.Sha256)

      TopologyStateHash.build().addHash(h1).addHash(h2).finish() shouldBe expected
    }

    "depend on the order of transactions" in {
      TopologyStateHash.build().addHash(h1).addHash(h2).finish() should not be
        TopologyStateHash.build().addHash(h2).addHash(h1).finish()
    }

    "differ between the empty state and a non-empty state" in {
      TopologyStateHash
        .build()
        .finish() should not be TopologyStateHash.build().addHash(h1).finish()
    }

    "be sensitive to every field of the extended transaction data" in {
      val base = Data()
      val variants = Seq(
        "sequenced" -> base.copy(sequenced = t3),
        "validFrom" -> base.copy(validFrom = t3),
        "validUntil" -> base.copy(validUntil = Some(t3)),
        "rejected" -> base.copy(rejected = true),
        "proposal" -> base.copy(proposal = true),
        "txHash" -> base.copy(txHash = h2),
        "hashOfSignatures" -> base.copy(hashOfSignatures = mkHashOfSignatures(4)),
      )
      variants.foreach { case (field, variant) =>
        withClue(s"field $field: ") {
          variant.hash should not be base.hash
        }
      }
    }

    "distinguish rejected from proposal" in {
      Data(rejected = true).hash should not be Data(proposal = true).hash
    }

    "differ between the extended and the legacy hash of the same transaction" in {
      TopologyStateHash.build().addHash(h1).finish() should not be Data().hash
    }
  }
}
