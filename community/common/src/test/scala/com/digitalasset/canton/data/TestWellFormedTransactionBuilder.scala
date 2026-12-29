// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import com.digitalasset.canton.protocol.WellFormedTransaction.WithoutSuffixes
import com.digitalasset.canton.protocol.{
  ExampleContractFactory,
  ExampleTransactionFactory,
  LfVersionedTransaction,
  TransactionMetadata,
  WellFormedTransaction,
}
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Submission
import com.digitalasset.canton.topology.transaction.VettedPackage
import com.digitalasset.canton.topology.{ParticipantId, TestingTopology}
import com.digitalasset.canton.util.LfTransactionUtil
import com.digitalasset.canton.{ComparesLfTransactions, LfPartyId, NeedsNewLfContractIds}
import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.transaction.NodeId
import com.digitalasset.daml.lf.transaction.test.TestNodeBuilder
import com.digitalasset.daml.lf.transaction.test.TestNodeBuilder.CreateKey
import com.digitalasset.daml.lf.value.Value.ValueUnit
import org.scalatest.{EitherValues, LoneElement}

trait TestWellFormedTransactionBuilder extends LoneElement with EitherValues {

  this: ComparesLfTransactions & NeedsNewLfContractIds =>

  def toWellFormedUnsuffixedTransaction(
      tx: LfVersionedTransaction
  ): WellFormedTransaction[WithoutSuffixes] =
    WellFormedTransaction
      .check(
        tx,
        TransactionMetadata(
          CantonTimestamp.Epoch,
          CantonTimestamp.Epoch,
          tx.nodes.collect {
            case (nid, node) if LfTransactionUtil.nodeHasSeed(node) => nid -> hasher()
          },
          Map.empty,
        ),
        WithoutSuffixes,
      )
      .value

  /** If a single party is used the transaction will only involve the given signatory so will
    * decompose into a long chain of `TransactionViewDecomposition.SameView`. Not using a single
    * party will use a new acting party (and participant) for each exercise so will decompose into a
    * deep hierarchy of `TransactionViewDecomposition.NewView`.
    */
  def createDeepTransaction(
      size: Int,
      signatory: LfPartyId,
      singleParty: Boolean = false,
  ): (WellFormedTransaction[WithoutSuffixes], TestingTopology) = {

    val contract = TestNodeBuilder.create(
      id = ExampleContractFactory.buildContractId(),
      templateId = ExampleContractFactory.templateId,
      argument = ValueUnit,
      signatories = Set(signatory),
      key = CreateKey.NoKey,
    )

    val nodeIds: Iterator[NodeId] = Iterator.from(0).map(i => NodeId(i))

    def nodeParty(nodeId: NodeId): LfPartyId =
      if (singleParty) signatory else LfPartyId.assertFromString(s"node::party-${nodeId.index}")

    def exercise(actor: LfPartyId, children: ImmArray[NodeId]) = TestNodeBuilder.exercise(
      contract,
      Ref.Name.assertFromString("choice"),
      consuming = false,
      actingParties = Set(actor),
      argument = notUsed,
      byKey = false,
      children = children,
    )

    def wrap(tx: LfVersionedTransaction): LfVersionedTransaction = {
      val childNodeId = tx.roots.toList.loneElement
      val parentNodeId = nodeIds.next()
      val node = exercise(nodeParty(parentNodeId), ImmArray(childNodeId))
      LfVersionedTransaction(
        tx.version,
        tx.nodes + (parentNodeId -> node),
        ImmArray(parentNodeId),
      )
    }

    val zeroNodeId = nodeIds.next()
    val zeroNode = exercise(nodeParty(zeroNodeId), ImmArray.empty)
    val zeroTx =
      LfVersionedTransaction(zeroNode.version, Map(zeroNodeId -> zeroNode), ImmArray(zeroNodeId))

    val tx = (0 until size).foldLeft(zeroTx) { (tx, _) =>
      wrap(tx)
    }

    val parties: Set[LfPartyId] = Set(signatory) ++ tx.nodes.keys.map(nodeParty)

    val topology = parties.zipWithIndex.map { case (party, i) =>
      party -> Map(ParticipantId(s"party-participant-$i") -> Submission)
    }.toMap

    val packages = topology.values
      .flatMap(_.keySet)
      .toSet
      .map((p: ParticipantId) =>
        p -> VettedPackage.unbounded(Seq(ExampleTransactionFactory.packageId))
      )
      .toMap

    val testingTopology = TestingTopology.from(topology = topology, packages = packages)

    (toWellFormedUnsuffixedTransaction(tx), testingTopology)

  }

}
