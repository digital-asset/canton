// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command

import cats.syntax.traverse.*
import com.digitalasset.canton.ledger.api.util.LfEngineToApi
import com.digitalasset.canton.platform.indexer.TransactionTraversalUtils
import com.digitalasset.canton.tea.v1
import com.digitalasset.daml.lf.transaction.{Node, VersionedTransaction}

/** The exercises of a transaction that is being submitted, for TEA to count the credits among them.
  */
class SubmittedExercises private (transaction: VersionedTransaction) {

  /** All exercise nodes the indexer will store for the transaction, in execution order. Nodes under
    * a rollback node are dropped, since they are never committed.
    */
  def toProto: Either[String, Seq[v1.TransactionExercise]] =
    TransactionTraversalUtils
      .executionOrderTraversalForIngestion(transaction.transaction)
      .collect { case TransactionTraversalUtils.NodeInfo(_, exercise: Node.Exercise, _) =>
        LfEngineToApi
          .lfValueToApiValue(verbose = false, exercise.chosenValue)
          .map(arg =>
            v1.TransactionExercise(
              interfaceId =
                exercise.qualifiedChoiceName.interfaceId.map(LfEngineToApi.toApiIdentifier),
              choice = exercise.qualifiedChoiceName.choiceName,
              choiceArgument = Some(arg),
              actingParties = exercise.actingParties.toSeq,
            )
          )
      }
      .toSeq
      .sequence
}

object SubmittedExercises {
  def apply(transaction: VersionedTransaction): SubmittedExercises =
    new SubmittedExercises(transaction)
}
