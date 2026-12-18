// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command

import com.daml.ledger.api.v2.value as api
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.ledger.api.util.LfEngineToApi
import com.digitalasset.canton.protocol.ExampleTransactionFactory.{
  createNode,
  exerciseNode,
  fetchNode,
  signatory,
  submitter,
}
import com.digitalasset.canton.tea.v1.TransactionExercise
import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.transaction.Node
import com.digitalasset.daml.lf.transaction.test.TestIdFactory
import com.digitalasset.daml.lf.transaction.test.TreeTransactionBuilder.{
  NodeOps,
  toVersionedTransaction,
}
import com.digitalasset.daml.lf.value.Value
import org.scalatest.wordspec.AnyWordSpec

class SubmittedExercisesTest extends AnyWordSpec with BaseTest with TestIdFactory {

  private val interfaceId = Ref.Identifier.assertFromString(s"$newPackageId:Credit:Issuer")

  private val outer = exerciseNode(newCid, actingParties = Set(submitter))
    .copy(chosenValue = Value.ValueText("outer"))

  private val inner = exerciseNode(newCid, actingParties = Set(signatory, submitter)).copy(
    interfaceId = Some(interfaceId),
    choiceId = Ref.ChoiceName.assertFromString("Publish"),
    chosenValue = Value.ValueRecord(
      Some(Ref.Identifier.assertFromString(s"$newPackageId:Credit:Publish")),
      ImmArray(Some(Ref.Name.assertFromString("amount")) -> Value.ValueInt64(5L)),
    ),
  )

  private val rolledBack = exerciseNode(newCid, actingParties = Set(submitter))

  private val transaction = toVersionedTransaction(
    outer.withChildren(
      createNode(newCid),
      inner,
      Node.Rollback(ImmArray.empty).withChildren(rolledBack),
      fetchNode(newCid),
    )
  )

  "toProto" should {
    "convert the exercises the indexer stores, in execution order" in {
      SubmittedExercises(transaction).toProto.value shouldBe Seq(
        TransactionExercise(
          interfaceId = None,
          choice = "choice",
          choiceArgument = Some(api.Value(api.Value.Sum.Text("outer"))),
          actingParties = Seq(submitter),
        ),
        TransactionExercise(
          interfaceId = Some(LfEngineToApi.toApiIdentifier(interfaceId)),
          choice = "Publish",
          // Non-verbose: no record id and no labels
          choiceArgument = Some(
            api.Value(
              api.Value.Sum.Record(
                api.Record(
                  recordId = None,
                  fields = Seq(api.RecordField("", Some(api.Value(api.Value.Sum.Int64(5L))))),
                )
              )
            )
          ),
          actingParties = Seq(signatory, submitter),
        ),
      )
    }
  }
}
