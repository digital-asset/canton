// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.ledger.api.testtool.suites.v2_3

import com.daml.ledger.api.testtool.infrastructure.Allocation.*
import com.daml.ledger.api.testtool.infrastructure.Assertions.*
import com.daml.ledger.api.testtool.infrastructure.RaceConditionTests.*
import com.daml.ledger.api.testtool.infrastructure.participant.ParticipantTestContext
import com.daml.ledger.api.testtool.infrastructure.{LedgerTestSuite, Party}
import com.daml.ledger.api.v2.event.Event
import com.daml.ledger.api.v2.transaction.Transaction
import com.daml.ledger.api.v2.value.RecordField
import com.daml.ledger.javaapi.data.codegen.ContractCompanion
import com.daml.ledger.test.java.keys.racetests.{ContractWithKey, FetchWrapper, LookupWrapper}
import com.digitalasset.canton.discard.Implicits.DiscardOps

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Success

final class RaceConditionIT extends LedgerTestSuite {
  implicit val contractWithKeyCompanion: ContractCompanion.WithKey[
    ContractWithKey.Contract,
    ContractWithKey.ContractId,
    ContractWithKey,
    String,
  ] = ContractWithKey.COMPANION

  raceConditionTest(
    "WWDoubleArchive",
    "Cannot archive the same contract multiple times",
  ) { implicit ec => ledger => alice =>
    val attempts = (1 to 5).toVector
    for {
      contract <- ledger.create(alice, new ContractWithKey(alice))
      _ <- Future.traverse(attempts) { _ =>
        ledger.exercise(alice, contract.exerciseContractWithKey_Archive()).transform(Success(_))
      }
      transactions <- transactions(ledger, alice)
    } yield {
      import RaceConditionIT.TransactionUtil.*
      assertSingleton(
        "Successful contract archivals",
        transactions.filter(isArchival),
      ).discard
    }
  }

  raceConditionTest(
    "RWArchiveVsNonConsumingChoice",
    "Cannot exercise a choice after a contract archival",
  ) { implicit ec => ledger => alice =>
    for {
      contract <- ledger.create(alice, new ContractWithKey(alice))
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(alice, contract.exerciseContractWithKey_Exercise()),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import RaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isNonConsumingExercise)
        .foreach(assertTransactionOrder(_, archivalTransaction))
    }
  }

  raceConditionTest(
    "RWArchiveVsFetch",
    "Cannot fetch an archived contract",
  ) { implicit ec => ledger => alice =>
    for {
      contract <- ledger.create(alice, new ContractWithKey(alice))
      fetchConract <- ledger.create(alice, new FetchWrapper(alice, contract))(
        FetchWrapper.COMPANION
      )
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(alice, fetchConract.exerciseFetchWrapper_Fetch()),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import RaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isFetch)
        .foreach(assertTransactionOrder(_, archivalTransaction))
    }
  }

  raceConditionTest(
    "RWArchiveVsLookupByKey",
    "Cannot successfully lookup by key an archived contract",
  ) { implicit ec => ledger => alice =>
    for {
      contract <- ledger.create(alice, new ContractWithKey(alice))
      looker <- ledger.create(alice, new LookupWrapper(alice))(LookupWrapper.COMPANION)
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(alice, looker.exerciseLookupWrapper_Lookup()),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import RaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isContractLookup(success = true))
        .foreach(assertTransactionOrder(_, archivalTransaction))
    }
  }

  private def raceConditionTest(
      shortIdentifier: String,
      description: String,
      repeated: Int = 1, // Use higher value when debugging race conditions
  )(testCase: ExecutionContext => ParticipantTestContext => Party => Future[Unit]): Unit =
    test(
      shortIdentifier = shortIdentifier,
      description = description,
      partyAllocation = allocate(SingleParty),
      repeated = repeated,
    )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
      testCase(ec)(ledger)(party)
    })
}

object RaceConditionIT {
  object TransactionUtil {

    private implicit class TransactionTestOps(tx: Transaction) {
      def hasEventsNumber(expectedNumberOfEvents: Int): Boolean =
        tx.events.sizeIs == expectedNumberOfEvents

      def containsEvent(condition: Event => Boolean): Boolean =
        tx.events.toList.exists(condition)
    }

    private def isCreated(templateName: String)(event: Event): Boolean =
      event.event.isCreated && event.getCreated.templateId.exists(_.entityName == templateName)

    private def isExerciseEvent(choiceName: String)(event: Event): Boolean =
      event.event.isExercised && event.getExercised.choice == choiceName

    def isCreateDummyContract(tx: Transaction): Boolean =
      tx.containsEvent(isCreated(RaceTests.DummyContract.TemplateName))

    def isCreateNonTransient(tx: Transaction): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isCreated(RaceTests.ContractWithKey.TemplateName))

    def isTransientCreate(tx: Transaction): Boolean =
      tx.containsEvent(isExerciseEvent(RaceTests.CreateWrapper.ChoiceCreateTransient)) &&
        tx.containsEvent(isCreated(RaceTests.ContractWithKey.TemplateName))

    def isArchival(tx: Transaction): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isExerciseEvent(RaceTests.ContractWithKey.ChoiceArchive))

    def isNonConsumingExercise(tx: Transaction): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isExerciseEvent(RaceTests.ContractWithKey.ChoiceExercise))

    def isFetch(tx: Transaction): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isExerciseEvent(RaceTests.FetchWrapper.ChoiceFetch))

    private def isFoundContractField(found: Boolean)(field: RecordField) =
      field.label == "found" && field.value.exists(_.getBool == found)

    def isContractLookup(success: Boolean)(tx: Transaction): Boolean =
      tx.containsEvent { event =>
        isCreated(RaceTests.LookupResult.TemplateName)(event) &&
        event.getCreated.getCreateArguments.fields.exists(isFoundContractField(found = success))
      }
  }

  private object RaceTests {
    object ContractWithKey {
      val TemplateName = "ContractWithKey"
      val ChoiceArchive = "ContractWithKey_Archive"
      val ChoiceExercise = "ContractWithKey_Exercise"
    }

    object DummyContract {
      val TemplateName = "DummyContract"
    }

    object FetchWrapper {
      val ChoiceFetch = "FetchWrapper_Fetch"
    }

    object LookupResult {
      val TemplateName = "LookupResult"
    }

    object CreateWrapper {
      val ChoiceCreateTransient = "CreateWrapper_CreateTransient"
    }
  }
}
