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
import com.daml.ledger.test.java.experimental.exceptionracetests.{
  ContractWithKey,
  CreateWrapper,
  ExerciseWrapper,
  FetchWrapper,
  LookupWrapper,
}

import scala.concurrent.{ExecutionContext, Future}

final class ExceptionRaceConditionIT extends LedgerTestSuite {

  import ExceptionRaceConditionIT.CompanionImplicits.*
  import ExceptionRaceConditionIT.ExceptionRaceTests

  raceConditionTest(
    "RWArchiveVsRollbackNonConsumingChoice",
    "Cannot exercise a non-consuming choice in a rollback after a contract archival",
  ) { implicit ec => ledger => alice =>
    for {
      wrapper: ExerciseWrapper.ContractId <- ledger.create(alice, new ExerciseWrapper(alice))
      contract: ContractWithKey.ContractId <- ledger.create(alice, new ContractWithKey(alice))
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(
          alice,
          wrapper.exerciseExerciseWrapper_ExerciseNonConsumingRollback(contract),
        ),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import ExceptionRaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isExercise(_, ExceptionRaceTests.ExerciseWrapper.ChoiceNonConsumingRollback))
        .foreach(assertTransactionOrder(_, archivalTransaction))
    }
  }

  raceConditionTest(
    "RWArchiveVsRollbackConsumingChoice",
    "Cannot exercise a consuming choice in a rollback after a contract archival",
  ) { implicit ec => ledger => alice =>
    for {
      wrapper: ExerciseWrapper.ContractId <- ledger.create(alice, new ExerciseWrapper(alice))
      contract: ContractWithKey.ContractId <- ledger.create(alice, new ContractWithKey(alice))
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(
          alice,
          wrapper.exerciseExerciseWrapper_ExerciseConsumingRollback(contract),
        ),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import ExceptionRaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isExercise(_, ExceptionRaceTests.ExerciseWrapper.ChoiceConsumingRollback))
        .foreach(assertTransactionOrder(_, archivalTransaction))
    }
  }

  raceConditionTest(
    "RWArchiveVsRollbackFetch",
    "Cannot fetch in a rollback after a contract archival",
  ) { implicit ec => ledger => alice =>
    for {
      contract: ContractWithKey.ContractId <- ledger.create(alice, new ContractWithKey(alice))
      fetchConract: FetchWrapper.ContractId <- ledger.create(
        alice,
        new FetchWrapper(alice, contract),
      )
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(alice, fetchConract.exerciseFetchWrapper_Fetch()),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import ExceptionRaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isExercise(_, ExceptionRaceTests.FetchWrapper.ChoiceFetch))
        .foreach(assertTransactionOrder(_, archivalTransaction))
    }
  }

  raceConditionTest(
    "RWArchiveVsRollbackLookupByKey",
    "Cannot successfully lookup by key in a rollback after a contract archival",
  ) { implicit ec => ledger => alice =>
    for {
      contract: ContractWithKey.ContractId <- ledger.create(alice, new ContractWithKey(alice))
      looker: LookupWrapper.ContractId <- ledger.create(alice, new LookupWrapper(alice))
      _ <- executeRepeatedlyWithRandomDelay(
        numberOfAttempts = 10,
        once = ledger.exercise(alice, contract.exerciseContractWithKey_Archive()),
        repeated = ledger.exercise(alice, looker.exerciseLookupWrapper_Lookup()),
      )
      transactions <- transactions(ledger, alice)
    } yield {
      import ExceptionRaceConditionIT.TransactionUtil.*
      val archivalTransaction = assertSingleton("archivals", transactions.filter(isArchival))
      transactions
        .filter(isRollbackContractLookup(success = true))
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

object ExceptionRaceConditionIT {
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

    def isCreate(tx: Transaction, templateName: String): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isCreated(templateName))

    def isExercise(tx: Transaction, choiceName: String): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isExerciseEvent(choiceName))

    def isArchival(tx: Transaction): Boolean =
      tx.hasEventsNumber(1) &&
        tx.containsEvent(isExerciseEvent(ExceptionRaceTests.ContractWithKey.ChoiceArchive))

    private def isFoundContractField(found: Boolean)(field: RecordField) =
      field.label == "found" && field.value.exists(_.getBool == found)

    def isRollbackContractLookup(success: Boolean)(tx: Transaction): Boolean =
      tx.containsEvent { event =>
        isCreated(ExceptionRaceTests.LookupResult.TemplateName)(event) &&
        event.getCreated.getCreateArguments.fields.exists(isFoundContractField(found = success))
      }
  }

  object ExceptionRaceTests {
    object ContractWithKey {
      val TemplateName = "ContractWithKey"
      val ChoiceArchive = "ContractWithKey_Archive"
    }

    object FetchWrapper {
      val ChoiceFetch = "FetchWrapper_Fetch"
    }

    object LookupResult {
      val TemplateName = "LookupResult"
    }

    object CreateWrapper {
      val ChoiceCreateRollback = "CreateWrapper_CreateRollback"
    }

    object ExerciseWrapper {
      val ChoiceNonConsumingRollback = "ExerciseWrapper_ExerciseNonConsumingRollback"
      val ChoiceConsumingRollback = "ExerciseWrapper_ExerciseConsumingRollback"
    }
  }

  private object CompanionImplicits {
    implicit val createWrapperCompanion: ContractCompanion.WithoutKey[
      CreateWrapper.Contract,
      CreateWrapper.ContractId,
      CreateWrapper,
    ] = CreateWrapper.COMPANION
    implicit val contractWithKeyCompanion: ContractCompanion.WithKey[
      ContractWithKey.Contract,
      ContractWithKey.ContractId,
      ContractWithKey,
      String,
    ] = ContractWithKey.COMPANION
    implicit val lookupWrapperCompanion: ContractCompanion.WithoutKey[
      LookupWrapper.Contract,
      LookupWrapper.ContractId,
      LookupWrapper,
    ] = LookupWrapper.COMPANION
    implicit val fetchWrapperCompanion: ContractCompanion.WithoutKey[
      FetchWrapper.Contract,
      FetchWrapper.ContractId,
      FetchWrapper,
    ] = FetchWrapper.COMPANION
    implicit val exerciseWrapperCompanion: ContractCompanion.WithoutKey[
      ExerciseWrapper.Contract,
      ExerciseWrapper.ContractId,
      ExerciseWrapper,
    ] = ExerciseWrapper.COMPANION
  }

}
