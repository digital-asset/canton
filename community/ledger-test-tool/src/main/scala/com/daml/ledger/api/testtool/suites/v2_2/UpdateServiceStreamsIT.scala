// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.ledger.api.testtool.suites.v2_2

import com.daml.ledger.api.testtool.TestDars
import com.daml.ledger.api.testtool.infrastructure.Allocation.*
import com.daml.ledger.api.testtool.infrastructure.Assertions.*
import com.daml.ledger.api.testtool.infrastructure.TransactionHelpers.*
import com.daml.ledger.api.testtool.infrastructure.participant.ParticipantTestContext
import com.daml.ledger.api.testtool.infrastructure.{LedgerTestSuite, Party, TestConstraints}
import com.daml.ledger.api.v2.command_service.SubmitAndWaitForReassignmentRequest
import com.daml.ledger.api.v2.event.{ArchivedEvent, CreatedEvent}
import com.daml.ledger.api.v2.reassignment.Reassignment
import com.daml.ledger.api.v2.reassignment_commands.{
  AssignCommand,
  ReassignmentCommand,
  ReassignmentCommands,
  UnassignCommand,
}
import com.daml.ledger.api.v2.transaction_filter.TransactionShape.{
  TRANSACTION_SHAPE_ACS_DELTA,
  TRANSACTION_SHAPE_LEDGER_EFFECTS,
}
import com.daml.ledger.api.v2.transaction_filter.{EventFormat, TransactionFormat, UpdateFormat}
import com.daml.ledger.api.v2.update_service.{GetUpdateResponse, GetUpdatesPageRequest}
import com.daml.ledger.javaapi.data.Template
import com.daml.ledger.javaapi.data.codegen.{ContractCompanion, ContractId}
import com.daml.ledger.test.java.model.iou.Iou
import com.daml.ledger.test.java.model.test.{Dummy, DummyFactory}
import com.daml.ledger.test.java.ongoing_stream_package_upload.ongoingstreampackageuploadtest.OngoingStreamPackageUploadTestTemplate
import com.daml.ledger.test.java.semantic.interfaceviews.{I, T1}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.api.TransactionShape.{AcsDelta, LedgerEffects}
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.daml.lf.value.Value.ContractId as LfContractId
import com.google.protobuf.ByteString
import org.scalatest.Inside.inside

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.annotation.nowarn
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

@nowarn("msg=Marked as deprecated in proto file")
class UpdateServiceStreamsIT(testDars: TestDars) extends LedgerTestSuite {
  import testDars.companionImplicits.*
  import UpdateServiceStreamsIT.*

  private[this] val testPackageResourcePath = testDars.OngoingStreamPackageUploadTestDar.path

  private def loadTestPackage()(implicit ec: ExecutionContext): Future[ByteString] = {
    val testPackage = Future {
      val in = getClass.getClassLoader.getResourceAsStream(testPackageResourcePath)
      assert(in != null, s"Unable to load test package resource at '$testPackageResourcePath'")
      in
    }
    val bytes = testPackage.map(ByteString.readFrom)
    bytes.onComplete(_ => testPackage.map(_.close()))
    bytes
  }

  test(
    "TXLedgerEffectsEndToEnd",
    "An empty stream of transactions should be served when getting transactions from and to the current ledger end",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      ledgerEnd <- ledger.currentEnd()
      request <- ledger.getTransactionsRequest(
        transactionFormat =
          ledger.transactionFormat(Some(Seq(party)), transactionShape = LedgerEffects)
      )
      fromAndToBegin =
        request.update(_.beginExclusive := ledgerEnd, _.endInclusive := ledgerEnd)
      transactions <- ledger.transactionsWithVariants(fromAndToBegin)
    } yield {
      assert(
        transactions.isEmpty,
        s"Received a non-empty stream with ${transactions.size} transactions in it.",
      )
    }
  })

  test(
    "TXEndToEnd",
    "An empty stream should be served when getting transactions from and to the end of the ledger",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      _ <- ledger.create(party, new Dummy(party))
      request <- ledger.getTransactionsRequest(transactionFormat =
        ledger.transactionFormat(Some(Seq(party)))
      )
      end <- ledger.currentEnd()
      endToEnd = request.update(_.beginExclusive := end, _.endInclusive := end)
      transactions <- ledger.transactionsWithVariants(endToEnd)
    } yield {
      assert(
        transactions.isEmpty,
        s"No transactions were expected but ${transactions.size} were read",
      )
    }
  })

  test(
    "TXAfterEnd",
    "An OUT_OF_RANGE error should be returned when subscribing past the ledger end",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      _ <- ledger.create(party, new Dummy(party))
      futureOffset <- ledger.offsetBeyondLedgerEnd()
      request <- ledger.getTransactionsRequest(
        transactionFormat = ledger.transactionFormat(Some(Seq(party)))
      )
      beyondEnd = request.update(
        _.beginExclusive := futureOffset,
        _.optionalEndInclusive := None,
      )
      failure <- ledger.transactions(beyondEnd).mustFail("subscribing past the ledger end")
    } yield {
      assertGrpcError(
        failure,
        RequestValidationErrors.OffsetAfterLedgerEnd,
        Some("is after ledger end"),
      )
    }
  })

  test(
    "TXServeUntilCancellation",
    "Items should be served until the client cancels",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 14
    val transactionsToRead = 10
    for {
      dummies <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      transactions <- ledger.transactions(transactionsToRead, AcsDelta, party)
    } yield {
      assert(
        dummies.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been submitted but ${dummies.size} were instead",
      )
      assert(
        transactions.sizeIs == transactionsToRead,
        s"$transactionsToRead should have been received but ${transactions.size} were instead",
      )
    }
  })

  test(
    "TXServeTailingStreamSingleParty",
    "Items should be served if added during subscription",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 14
    val transactionsToRead = 15
    for {
      dummies <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      txReq <- ledger
        .getTransactionsRequest(
          transactionFormat = ledger.transactionFormat(Some(Seq(party)))
        )
        .map(_.update(_.optionalEndInclusive := None))
      flats = ledger.transactions(
        transactionsToRead,
        txReq,
      )
      _ <- ledger.create(party, new Dummy(party))
      transactions <- flats
    } yield {
      assert(
        dummies.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been submitted but ${dummies.size} were instead",
      )
      assert(
        transactions.sizeIs == transactionsToRead,
        s"$transactionsToRead should have been received but ${transactions.size} were instead",
      )
    }
  })

  test(
    "TXServeTailingStreamAcsDeltaPartyWildcard",
    "Items should be served if party and transaction were added during subscription",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 14
    val transactionsToRead = 15
    // party2 is allocated after subscribing, so it joins the filter once it is known
    val party2 = new AtomicReference(Option.empty[Party])
    for {
      endOffsetAtTestStart <- ledger.currentEnd()
      dummies <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      txReq = ledger
        .getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionFormat(parties = None),
          begin = endOffsetAtTestStart,
          end = None,
        )
      flats = ledger
        .updates(
          transactionsToRead,
          txReq,
          _.update.transaction.exists(tx => concerns((party +: party2.get().toList)*)(tx)),
        )
        .map(_.flatMap(_.transaction))
      p <- ledger.allocateParty()
      _ = party2.set(Some(p))
      _ <- ledger.create(p, new Dummy(p))
      transactions <- flats
    } yield {
      assert(
        dummies.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been submitted but ${dummies.size} were instead",
      )
      assert(
        transactions.sizeIs == transactionsToRead,
        s"$transactionsToRead should have been received but ${transactions.size} were instead",
      )
      assertAcsDelta(
        transactions.flatMap(_.events),
        acsDelta = true,
        "The acs_delta field in created events should be set",
      )
    }
  })

  test(
    "TXServeTailingStreamLedgerEffectsPartyWildcard",
    "Transaction with ledger effects should be served if party and transaction added during subscription",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 14
    val transactionsToRead = 15
    // party2 is allocated after subscribing, so it joins the filter once it is known
    val party2 = new AtomicReference(Option.empty[Party])
    for {
      endOffsetAtTestStart <- ledger.currentEnd()
      dummies <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      txReq = ledger
        .getTransactionsRequestWithEnd(
          transactionFormat =
            ledger.transactionFormat(parties = None, transactionShape = LedgerEffects),
          begin = endOffsetAtTestStart,
          end = None,
        )
      trees = ledger
        .updates(
          transactionsToRead,
          txReq,
          _.update.transaction.exists(tx => concerns((party +: party2.get().toList)*)(tx)),
        )
        .map(_.flatMap(_.transaction))
      p <- ledger.allocateParty()
      _ = party2.set(Some(p))
      _ <- ledger.create(p, new Dummy(p))
      transactions <- trees
    } yield {
      assert(
        dummies.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been submitted but ${dummies.size} were instead",
      )
      assert(
        transactions.sizeIs == transactionsToRead,
        s"$transactionsToRead should have been received but ${transactions.size} were instead",
      )
      assertAcsDelta(
        transactions.flatMap(_.events),
        acsDelta = true,
        "The acs_delta field in created events should be set",
      )
    }
  })

  test(
    "TXServeTailingStreamsTemplateWildcard",
    "Items should be served if package was added during subscription",
    allocate(SingleParty),
    runConcurrently = false,
    limitation = TestConstraints.GrpcOnly(
      "PackageManagementService listKnownPackages is not available in JSON"
    ),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToRead = 2
    for {
      endOffsetAtTestStart <- ledger.currentEnd()
      knownPackagesBefore <- ledger.listKnownPackages().map(_.map(_.name))
      _ <- ledger.create(party, new Dummy(party))
      txReq = ledger
        .getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionFormat(parties = None),
          begin = endOffsetAtTestStart,
          end = None,
        )
      txReqLedgerEffects = ledger
        .getTransactionsRequestWithEnd(
          transactionFormat =
            ledger.transactionFormat(parties = None, transactionShape = LedgerEffects),
          begin = endOffsetAtTestStart,
          end = None,
        )
      flats = ledger.transactions(
        transactionsToRead,
        txReq,
      )
      trees = ledger.transactions(
        transactionsToRead,
        txReqLedgerEffects,
      )

      testPackage <- loadTestPackage()
      _ <- ledger.uploadDarFileAndVetOnConnectedSynchronizers(testPackage)
      _ <- ledger.create(party, new OngoingStreamPackageUploadTestTemplate(party))(
        OngoingStreamPackageUploadTestTemplate.COMPANION
      )

      knownPackagesAfter <- ledger.listKnownPackages().map(_.map(_.name))
      flatTransactions <- flats
      transactionTrees <- trees
    } yield {
      assert(
        knownPackagesAfter.sizeIs == knownPackagesBefore.size + 1,
        s"the test package should not have been already uploaded," +
          s"already uploaded packages: $knownPackagesBefore",
      )
      assert(
        flatTransactions.sizeIs == transactionsToRead,
        s"$transactionsToRead should have been received but ${flatTransactions.size} were instead",
      )
      assert(
        transactionTrees.sizeIs == transactionsToRead,
        s"$transactionsToRead should have been received but ${transactionTrees.size} were instead",
      )
      assertAcsDelta(
        flatTransactions.flatMap(_.events),
        acsDelta = true,
        "The acs_delta field in created events should be set",
      )
      assertAcsDelta(
        transactionTrees.flatMap(_.events),
        acsDelta = true,
        "The acs_delta field in created events should be set",
      )
    }
  })

  test(
    "TXCompleteAcsDeltaOnLedgerEnd",
    "A stream should complete as soon as the ledger end is hit",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 14
    val transactionsFuture = ledger.transactions(
      transactionShape = AcsDelta,
      parties = party,
    )
    for {
      _ <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      _ <- transactionsFuture
    } yield {
      // doing nothing: we are just checking that `transactionsFuture` completes successfully
    }
  })

  test(
    "TXCompleteLedgerEffectsOnLedgerEnd",
    "A stream of ledger effects transactions should complete as soon as the ledger end is hit",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 14
    val transactionsFuture = ledger.transactions(LedgerEffects, party)
    for {
      _ <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      _ <- transactionsFuture
    } yield {
      // doing nothing: we are just checking that `transactionsFuture` completes successfully
    }
  })

  test(
    "TXFilterByTemplate",
    "The transaction service should correctly filter by template identifier",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val create = ledger.submitAndWaitRequest(
      party,
      (new Dummy(party).create.commands.asScala ++ new DummyFactory(
        party
      ).create.commands.asScala).asJava,
    )
    for {
      _ <- ledger.submitAndWait(create)
      transactions <- ledger.transactionsByTemplateIdWithVariants(
        Dummy.TEMPLATE_ID,
        Some(Seq(party)),
        Some("with party filter"),
      )
      transactionsPartyWildcard <- ledger
        .transactionsByTemplateIdWithVariants(Dummy.TEMPLATE_ID, None, Some("wildcard party"))
        .map(_.filter(concerns(party)))
    } yield {
      val contract = assertSingleton("FilterByTemplate", transactions.flatMap(createdEvents))
      assertEquals(
        "FilterByTemplate",
        contract.getTemplateId,
        dummyCompanion.TEMPLATE_ID_WITH_PACKAGE_ID.toV1,
      )
      assertEquals(
        "FilterByTemplate transactions for party-wildcard should match the specific party",
        transactions,
        transactionsPartyWildcard,
      )
    }
  })

  test(
    "TXFilterByInterface",
    "The transaction service should correctly filter by interface identifier",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    import com.daml.ledger.test.java.model.iou.{Iou, IIou}

    val iou = new Iou(party, party, "USD", java.math.BigDecimal.ONE, Nil.asJava)
    val create = ledger.submitAndWaitRequest(party, iou.create.commands)

    for {
      _ <- ledger.submitAndWait(create)
      interfaceFilter <- ledger.getTransactionsRequest(
        ledger.transactionFormat(Some(Seq(party)), Seq.empty, Seq(IIou.TEMPLATE_ID -> true))
      )
      transactions <- ledger.transactionsWithVariants(interfaceFilter)
    } yield {
      import com.daml.ledger.api.v2.event.CreatedEvent.toJavaProto
      import com.daml.ledger.javaapi.data.CreatedEvent.fromProto

      val created = assertSingleton("FilterByInterface", transactions.flatMap(createdEvents))
      assertEquals(
        "FilterByInterface",
        created.getTemplateId,
        iouCompanion.TEMPLATE_ID_WITH_PACKAGE_ID.toV1,
      )

      val interfaceCompanion = IIou.INTERFACE.withPackageId(testDars.ModelTestDar.packageId)
      val view = interfaceCompanion.fromCreatedEvent(fromProto(toJavaProto(created)))
      assertEquals(view.data.icurrency, "USD")
    }
  })

  test(
    "TXTransactionFormat",
    "The transactions should be served when the transaction format is set",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToRead = 1
    for {
      _ <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()
      format = ledger.eventFormat(verbose = false, parties = Some(Seq(party)))
      reqForTransactions = ledger
        .getTransactionsRequestWithEnd(
          transactionFormat =
            ledger.transactionFormat(parties = Some(Seq(party)), transactionShape = LedgerEffects),
          end = Some(end),
        )
      reqForReassignments = ledger
        .getUpdatesRequestWithEnd(
          transactionFormatO = None,
          reassignmentsFormatO = Some(format),
          end = Some(end),
        )
      reqForBoth = ledger
        .getUpdatesRequestWithEnd(
          transactionFormatO =
            Some(TransactionFormat(Some(format), TRANSACTION_SHAPE_LEDGER_EFFECTS)),
          reassignmentsFormatO = Some(format),
          end = Some(end),
        )
      txsFromReqForTransactions <- ledger.transactions(reqForTransactions)
      txsFromReqForReassignments <- ledger.transactions(reqForReassignments)
      txsFromReqForBoth <- ledger.transactions(reqForBoth)
    } yield {
      assertLength(
        s"""$transactionsToRead transactions should have been received from the request for transactions but
           | ${txsFromReqForTransactions.size} were instead""".stripMargin,
        transactionsToRead,
        txsFromReqForTransactions,
      )
      assertLength(
        s"""No transactions should have been received from the request for reassignments but
           | ${txsFromReqForReassignments.size} were instead""".stripMargin,
        0,
        txsFromReqForReassignments,
      )
      assertLength(
        s"""$transactionsToRead transactions should have been received from the request for both reassignments and
           | transactions but ${txsFromReqForBoth.size} were instead""".stripMargin,
        transactionsToRead,
        txsFromReqForBoth,
      )
    }
  })

  test(
    "TXLedgerEffectsTransientContract",
    "The transactions stream with LedgerEffects should return non empty events for a transient contract",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(owner))) =>
    for {
      _ <- ledger.submitAndWait(
        ledger.submitAndWaitRequest(owner, new Dummy(owner).createAnd().exerciseArchive().commands)
      )
      txs <- ledger.transactionsWithVariants(
        transactionShape = LedgerEffects,
        clue = None,
        parties = owner,
      )
    } yield {
      val tx = assertSingleton("One transaction should be found", txs)
      assert(tx.events.nonEmpty, "Expected non empty events in the transaction")
      assertAcsDelta(
        tx.events,
        acsDelta = false,
        "The acs_delta field in transient events should not be set",
      )
    }
  })

  test(
    "TXAcsDeltaTransientContract",
    "The transactions stream with AcsDelta should return no transaction for a transient contract",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(owner))) =>
    for {
      _ <- ledger.submitAndWait(
        ledger.submitAndWaitRequest(owner, new Dummy(owner).createAnd().exerciseArchive().commands)
      )
      txs <- ledger.transactionsWithVariants(
        transactionShape = AcsDelta,
        clue = None,
        parties = owner,
      )
    } yield {
      assert(txs.isEmpty, s"Expected no transactions, but got $txs")
    }
  })

  test(
    "TXNonConsumingChoiceAcsDeltaFlag",
    "GetUpdateById returns NOT_FOUND when command contains only a non-consuming choice",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(owner))) =>
    for {
      contractId: Dummy.ContractId <- ledger.create(owner, new Dummy(owner))
      end <- ledger.currentEnd()
      _ <- ledger.submitAndWait(
        ledger.submitAndWaitRequest(owner, contractId.exerciseDummyNonConsuming().commands)
      )
      txs <- ledger
        .getTransactionsRequest(
          transactionFormat =
            ledger.transactionFormat(Some(Seq(owner)), transactionShape = LedgerEffects),
          begin = end,
        )
        .flatMap(ledger.transactions)
    } yield {
      val tx = assertSingleton(
        "Expected one transaction with a non-consuming event",
        txs,
      )
      assertSingleton(
        "Expected one non-consuming event",
        tx.events,
      )
      assertAcsDelta(
        tx.events,
        acsDelta = false,
        "The acs_delta field in transient events should not be set",
      )
    }
  })

  test(
    "TXServeStreamLedgerEffectsFromMiddlePoint",
    "Transaction with ledger effects should be served  from middle of the ledger",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val transactionsToSubmit = 15
    for {
      endOffsetAtTestStart <- ledger.currentEnd()
      dummies <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      ledgerMiddle <- ledger.currentEnd()
      dummies2 <- Future.sequence(
        Vector.fill(transactionsToSubmit)(ledger.create(party, new Dummy(party)))
      )
      request <- ledger.getTransactionsRequest(
        transactionFormat =
          ledger.transactionFormat(Some(Seq(party)), transactionShape = LedgerEffects)
      )

      fromAndToBegin =
        request.update(
          _.beginExclusive := endOffsetAtTestStart,
          _.endInclusive := ledgerMiddle,
        )
      transactions <- ledger.transactionsWithVariants(
        fromAndToBegin
      )
    } yield {
      assert(
        dummies.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been submitted but ${dummies.size} were instead",
      )
      assert(
        dummies2.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been submitted but ${dummies2.size} were instead",
      )
      assert(
        transactions.sizeIs == transactionsToSubmit,
        s"$transactionsToSubmit should have been received but ${transactions.size} were instead",
      )
      assertAcsDelta(
        transactions.flatMap(_.events),
        acsDelta = true,
        "The acs_delta field in created events should be set",
      )
    }
  })

  test(
    "TXStreamDummyFilterDummyIouDummy",
    "Updates stream with Dummy transaction filter should return empty stream if asking for a range containing sole Iou transaction surrounded by dummy transaction outside of the requested range",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      _ <- ledger.create(party, new Dummy(party))
      beforeIou <- ledger.currentEnd()
      _ <- ledger.create(
        party,
        new Iou(party, party, "USD", java.math.BigDecimal.ONE, Nil.asJava),
      )
      afterIou <- ledger.currentEnd()
      _ <- ledger.create(party, new Dummy(party))
      request = ledger.getTransactionsRequestWithEnd(
        transactionFormat = ledger.transactionFormat(
          Some(Seq(party)),
          Seq(Dummy.TEMPLATE_ID),
          transactionShape = LedgerEffects,
        ),
        begin = beforeIou,
        end = Some(afterIou),
        descendingOrder = true,
      )
      transactions <- ledger.transactions(request)
    } yield {
      assert(
        transactions.isEmpty,
        s"Reverse stream with Dummy filter should be empty. Got non-empty stream result instead: $transactions",
      )
    }
  })

  test(
    "TXStreamFilterByContractId",
    "Updates stream with filter by contract ID only should return only updates containing this contract id",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      _ <- ledger.create(party, new Dummy(party))
      beforeIou <- ledger.currentEnd()
      contractId <- ledger.create(
        party,
        new Iou(party, party, "USD", java.math.BigDecimal.ONE, Nil.asJava),
      )
      _ <- ledger.create(
        party,
        new Iou(party, party, "PLN", java.math.BigDecimal.ONE, Nil.asJava),
      )
      afterIou <- ledger.currentEnd()
      _ <- ledger.create(party, new Dummy(party))
      request = ledger.getTransactionsRequestWithEnd(
        transactionFormat = ledger.transactionsByContractId(
          Set(contractId),
          false,
        ),
        begin = beforeIou,
        end = Some(afterIou),
      )
      transactions <- ledger.transactionsWithVariants(request)
    } yield {
      val created =
        assertSingleton("TXStreamFilterByContractId", transactions.flatMap(createdEvents))
      assertEquals(
        "The created event should be the one of the filtered contract",
        created.contractId,
        contractId.contractId,
      )
      assert(
        created.createdEventBlob.isEmpty,
        "The created event blob should not be included when includeCreatedEventBlob is false",
      )
    }
  })

  test(
    "TXStreamFilterByContractIdAcsDeltaLifecycle",
    "Updates stream with filter by contract ID in ACS delta shape should return only the create and the archive of the contract",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      (createUpdateId, dummy) <- ledger.createAndGetUpdateId(party, new Dummy(party))
      _ <- ledger.exercise(party, dummy.exerciseDummyNonConsuming())
      _ <- ledger.exercise(party, dummy.exerciseClone())
      archive <- ledger.exercise(party, dummy.exerciseDummyChoice1())
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(Set(dummy), false),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      assertLength(
        "Only the create and the archive transactions should be returned",
        2,
        transactions,
      ).discard
      val createTx = transactions(0)
      val archiveTx = transactions(1)
      assertEquals("Update id of the create", createTx.updateId, createUpdateId)
      assertEquals("Update id of the archive", archiveTx.updateId, archive.updateId)
      assertEquals(
        "The create transaction should contain only the create of the filtered contract",
        createdEvents(createTx).map(_.contractId),
        Vector(dummy.contractId),
      )
      assertEquals(
        "The create transaction should contain no archives",
        archivedEvents(createTx),
        Vector.empty,
      )
      assertEquals(
        "The archive transaction should contain only the archive of the filtered contract",
        archivedEvents(archiveTx).map(_.contractId),
        Vector(dummy.contractId),
      )
      assertEquals(
        "The archive transaction should contain no creates",
        createdEvents(archiveTx),
        Vector.empty,
      )
    }
  })

  test(
    "TXStreamFilterByContractIdLedgerEffectsRejected",
    "Updates stream with filter by contract ID in ledger effects shape should be rejected",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      dummy <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()
      failure <- ledger
        .transactions(
          ledger.getTransactionsRequestWithEnd(
            transactionFormat = ledger.transactionsByContractId(
              Set(dummy),
              includeCreatedEventBlob = false,
              transactionShape = LedgerEffects,
            ),
            end = Some(end),
          )
        )
        .mustFail("subscribing by contract id with ledger effects shape")
    } yield {
      assertGrpcError(
        failure,
        RequestValidationErrors.InvalidArgument,
        Some(
          "The submitted request has invalid arguments: Contract id filter is supported only for ACS_DELTA transaction shape"
        ),
      )
    }
  })

  test(
    "TXStreamFilterByMultipleContractIds",
    "Updates stream with filter by multiple contract IDs should return only the updates of the selected contracts",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      dummies <- MonadUtil.sequentialTraverse(1 to 6)(_ => ledger.create(party, new Dummy(party)))
      selected = dummies.zipWithIndex.collect { case (dummy, idx) if idx % 2 == 0 => dummy }
      // archive one selected and one not selected contract
      _ <- ledger.exercise(party, dummies(0).exerciseDummyChoice1())
      _ <- ledger.exercise(party, dummies(1).exerciseDummyChoice1())
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(selected.toSet, false),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      assertLength(
        "Three creates and one archive should be returned",
        4,
        transactions,
      ).discard
      assertEquals(
        "Created contracts should be exactly the selected ones, in ledger order",
        transactions.flatMap(createdEvents).map(_.contractId),
        selected.map(_.contractId).toVector,
      )
      assertEquals(
        "Archived contracts should only include the selected archived contract",
        transactions.flatMap(archivedEvents).map(_.contractId),
        Vector(dummies(0).contractId),
      )
    }
  })

  test(
    "TXStreamFilterByContractIdsWithinSingleTransaction",
    "Updates stream with filter by contract IDs should return only the events of the selected contracts within a transaction touching many contracts",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      iou <- ledger.create(
        party,
        new Iou(party, party, "USD", java.math.BigDecimal.TEN, Nil.asJava),
      )
      splitTx <- ledger.exercise(party, iou.exerciseIou_Split(java.math.BigDecimal.ONE))
      splitCid = assertDefined(
        createdEvents(splitTx).headOption,
        "The split transaction should create contracts",
      ).contractId
      restCids = createdEvents(splitTx).map(_.contractId).filterNot(_ == splitCid)
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(
            Set(iou, new Iou.ContractId(splitCid)),
            false,
          ),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      assertLength(
        "The create and the split transactions should be returned",
        2,
        transactions,
      ).discard
      val createTx = transactions(0)
      val splitTxFiltered = transactions(1)
      assertEquals(
        "The create transaction should contain only the original contract",
        createdEvents(createTx).map(_.contractId),
        Vector(iou.contractId),
      )
      assertEquals(
        "The split transaction should contain the archive of the original contract",
        archivedEvents(splitTxFiltered).map(_.contractId),
        Vector(iou.contractId),
      )
      assertEquals(
        "The split transaction should contain only the selected created contract",
        createdEvents(splitTxFiltered).map(_.contractId),
        Vector(splitCid),
      )
      assert(
        restCids.nonEmpty && !transactions
          .flatMap(createdEvents)
          .exists(c => restCids.contains(c.contractId)),
        "The not selected contract created in the same transaction must not be returned",
      )
    }
  })

  test(
    "TXStreamFilterByContractIdCreatedEventBlob",
    "Updates stream with filter by contract ID should include the created event blob when requested",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      dummy <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(Set(dummy), true),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      val created = assertSingleton(
        "A single created event should be returned",
        transactions.flatMap(createdEvents),
      )
      assertEquals("Contract id", created.contractId, dummy.contractId)
      assert(
        !created.createdEventBlob.isEmpty,
        "The created event blob should be included when includeCreatedEventBlob is true",
      )
    }
  })

  test(
    "TXStreamFilterByContractIdAcrossParties",
    "Updates stream with filter by contract IDs should return contracts of different parties, each event exactly once",
    allocate(TwoParties),
  )(implicit ec => { case Participants(Participant(ledger, Seq(alice, bob))) =>
    for {
      begin <- ledger.currentEnd()
      aliceDummy <- ledger.create(alice, new Dummy(alice))
      bobDummy <- ledger.create(bob, new Dummy(bob))
      sharedIou <- ledger.create(
        actAs = List(alice, bob),
        readAs = Nil,
        template = new Iou(alice, bob, "USD", java.math.BigDecimal.ONE, Nil.asJava),
      )
      _ <- ledger.create(alice, new Dummy(alice))
      _ <- ledger.create(bob, new Dummy(bob))
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat =
            ledger.transactionsByContractId(Set(aliceDummy, bobDummy, sharedIou), false),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      val created = transactions.flatMap(createdEvents)
      assertEquals(
        "Each selected contract should be returned exactly once, regardless of the number of its stakeholders",
        created.map(_.contractId),
        Vector(aliceDummy.contractId, bobDummy.contractId, sharedIou.contractId),
      )
      val sharedCreated = assertDefined(
        created.find(_.contractId == sharedIou.contractId),
        "The shared contract should be returned",
      )
      assertSameElements(
        sharedCreated.witnessParties,
        Seq(alice.getValue, bob.getValue),
        "Witnesses of a contract with two stakeholders",
      )
    }
  })

  test(
    "TXStreamFilterByNonExistentContractId",
    "Updates stream with filter by a non-existent contract ID should return an empty stream",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      _ <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(Set(nonExistentContractId), false),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      assertIsEmpty(transactions)
    }
  })

  test(
    "TXStreamFilterByExistingAndNonExistentContractIds",
    "Updates stream with filter by existing and non-existent contract IDs should return only the updates of the existing contracts",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      dummy1 <- ledger.create(party, new Dummy(party))
      _ <- ledger.create(party, new Dummy(party))
      dummy3 <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(
            Set(dummy1, nonExistentContractId, dummy3),
            false,
          ),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      assertEquals(
        "Only the existing selected contracts should be returned",
        transactions.flatMap(createdEvents).map(_.contractId),
        Vector(dummy1.contractId, dummy3.contractId),
      )
    }
  })

  test(
    "TXStreamFilterByContractIdOutsideOfRange",
    "Updates stream with filter by contract ID should respect the requested offset range",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      archivedBefore <- ledger.create(party, new Dummy(party))
      _ <- ledger.exercise(party, archivedBefore.exerciseDummyChoice1())
      archivedWithin <- ledger.create(party, new Dummy(party))
      begin <- ledger.currentEnd()
      archiveTx <- ledger.exercise(party, archivedWithin.exerciseDummyChoice1())
      end <- ledger.currentEnd()
      createdAfter <- ledger.create(party, new Dummy(party))
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = ledger.transactionsByContractId(
            Set(archivedBefore, archivedWithin, createdAfter),
            false,
          ),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      val tx = assertSingleton(
        "Only the archive within the range should be returned",
        transactions,
      )
      assertEquals("Update id", tx.updateId, archiveTx.updateId)
      assertEquals(
        "Only the archive of the contract created before the range should be returned",
        archivedEvents(tx).map(_.contractId),
        Vector(archivedWithin.contractId),
      )
      assertIsEmpty(createdEvents(tx))
    }
  })

  test(
    "TXStreamFilterByMalformedContractId",
    "Updates stream with filter by a malformed contract ID should be rejected",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      end <- ledger.currentEnd()
      failure <- ledger
        .transactions(
          ledger.getTransactionsRequestWithEnd(
            transactionFormat = ledger.transactionsByContractId(
              Set(new Dummy.ContractId("not-a-valid-contract-id")),
              false,
            ),
            end = Some(end),
          )
        )
        .mustFail("subscribing with a malformed contract id")
    } yield {
      assertGrpcError(
        failure,
        RequestValidationErrors.InvalidField,
        Some("contract_id"),
      )
    }
  })

  test(
    "TXStreamFilterByContractIdCombinedWithPartyFilter",
    "Updates stream with filter by contract ID combined with a party filter should be rejected",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      dummy <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()
      byContractId = ledger.transactionsByContractId(Set(dummy), false)
      byParty = ledger.eventFormat(verbose = false, parties = Some(Seq(party)))
      byPartyFailure <- ledger
        .transactions(
          ledger.getTransactionsRequestWithEnd(
            transactionFormat = byContractId.update(
              _.eventFormat.filtersByParty := byParty.filtersByParty
            ),
            end = Some(end),
          )
        )
        .mustFail("subscribing with both contract id and party filters")
      anyPartyFailure <- ledger
        .transactions(
          ledger.getTransactionsRequestWithEnd(
            transactionFormat = byContractId.update(
              _.eventFormat.filtersForAnyParty := ledger.filters()
            ),
            end = Some(end),
          )
        )
        .mustFail("subscribing with both contract id and any party filters")
    } yield {
      assertGrpcError(
        byPartyFailure,
        RequestValidationErrors.InvalidArgument,
        Some(
          "The submitted request has invalid arguments: filtersByContractId cannot be used together with filtersByParty"
        ),
      )
      assertGrpcError(
        anyPartyFailure,
        RequestValidationErrors.InvalidArgument,
        Some(
          "The submitted request has invalid arguments: filtersByContractId cannot be used together with filtersByParty"
        ),
      )
    }
  })

  test(
    "TXStreamFilterByContractIdReassignmentsAndTransactions",
    "Updates stream with filter by contract ID should return the transactions and the reassignments of the selected contract",
    allocate(SingleParty).expectingMinimumNumberOfSynchronizers(2),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    val (synchronizer1, synchronizer2) =
      inside(party.initialSynchronizers) { case Seq(synchronizer1, synchronizer2, _*) =>
        synchronizer1 -> synchronizer2
      }
    for {
      begin <- ledger.currentEnd()
      selected <- createDummyOnSynchronizer(ledger, party, synchronizer1)
      other <- createDummyOnSynchronizer(ledger, party, synchronizer1)
      (unassign, assign) <- reassign(ledger, party, selected, synchronizer1, synchronizer2)
      _ <- reassign(ledger, party, other, synchronizer1, synchronizer2)
      archiveTx <- ledger.exercise(party, selected.exerciseDummyChoice1())
      end <- ledger.currentEnd()
      updates <- ledger.updatesWithVariants(
        ledger.getUpdatesRequestWithEnd(
          transactionFormatO = Some(ledger.transactionsByContractId(Set(selected), false)),
          reassignmentsFormatO = Some(ledger.eventFormatByContractIds(Seq(selected), false)),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      assertLength(
        "The create, unassign, assign and archive of the selected contract should be returned",
        4,
        updates,
      ).discard
      val createUpdate = updates(0)
      val unassignUpdate = updates(1)
      val assignUpdate = updates(2)
      val archiveUpdate = updates(3)
      val createTx = assertDefined(createUpdate.transaction, "First update should be a transaction")
      assertEquals(
        "Created contract",
        createdEvents(createTx).map(_.contractId),
        Vector(selected.contractId),
      )
      assertEquals("Create synchronizer", createTx.synchronizerId, synchronizer1)

      val unassignReassignment =
        assertDefined(unassignUpdate.reassignment, "Second update should be a reassignment")
      assertEquals("Unassign update id", unassignReassignment.updateId, unassign.updateId)
      val unassigned = assertDefined(
        assertSingleton("Unassign events", unassignReassignment.events).event.unassigned,
        "Unassign reassignment should contain an unassigned event",
      )
      assertEquals("Unassigned contract", unassigned.contractId, selected.contractId)
      assertEquals("Unassign source", unassigned.source, synchronizer1)
      assertEquals("Unassign target", unassigned.target, synchronizer2)

      val assignReassignment =
        assertDefined(assignUpdate.reassignment, "Third update should be a reassignment")
      assertEquals("Assign update id", assignReassignment.updateId, assign.updateId)
      val assigned = assertDefined(
        assertSingleton("Assign events", assignReassignment.events).event.assigned,
        "Assign reassignment should contain an assigned event",
      )
      assertEquals(
        "Assigned contract",
        assigned.createdEvent.map(_.contractId),
        Some(selected.contractId),
      )
      assertEquals("Assign reassignment id", assigned.reassignmentId, unassigned.reassignmentId)
      assertEquals("Assign reassignment counter", assigned.reassignmentCounter, 1L)

      val archive =
        assertDefined(archiveUpdate.transaction, "Fourth update should be a transaction")
      assertEquals("Archive update id", archive.updateId, archiveTx.updateId)
      assertEquals("Archive synchronizer", archive.synchronizerId, synchronizer2)
      assertEquals(
        "Archived contract",
        archivedEvents(archive).map(_.contractId),
        Vector(selected.contractId),
      )
      assert(
        !updates.exists(_.reassignment.exists(_.events.exists { e =>
          e.event.unassigned.exists(_.contractId == other.contractId) ||
          e.event.assigned.exists(_.createdEvent.exists(_.contractId == other.contractId))
        })),
        "Reassignments of a contract which was not selected must not be returned",
      )
    }
  })

  test(
    "TXStreamFilterByContractIdInterfaceViewOnlyForImplementingTemplate",
    "Updates stream with filters by contract ID requesting an interface view should render the view only for contracts whose template implements the interface",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      begin <- ledger.currentEnd()
      implementing <- ledger.create(party, new T1(party, 1))
      notImplementing <- ledger.create(party, new Dummy(party))
      _ <- ledger.exercise(party, implementing.exerciseArchive())
      _ <- ledger.exercise(party, notImplementing.exerciseArchive())
      end <- ledger.currentEnd()
      transactions <- ledger.transactionsWithVariants(
        ledger.getTransactionsRequestWithEnd(
          transactionFormat = acsDeltaFormat(
            eventFormatByContractIds(
              ledger,
              Seq(implementing, notImplementing),
              ViewOnly,
            )
          ),
          begin = begin,
          end = Some(end),
        )
      )
    } yield {
      val created = transactions.flatMap(createdEvents)
      assertEquals(
        "Created contracts",
        created.map(_.contractId),
        Vector(implementing, notImplementing).map(_.contractId),
      )
      val createdById = created.map(c => c.contractId -> c).toMap
      assertProjection(
        "Contract implementing the interface",
        createdById(implementing.contractId),
        ViewOnly,
      )
      assertProjection(
        "Contract not implementing the interface",
        createdById(notImplementing.contractId),
        NoProjection,
      )

      val archived = transactions.flatMap(archivedEvents)
      assertEquals(
        "Archived contracts",
        archived.map(_.contractId),
        Vector(implementing, notImplementing).map(_.contractId),
      )
      val archivedById = archived.map(a => a.contractId -> a).toMap
      assertArchivedProjection(
        "Archived contract implementing the interface",
        archivedById(implementing.contractId),
        ViewOnly,
      )
      assertArchivedProjection(
        "Archived contract not implementing the interface",
        archivedById(notImplementing.contractId),
        NoProjection,
      )
    }
  })

  contractIdFilterReassignmentProjectionTest(
    "TXStreamFilterByContractIdReassignmentsProjections",
    "The transaction and the reassignment contract id filters should each apply only their own projection",
    Seq(
      // The created event blob requested only by the reassignment filter is rendered only for the assigned event
      Some(NoProjection) -> BlobOnly,
      // The created event blob requested only by the transaction filter is rendered only for the created event
      Some(BlobOnly) -> NoProjection,
      // The created event blob requested by the reassignment filter is rendered when no transactions are requested
      None -> BlobOnly,
      // Interface views requested only by the reassignment filter are rendered only for the assigned event
      Some(NoProjection) -> ViewOnly,
      // Interface views requested only by the transaction filter are rendered only for the created event
      Some(ViewOnly) -> NoProjection,
      // Interface views requested by the reassignment filter are rendered when no transactions are requested
      None -> ViewOnly,
      // Each filter applies only its own projection
      Some(BlobOnly) -> ViewOnly,
      Some(ViewOnly) -> BlobOnly,
    ),
  )

  test(
    "TXStreamBeginExclusiveExcludesBoundaryUpdate",
    "An update at exactly the beginExclusive offset must not be served (regression for the off-by-one on the stream's lower sequential-id bound)",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      responseA <- ledger.submitAndWaitForTransaction(
        ledger.submitAndWaitForTransactionRequest(party, new Dummy(party).create.commands)
      )
      exclusiveBoundary = responseA.getTransaction.offset

      _ <- ledger.create(party, new Dummy(party))
      end <- ledger.currentEnd()

      request = ledger.getTransactionsRequestWithEnd(
        transactionFormat = ledger.transactionFormat(Some(Seq(party))),
        begin = exclusiveBoundary,
        end = Some(end),
      )
      transactions <- ledger.transactions(request)
    } yield {
      assert(
        transactions.sizeIs == 1,
        s"Exactly one transaction should be served from exclusive offset $exclusiveBoundary, but ${transactions.size} were found at offsets: " +
          s"${transactions.map(_.offset).mkString(", ")}",
      )
      transactions.foreach(tx =>
        assert(
          tx.offset > exclusiveBoundary,
          s"The boundary update at offset $exclusiveBoundary must be excluded, but a transaction at offset ${tx.offset} was served.",
        )
      )
    }
  })

  test(
    "TXServeStreamInDescendingOrder",
    "Transaction with descendingOrder=true should be in descending order",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      dummies <- MonadUtil.sequentialTraverse(Range(0, 10))(_ =>
        ledger.create(party, new Dummy(party))
      )
      request <- ledger.getTransactionsRequest(
        transactionFormat =
          ledger.transactionFormat(Some(Seq(party)), transactionShape = LedgerEffects)
      )

      transactions <- ledger.transactions(
        request.update(_.descendingOrder := true)
      )
    } yield {
      assert(
        transactions.map(_.events.loneElement.getCreated.contractId) == dummies.reverse.map(
          _.contractId
        ),
        s"Expected contract ids in order ${dummies.reverse
            .map(_.contractId)}, got ${transactions.map(_.events.loneElement.getCreated.contractId)}",
      )
    }
  })

  test(
    "TXFetchFirstPageAsc",
    "Requesting a first page of should return the page containing the requested number of elements",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      contracts <- MonadUtil.sequentialTraverse(Range(0, 10))(_ =>
        ledger.create(party, new Dummy(party))
      )
      request <- ledger.getUpdatesPageRequest(
        transactionFormat =
          ledger.transactionFormat(Some(Seq(party)), transactionShape = LedgerEffects),
        pageSize = 5,
      )
      transactions <- ledger.transactionsSinglePage(request)
    } yield {
      assert(
        transactions.map(_.events.loneElement.getCreated.contractId) == contracts
          .take(5)
          .map(
            _.contractId
          ),
        s"Expected contract ids in order ${contracts
            .take(5)
            .map(_.contractId)}, got ${transactions.map(_.events.loneElement.getCreated.contractId)}",
      )
    }
  })

  test(
    "TXPagedFetchDynamicEnd",
    "Requesting paged updates with dynamic end should return a valid token after reaching an ledger end",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      rangeStart <- ledger.currentEnd()
      dummy1 <- ledger.create(party, new Dummy(party))
      dummy2 <- ledger.create(party, new Dummy(party))
      notDummy1 <- ledger.create(
        party,
        new Iou(party, party, "USD", java.math.BigDecimal.ONE, Nil.asJava),
      )
      ledgerEndAfterNotDummy <- ledger.currentEnd()
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        templateIds = Seq(Dummy.TEMPLATE_ID),
        transactionShape = LedgerEffects,
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = Some(rangeStart - 1L),
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = false,
        pageToken = None,
      )
      page1 <- ledger.getUpdatesPageRaw(request)
      _ = assert(page1.nextPageToken.nonEmpty, s"Expected page with next page token, got $page1")
      emptyPage <- ledger.getUpdatesPageRaw(
        request.update(_.pageToken := page1.nextPageToken.value)
      )
      dummy3 <- ledger.create(party, new Dummy(party))
      page2 <- ledger.getUpdatesPageRaw(
        request.update(_.pageToken := emptyPage.nextPageToken.value)
      )
    } yield {
      assert(
        page1.updates.map(
          _.update.transaction.value.events.loneElement.getCreated.contractId
        ) == Seq(dummy1.contractId, dummy2.contractId),
        s"Expected two first updates ${Seq(dummy1.contractId, dummy2.contractId)}, but got ${page1.updates.map(
            _.update.transaction.value.events.loneElement.getCreated.contractId
          )}",
      )
      assert(
        page1.highestPageOffsetInclusive >= ledgerEndAfterNotDummy,
        s"highestPageOffsetInclusive range end does not cover not-dummy contract id",
      )
      assert(emptyPage.updates.isEmpty, s"Expected empty page, got ${emptyPage.updates}")
      // Other participant activity can move the ledger end without adding an update we see here,
      // so an empty page can still cover a non-empty range. It just must not run backwards.
      assertGreaterOrEquals(
        "empty page range must not run backwards",
        emptyPage.highestPageOffsetInclusive,
        emptyPage.lowestPageOffsetExclusive,
      )
      assertEquals(
        "empty page range should be a continuation of page1 range",
        emptyPage.lowestPageOffsetExclusive,
        page1.highestPageOffsetInclusive,
      )
      assertEquals(
        "page2 range should be a continuation of the empty page range",
        page2.lowestPageOffsetExclusive,
        emptyPage.highestPageOffsetInclusive,
      )
      assert(
        page2.nextPageToken.nonEmpty,
        "Token at the last page should be non-empty",
      )
      assert(
        page2.updates.loneElement.update.transaction.value.events.loneElement.getCreated.contractId == dummy3.contractId,
        s"Second non-empty page should contain ${dummy3.contractId} contract, but got ${page2.updates.loneElement.update.transaction.value.events.loneElement.getCreated.contractId}",
      )
    }
  })

  test(
    "TXPagedFetchDescendingOrderBeyondEnd",
    "Requesting an updates page with a range range beyond ledger end and descending order should fail",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      rangeStart <- ledger.currentEnd()
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = Some(rangeStart - 1L),
        endOffsetInclusive = Some(rangeStart + 2L), // Beyond the end
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = true,
        pageToken = None,
      )

      failure <- ledger
        .getUpdatesPageRaw(request)
        .mustFail("Requesting descending page beyond ledger end should fail")
    } yield {
      assertGrpcError(
        failure,
        RequestValidationErrors.OffsetAfterLedgerEnd,
        Some("is after ledger end"),
      )
    }
  })

  test(
    "TXPagedDynamicStartEndAscending",
    "Requesting update pages in ascending order with dynamic start end end should yield all transactions",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      contracts <- MonadUtil
        .sequentialTraverse(Range(0, 10))(_ => ledger.create(party, new Dummy(party)))
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = false,
        pageToken = None,
      )
      (transactions, token) <- fetchNPages(ledger)(request, 5)
    } yield {
      assert(
        contracts.sizeIs == transactions.length,
        s"Expected ${contracts.length} transactions, got ${transactions.length}, got ids: ${transactions
            .map(_.update.transaction.value.events.loneElement.getCreated.contractId)}, wanted: ${contracts
            .map(_.contractId)}",
      )
      assert(
        transactions.map(
          _.update.transaction.value.events.loneElement.getCreated.contractId
        ) == contracts.map(_.contractId),
        s"Expected ${contracts.reverse
            .map(_.contractId)} in this order, got ${transactions
            .map(_.update.transaction.value.events.loneElement.getCreated.contractId)}",
      )
      assert(
        token.nonEmpty,
        s"Continuation token from the last page should contain page token, but the token was missing",
      )
    }
  })

  test(
    "TXPagedDynamicStartEndDescending",
    "Requesting update pages in descending order with dynamic start end end should yield all transactions in descending order",
    allocate(SingleParty),
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      contracts <- MonadUtil
        .sequentialTraverse(Range(0, 10))(_ => ledger.create(party, new Dummy(party)))
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = true,
        pageToken = None,
      )
      transactions <- ledger.transactionsAllPages(request, None)
    } yield {
      assert(
        transactions.map(
          _.update.transaction.value.events.loneElement.getCreated.contractId
        ) == contracts.reverse.map(_.contractId),
        s"Expected ${contracts.reverse
            .map(_.contractId)} in this order, got ${transactions
            .map(_.update.transaction.value.events.loneElement.getCreated.contractId)}",
      )
    }
  })

  test(
    "TXPagedDynamicPruningStartEndDescending",
    "Requesting update pages in descending order with dynamic start end end should yield all transactions until pruning is reached",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      // Move the ledger end forward
      dummy1 <- ledger.create(party, new Dummy(party))
      pruningOffset <- ledger.currentEnd()
      dummy2 <- ledger.create(party, new Dummy(party))
      dummy3 <- ledger.create(party, new Dummy(party))

      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = true,
        pageToken = None,
      )

      firstPage <- ledger.getUpdatesPageRaw(request)
      _ <- ledger.pruneCantonSafe(pruningOffset, party)
      secondPage <- ledger.getUpdatesPageRaw(
        request.update(_.pageToken := firstPage.nextPageToken.value)
      )
    } yield {
      assert(
        secondPage.updates.isEmpty,
        s"The second page of dynamic bound response should updates should be empty due to pruning, but is ${secondPage.updates}",
      )
      assert(
        secondPage.lowestPageOffsetExclusive == pruningOffset,
        s"The second page should end at pruning bound $pruningOffset, but was ${secondPage.lowestPageOffsetExclusive} instead",
      )
      ()
    }
  })

  test(
    "TXPagedDynamicPruningInJustAfterThePageDescending",
    "Requesting update pages in descending order with dynamic start end end should yield all transactions until reaching the pruning offset after the last page",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      // Move the ledger end forward
      dummy1 <- ledger.create(party, new Dummy(party))
      pruningOffset <- ledger.currentEnd()
      dummy2 <- ledger.create(party, new Dummy(party))
      dummy3 <- ledger.create(party, new Dummy(party))
      dummy4 <- ledger.create(party, new Dummy(party))

      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = true,
        pageToken = None,
      )

      firstPage <- ledger.getUpdatesPageRaw(request)
      _ <- ledger.pruneCantonSafe(pruningOffset, party)
      secondPage <- ledger.getUpdatesPageRaw(
        request.update(_.pageToken := firstPage.nextPageToken.value)
      )
    } yield {
      compareContractIds(
        "Second page should contain only one element due to pruning",
        secondPage.updates,
        Seq(dummy2),
      )
      assert(
        secondPage.nextPageToken.isEmpty,
        "The second page should not have a next page token as the contents after it are pruned",
      )
      assert(
        secondPage.lowestPageOffsetExclusive == pruningOffset,
        s"The second page should end at pruning bound $pruningOffset, but was ${secondPage.lowestPageOffsetExclusive} instead",
      )
      ()
    }
  })

  test(
    "TXPagedDynamicPruningStartEndInPageBoundaryDescending",
    "Requesting update pages in descending order with dynamic start end end should yield all transactions until pruning is reached in page boundary",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      // Move the ledger end forward
      dummy1 <- ledger.create(party, new Dummy(party))
      pruningOffset <- ledger.currentEnd()
      dummy2 <- ledger.create(party, new Dummy(party))
      dummy3 <- ledger.create(party, new Dummy(party))
      dummy4 <- ledger.create(party, new Dummy(party))
      dummy5 <- ledger.create(party, new Dummy(party))

      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = true,
        pageToken = None,
      )

      firstPage <- ledger.getUpdatesPageRaw(request)
      _ <- ledger.pruneCantonSafe(pruningOffset, party)
      secondPage <- ledger.getUpdatesPageRaw(
        request.update(_.pageToken := firstPage.nextPageToken.value)
      )
    } yield {
      compareContractIds("First page contain two elements", firstPage.updates, Seq(dummy5, dummy4))
      compareContractIds(
        "Second page should contain two elements",
        secondPage.updates,
        Seq(dummy3, dummy2),
      )
      assert(
        secondPage.nextPageToken.isEmpty,
        s"The second page should not have a next page token as the contents after it are pruned. However, the second page token was ${secondPage.nextPageToken}",
      )
      assert(
        secondPage.lowestPageOffsetExclusive == pruningOffset,
        s"The second page should end at pruning bound $pruningOffset, but was ${secondPage.lowestPageOffsetExclusive} instead",
      )
      ()
    }
  })

  test(
    "TXPagedDynamicStartAscendingPruning",
    "Ascending page update stream should start at pruning offset",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      // Move the ledger end forward
      dummy1 <- ledger.create(party, new Dummy(party))
      pruningOffset <- ledger.currentEnd()
      dummy2 <- ledger.create(party, new Dummy(party))
      dummy3 <- ledger.create(party, new Dummy(party))
      lastOffset <- ledger.currentEnd()
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = Some(lastOffset),
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = false,
        pageToken = None,
      )
      _ <- ledger.pruneCantonSafe(pruningOffset, party)
      firstPage <- ledger.getUpdatesPageRaw(request)
    } yield {
      compareContractIds("First page contains two elements", firstPage.updates, Seq(dummy2, dummy3))
      assert(
        firstPage.nextPageToken.isEmpty,
        s"There should not be a next page. However, the next page token was ${firstPage.nextPageToken}",
      )
      assert(
        firstPage.lowestPageOffsetExclusive == pruningOffset,
        s"The second page should end at pruning bound $pruningOffset, but was ${firstPage.lowestPageOffsetExclusive} instead",
      )
      ()
    }
  })

  test(
    "TXPagedAscendingPruningCatchesUp",
    "Ascending page fetch should fail if pruning catches it",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      // Move the ledger end forward
      dummy1 <- ledger.create(party, new Dummy(party))
      dummy2 <- ledger.create(party, new Dummy(party))
      dummy3 <- ledger.create(party, new Dummy(party))
      pruningOffset <- ledger.currentEnd()
      dummy4 <- ledger.create(party, new Dummy(party))
      lastOffset <- ledger.currentEnd()
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = None,
        endOffsetInclusive = None,
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = false,
        pageToken = None,
      )
      firstPage <- ledger.getUpdatesPageRaw(request)
      _ <- ledger.pruneCantonSafe(pruningOffset, party)
      err <- ledger
        .getUpdatesPageRaw(request.update(_.pageToken := firstPage.getNextPageToken))
        .mustFail(
          s"Second page fetch should fail as it interferes with pruning, first page contents: ${firstPage.updates}"
        )
    } yield {
      compareContractIds("First page contains two elements", firstPage.updates, Seq(dummy1, dummy2))
      assertGrpcError(
        err,
        RequestValidationErrors.ParticipantPrunedDataAccessed,
        Some("precedes pruned offset"),
      )
    }
  })

  test(
    "TXPagedAscendingPruningBehindEnd",
    "Ascending page fetch should fail if pruning offset goes beyond query end",
    allocate(SingleParty),
    runConcurrently = false,
  )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
    for {
      // Move the ledger end forward
      beginExclusive <- ledger.currentEnd()
      dummy1 <- ledger.create(party, new Dummy(party))
      dummy2 <- ledger.create(party, new Dummy(party))
      endInclusive <- ledger.currentEnd()
      dummy3 <- ledger.create(party, new Dummy(party))
      dummy4 <- ledger.create(party, new Dummy(party))
      pruningOffset <- ledger.currentEnd()
      dummy5 <- ledger.create(party, new Dummy(party)) // One more to make pruning possible
      transactionFormat = ledger.transactionFormat(
        Some(Seq(party)),
        transactionShape = LedgerEffects,
        templateIds = Seq(Dummy.TEMPLATE_ID),
      )
      request = GetUpdatesPageRequest(
        beginOffsetExclusive = Some(beginExclusive),
        endOffsetInclusive = Some(endInclusive),
        maxPageSize = Some(2),
        updateFormat = Some(
          UpdateFormat(
            includeTransactions = Some(transactionFormat),
            includeReassignments = None,
            includeTopologyEvents = None,
            includeTransactionsAndReassignments = None,
          )
        ),
        descendingOrder = false,
        pageToken = None,
      )
      _ <- ledger.pruneCantonSafe(pruningOffset, party)
      err <- ledger
        .getUpdatesPageRaw(request)
        .mustFail(
          s"First strict page fetch should fail as it interferes with pruning"
        )
    } yield {
      assertGrpcError(
        err,
        RequestValidationErrors.ParticipantPrunedDataAccessed,
        Some("precedes pruned offset"),
      )
    }
  })

  private val nonExistentContractId: ContractId[Dummy] =
    new Dummy.ContractId(LfContractId.V1.assertFromString("00" * 32 + "0001").coid)

  private def createDummyOnSynchronizer(
      ledger: ParticipantTestContext,
      party: Party,
      synchronizerId: String,
  )(implicit ec: ExecutionContext): Future[Dummy.ContractId] =
    createOnSynchronizer(ledger, party, new Dummy(party), synchronizerId)
      .map(new Dummy.ContractId(_))

  /** Creates the contract on the given synchronizer and returns its contract id. */
  private def createOnSynchronizer(
      ledger: ParticipantTestContext,
      party: Party,
      template: Template,
      synchronizerId: String,
  )(implicit ec: ExecutionContext): Future[String] =
    ledger
      .submitAndWaitForTransaction(
        ledger
          .submitAndWaitForTransactionRequest(party, template.create.commands)
          .update(_.commands.synchronizerId := synchronizerId)
      )
      .map { response =>
        val created = assertSingleton(
          "A single contract should be created",
          response.transaction.toList.flatMap(createdEvents),
        )
        created.contractId
      }

  private implicit val t1Companion: ContractCompanion.WithoutKey[T1.Contract, T1.ContractId, T1] =
    T1.COMPANION.withPackageId(testDars.SemanticTestDar.packageId)

  private val interfaceIId = I.TEMPLATE_ID.withPackageId(testDars.SemanticTestDar.packageId).toV1

  private def contractIdFilterReassignmentProjectionTest(
      shortIdentifier: String,
      description: String,
      cases: Seq[(Option[ContractProjection], ContractProjection)],
  ): Unit =
    test(
      shortIdentifier,
      description,
      allocate(SingleParty).expectingMinimumNumberOfSynchronizers(2),
    )(implicit ec => { case Participants(Participant(ledger, Seq(party))) =>
      val (synchronizer1, synchronizer2) =
        inside(party.initialSynchronizers) { case Seq(synchronizer1, synchronizer2, _*) =>
          synchronizer1 -> synchronizer2
        }
      for {
        begin <- ledger.currentEnd()
        contract <- createOnSynchronizer(ledger, party, new T1(party, 1), synchronizer1)
          .map(new T1.ContractId(_))
        _ <- reassign(ledger, party, contract, synchronizer1, synchronizer2)
        _ <- ledger.exercise(party, contract.exerciseArchive())
        end <- ledger.currentEnd()
        _ <- MonadUtil.sequentialTraverse(cases) {
          case (transactionProjectionO, reassignmentProjection) =>
            verifyContractIdFilterReassignmentProjection(
              ledger,
              contract,
              begin,
              end,
              transactionProjectionO,
              reassignmentProjection,
            )
        }
      } yield ()
    })

  private def verifyContractIdFilterReassignmentProjection(
      ledger: ParticipantTestContext,
      contract: T1.ContractId,
      begin: Long,
      end: Long,
      transactionProjection: Option[ContractProjection],
      reassignmentProjection: ContractProjection,
  )(implicit ec: ExecutionContext): Future[Unit] = {
    val clue =
      s"[transaction projection: $transactionProjection, reassignment projection: $reassignmentProjection]"
    ledger
      .updatesWithVariants(
        ledger.getUpdatesRequestWithEnd(
          transactionFormatO = transactionProjection.map(projection =>
            acsDeltaFormat(eventFormatByContractIds(ledger, Seq(contract), projection))
          ),
          reassignmentsFormatO =
            Some(eventFormatByContractIds(ledger, Seq(contract), reassignmentProjection)),
          begin = begin,
          end = Some(end),
        )
      )
      .map { updates =>
        val transactions = updates.flatMap(_.transaction)
        val created = transactions.flatMap(createdEvents)
        val archived = transactions.flatMap(archivedEvents)
        transactionProjection match {
          case Some(transactionProjection) =>
            val createdEvent = assertSingleton(s"$clue Created events", created)
            assertEquals(s"$clue Created contract", createdEvent.contractId, contract.contractId)
            assertProjection(s"$clue Created event", createdEvent, transactionProjection)
            val archivedEvent = assertSingleton(s"$clue Archived events", archived)
            assertEquals(s"$clue Archived contract", archivedEvent.contractId, contract.contractId)
            assertArchivedProjection(s"$clue Archived event", archivedEvent, transactionProjection)
          case None =>
            assert(
              transactions.isEmpty,
              s"$clue No transactions should be returned, got: $transactions",
            )
        }
        val assigned = assertSingleton(
          s"$clue Assigned events",
          updates
            .flatMap(_.reassignment)
            .flatMap(_.events)
            .flatMap(_.event.assigned)
            .flatMap(_.createdEvent),
        )
        assertEquals(s"$clue Assigned contract", assigned.contractId, contract.contractId)
        assertProjection(s"$clue Assigned event", assigned, reassignmentProjection)
      }
  }

  /** An event format with one contract id filter per entry, requesting a projection. */
  private def eventFormatByContractIds(
      ledger: ParticipantTestContext,
      contractIds: Seq[ContractId[?]],
      projection: ContractProjection,
  ): EventFormat =
    ledger.eventFormatByContractIds(
      contractIds,
      includeCreatedEventBlob = projection.createdEventBlob,
      includeInterfaceViews = if (projection.interfaceView) Seq(I.TEMPLATE_ID) else Seq.empty,
    )

  private def acsDeltaFormat(eventFormat: EventFormat): TransactionFormat =
    TransactionFormat(
      eventFormat = Some(eventFormat),
      transactionShape = TRANSACTION_SHAPE_ACS_DELTA,
    )

  private def assertProjection(
      clue: String,
      created: CreatedEvent,
      expected: ContractProjection,
  ): Unit = {
    assertEquals(
      s"$clue: created event blob included",
      !created.createdEventBlob.isEmpty,
      expected.createdEventBlob,
    )
    if (expected.interfaceView) {
      val view = assertSingleton(s"$clue: interface views", created.interfaceViews)
      assertEquals(s"$clue: interface view id", view.interfaceId, Some(interfaceIId))
      assertEquals(s"$clue: interface view status", view.viewStatus.map(_.code), Some(0))
    } else
      assertEquals(s"$clue: interface views", created.interfaceViews, Seq.empty)
  }

  /** Asserts that the archived event lists the implemented interface `I` exactly when its view was
    * requested. The created event blob has no counterpart in archivals.
    */
  private def assertArchivedProjection(
      clue: String,
      archived: ArchivedEvent,
      expected: ContractProjection,
  ): Unit =
    assertEquals(
      s"$clue: implemented interfaces",
      archived.implementedInterfaces,
      if (expected.interfaceView) Seq(interfaceIId) else Seq.empty,
    )

  /** Unassigns the contract from the source and assigns it to the target synchronizer. Returns the
    * unassign and the assign reassignments.
    */
  private def reassign(
      ledger: ParticipantTestContext,
      party: Party,
      contractId: ContractId[?],
      source: String,
      target: String,
  )(implicit ec: ExecutionContext): Future[(Reassignment, Reassignment)] = {
    def submit(command: ReassignmentCommand.Command): Future[Reassignment] =
      ledger
        .submitAndWaitForReassignment(
          SubmitAndWaitForReassignmentRequest(
            reassignmentCommands = Some(
              ReassignmentCommands(
                workflowId = "",
                userId = ledger.userId,
                commandId = UUID.randomUUID().toString,
                submitter = party,
                submissionId = UUID.randomUUID().toString,
                commands = Seq(ReassignmentCommand(command)),
                accountId = "",
              )
            ),
            eventFormat = Some(ledger.eventFormat(verbose = false, parties = Some(Seq(party)))),
          )
        )
        .map(response => assertDefined(response.reassignment, "Reassignment should be returned"))

    for {
      unassign <- submit(
        ReassignmentCommand.Command.UnassignCommand(
          UnassignCommand(
            contractId = contractId.contractId,
            source = source,
            target = target,
            overrideSourceValidationPackageId = None,
            overrideTargetValidationPackageId = None,
          )
        )
      )
      unassigned = assertDefined(
        unassign.events.headOption.flatMap(_.event.unassigned),
        "Unassign reassignment should contain an unassigned event",
      )
      assign <- submit(
        ReassignmentCommand.Command.AssignCommand(
          AssignCommand(
            reassignmentId = unassigned.reassignmentId,
            source = source,
            target = target,
          )
        )
      )
    } yield (unassign, assign)
  }

  private def fetchNPages(ledger: ParticipantTestContext)(
      request: GetUpdatesPageRequest,
      count: Int,
      transactions: Seq[GetUpdateResponse] = Seq(),
  )(implicit ec: ExecutionContext): Future[(Seq[GetUpdateResponse], Option[ByteString])] =
    ledger.getUpdatesPageRaw(request).flatMap { response =>
      val remainingPages = count - 1
      response.nextPageToken match {
        case token if remainingPages == 0 =>
          Future.successful((transactions ++ response.updates, token))
        case None if remainingPages > 0 =>
          Future.failed(
            new AssertionError(s"Expected $remainingPages more pages, but got no next page token")
          )
        case Some(token) =>
          fetchNPages(ledger)(
            request.update(_.pageToken := token),
            remainingPages,
            transactions ++ response.updates,
          )
        case _ => Future.failed(new IllegalArgumentException("remaining pages is negative"))
      }
    }

  private def compareContractIds(
      clue: String,
      updates: Seq[GetUpdateResponse],
      expectedIds: Seq[ContractId[?]],
  ): Unit =
    assert(
      updates.map(
        _.update.transaction.value.events.loneElement.getCreated.contractId
      ) == expectedIds.map(_.contractId),
      s"$clue, Expected: ${expectedIds.map(_.contractId)}, got ${updates
          .map(_.update.transaction.value.events.loneElement.getCreated.contractId)}",
    )
}

object UpdateServiceStreamsIT {

  /** The projection requested by a contract id filter: whether to render the created event blob and
    * the view of the interface `I`.
    */
  final case class ContractProjection(createdEventBlob: Boolean, interfaceView: Boolean)

  val NoProjection: ContractProjection =
    ContractProjection(createdEventBlob = false, interfaceView = false)
  val BlobOnly: ContractProjection =
    ContractProjection(createdEventBlob = true, interfaceView = false)
  val ViewOnly: ContractProjection =
    ContractProjection(createdEventBlob = false, interfaceView = true)
  val BlobAndView: ContractProjection =
    ContractProjection(createdEventBlob = true, interfaceView = true)
}
