// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.validation

import cats.data.EitherT
import cats.implicits.toTraverseOps
import com.daml.ledger.javaapi.data.Command
import com.daml.ledger.javaapi.data.codegen.{Created, Update}
import com.digitalasset.canton.BaseTest.getResourcePath
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{LoggingConfig, ProcessingTimeout}
import com.digitalasset.canton.crypto.TestSalt
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.damltests.modelconformance.v1.java.modelconformanceexamples.ExceptionTester
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ActionDescription.ExerciseActionDescription
import com.digitalasset.canton.examples.java.cycle.Cycle
import com.digitalasset.canton.examples.java.paint.OfferToPaintHouseByPainter
import com.digitalasset.canton.ledger.participant.state.SubmitterInfo
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.metrics.CommonMockMetrics
import com.digitalasset.canton.participant.protocol.EngineController.{
  EngineAbortStatus,
  GetEngineAbortStatus,
}
import com.digitalasset.canton.participant.protocol.LedgerEffectAbsolutizer.ViewAbsoluteLedgerEffect
import com.digitalasset.canton.participant.protocol.TransactionProcessingSteps
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentDataHelpers.TestValidator
import com.digitalasset.canton.participant.protocol.submission.TransactionTreeFactory.{
  ContractLookupError,
  TooFewSalts,
}
import com.digitalasset.canton.participant.protocol.submission.{
  SeedGenerator,
  TransactionConfirmationRequestFactory,
  TransactionTreeFactory,
}
import com.digitalasset.canton.participant.protocol.validation.CheckOutcome.*
import com.digitalasset.canton.participant.protocol.validation.ModelConformanceChecker.{
  DAMLeError,
  ErrorWithSubTransaction,
  LazyAsyncReInterpretationMap,
  Result,
  TransactionTreeError,
  UnvettedPackages,
  ViewReconstructionError,
}
import com.digitalasset.canton.participant.store.ContractLookup
import com.digitalasset.canton.participant.util.DAMLe
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.{ParticipantPermission, VettedPackage}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ContractHasher, ContractValidator, RoseTree, TestEngine}
import com.digitalasset.canton.version.InterpretationConfig
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasExecutionContext,
  LfPackageId,
  LfPartyId,
  LfVersioned,
  ProtocolVersionChecksAnyWordSpec,
  config,
}
import com.digitalasset.daml.lf
import com.digitalasset.daml.lf.data.Ref.FullReference
import com.digitalasset.daml.lf.data.{Bytes, Ref}
import com.digitalasset.daml.lf.engine.Error.Interpretation.DamlException
import com.digitalasset.daml.lf.engine.{Error, Error as LfError}
import com.digitalasset.daml.lf.interpretation.Error.ContractNotFound
import com.digitalasset.daml.lf.transaction.*
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.nonempty.NonEmptyUtil
import monocle.macros.GenLens
import monocle.{Lens, Traversal}
import org.mockito.MockitoSugar
import org.scalatest.LoneElement.convertToCollectionLoneElementWrapper
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatest.{Assertion, EitherValues, OptionValues}

import scala.annotation.tailrec
import scala.collection.convert.AsJavaExtensions
import scala.util.{Failure, Random, Success, Try}

class ModelConformanceCheckerTest
    extends AnyWordSpecLike
    with BaseTest
    with HasExecutionContext
    with ProtocolVersionChecksAnyWordSpec
    with MockitoSugar
    with FailOnShutdown {

  import ModelConformanceCheckerTest.*

  private val getEngineAbortStatus: GetEngineAbortStatus = () => EngineAbortStatus.notAborted
  private val symbolicCrypto =
    SymbolicCrypto.create(testedReleaseProtocolVersion, ProcessingTimeout(), loggerFactory)
  private val pureCrypto = symbolicCrypto.pureCrypto
  private val seedGenerator = new SeedGenerator(pureCrypto)
  private val participantId: ParticipantId = DefaultTestIdentities.participant1
  private val mediatorGroup = MediatorGroupRecipient(NonNegativeInt.zero)
  private val modelConformanceExamplesPath: String = getResourcePath(
    "ModelConformanceExamples-1.0.0.dar"
  )
  private val testEngine = new TestEngine(
    packagePaths = Seq(CantonExamplesPath, modelConformanceExamplesPath),
    interpretationConfig = InterpretationConfig.forProtocolVersion(testedProtocolVersion),
    loggerFactory = loggerFactory,
  )

  private val contractHasher =
    ContractHasher(testEngine.engine, testEngine.packageResolver)
  private val transactionTreeFactory: TransactionTreeFactory =
    TransactionConfirmationRequestFactory(
      participantId,
      DefaultTestIdentities.physicalSynchronizerId,
    )(
      pureCrypto,
      contractHasher,
      seedGenerator,
      LoggingConfig(),
      useLegacyContractIdVersionV11 = false,
      loggerFactory,
      CommonMockMetrics.transactionViewMetrics,
    ).transactionTreeFactory

  private val exampleFactory = new ExampleFactory(testEngine)

  // All futures should evaluate (almost) immediately, as everything is in memory
  private val nonZeroDuration = config.NonNegativeDuration.ofSeconds(10)
  private def awaitFUS[R](fus: FutureUnlessShutdown[R]): R =
    nonZeroDuration.awaitUS("awaitFUS")(fus).failOnShutdown

  private def awaitEitherT[L, R](eitherT: EitherT[FutureUnlessShutdown, L, R]): Either[L, R] =
    awaitFUS(eitherT.value)

  private val partyParticipants: Map[LfPartyId, ParticipantId] = Map(
    DefaultTestIdentities.party1.toLf -> DefaultTestIdentities.participant1,
    DefaultTestIdentities.party2.toLf -> DefaultTestIdentities.participant2,
    DefaultTestIdentities.party3.toLf -> DefaultTestIdentities.participant3,
  )

  private def buildTopologySnapshotFor(example: Example): TopologySnapshot = {

    val vettedPackages = example.requiredVettedPackages.map(p => VettedPackage(p, None, None)).toSeq
    val informees = example.tx.informees
    val participants = informees.map(partyParticipants)

    val topology = informees.view.map { partyId =>
      val participantId = partyParticipants(partyId)
      partyId -> Map(participantId -> ParticipantPermission.Confirmation)
    }.toMap
    val packages = participants.view.map(pId => pId -> vettedPackages).toMap

    buildTopologySnapshot(topology, packages)
  }

  private def buildTopologySnapshot(
      topology: Map[LfPartyId, Map[ParticipantId, ParticipantPermission]],
      packages: Map[ParticipantId, Seq[VettedPackage]] = Map.empty,
  ): TopologySnapshot = {
    val testingIdentityFactory = TestingIdentityFactory(
      TestingTopology.from(
        topology = topology,
        packages = packages,
      ),
      loggerFactory,
      TestSynchronizerParameters.defaultDynamic,
      symbolicCrypto,
    )
    testingIdentityFactory.topologySnapshot()
  }

  private def buildUnderTest(
      contractValidator: ContractValidator = ContractValidator.AllowAll
  ): ModelConformanceChecker = {

    val damlE: DAMLe = new DAMLe(
      resolvePackage = testEngine.packageResolver,
      engine = testEngine.engine,
      interpretationConfig = InterpretationConfig.forProtocolVersion(testedProtocolVersion),
      participantId = participantId,
      loggerFactory = loggerFactory,
    )

    new ModelConformanceChecker(
      participantId = participantId,
      reinterpreter = damlE,
      transactionTreeFactory = transactionTreeFactory,
      contractValidator = contractValidator,
      packageResolver = testEngine.packageResolver,
      parallelism = PositiveInt.tryCreate(100),
      protocolVersion = testedProtocolVersion,
      legacyContractV11StoreCheck =
        LegacyContractV11StoreCheck.Enabled(mock[ContractLookup], PositiveInt.tryCreate(100)),
      hashOps = symbolicCrypto.pureCrypto,
      loggerFactory = loggerFactory,
    )
  }

  private def isSubview(parent: ViewPositionFromRoot, child: ViewPositionFromRoot): Boolean =
    child.position.startsWith(parent.position)

  private def findParentPositions(
      viewPositions: Seq[ViewPositionFromRoot]
  ): Seq[ViewPositionFromRoot] = {
    @tailrec
    def go(
        todo: List[ViewPositionFromRoot],
        done: Set[ViewPositionFromRoot],
    ): Set[ViewPositionFromRoot] =
      todo match {
        case viewPos :: tail =>
          if (!done.exists(d => isSubview(d, viewPos))) {
            go(tail, done + viewPos)
          } else {
            go(tail, done)
          }
        case Nil => done
      }
    go(viewPositions.toList, Set.empty).toSeq
  }

  private val MainViewTree: FullTransactionViewTree => Seq[FullTransactionViewTree] = Seq(_)

  private def projectionsFor(
      party: PartyId
  )(fvt: FullTransactionViewTree): Seq[FullTransactionViewTree] = {

    val viewPositionsForParty: Seq[ViewPositionFromRoot] = for {
      (rootView, index) <- fvt.tree.rootViews.unblindedElementsWithIndex
      viewPos <- rootView.allSubviewsWithPosition(index +: ViewPosition.root).collect {
        case (view, viewPos)
            if view.viewCommonData.tryUnwrap.viewConfirmationParameters.informees
              .contains(party.toLf) =>
          viewPos
      }
    } yield viewPos.reverse

    // Having both the parent and a child will result in merge failure (due to duplicate creations for example).
    val parentPositions = findParentPositions(viewPositionsForParty)

    parentPositions.map(viewPos =>
      FullTransactionViewTree.tryCreate(fvt.tree.tryBlindForTransactionViewTree(viewPos))
    )
  }

  "When provided with valid input" should {

    val underTest: ModelConformanceChecker = buildUnderTest()

    "pass create Cycle example" in {
      verifyExample(underTest, exampleFactory.createCycle())
    }

    "pass exercise Cycle example" in {
      verifyExample(underTest, exampleFactory.exerciseCycle())
    }

    "pass accept paint offer example" in {
      verifyExample(underTest, exampleFactory.acceptPaintOffer())
    }

    "pass multi reader example" in {
      verifyExample(underTest, exampleFactory.multiReaderLookup())
    }

    "pass multi create example" in {
      verifyExample(underTest, exampleFactory.multiReaderCreate())
    }
  }

  // Exceptions can only be caught if there have not been ledger modifications
  // inside the try-catch block. This section tests allowable modifications (no choice execution, non consuming execution)
  // and ones that are not allowed (contract creation, consuming execution).
  "When exceptions are thrown during submission" should {

    val underTest: ModelConformanceChecker = buildUnderTest()

    "exceptionTesterFail" in {
      val example = exampleFactory.exceptionTesterFail()
      verifyExample(underTest, example)
    }

    "exceptionTesterNonConsumingExec" in {
      val example = exampleFactory.exceptionTesterNonConsumingExec()
      verifyExample(underTest, example)
    }

    "pass with projected views" in {

      // This example has a top level view visible to Alice and two subviews visible to Bob
      val example = exampleFactory.multiReaderCreate()

      // Top level subview is complete
      verifyExample(underTest, example, projectionsFor(exampleFactory.alice))
      verifyExample(underTest, example, projectionsFor(exampleFactory.bob))

    }

  }

  "When transaction tree has been manipulated" should {

    val underTest: ModelConformanceChecker = buildUnderTest()

    "fail if package is not in store" in {

      val duffPackageId = LfPackageId.assertFromString("duff-package-id")

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.actionDescriptionUnsafe)
          .andThen(ActionDescription.Optics.exercise)
          .andThen(ExerciseActionDescription.Optics.templateIdUnsafe)
          .andThen(LfLenses.fullReferencePkg[LfPackageId])
          .replace(duffPackageId)

      val expected = Ref.PackageRef.assertFromString(duffPackageId)

      inside(checkExample(underTest, exampleFactory.exerciseCycle(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) {
            case ModelConformanceChecker.DAMLeError(
                  DAMLe.EngineError(Error.Package(LfError.Package.MissingPackage(actual, _))),
                  _,
                ) =>
              actual shouldBe expected
          }
      }

    }

    "fail if an un-vetted package is used (no submission topology snapshot)" in {
      val example = exampleFactory.exerciseCycle()
      val topologySnapshot = buildTopologySnapshot(
        topology =
          Map(example.actAs.toLf -> Map(participantId -> ParticipantPermission.Confirmation))
      )
      inside(checkExample(underTest, example, topologySnapshot, Seq(_))) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) {
            case ModelConformanceChecker.UnvettedPackages(actual, dueToTopologyChange) =>
              actual shouldBe Map(participantId -> example.requiredVettedPackages)
              dueToTopologyChange shouldBe false
          }
      }
    }

    "fail if an un-vetted package is used (also un-vetted at submission)" in {
      val example = exampleFactory.exerciseCycle()
      val topologySnapshot = buildTopologySnapshot(
        topology =
          Map(example.actAs.toLf -> Map(participantId -> ParticipantPermission.Confirmation))
      )
      inside(
        checkExample(
          underTest,
          example,
          topologySnapshot,
          Seq(_),
          submissionTopologySnapshotO = Some(topologySnapshot),
        )
      ) { case ModelConformanceRejection(err) =>
        inside(err.errors.head) {
          case ModelConformanceChecker.UnvettedPackages(actual, dueToTopologyChange) =>
            actual shouldBe Map(participantId -> example.requiredVettedPackages)
            dueToTopologyChange shouldBe false
        }
      }
    }

    "fail with dueToTopologyChange = true if package was vetted at submission but un-vetted at sequencing" in {
      val example = exampleFactory.exerciseCycle()
      val sequencingSnapshot = buildTopologySnapshot(
        topology =
          Map(example.actAs.toLf -> Map(participantId -> ParticipantPermission.Confirmation))
      )
      val submissionSnapshot = buildTopologySnapshotFor(example)
      inside(
        checkExample(
          underTest,
          example,
          sequencingSnapshot,
          Seq(_),
          submissionTopologySnapshotO = Some(submissionSnapshot),
        )
      ) { case ModelConformanceRejection(err) =>
        inside(err.errors.head) {
          case ModelConformanceChecker.UnvettedPackages(actual, dueToTopologyChange) =>
            actual shouldBe Map(participantId -> example.requiredVettedPackages)
            dueToTopologyChange shouldBe true
        }
      }
    }

    "fail if the view cannot be reconstructed" in {

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.saltUnsafe)
          .replace(TestSalt.generateSalt(Random.nextInt()))

      inside(checkExample(underTest, exampleFactory.exerciseCycle(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case _: ModelConformanceChecker.ViewReconstructionError =>
            succeed
          }
      }
    }

    "reject if the transaction tree contains blinded subview" in {

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.subviewsUnsafe)
          .andThen(TransactionSubviews.Optics.subviewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.subviewsUnsafe)
          .andThen(TransactionSubviews.Optics.subviewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewCommonDataUnsafe)
          .modify(_.blindFully)

      inside(checkExample(underTest, exampleFactory.acceptPaintOffer(), mutation)) {
        case InvalidMutation(reason) =>
          reason should include("A transaction view tree must contain a fully unblinded view")
      }

    }

    "reject the transaction if a subview is removed" in {

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.subviewsUnsafe)
          .andThen(TransactionSubviews.Optics.subviewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.subviewsUnsafe)
          .andThen(TransactionSubviews.Optics.subviewsUnsafe)
          .modify(_ => MerkleSeq.empty(testedProtocolVersion, pureCrypto))

      inside(checkExample(underTest, exampleFactory.acceptPaintOffer(), mutation)) {
        case ModelConformanceRejection(error) =>
          inside(error.errors.head) { case e: TransactionTreeError =>
            e.details shouldBe TooFewSalts
          }
      }
    }

    "reject if an extra subview is added" in {
      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.subviewsUnsafe)
          .andThen(TransactionSubviews.Optics.subviewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .modify(s => s ++ s)

      inside(checkExample(underTest, exampleFactory.acceptPaintOffer(), mutation)) {
        case ExceptionDuringProcessing(e: TransactionView.InvalidView) =>
          e.getMessage should include regex "Contract.*is created multiple times in view"
      }
    }

    "reject if reinterpretation fails" in {
      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.actionDescriptionUnsafe)
          .andThen(ActionDescription.Optics.exercise)
          .andThen(ExerciseActionDescription.Optics.choiceUnsafe)
          .replace(LfChoiceName.assertFromString("NonExistentChoice"))

      inside(checkExample(underTest, exampleFactory.exerciseCycle(), mutation)) {
        case ModelConformanceRejection(ErrorWithSubTransaction(errors, _, _)) =>
          inside(errors.head) { case ModelConformanceChecker.DAMLeError(_, _) =>
            succeed
          }
      }
    }

    "reject if command contract is missing" in {

      val example = exampleFactory.multiReaderLookup()

      val missingCid = inside(example.tx.nodes(example.tx.roots.head)) {
        case exercise: Node.Exercise => exercise.targetCoid
      }

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.coreInputsUnsafe)
          .modify(input => input.filterNot(_._1 == missingCid))

      // The mutated ViewParticipantData violates an object invariant: the Exercise root action's
      // input contract is no longer a core input. Construction via Optics does not check object
      // invariants, so the inconsistency surfaces only when the
      // lazy `rootAction` field is forced during re-interpretation, throwing
      // `InvalidViewParticipantData`. An attacker passing such a proto message would instead be
      // rejected at deserialization time, where `ViewParticipantData.validated` runs.
      inside(checkExample(underTest, example, mutation)) {
        case ExceptionDuringProcessing(ex: ViewParticipantData.InvalidViewParticipantData) =>
          ex.getMessage should include("the Exercise root action is not declared as core input")
      }

    }

    "reject if fetched contract is missing" in {

      val example = exampleFactory.multiReaderLookup()
      val targetCid = inside(example.tx.nodes(example.tx.roots.head)) {
        case exercise: Node.Exercise => exercise.targetCoid
      }
      val missingCid = (example.contracts.keySet - targetCid).head

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.coreInputsUnsafe)
          .modify(input => input.filterNot(_._1 == missingCid))

      inside(checkExample(underTest, example, mutation)) { case ModelConformanceRejection(err) =>
        inside(err.errors.head) {
          case DAMLeError(
                DAMLe.EngineError(
                  lf.engine.Error.Interpretation(
                    DamlException(
                      ContractNotFound(actual)
                    ),
                    _,
                  )
                ),
                _,
              ) =>
            actual shouldBe missingCid
        }
      }

    }

    "reject when an extra input contract is provided" in {

      val extra = ExampleContractFactory.build()

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.coreInputsUnsafe)
          .modify(input => input + (extra.contractId -> InputContract(extra, consumed = false)))

      inside(checkExample(underTest, exampleFactory.multiReaderLookup(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case ViewReconstructionError(_, _) =>
            succeed
          }
      }

    }

    "reject invalid input contract" in {

      val example = exampleFactory.exerciseCycle()

      val contractValidator = new TestValidator(
        invalid = example.contracts.view.values
          .map(c => (c.contractId, c.inst.templateId.packageId) -> "invalid")
          .toMap
      )

      val underTest = buildUnderTest(contractValidator = contractValidator)

      inside(checkExample(underTest, example, identity)) { case ModelConformanceRejection(err) =>
        inside(err.errors.head) {
          case DAMLeError(
                DAMLe.EngineError(
                  lf.engine.Error.Interpretation(
                    DamlException(
                      lf.interpretation.Error.Upgrade(
                        lf.interpretation.Error.Upgrade.AuthenticationFailed(_, _, _, _, _)
                      )
                    ),
                    _,
                  )
                ),
                _,
              ) =>
            succeed
        }
      }
    }

    "reject if created contract is missing" in {

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.createdCoreUnsafe)
          .replace(Seq.empty)

      inside(checkExample(underTest, exampleFactory.multiReaderClone(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case ViewReconstructionError(_, _) =>
            succeed
          }
      }
    }

    "reject if extra created contract is presented" in {

      val extra = CreatedContract.tryCreate(
        contract = ExampleContractFactory.build(),
        consumedInCore = false,
      )

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.createdCoreUnsafe)
          .modify(_ :+ extra)

      inside(checkExample(underTest, exampleFactory.multiReaderClone(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case ViewReconstructionError(_, _) =>
            succeed
          }
      }
    }

    "reject wrong discriminator of created contract" in {
      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.createdCoreUnsafe)
          .andThen(Traversal.fromTraverse[Seq, CreatedContract])
          .andThen(CreatedContract.Optics.contractUnsafe)
          .modify(c =>
            inside(c.contractId) { case cid: Value.ContractId.V1 =>
              val newCid = Value.ContractId.V1(
                discriminator = ExampleContractFactory.lfHash(),
                suffix = cid.suffix,
              )
              ExampleContractFactory.modify(c, contractId = Some(newCid))
            }
          )

      inside(checkExample(underTest, exampleFactory.multiReaderClone(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case ViewReconstructionError(_, _) =>
            succeed
          }
      }

    }

    "reject wrong unicum of created contract" in {

      val wrongSuffix = inside(ExampleContractFactory.buildContractId()) {
        case cid: Value.ContractId.V1 => cid.suffix
      }

      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.createdCoreUnsafe)
          .andThen(Traversal.fromTraverse[Seq, CreatedContract])
          .andThen(CreatedContract.Optics.contractUnsafe)
          .modify(c =>
            inside(c.contractId) { case cid: Value.ContractId.V1 =>
              val newCid = Value.ContractId.V1(
                discriminator = cid.discriminator,
                suffix = wrongSuffix,
              )
              ExampleContractFactory.modify(c, contractId = Some(newCid))
            }
          )

      inside(checkExample(underTest, exampleFactory.multiReaderClone(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case ViewReconstructionError(_, _) =>
            succeed
          }
      }

    }

    "reject wrong authentication data for created contract" in {
      val mutation: FullTransactionViewTree => FullTransactionViewTree =
        FullTransactionViewTree.Optics.tree
          .andThen(GenTransactionTree.Optics.rootViewsUnsafe)
          .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
          .andThen(MerkleTree.Optics.unblindedSeq[TransactionView])
          .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
          .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
          .andThen(ViewParticipantData.Optics.createdCoreUnsafe)
          .andThen(Traversal.fromTraverse[Seq, CreatedContract])
          .andThen(CreatedContract.Optics.contractUnsafe)
          .modify(c =>
            ExampleContractFactory
              .modify(c, authenticationData = Some(Bytes.assertFromString("abcdef")))
          )

      inside(checkExample(underTest, exampleFactory.multiReaderClone(), mutation)) {
        case ModelConformanceRejection(err) =>
          inside(err.errors.head) { case ViewReconstructionError(_, _) =>
            succeed
          }
      }
    }
  }

  "When a subview is not vetted" should {

    val underTest: ModelConformanceChecker = buildUnderTest()

    "fail with vetting error" in {
      val example = exampleFactory.multiReaderCreate()

      // Here we only vet packages for the alice (acting party) on participant 1. The root view package
      // vetting will be valid (as the only informee is alice). The child views will are invalid
      // as bob/participant2 have not vetted the packages.
      val actingParty = example.actAs.toLf
      val actingParticipant = partyParticipants(actingParty)

      val topology = example.tx.informees.view.map { partyId =>
        val participantId = partyParticipants(partyId)
        partyId -> Map(participantId -> ParticipantPermission.Confirmation)
      }.toMap

      val packages =
        Map(
          actingParticipant -> example.requiredVettedPackages
            .map(p => VettedPackage(p, None, None))
            .toSeq
        )

      val topologySnapshot = buildTopologySnapshot(topology, packages)

      inside {
        checkExample(underTest, example, topologySnapshot, MainViewTree)
      } { case ModelConformanceRejection(err) =>
        inside(err.errors.head) { case UnvettedPackages(unvetted, dueToTopologyChange) =>
          unvetted.keySet should contain(partyParticipants(exampleFactory.bob.toLf))
          dueToTopologyChange shouldBe false
        }
      }
    }
  }

  def unsuffixed(
      suffixed: WellFormedTransaction[WellFormedTransaction.Stage]
  ): WellFormedTransaction[WellFormedTransaction.WithoutSuffixes] =
    WellFormedTransaction.checkOrThrow(
      suffixed.unwrap.mapCid {
        case cid: Value.ContractId.V1 => Value.ContractId.V1(cid.discriminator)
        case cid: Value.ContractId.V2 => Value.ContractId.V2(cid.local, Bytes.Empty)
      },
      suffixed.metadata,
      WellFormedTransaction.WithoutSuffixes,
    )

  // Verify that an (un-mutated) example passes model conformance checking
  def verifyExample(
      underTest: ModelConformanceChecker,
      example: Example,
      projections: FullTransactionViewTree => Seq[FullTransactionViewTree] = MainViewTree,
  ): Assertion = {

    val topologySnapshot: TopologySnapshot = buildTopologySnapshotFor(example)

    val pop = awaitFUS(
      topologySnapshot.activeParticipantsOfPartiesWithInfo(example.tx.informees.toSeq)
    )

    // Check all parties have a participant
    forEvery(pop.values)(_.participants should not be empty)

    val expectedUnsuffixedWfTx: WellFormedTransaction[WellFormedTransaction.WithoutSuffixes] =
      unsuffixed(
        WellFormedTransaction.checkOrThrow(
          example.tx,
          TransactionMetadata.fromLf(example.ledgerTime, example.metadata),
          WellFormedTransaction.WithoutSuffixes,
        )
      )

    inside(checkExample(underTest, example, topologySnapshot, projections)) {
      case TransactionTreeValid(result, tree) =>
        if (tree.exists(_.isTopLevel))
          unsuffixed(result.suffixedTransaction) shouldBe expectedUnsuffixedWfTx
        forEvery(result.suffixedTransaction.unwrap.transaction.nodes.values.collect {
          case create: LfNodeCreate => create
        })(create => create.coid.isAbsolute shouldBe true)
    }

  }

  def checkExample(
      underTest: ModelConformanceChecker,
      example: Example,
      mutation: FullTransactionViewTree => FullTransactionViewTree,
  ): CheckOutcome =
    checkExample(underTest, example, buildTopologySnapshotFor(example), t => Seq(mutation(t)))

  def checkExample(
      underTest: ModelConformanceChecker,
      example: Example,
      topologySnapshot: TopologySnapshot,
      mutation: FullTransactionViewTree => Seq[FullTransactionViewTree],
      submissionTopologySnapshotO: Option[TopologySnapshot] = None,
  ): CheckOutcome = {

    val wfTransaction: WellFormedTransaction[WellFormedTransaction.WithoutSuffixes] =
      WellFormedTransaction.checkOrThrow(
        lfTransaction = example.tx,
        metadata = TransactionMetadata.fromLf(example.ledgerTime, example.metadata),
        state = WellFormedTransaction.WithoutSuffixes,
      )

    val submitterInfo = SubmitterInfo(
      actAs = List(example.actAs.toLf),
      readAs = Nil,
      userId = Ref.UserId.assertFromString("test-user"),
      commandId = Ref.CommandId.assertFromString("test-command"),
      deduplicationPeriod = DeduplicationPeriod.DeduplicationOffset(None),
      submissionId = None,
      externallySignedSubmission = None,
      transactionHash = None,
      accountId = None,
    )

    val contractOfId
        : LfContractId => EitherT[FutureUnlessShutdown, ContractLookupError, GenContractInstance] =
      cId =>
        EitherT.fromEither[FutureUnlessShutdown](
          example.contracts.get(cId).toRight(ContractLookupError(cId, "Not found"))
        )

    val genTransactionTree: GenTransactionTree = awaitEitherT(
      transactionTreeFactory
        .createTransactionTree(
          transaction = wfTransaction,
          submitterInfo = submitterInfo,
          workflowId = None,
          mediator = mediatorGroup,
          transactionSeed = seedGenerator.generateSaltSeed(),
          transactionUuid = seedGenerator.generateUuid(),
          topologySnapshot = topologySnapshot,
          contractOfId = contractOfId,
          maxSequencingTime = CantonTimestamp.MaxValue,
          validatePackageVettings = false,
          protocolLimits = testedTransactionLimits,
        )
    ).value

    val unmutatedTree: FullTransactionViewTree =
      FullTransactionViewTree.tryCreate(genTransactionTree)

    val manipulatedTrees: Seq[FullTransactionViewTree] = mutation(unmutatedTree)

    loggerFactory.suppressErrors {
      manipulatedTrees.traverse(_.validated) match {
        case Left(reason) =>
          InvalidMutation(reason)

        case Right(_) =>
          Try(
            checkTrees(underTest, manipulatedTrees, topologySnapshot, submissionTopologySnapshotO)
          ) match {
            case Success(Right(result)) =>
              TransactionTreeValid(result, manipulatedTrees)

            case Success(Left(err)) =>
              ModelConformanceRejection(err)

            case Failure(throwable) =>
              ExceptionDuringProcessing(throwable)
          }
      }
    }

  }

  private val dummyViewAbsoluteLedgerEffect = ViewAbsoluteLedgerEffect(
    coreInputs = Map.empty[LfContractId, InputContract],
    createdCore = Seq.empty[CreatedContract],
    createdInSubviewArchivedInCore = Set.empty[LfContractId],
    resolvedKeys = Map.empty[LfGlobalKey, LfVersioned[KeyResolutionWithMaintainers]],
    inRollback = false,
    informees = Set.empty[LfPartyId],
  )
  def dummyEffectRoseTree(children: Int) = RoseTree(
    dummyViewAbsoluteLedgerEffect,
    Seq.fill(children)(RoseTree(dummyViewAbsoluteLedgerEffect))*
  )

  def checkTrees(
      underTest: ModelConformanceChecker,
      fullTransactionViewTrees: Seq[FullTransactionViewTree],
      topologySnapshot: TopologySnapshot,
      submissionTopologySnapshotO: Option[TopologySnapshot] = None,
  ): Either[ErrorWithSubTransaction[ViewAbsoluteLedgerEffect], Result] = {

    val commonData =
      TransactionProcessingSteps.tryCommonData(NonEmptyUtil.fromUnsafe(fullTransactionViewTrees))

    val rootViewTreesWithEffects =
      NonEmptyUtil.fromUnsafe(fullTransactionViewTrees.map { t =>
        (t, dummyEffectRoseTree(t.view.subviews.unblindedElements.length))
      })

    val reInterpretedTopLevelViews: LazyAsyncReInterpretationMap =
      fullTransactionViewTrees
        .filter(_.isTopLevel)
        .map(fullTransactionViewTree =>
          fullTransactionViewTree.viewHash -> cats.Eval.later {
            underTest
              .reInterpret(
                view = fullTransactionViewTree.view,
                ledgerTime = fullTransactionViewTree.ledgerTime,
                preparationTime = fullTransactionViewTree.preparationTime,
                getEngineAbortStatus = getEngineAbortStatus,
                topologySnapshot = topologySnapshot,
              )
          }
        )
        .toMap

    awaitEitherT(
      underTest
        .check(
          rootViewTrees = rootViewTreesWithEffects,
          topologySnapshot = topologySnapshot,
          commonData = commonData,
          reInterpretedTopLevelViews = reInterpretedTopLevelViews,
          getEngineAbortStatus = getEngineAbortStatus,
          hostedOnboardingPartiesO = None,
          submissionTopologySnapshotO = submissionTopologySnapshotO,
        )
    )
  }

}

sealed trait CheckOutcome
object CheckOutcome {

  // Indicates that the mutation made the transaction tree resulted in an invalid structure
  final case class InvalidMutation(reason: String) extends CheckOutcome

  // An exception was thrown during model conformance checking
  final case class ExceptionDuringProcessing(throwable: Throwable) extends CheckOutcome

  // Model conformance checking completed with a rejection
  final case class ModelConformanceRejection(
      error: ErrorWithSubTransaction[ViewAbsoluteLedgerEffect]
  ) extends CheckOutcome

  // Model conformance checking completed successfully
  final case class TransactionTreeValid(result: Result, tree: Seq[FullTransactionViewTree])
      extends CheckOutcome
}

object ModelConformanceCheckerTest extends OptionValues {

  object LfLenses {
    def fullReferencePkg[M]: Lens[FullReference[M], M] = GenLens[FullReference[M]].apply(_.pkg)
  }

  final case class Example(
      actAs: PartyId,
      tx: SubmittedTransaction,
      metadata: Transaction.Metadata,
      ledgerTime: CantonTimestamp,
      contracts: Map[LfContractId, GenContractInstance],
  ) {
    lazy val requiredVettedPackages: Set[LfPackageId] =
      tx.nodes.values.collect { case action: LfActionNode => action.packageIds }.flatten.toSet
  }

  class ExampleFactory(testEngine: TestEngine) extends EitherValues with AsJavaExtensions {

    val alice: PartyId = DefaultTestIdentities.party1
    val bob: PartyId = DefaultTestIdentities.party2

    def createCycle()(implicit traceContext: TraceContext): Example = {

      val command: Command = new Cycle("id", alice.toLf).create().commands.loneElement

      val (tx, txMeta) = testEngine.submitAndConsume(command, alice.toLf)

      Example(
        actAs = alice,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = Map.empty,
      )
    }

    def exerciseCycle()(implicit traceContext: TraceContext): Example = {

      val create = createCycle()
      val createNode = create.tx.nodes.values.collect { case e: Node.Create => e }.loneElement
      val contract = ContractInstance.create(testEngine.suffix(createNode)).value
      val command =
        new Cycle.ContractId(contract.contractId.coid).exerciseRepeat().commands().loneElement

      val (tx, txMeta) =
        testEngine.submitAndConsume(command, alice.toLf, contracts = Seq(contract.inst))

      Example(
        actAs = alice,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = Map(contract.contractId -> contract),
      )

    }

    private def createdContract[CID](
        create: Update[Created[CID]],
        actAs: PartyId,
        builder: String => CID,
    )(implicit traceContext: TraceContext): (CID, GenContractInstance) = {
      val command = create.commands.loneElement
      val (tx, _) = testEngine.submitAndConsume(command, actAs.toLf)
      val createNode = tx.nodes.values.collect { case e: Node.Create => e }.loneElement
      val inst = ContractInstance.create(testEngine.suffix(createNode)).value
      val cid: CID = builder.apply(inst.contractId.coid)
      (cid, inst)
    }

    def acceptPaintOffer()(implicit traceContext: TraceContext): Example = {

      import com.digitalasset.canton.examples.java.iou

      val houseOwner = DefaultTestIdentities.party1
      val bank = DefaultTestIdentities.party2
      val painter = DefaultTestIdentities.party3

      val gbp100 = new iou.Amount(java.math.BigDecimal.valueOf(100), "GBP")

      val createIou =
        new iou.Iou(bank.toLf, houseOwner.toLf, gbp100, List.empty.asJava).create()
      val (iouCid, iouInst) =
        createdContract[iou.Iou.ContractId](createIou, bank, s => new iou.Iou.ContractId(s))

      val createOffer =
        new OfferToPaintHouseByPainter(houseOwner.toLf, painter.toLf, bank.toLf, gbp100).create()
      val (offerCid, offerInst) =
        createdContract[OfferToPaintHouseByPainter.ContractId](
          createOffer,
          painter,
          s => new OfferToPaintHouseByPainter.ContractId(s),
        )

      val acceptOfferCmd = offerCid.exerciseAcceptByOwner(iouCid).commands().loneElement
      val (tx, txMeta) = testEngine.submitAndConsume(
        acceptOfferCmd,
        houseOwner.toLf,
        contracts = Seq(offerInst.inst, iouInst.inst),
      )

      Example(
        actAs = houseOwner,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = Map(offerInst.contractId -> offerInst, iouInst.contractId -> iouInst),
      )

    }

    def multiReaderLookup()(implicit traceContext: TraceContext): Example = {

      import com.digitalasset.canton.damltests.modelconformance.v1.java.modelconformanceexamples.*

      val multiReader = new MultiReader(alice.toLf, alice.toLf).create()

      val (mrCid1, mr1) = createdContract(multiReader, alice, s => new MultiReader.ContractId(s))
      val (mrCid2, mr2) = createdContract(multiReader, alice, s => new MultiReader.ContractId(s))
      val (mrCidR, mrR) = createdContract(multiReader, alice, s => new MultiReader.ContractId(s))
      val contracts = Seq(mrR, mr1, mr2)

      val command = mrCidR.exerciseMultiReader_Lookup(mrCid1, mrCid2).commands().loneElement
      val (tx, txMeta) =
        testEngine.submitAndConsume(command, alice.toLf, contracts = contracts.map(_.inst))

      Example(
        actAs = alice,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = contracts.map(c => c.contractId -> c).toMap,
      )

    }

    def multiReaderCreate()(implicit traceContext: TraceContext): Example = {

      import com.digitalasset.canton.damltests.modelconformance.v1.java.modelconformanceexamples.*

      val multiReader = new MultiReader(alice.toLf, alice.toLf).create()

      val (mrCid, mr) = createdContract(multiReader, alice, s => new MultiReader.ContractId(s))
      val contracts = Seq(mr)

      val command = mrCid.exerciseMultiReader_NewObserver(bob.toLf).commands().loneElement
      val (tx, txMeta) =
        testEngine.submitAndConsume(command, alice.toLf, contracts = contracts.map(_.inst))

      Example(
        actAs = alice,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = contracts.map(c => c.contractId -> c).toMap,
      )

    }

    def multiReaderClone()(implicit traceContext: TraceContext): Example = {

      import com.digitalasset.canton.damltests.modelconformance.v1.java.modelconformanceexamples.*

      val multiReader = new MultiReader(alice.toLf, alice.toLf).create()

      val (mrCidR, mrR) = createdContract(multiReader, alice, s => new MultiReader.ContractId(s))
      val contracts = Seq(mrR)

      val command = mrCidR.exerciseMultiReader_Clone().commands().loneElement
      val (tx, txMeta) =
        testEngine.submitAndConsume(command, alice.toLf, contracts = contracts.map(_.inst))

      Example(
        actAs = alice,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = contracts.map(c => c.contractId -> c).toMap,
      )

    }

    private def exceptionTesterNContract(
        n: Int,
        exec: PartialFunction[List[ExceptionTester.ContractId], Command],
    )(implicit traceContext: TraceContext): Example = {

      val (contractsIds, contracts) = (0 until n).toList
        .map({ id =>
          createdContract(
            new ExceptionTester(alice.toLf, id).create(),
            alice,
            s => new ExceptionTester.ContractId(s),
          )
        })
        .unzip

      val command = exec(contractsIds)
      val (tx, txMeta) =
        testEngine.submitAndConsume(command, alice.toLf, contracts = contracts.map(_.inst))

      Example(
        actAs = alice,
        tx = tx,
        metadata = txMeta,
        ledgerTime = CantonTimestamp.now(),
        contracts = contracts.map(c => c.contractId -> c).toMap,
      )
    }

    private def exceptionTesterSingleContract(
        exec: ExceptionTester.ContractId => Command
    )(implicit traceContext: TraceContext): Example =
      exceptionTesterNContract(1, { case cid :: Nil => exec(cid) })

    private def exceptionTesterTwoContract(
        exec: (ExceptionTester.ContractId, ExceptionTester.ContractId) => Command
    )(implicit traceContext: TraceContext): Example =
      exceptionTesterNContract(2, { case cid1 :: cid2 :: Nil => exec(cid1, cid2) })

    def exceptionTesterGetId()(implicit traceContext: TraceContext): Example =
      exceptionTesterSingleContract(_.exerciseET_GetId().commands().loneElement)

    def exceptionTesterFail()(implicit traceContext: TraceContext): Example =
      exceptionTesterTwoContract((c1, c2) => c1.exerciseET_CatchFail(c2).commands().loneElement)

    def exceptionTesterNonConsumingExec()(implicit traceContext: TraceContext): Example =
      exceptionTesterTwoContract((c1, c2) => c1.exerciseET_CatchGetFail(c2).commands().loneElement)

    def exceptionTesterCreateFail()(implicit traceContext: TraceContext): Example =
      exceptionTesterTwoContract((c1, c2) =>
        c1.exerciseET_CatchCreateFail(c2).commands().loneElement
      )

    def exceptionTesterConsumingExec()(implicit traceContext: TraceContext): Example =
      exceptionTesterNContract(
        3,
        { case c1 :: c2 :: c3 :: Nil => c1.exerciseET_CatchExecFail(c2, c3).commands().loneElement },
      )

  }

}
