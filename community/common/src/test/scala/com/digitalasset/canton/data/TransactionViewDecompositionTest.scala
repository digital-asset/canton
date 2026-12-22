// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.data.TransactionViewDecomposition.*
import com.digitalasset.canton.data.TransactionViewDecompositionFactory.{
  RollbackState,
  TransactionSubViewLimitExceeded,
}
import com.digitalasset.canton.metrics.{CommonMockMetrics, TransactionViewMetrics}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.WellFormedTransaction.WithoutSuffixes
import com.digitalasset.canton.{
  BaseTest,
  ComparesLfTransactions,
  HasExecutionContext,
  LfPartyId,
  LfValue,
  NeedsNewLfContractIds,
}
import com.digitalasset.daml.lf.transaction.test.TestNodeBuilder.CreateKey
import com.digitalasset.daml.lf.transaction.test.TreeTransactionBuilder.NodeWrapper
import com.digitalasset.daml.lf.transaction.test.{
  TestIdFactory,
  TestNodeBuilder,
  TreeTransactionBuilder,
}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.wordspec.AnyWordSpec

@SuppressWarnings(Array("org.wartremover.warts.SizeIs"))
final class TransactionViewDecompositionTest
    extends AnyWordSpec
    with BaseTest
    with BeforeAndAfterEach
    with HasExecutionContext
    with ComparesLfTransactions
    with NeedsNewLfContractIds
    with TestWellFormedTransactionBuilder {

  private lazy val factory: TransactionViewDecompositionFactory =
    TransactionViewDecompositionFactoryImpl

  private val transactionViewMetrics: TransactionViewMetrics =
    CommonMockMetrics.transactionViewMetrics

  override def beforeEach(): Unit = {
    super.beforeEach()

    transactionViewMetrics.subViews.updateValue(0)
  }

  s"With factory ${factory.getClass.getSimpleName}" when {

    val exampleTransactionFactory = new ExampleTransactionFactory()()
    val examples = exampleTransactionFactory.standardHappyCases

    examples foreach { example =>
      s"decomposing '$example' into views" must {
        def fromTransaction(
            maxSubViews: PositiveInt = TransactionProtocolLimits.default.maxTransactionSubViews,
            metrics: TransactionViewMetrics = transactionViewMetrics,
        ): Either[TransactionViewDecompositionFactory.TransactionViewLimitExceeded, List[NewView]] =
          factory
            .fromTransaction(
              exampleTransactionFactory.topologySnapshot,
              example.wellFormedUnsuffixedTransaction,
              RollbackScope.empty,
              Some(ExampleTransactionFactory.submitter),
              limits = Some(
                TransactionProtocolLimits.default.copy(
                  maxTransactionSubViews = maxSubViews
                )
              ),
              metrics = metrics,
            )
            .futureValueUS
            .map(_.toList)

        val result = fromTransaction()
        // As we use PositiveInt, ensure subview limits are always >= 1
        val expectedSubViews = inside(result) { case Right(views) =>
          views
        }
        val maxSubViewsLimit = expectedSubViews.map(_.viewCount).maxOption.getOrElse(1)

        "with one subview" in {
          val result = fromTransaction(
            maxSubViews = PositiveInt.one,
            metrics = transactionViewMetrics,
          )

          transactionViewMetrics.subViews.getValue shouldBe example.rootViewDecompositions
            .map(_.viewCount)
            .maxOption
            .getOrElse(0)

          inside(result) {
            case Right(views) if maxSubViewsLimit <= 1 =>
              views shouldEqual example.rootViewDecompositions.toList

            case Left(TransactionSubViewLimitExceeded(_, 1)) =>
              succeed
          }
        }

        "succeed with maximal subviews" in {
          val result = fromTransaction(
            maxSubViews = PositiveInt.tryCreate(maxSubViewsLimit)
          )

          inside(result) { case Right(actualSubViews) =>
            actualSubViews shouldBe expectedSubViews
          }
        }

        "fail with one fewer subview than the limit" in {
          val result = fromTransaction(
            maxSubViews = PositiveInt.tryCreate(1.max(maxSubViewsLimit - 1))
          )

          inside(result) {
            case Right(views) if maxSubViewsLimit <= 1 =>
              views shouldBe example.rootViewDecompositions.toList

            case Left(TransactionSubViewLimitExceeded(viewCount, limit)) =>
              viewCount shouldBe maxSubViewsLimit
              limit shouldBe 1.max(maxSubViewsLimit - 1)
          }
        }
      }
    }
  }

  "A view decomposition" when {
    import ExampleTransactionFactory.*

    "there are lots of top-level nodes" can {
      val flatTransactionSize = 10000

      "be constructed without stack overflow" in {
        val decomposition = timeouts.default.await("Decomposing test transaction")(
          factory
            .fromTransaction(
              defaultTopologySnapshot,
              wftWithCreateNodes(flatTransactionSize, signatory, observer),
              RollbackScope.empty,
              None,
              limits = None,
              metrics = transactionViewMetrics,
            )
            .value
            .failOnShutdown
        )

        decomposition.map(_.size) shouldBe Right(flatTransactionSize)
      }

      s"be constructed without stack overflow with a maximum of $flatTransactionSize views" in {
        val decomposition = timeouts.default.await("Decomposing test transaction")(
          factory
            .fromTransaction(
              defaultTopologySnapshot,
              wftWithCreateNodes(flatTransactionSize, signatory, observer),
              RollbackScope.empty,
              None,
              limits = Some(
                TransactionProtocolLimits.default.copy(
                  maxTransactionRootViews = PositiveInt.tryCreate(flatTransactionSize),
                  maxTransactionSubViews = PositiveInt.one,
                )
              ),
              metrics = transactionViewMetrics,
            )
            .value
            .failOnShutdown
        )

        decomposition.map(_.size) shouldBe Right(flatTransactionSize)
      }
    }

    "a transaction with nested rollbacks" can {

      import RollbackDecomposition.*
      import com.digitalasset.daml.lf.transaction.test.TreeTransactionBuilder.*

      object tif extends TestIdFactory

      val alice: LfPartyId = signatory
      val bob: LfPartyId = observer
      val carol: LfPartyId = extra

      val embeddedRollbackExample: LfVersionedTransaction = toVersionedTransaction(
        exerciseNode(tif.newCid, signatories = Set(alice)).withChildren(
          exerciseNode(tif.newCid, signatories = Set(alice)).withChildren(
            TestNodeBuilder
              .rollback()
              .withChildren(
                exerciseNode(tif.newCid, signatories = Set(alice), observers = Set(carol))
              )
          ),
          exerciseNode(tif.newCid, signatories = Set(alice), observers = Set(bob)),
        )
      )

      val expectedRbTree = {
        val state = RollbackState.empty
        def scope(state: RollbackState): RollbackScope = RollbackScope(state.inRollback)
        List(
          RbNewTree(
            scope(state),
            Set(alice),
            List[RollbackDecomposition](
              RbSameTree(scope(state)),
              RbNewTree(scope(state.enterRollback), Set(alice, carol)),
              RbNewTree(scope(state.enterRollback.tryExitRollback), Set(alice, bob)),
            ),
          )
        )
      }

      val embeddedRollbackExampleRootViews: Int = 1
      val embeddedRollbackExampleSubViews: Int = 3

      "decomposing rollbacks" must {

        val result = factory
          .fromTransaction(
            defaultTopologySnapshot,
            toWellFormedUnsuffixedTransaction(embeddedRollbackExample),
            RollbackScope.empty,
            None,
            limits = Some(TransactionProtocolLimits.default),
            metrics = transactionViewMetrics,
          )
          .futureValueUS
          .map(_.toList)
        val maxRootViewsLimit = embeddedRollbackExampleRootViews
        val expectedSubViews = inside(result) { case Right(views) =>
          views
        }
        val maxSubViewsLimit = expectedSubViews.map(_.viewCount).maxOption.getOrElse(0)

        "with a maximal number of root views and zero subviews" in {
          val decompositionE = factory
            .fromTransaction(
              defaultTopologySnapshot,
              toWellFormedUnsuffixedTransaction(embeddedRollbackExample),
              RollbackScope.empty,
              None,
              limits = Some(
                TransactionProtocolLimits.default.copy(
                  maxTransactionRootViews = PositiveInt.tryCreate(maxRootViewsLimit),
                  maxTransactionSubViews = PositiveInt.one,
                )
              ),
              metrics = transactionViewMetrics,
            )
            .futureValueUS

          inside(decompositionE) { case Left(TransactionSubViewLimitExceeded(viewCount, 1)) =>
            viewCount shouldBe embeddedRollbackExampleSubViews
          }
        }

        "succeed with maximal root views and subviews" in {
          val decompositionE = factory
            .fromTransaction(
              defaultTopologySnapshot,
              toWellFormedUnsuffixedTransaction(embeddedRollbackExample),
              RollbackScope.empty,
              None,
              limits = Some(
                TransactionProtocolLimits.default.copy(
                  maxTransactionRootViews = PositiveInt.tryCreate(maxRootViewsLimit),
                  maxTransactionSubViews = PositiveInt.tryCreate(maxSubViewsLimit),
                )
              ),
              metrics = transactionViewMetrics,
            )
            .futureValueUS

          inside(decompositionE) { case Right(decomposition) =>
            val actual = RollbackDecomposition.rollbackDecomposition(decomposition)
            actual shouldBe expectedRbTree
          }
        }

        "fail with a maximal number of root views and one fewer subview than the limit" in {
          val decompositionE = factory
            .fromTransaction(
              defaultTopologySnapshot,
              toWellFormedUnsuffixedTransaction(embeddedRollbackExample),
              RollbackScope.empty,
              None,
              limits = Some(
                TransactionProtocolLimits.default.copy(
                  maxTransactionRootViews = PositiveInt.tryCreate(maxRootViewsLimit),
                  maxTransactionSubViews = PositiveInt.tryCreate(1.max(maxSubViewsLimit - 1)),
                )
              ),
              metrics = transactionViewMetrics,
            )
            .futureValueUS

          inside(decompositionE) { case Left(TransactionSubViewLimitExceeded(viewCount, limit)) =>
            viewCount shouldBe maxSubViewsLimit
            limit shouldBe 1.max(maxSubViewsLimit - 1)
          }
        }
      }
    }

    "new view counting" can {
      object tif extends TestIdFactory
      val node = exerciseNode(tif.newCid, signatories = Set.empty)
      val sameView = SameView(node, LfNodeId(0), RollbackScope.empty)
      var nextThreshold: NonNegativeInt = NonNegativeInt.zero
      def newView(children: TransactionViewDecomposition*): NewView = {
        // Trick: Use unique thresholds to get around NewView nesting check
        // that requires informees or thresholds to differ.
        nextThreshold = nextThreshold + NonNegativeInt.one
        NewView(
          node,
          ViewConfirmationParameters.tryCreate(
            Set.empty,
            Seq(Quorum(Map.empty, nextThreshold)),
          ),
          None,
          LfNodeId(0),
          children,
          RollbackScope.empty,
        )
      }

      "deal with empty transactions" in {
        TransactionViewDecomposition.countNestedViews(Seq.empty) shouldBe 0
      }

      "count single view" in {
        TransactionViewDecomposition.countNestedViews(Seq(newView())) shouldBe 1
      }

      "not count same view" in {
        TransactionViewDecomposition.countNestedViews(Seq(newView(sameView))) shouldBe 1
      }

      "count multiple sibling views" in {
        TransactionViewDecomposition.countNestedViews(
          Seq(newView(newView(), sameView, newView(), sameView, newView()))
        ) shouldBe 4
      }

      "count nested views" in {
        TransactionViewDecomposition.countNestedViews(
          Seq(newView(newView(newView(newView())), sameView, newView(newView(), newView())))
        ) shouldBe 7
      }

    }

    "there are deep transaction trees" can {

      def testWith(singleParty: Boolean, size: Int): Seq[NewView] = {
        val (deepTx, topology) = createDeepTransaction(size, signatory, singleParty = singleParty)

        timeouts.default
          .await("Decomposing test transaction")(
            factory
              .fromTransaction(
                topology.build().topologySnapshot(),
                deepTx,
                RollbackScope.empty,
                None,
                limits = None,
                metrics = transactionViewMetrics,
              )
              .value
              .failOnShutdown
          )
          .value
      }

      "be constructed without stack overflow for many SameView decompositions" in {
        val size = 10000
        val decomposition = testWith(singleParty = true, size)
        decomposition.loneElement.sameViews.size shouldBe size
      }

      "be constructed without stack overflow for many NewView decompositions" in {
        val decomposition = testWith(singleParty = false, 2000)
        decomposition.loneElement.childViews.size shouldBe 1
      }

    }

  }

  private def wftWithCreateNodes(
      size: Int,
      signatory: LfPartyId,
      observer: LfPartyId,
  ): WellFormedTransaction[WithoutSuffixes] = {
    val alice = signatory
    val bob = observer

    val tx = TreeTransactionBuilder.toVersionedTransaction(
      (0 until size)
        .map[NodeWrapper] { _ =>
          TestNodeBuilder.create(
            id = newLfContractIdUnsuffixed(),
            templateId = ExampleTransactionFactory.templateId,
            argument = args(
              LfValue.ValueParty(alice),
              LfValue.ValueParty(bob),
              args(notUsed),
              seq(LfValue.ValueParty(bob)),
            ),
            signatories = Set(alice),
            observers = Set(bob),
            key = CreateKey.NoKey,
          )
        }*
    )

    toWellFormedUnsuffixedTransaction(tx)

  }

}

sealed trait RollbackDecomposition
object RollbackDecomposition {

  final case class RbNewTree(
      rb: RollbackScope,
      informees: Set[LfPartyId],
      children: Seq[RollbackDecomposition] = Seq.empty,
  ) extends RollbackDecomposition

  final case class RbSameTree(rb: RollbackScope) extends RollbackDecomposition

  def rollbackDecomposition(
      init: Seq[TransactionViewDecomposition]
  ): List[RollbackDecomposition] = {

    def rbScope(context: RollbackScope): RollbackScope = RollbackScope(context.inRollback)

    def go(decompositions: Seq[TransactionViewDecomposition]): List[RollbackDecomposition] =
      decompositions
        .map[RollbackDecomposition] {
          case view: NewView =>
            RbNewTree(
              rbScope(view.rbScope),
              view.viewConfirmationParameters.informees,
              go(view.tailNodes),
            )
          case view: SameView =>
            RbSameTree(rbScope(view.rbScope))
        }
        .toList

    go(init)
  }
}
