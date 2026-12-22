// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.syntax.traverse.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.{CryptoPureApi, HashPurpose, SecureRandomness}
import com.digitalasset.canton.data.GenTransactionTree.ViewWithWitnessesAndRecipients
import com.digitalasset.canton.data.LightTransactionViewTree.{
  ByCiphertextIdAndKey,
  InvalidLightTransactionViewTree,
  SubviewReferenceAndKey,
  ToFullViewTreesResult,
}
import com.digitalasset.canton.data.MerkleTree.{BlindSubtree, RevealIfNeedBe, RevealSubtree}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.messages.EncryptedViewMessage
import com.digitalasset.canton.sequencing.protocol.{MemberRecipient, Recipients, RecipientsTree}
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.topology.client.{PartyTopologySnapshotClient, TopologySnapshot}
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.util.RoseTree
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  BaseTestWordSpec,
  FailOnShutdown,
  HasExecutionContext,
  LfPartyId,
  ProtocolVersionChecksAnyWordSpec,
}
import com.digitalasset.nonempty.NonEmpty
import monocle.{PIso, PLens}

import scala.annotation.nowarn

@nowarn("msg=match may not be exhaustive")
final class GenTransactionTreeTest
    extends BaseTestWordSpec
    with HasExecutionContext
    with ProtocolVersionChecksAnyWordSpec
    with FailOnShutdown {

  val factory: ExampleTransactionFactory = new ExampleTransactionFactory()()

  // Generates dummy subview references (ByViewHash or ByCiphertextId based on protocol version)
  // paired with a key (i.e. secure randomness) for each element.
  private def generateRandomKeysForSubviewHashes(
      subviewHashes: Seq[ViewHash],
      pureCrypto: CryptoPureApi,
  ): Seq[SubviewReferenceAndKey] =
    subviewHashes.map(subviewHash =>
      SubviewReferenceAndKey(
        if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId)
          ByViewHash(subviewHash)
        // for the purposes of this test, we use the view hash as a dummy ciphertext ID, as all view hashes in the
        // test are unique
        else ByCiphertextId(subviewHash.unwrap, NonNegativeInt.zero),
        pureCrypto.generateSecureRandomness(
          EncryptedViewMessage.computeRandomnessLength(pureCrypto)
        ),
      )
    )

  private def lightTransactionViewTreeWithRandomKeys(
      tvt: FullTransactionViewTree,
      allViewHashes: Seq[ViewHash],
      pureCrypto: CryptoPureApi,
  ): Either[String, LightTransactionViewTree] =
    lightTransactionViewTreeWithKeys(
      tvt,
      allViewHashes,
      // we are not interested in the correctness of the subtree keys
      generateRandomKeysForSubviewHashes(tvt.subviewHashes, pureCrypto)
        .map(_.viewEncryptionKeyRandomness),
    )

  private def lightTransactionViewTreeWithKeys(
      tvt: FullTransactionViewTree,
      allViewHashes: Seq[ViewHash],
      randomnesses: Seq[SecureRandomness],
  ): Either[String, LightTransactionViewTree] =
    if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId) {
      LightTransactionViewTree.fromTransactionViewTreeUsingViewHashReference(
        tvt,
        randomnesses,
        testedProtocolVersion,
      )
    } else {
      // This test verifies the correct validation and reconstruction of information within a forest of
      // LightTransactionViewTrees. The ByCiphertextId reference is used during the reconstruction of a
      // FullTransactionViewTree, but the actual ciphertext ID is not relevant for this test. We
      // assume that decryption is performed correctly and that the ciphertext ID uniquely identifies the
      // view. Consequently, for the purposes of this test, we use the view hash as a dummy ciphertext ID,
      // as all view hashes in the test are unique.
      val byCiphertextIdMap = allViewHashes
        .map(viewHash => viewHash -> ByCiphertextId(viewHash.unwrap, NonNegativeInt.zero))
        .toMap
      LightTransactionViewTree.fromTransactionViewTreeUsingCiphertextIdReference(
        tvt,
        randomnesses,
        byCiphertextIdMap,
        testedProtocolVersion,
      )
    }

  private def allLightTransactionViewTreesWithRandomKeys(
      allTransactionViewTrees: Seq[FullTransactionViewTree]
  ): Seq[LightTransactionViewTree] = {
    val pureCrypto = ExampleTransactionFactory.pureCrypto
    allTransactionViewTrees
      .traverse(
        lightTransactionViewTreeWithRandomKeys(
          _,
          allTransactionViewTrees.map(_.viewHash),
          pureCrypto,
        )
      )
      .valueOrFail("fail to create light view tree")
  }

  // To test the correct treatment of associated information with each light transaction view tree,
  // we take the view position as the associated information in this test.
  private def idLens: PLens[
    (LightTransactionViewTree, ViewPosition),
    (FullTransactionViewTree, RoseTree[ViewPosition]),
    (LightTransactionViewTree, ViewPosition),
    (FullTransactionViewTree, RoseTree[ViewPosition]),
  ] = PIso.id

  private def withViewPosition[T <: TransactionViewTree](tree: T): (T, ViewPosition) =
    (tree, tree.viewPosition)

  private def withViewPositions[T <: TransactionViewTree](tree: T): (T, RoseTree[ViewPosition]) = {
    val viewPosTree =
      tree.view.allSubviewsWithPositionTree(tree.viewPosition).map { case (_, viewPos) => viewPos }
    (tree, viewPosTree)
  }

  // Attaches to each view:
  // - its ciphertext ID and the key that its parent lists (for the root view, we generate a random key).
  // - the position strictly below which the view is valid (if it is the root, the view is valid at all levels).
  // For PV`transparency`<, we do not use a ciphertext ID to refer to a view, and a view is always valid at all levels.
  private def attachCiphertextIdLookup(
      withViewPosition: Seq[(LightTransactionViewTree, ViewPosition)]
  ): Seq[
    ((LightTransactionViewTree, ViewPosition), Option[ByCiphertextIdAndKey], ViewPosition)
  ] =
    if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId)
      withViewPosition.map(ltv => (ltv, None, ViewPosition.root))
    else {
      val keyByReference: Map[ViewReference, SecureRandomness] = withViewPosition.flatMap {
        case (ltv, _) =>
          ltv.subviewReferencesAndKeys.map(subview =>
            subview.subviewReference -> subview.viewEncryptionKeyRandomness
          )
      }.toMap
      lazy val rootKey = ExampleTransactionFactory.pureCrypto.generateSecureRandomness(
        EncryptedViewMessage.computeRandomnessLength(ExampleTransactionFactory.pureCrypto)
      )
      withViewPosition.map { ltv =>
        val reference = ByCiphertextId(ltv._1.viewHash.unwrap, NonNegativeInt.zero)
        (
          ltv,
          Some(ByCiphertextIdAndKey(reference, keyByReference.getOrElse(reference, rootKey))),
          ViewPosition.root,
        )
      }
    }

  // Returns the root view trees in the sequence by filtering out any view
  // that is referenced as a subview by another view in the same sequence.
  private def topLevelViews(
      transaction: Seq[FullTransactionViewTree]
  ): Seq[FullTransactionViewTree] =
    transaction.filter(tree => !transaction.exists(_.subviewHashes.contains(tree.viewHash)))

  forEvery(factory.standardHappyCases) { example =>
    s"$example" can {
      val transactionTree = example.transactionTree

      "compute the correct sequence of transaction view trees" in {
        transactionTree.allTransactionViewTrees shouldEqual example.transactionViewTrees
      }

      forEvery(example.transactionViewTrees.zip(example.viewWithSubviews).zipWithIndex) {
        case ((expectedTransactionViewTree, (expectedView, _)), index) =>
          s"blind the transaction tree to the $index-th transaction view tree" in {
            transactionTree.transactionViewTree(
              expectedTransactionViewTree.viewHash.toRootHash
            ) shouldEqual expectedTransactionViewTree
          }
          s"yield the correct view for the $index-th transaction view tree" in {
            expectedTransactionViewTree.view shouldEqual expectedView
          }

          val topLevelExpected =
            example.rootTransactionViewTrees.contains(expectedTransactionViewTree)
          s"yield that the $index-th transaction view tree has isTopLevel=$topLevelExpected" in {
            expectedTransactionViewTree.isTopLevel shouldEqual topLevelExpected
          }
      }

      val fullInformeeTree = transactionTree.tryFullInformeeTree(testedProtocolVersion)

      val expectedInformeesAndThresholdByView = example.transactionViewTrees.map { viewTree =>
        val viewCommonData = viewTree.view.viewCommonData.tryUnwrap
        viewTree.viewPosition -> viewCommonData.viewConfirmationParameters
      }.toMap

      "compute the set of informees" in {
        example.fullInformeeTree.allInformees shouldEqual example.allInformees
      }

      "compute the full informee tree" in {
        fullInformeeTree should equal(example.fullInformeeTree)

        fullInformeeTree.informeesAndThresholdByViewPosition shouldEqual expectedInformeesAndThresholdByView
      }

      "be serialized and deserialized" in {
        val synchronizerLimits = testedSynchronizerLimits
        val fullInformeeTree = example.fullInformeeTree
        FullInformeeTree.fromByteString(
          GenTransactionTreeDeserializationContext(factory.cryptoOps, synchronizerLimits),
          testedProtocolVersion,
        )(
          fullInformeeTree.toByteString
        ) shouldEqual Right(fullInformeeTree)

        val randomnessLength =
          EncryptedViewMessage.computeRandomnessLength(ExampleTransactionFactory.pureCrypto)
        forAll(
          allLightTransactionViewTreesWithRandomKeys(
            example.transactionTree.allTransactionViewTrees
          )
        ) { lt =>
          LightTransactionViewTree.fromTrustedByteString(
            (
              LightTransactionViewTreeDeserializationContext(
                example.cryptoOps,
                randomnessLength,
                synchronizerLimits,
              ),
              testedProtocolVersion,
            )
          )(lt.toByteString) shouldBe Right(lt)
        }
      }

      "correctly reconstruct the full transaction view trees from the lightweight ones" in {
        val allTrees = example.transactionTree.allTransactionViewTrees
        val allLightTrees = allLightTransactionViewTreesWithRandomKeys(allTrees)
        LightTransactionViewTree.toFullViewTrees(
          idLens,
          testedProtocolVersion,
          factory.cryptoOps,
          attachCiphertextIdLookup(allLightTrees.map(ltv => withViewPosition(ltv))),
        ) shouldBe ToFullViewTreesResult(
          topLevelViews(allTrees).map(withViewPositions),
          Seq.empty,
          Seq.empty,
        )
      }

      "correctly reconstruct the top-level transaction view trees from the lightweight ones" in {
        val allLightTrees =
          allLightTransactionViewTreesWithRandomKeys(
            example.transactionTree.allTransactionViewTrees
          )
        val allTrees = example.transactionTree.allTransactionViewTrees.filter(_.isTopLevel)

        LightTransactionViewTree.toFullViewTrees(
          idLens,
          testedProtocolVersion,
          factory.cryptoOps,
          attachCiphertextIdLookup(allLightTrees.map(ltv => withViewPosition(ltv))),
        ) shouldBe ToFullViewTreesResult(
          topLevelViews(allTrees).map(withViewPositions),
          Seq.empty,
          Seq.empty,
        )
      }

      "look up the participants of all witnessed parties with a single call" in {
        val defaultTopology = ExampleTransactionFactory.defaultTopologySnapshot
        val topology = mock[TopologySnapshot]
        when(topology.activeParticipantsOfParties(any[List[LfPartyId]])(anyTraceContext))
          .thenAnswer[Seq[LfPartyId]](parties =>
            defaultTopology.activeParticipantsOfParties(parties)(traceContext)
          )

        example.transactionTree
          .allTransactionViewTreesWithRecipients(topology)
          .valueOrFail("fail set up recipients for transaction view tree")
          .futureValueUS

        verify(topology, times(1)).activeParticipantsOfParties(any[Seq[LfPartyId]])(anyTraceContext)
      }

      "correctly reconstruct the top-level transaction view trees from the lightweight ones for each informee" in {
        val topology = ExampleTransactionFactory.defaultTopologySnapshot
        val pureCrypto = ExampleTransactionFactory.pureCrypto

        val allLightTreesWithWitnesses: Seq[ViewWithWitnessesAndRecipients] =
          example.transactionTree
            .allTransactionViewTreesWithRecipients(topology)
            .valueOrFail("fail set up recipients for transaction view tree")
            .futureValueUS

        val allLightTrees: Seq[(LightTransactionViewTree, Witnesses)] =
          allLightTreesWithWitnesses.map {
            case ViewWithWitnessesAndRecipients(tvt, witnesses, _, _) =>
              lightTransactionViewTreeWithRandomKeys(
                tvt,
                allLightTreesWithWitnesses.map(_.view.viewHash),
                pureCrypto,
              )
                .valueOrFail("fail to create light transaction trees") -> witnesses
          }
        val allTrees = example.transactionTree.allTransactionViewTrees.toList
        val allInformees: Set[LfPartyId] =
          allLightTrees.map(_._1.informees).fold(Set.empty)(_.union(_))

        forAll(allInformees) { inf =>
          val topLevelHashesForInf = allLightTrees
            .filter(lts =>
              lts._2.unwrap.headOption.value.contains(inf) && lts._2.unwrap
                .drop(1)
                .forall(!_.contains(inf))
            )
            .map(_._1.viewHash)
            .toSet
          val topLevelForInf = allTrees.filter(t => topLevelHashesForInf.contains(t.viewHash))
          val allLightWeightForInf =
            allLightTrees.filter(_._2.flatten.contains(inf)).map(_._1).toList
          LightTransactionViewTree.toFullViewTrees(
            idLens,
            testedProtocolVersion,
            factory.cryptoOps,
            attachCiphertextIdLookup(allLightWeightForInf.map(ltv => withViewPosition(ltv))),
          ) shouldBe ToFullViewTreesResult(
            topLevelForInf.map(withViewPositions),
            Seq.empty,
            Seq.empty,
          )
        }
      }

      "correctly report missing subviews" in {
        val allLightTrees =
          allLightTransactionViewTreesWithRandomKeys(
            example.transactionTree.allTransactionViewTrees
          )
        // Picks one non-root view to remove
        val removedLightTreeO = allLightTrees.find(_.viewPosition.position.sizeIs > 1)
        val inputLightTrees = allLightTrees.filterNot(removedLightTreeO.contains)

        // Computes which of the remaining views have the removed view as a descendant.
        val badLightTrees = inputLightTrees.filter(tree =>
          ViewPosition.isDescendant(
            removedLightTreeO.fold(ViewPosition.root)(_.viewPosition),
            tree.viewPosition,
          )
        )

        val allFullTrees = example.transactionTree.allTransactionViewTrees

        // Computes the views that are expected to remain valid after removing a view.
        // Any view that has the removed view as a descendant should not be reconstructed,
        // as it depends on a missing child view.
        val expectedFullTrees = allFullTrees.filter { tree =>
          !ViewPosition.isDescendant(
            removedLightTreeO.fold(ViewPosition.root)(_.viewPosition),
            tree.viewPosition,
          )
        }

        LightTransactionViewTree.toFullViewTrees(
          idLens,
          testedProtocolVersion,
          factory.cryptoOps,
          attachCiphertextIdLookup(inputLightTrees.map(ltv => withViewPosition(ltv))),
        ) shouldBe ToFullViewTreesResult(
          topLevelViews(expectedFullTrees).map(withViewPositions),
          badLightTrees.map(withViewPosition),
          Seq.empty,
        )
      }

      "correctly process duplicate views" in {
        val allFullTrees = example.transactionTree.allTransactionViewTrees
        val allLightTrees = allLightTransactionViewTreesWithRandomKeys(allFullTrees)

        // For PV`transparency`+, copies of a subview (same ciphertext ID and key) are dropped
        // silently: they yield the same view, so dropping them cannot make nodes disagree.
        // Copies of a root view are still reported, as they may differ in signature or recipients
        // (see TODO(#37604) in toFullViewTrees).
        val expectedDuplicates =
          if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId)
            allLightTrees
          else
            // in this case depth 1 stands in for "not used as a subview"
            allLightTrees.filter(_.viewPosition.position.sizeIs == 1)
        val inputLightTrees1 = allLightTrees.flatMap(tree => Seq(tree, tree))
        LightTransactionViewTree.toFullViewTrees(
          idLens,
          testedProtocolVersion,
          factory.cryptoOps,
          attachCiphertextIdLookup(inputLightTrees1.map(ltv => withViewPosition(ltv))),
        ) shouldBe ToFullViewTreesResult(
          topLevelViews(allFullTrees).map(withViewPositions),
          Seq.empty,
          expectedDuplicates.map(withViewPosition),
        )

        val inputLightTrees2 = allLightTrees ++ allLightTrees
        LightTransactionViewTree.toFullViewTrees(
          idLens,
          testedProtocolVersion,
          factory.cryptoOps,
          attachCiphertextIdLookup(inputLightTrees2.map(ltv => withViewPosition(ltv))),
        ) shouldBe ToFullViewTreesResult(
          topLevelViews(allFullTrees).map(withViewPositions),
          Seq.empty,
          expectedDuplicates.map(withViewPosition),
        )
      }

      if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId) {
        // All pairs of a view and the position of one of its ancestors.
        // Each test makes the view valid only strictly below that ancestor (see `tag`),
        // so the view cannot be used as a subview at the ancestor or above.
        def viewsWithAncestors(
            lightTrees: Seq[LightTransactionViewTree]
        ): Seq[(LightTransactionViewTree, ViewPosition)] =
          for {
            view <- lightTrees
            ancestor <- lightTrees.map(_.viewPosition)
            if ancestor != view.viewPosition && ViewPosition.isDescendant(
              view.viewPosition,
              ancestor,
            )
          } yield view -> ancestor

        // Tags the copies of `view` as valid only below `validOnlyBelow`.
        def tag(
            inputs: Seq[
              (
                  (LightTransactionViewTree, ViewPosition),
                  Option[ByCiphertextIdAndKey],
                  ViewPosition,
              )
            ],
            view: LightTransactionViewTree,
            validOnlyBelow: ViewPosition,
        ): Seq[
          ((LightTransactionViewTree, ViewPosition), Option[ByCiphertextIdAndKey], ViewPosition)
        ] = inputs.map {
          case (ltv, ref, _) if ltv._1 == view => (ltv, ref, validOnlyBelow)
          case other => other
        }

        // Example:
        //
        //   A
        //   └── B
        //       └── C  <-- valid only below A.
        //
        // Resolution:
        //   1. B is below A so B can use C and is rebuilt.
        //      Because B now depends on C, B also becomes valid only below A.
        //   2. A is not below A so it cannot use B, and it is not rebuilt.
        //      It reports missing descendants.
        //
        // Result:
        //   - Top-level complete tree: B (-> C)
        //   - Incomplete view: A
        "reject the views at and above the position where a subview is not valid" in {
          val allFullTrees = example.transactionTree.allTransactionViewTrees
          val allLightTrees = allLightTransactionViewTreesWithRandomKeys(allFullTrees)
          val inputs = attachCiphertextIdLookup(allLightTrees.map(withViewPosition))

          forEvery(viewsWithAncestors(allLightTrees)) { case (view, ancestor) =>
            // The views at `ancestor` and above cannot be rebuilt: they depend on a
            // copy that is not valid at `ancestor`. The views in between can be rebuilt.
            def isAtOrAboveAncestor(tree: TransactionViewTree): Boolean =
              ViewPosition.isDescendant(ancestor, tree.viewPosition)

            LightTransactionViewTree.toFullViewTrees(
              idLens,
              testedProtocolVersion,
              factory.cryptoOps,
              // Restrict `view` to be valid only strictly below `ancestor`.
              tag(inputs, view, ancestor),
            ) shouldBe ToFullViewTreesResult(
              // The views that are below `ancestor` can be rebuilt.
              convertedFullViews =
                topLevelViews(allFullTrees.filterNot(isAtOrAboveAncestor)).map(withViewPositions),
              // Missing descendants: `ancestor` and the views above it.
              lightViewsWithMissingDescendants =
                allLightTrees.filter(isAtOrAboveAncestor).map(withViewPosition),
              duplicateLightViews = Seq.empty,
            )
          }
        }

        "use the copy of a subview that is valid highest up" in {
          val allFullTrees = example.transactionTree.allTransactionViewTrees
          val allLightTrees = allLightTransactionViewTreesWithRandomKeys(allFullTrees)
          val inputs = attachCiphertextIdLookup(allLightTrees.map(withViewPosition))

          forEvery(viewsWithAncestors(allLightTrees)) { case (view, ancestor) =>
            val copyOfView = inputs.filter { case (ltv, _, _) => ltv._1 == view }
            // Each input holds two copies of `view`:
            // - in `tag(inputs, view, ancestor)`, a copy valid only strictly below `ancestor`;
            // - in `copyOfView`, an unrestricted copy, valid at all levels.
            //
            // The unrestricted copy must be used, so the whole transaction is rebuilt, with no view
            // missing descendants. Neither copy is reported as a duplicate because `view` is
            // always a subview.
            // Both orders are tested, so the result does not depend on which copy comes first.
            forEvery(
              Seq(
                tag(inputs, view, ancestor) ++ copyOfView,
                copyOfView ++ tag(inputs, view, ancestor),
              )
            ) { input =>
              LightTransactionViewTree.toFullViewTrees(
                idLens,
                testedProtocolVersion,
                factory.cryptoOps,
                input,
              ) shouldBe ToFullViewTreesResult(
                topLevelViews(allFullTrees).map(withViewPositions),
                Seq.empty,
                Seq.empty,
              )
            }
          }
        }
      }

      "correctly process views in an unusual order" in {
        val allLightTrees = allLightTransactionViewTreesWithRandomKeys(
          example.transactionTree.allTransactionViewTrees
        )
        val inputLightTrees = allLightTrees.sortBy(_.viewPosition.position.size)
        val allFullTrees = example.transactionTree.allTransactionViewTrees
        LightTransactionViewTree
          .toFullViewTrees(
            idLens,
            testedProtocolVersion,
            factory.cryptoOps,
            attachCiphertextIdLookup(inputLightTrees.map(ltv => withViewPosition(ltv))),
          ) shouldBe ToFullViewTreesResult(
          topLevelViews(allFullTrees).map(withViewPositions),
          Seq.empty,
          Seq.empty,
        )
      }
    }
  }

  "Reconstructing full view trees from malformed light view trees" when {
    val pureCrypto = ExampleTransactionFactory.pureCrypto
    val singleExercise = factory.SingleExercise(ExampleTransactionFactory.lfHash(0))
    val baseView = singleExercise.rootViews.headOption.value

    // A view with the given subviews. Views with different indices have different hashes.
    def view(index: Int, subviews: TransactionView*): TransactionView =
      baseView.tryCopy(
        viewCommonData =
          baseView.viewCommonData.tryUnwrap.copy(salt = factory.commonDataSalt(index)),
        viewParticipantData =
          baseView.viewParticipantData.tryUnwrap.copy(salt = factory.participantDataSalt(index)),
        subviews = TransactionSubviews(subviews)(testedProtocolVersion, factory.cryptoOps),
      )

    // Creates malicious light view trees from the given root views. Each light view tree is
    // well-formed on its own, but their subview references may repeat views.
    def maliciousLightTreesOf(rootViews: Seq[TransactionView]): Seq[LightTransactionViewTree] = {
      // `copy` skips the validation, which rejects a transaction tree that repeats a view.
      val fullTrees = singleExercise.transactionTree
        .copy(rootViews = MerkleSeq.fromSeq(factory.cryptoOps, testedProtocolVersion)(rootViews))
        .allTransactionViewTrees
      // A malicious submitter sends each view only once, even if the tree references it several times.
      val sentViews = fullTrees.distinctBy(_.viewHash)
      val viewHashes = sentViews.map(_.viewHash)
      val keyByViewHash = viewHashes
        .map(
          _ -> pureCrypto.generateSecureRandomness(
            EncryptedViewMessage.computeRandomnessLength(pureCrypto)
          )
        )
        .toMap
      val lightTrees = sentViews
        .traverse(tvt =>
          lightTransactionViewTreeWithKeys(tvt, viewHashes, tvt.subviewHashes.map(keyByViewHash))
        )
        .valueOrFail("failed to create light view tree")
      // Each light view tree on its own is well-formed, so the participant does deserialize it.
      forEvery(lightTrees)(_.tree.validated should matchPattern { case Right(_) => })
      lightTrees
    }

    def toFullViewTrees(lightTrees: Seq[LightTransactionViewTree]): ToFullViewTreesResult[
      (LightTransactionViewTree, ViewPosition),
      (FullTransactionViewTree, RoseTree[ViewPosition]),
    ] = LightTransactionViewTree.toFullViewTrees(
      idLens,
      testedProtocolVersion,
      factory.cryptoOps,
      attachCiphertextIdLookup(lightTrees.map(withViewPosition)),
    )

    // All the views of the reconstructed full view trees. A view that occurs several times is
    // listed several times.
    def reconstructedViews(
        result: ToFullViewTreesResult[?, (FullTransactionViewTree, RoseTree[ViewPosition])]
    ): Seq[TransactionView] =
      result.convertedFullViews.flatMap { case (fullTree, _) => fullTree.view.flatten }

    def lightTreesWithViewHash(
        lightTrees: Seq[LightTransactionViewTree],
        view: TransactionView,
    ): Seq[(LightTransactionViewTree, ViewPosition)] =
      lightTrees.filter(_.viewHash == view.viewHash).map(withViewPosition)

    val shared = view(0)

    // Repeats the `shared` subview.
    val repeatingParent = view(1, shared, view(2), shared, view(3))

    // Shares the `shared` subview between multiple parents.
    val sharingParents = Seq(view(4, shared), view(5, shared))

    // Repeats `repeatingParent`, which itself repeats `shared`.
    val nestedRepeatingParent = view(6, repeatingParent, view(7), repeatingParent, view(8))

    "a parent lists the same subview reference several times" must {
      "report the parent and not use the subview twice" in {
        forEvery(
          Seq(
            repeatingParent -> Seq(repeatingParent),
            nestedRepeatingParent -> Seq(nestedRepeatingParent, repeatingParent),
          )
        ) { case (parent, expectedMissing) =>
          val lightTrees = maliciousLightTreesOf(Seq(parent))
          val result = toFullViewTrees(lightTrees)

          result.lightViewsWithMissingDescendants shouldBe
            expectedMissing.flatMap(lightTreesWithViewHash(lightTrees, _))
          val views = reconstructedViews(result)
          views shouldBe views.distinct
          views.size should be <= lightTrees.size
        }
      }
    }

    "a view references a subview located under another parent" must {
      "report the view and not use the subview twice" in {
        val lightTrees = maliciousLightTreesOf(sharingParents)
        val result = toFullViewTrees(lightTrees)

        result.lightViewsWithMissingDescendants shouldBe
          lightTreesWithViewHash(lightTrees, sharingParents(1))
        result.convertedFullViews.map(_._1.view) shouldBe Seq(sharingParents(0))
        val views = reconstructedViews(result)
        views shouldBe Seq(sharingParents(0), shared)
        views.size should be <= lightTrees.size
      }
    }
  }

  "A transaction tree" when {

    val singleCreateView =
      factory.SingleCreate(ExampleTransactionFactory.lfHash(0)).rootViews.headOption.value

    // First check that the normal thing does not throw an exception.
    GenTransactionTree.tryCreate(factory.cryptoOps)(
      factory.submitterMetadata,
      factory.commonMetadata,
      factory.participantMetadata,
      MerkleSeq.fromSeq(factory.cryptoOps, testedProtocolVersion)(Seq(singleCreateView)),
    )

    "several root views have the same hash" must {
      "prevent creation" in {
        GenTransactionTree.create(factory.cryptoOps)(
          factory.submitterMetadata,
          factory.commonMetadata,
          factory.participantMetadata,
          MerkleSeq.fromSeq(factory.cryptoOps, testedProtocolVersion)(
            Seq(singleCreateView, singleCreateView)
          ),
        ) should matchPattern {
          case Left(message: String)
              if message.matches(
                "A transaction tree must contain a hash at most once\\. " +
                  "Found the hash .* twice\\."
              ) =>
        }
      }
    }

    "a view and a subview have the same hash" must {
      "prevent creation" in {

        val singleExerciseView =
          factory.SingleExercise(ExampleTransactionFactory.lfHash(0)).rootViews.headOption.value

        val childViewCommonData =
          singleExerciseView.viewCommonData.tryUnwrap.copy(salt = factory.commonDataSalt(1))
        val childView = singleExerciseView.tryCopy(
          viewCommonData = childViewCommonData
        )
        val subviews =
          TransactionSubviews(Seq(childView))(testedProtocolVersion, factory.cryptoOps)
        val parentView =
          singleExerciseView.tryCopy(subviews = subviews)

        GenTransactionTree.create(factory.cryptoOps)(
          factory.submitterMetadata,
          factory.commonMetadata,
          factory.participantMetadata,
          MerkleSeq.fromSeq(factory.cryptoOps, testedProtocolVersion)(Seq(parentView)),
        ) should matchPattern {
          case Left(message: String)
              if message.matches(
                "A transaction tree must contain a hash at most once\\. " +
                  "Found the hash .* twice\\."
              ) =>
        }
      }
    }
  }

  "A transaction view tree" when {

    val example = factory.MultipleRootsAndViewNestings

    val rootViewTree = example.rootTransactionViewTrees(1)
    val nonRootViewTree = example.transactionViewTrees(2)

    "everything is ok" must {
      "pass sanity tests" in {
        assert(rootViewTree.isTopLevel)
        assert(!nonRootViewTree.isTopLevel)
      }
    }

    "fully blinded" must {
      "reject creation" in {
        val fullyBlindedTree = example.transactionTree.blind {
          case _: GenTransactionTree => MerkleTree.RevealIfNeedBe
          case _: CommonMetadata => MerkleTree.RevealSubtree
          case _: ParticipantMetadata => MerkleTree.RevealSubtree
          case _ => MerkleTree.BlindSubtree
        }.tryUnwrap

        FullTransactionViewTree.create(fullyBlindedTree) shouldEqual Left(
          "A transaction view tree must contain an unblinded view."
        )
      }
    }

    "fully unblinded" must {
      "reject creation" in {
        FullTransactionViewTree.create(example.transactionTree).left.value should startWith(
          "A transaction view tree must not contain several unblinded views: "
        )
      }
    }

    "a subview of the represented view is blinded" must {
      "reject creation" in {
        val onlyView1Unblinded = rootViewTree.tree.blind {
          case _: GenTransactionTree => RevealIfNeedBe
          case v: TransactionView =>
            if (v == rootViewTree.view) MerkleTree.RevealIfNeedBe else MerkleTree.BlindSubtree
          case _: MerkleTreeLeaf[?] => MerkleTree.RevealSubtree
        }.tryUnwrap

        FullTransactionViewTree.create(onlyView1Unblinded).left.value should startWith(
          "A transaction view tree must contain a fully unblinded view:"
        )
      }
    }

    "the submitter metadata is blinded, although view is top level" must {
      "reject creation" in {
        val submitterMetadataBlinded = rootViewTree.tree.blind {
          case _: GenTransactionTree => RevealIfNeedBe
          case _: SubmitterMetadata => MerkleTree.BlindSubtree
          case _: TransactionView => MerkleTree.RevealSubtree
          case _: MerkleTreeLeaf[?] => MerkleTree.RevealSubtree
        }.tryUnwrap

        FullTransactionViewTree
          .create(submitterMetadataBlinded) shouldEqual Left(
          "The submitter metadata must be unblinded if and only if the represented view is top-level. " +
            "Submitter metadata: blinded, isTopLevel: true"
        )
      }
    }

    "the submitter metadata is unblinded, although view is not top level" must {
      "reject creation" in {
        val submitterMetadata = example.transactionTree.submitterMetadata

        val submitterMetadataUnblinded =
          nonRootViewTree.tree.copy(submitterMetadata = submitterMetadata)

        FullTransactionViewTree.create(submitterMetadataUnblinded) shouldEqual Left(
          "The submitter metadata must be unblinded if and only if the represented view is top-level. " +
            "Submitter metadata: unblinded, isTopLevel: false"
        )
      }
    }

    "the common metadata is blinded" must {
      "reject creation" in {
        val commonMetadataBlinded = rootViewTree.tree.blind {
          case _: GenTransactionTree => RevealIfNeedBe
          case _: CommonMetadata => MerkleTree.BlindSubtree
          case _ => MerkleTree.RevealSubtree
        }.tryUnwrap

        FullTransactionViewTree.create(commonMetadataBlinded) shouldEqual Left(
          "The common metadata of a transaction view tree must be unblinded."
        )
      }
    }

    "the participant metadata is blinded" must {
      "reject creation" in {
        val participantMetadataBlinded = rootViewTree.tree.blind {
          case _: GenTransactionTree => RevealIfNeedBe
          case _: ParticipantMetadata => MerkleTree.BlindSubtree
          case _ => MerkleTree.RevealSubtree
        }.tryUnwrap

        FullTransactionViewTree.create(participantMetadataBlinded) shouldEqual Left(
          "The participant metadata of a transaction view tree must be unblinded."
        )
      }
    }
  }

  // Before v3, the subview hashes do not need to be passed at construction
  "A light transaction view tree" when {
    val example = factory.ViewInterleavings

    forEvery(example.transactionViewTrees.zipWithIndex) { case (tvt, index) =>
      val viewWithBlindedSubviews =
        tvt.view.tryCopy(subviews = tvt.view.subviews.blindFully)
      val genTransactionTree =
        tvt.tree.mapUnblindedRootViews(
          _.replace(tvt.viewHash, viewWithBlindedSubviews)
        )

      val dummyViewHash = ViewHash(
        factory.cryptoOps.build(HashPurpose.MerkleTreeInnerNode).addString("hummous").finish()
      )
      val mangledSubviewHashes =
        if (tvt.subviewHashes.isEmpty) Seq(dummyViewHash)
        else tvt.subviewHashes.updated(0, dummyViewHash)

      "given consistent subview hashes" must {
        s"pass sanity tests at creation (for the $index-th transaction view tree)" in {
          val pureCrypto = ExampleTransactionFactory.pureCrypto
          noException should be thrownBy LightTransactionViewTree
            .tryCreate(
              genTransactionTree,
              generateRandomKeysForSubviewHashes(tvt.subviewHashes, pureCrypto),
              testedProtocolVersion,
            )
        }
      }

      "given inconsistent subview hashes" must {
        s"reject creation (for the $index-th transaction view tree)" in {
          val pureCrypto = ExampleTransactionFactory.pureCrypto

          // For protocol versions that include transparency, subview references and their
          // respective keys are no longer tied to view hashes, but rather to ciphertext IDs.
          // Consequently, subview hashes are not included and, thus no longer validated, and the creation of the
          // light transaction view tree will succeed.
          if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId)
            an[InvalidLightTransactionViewTree] should be thrownBy LightTransactionViewTree
              .tryCreate(
                genTransactionTree,
                generateRandomKeysForSubviewHashes(mangledSubviewHashes, pureCrypto),
                testedProtocolVersion,
              )

          if (tvt.subviewHashes.nonEmpty)
            an[InvalidLightTransactionViewTree] should be thrownBy LightTransactionViewTree
              .tryCreate(genTransactionTree, Seq.empty, testedProtocolVersion)
        }
      }
    }
  }

  "A full informee tree" when {

    val example = factory.MultipleRootsAndViewNestings

    "global metadata is incorrectly blinded" must {
      "reject creation" in {
        def corruptGlobalMetadataBlinding(informeeTree: GenTransactionTree): GenTransactionTree =
          informeeTree.copy(
            submitterMetadata = ExampleTransactionFactory.blinded(factory.submitterMetadata),
            commonMetadata = ExampleTransactionFactory.blinded(factory.commonMetadata),
            participantMetadata = factory.participantMetadata,
          )

        val corruptedGlobalMetadataMessage = Left(
          "The submitter metadata of a full informee tree must be unblinded. " +
            "The common metadata of an informee tree must be unblinded. " +
            "The participant metadata of an informee tree must be blinded."
        )

        val globalMetadataIncorrectlyBlinded1 =
          corruptGlobalMetadataBlinding(example.fullInformeeTree.tree)
        FullInformeeTree.create(
          globalMetadataIncorrectlyBlinded1,
          testedProtocolVersion,
        ) shouldEqual corruptedGlobalMetadataMessage

        val globalMetadataIncorrectlyBlinded2 =
          corruptGlobalMetadataBlinding(example.fullInformeeTree.tree)
        FullInformeeTree.create(
          globalMetadataIncorrectlyBlinded2,
          testedProtocolVersion,
        ) shouldEqual corruptedGlobalMetadataMessage
      }
    }

    "view metadata is incorrectly unblinded" must {
      "reject creation" in {
        val Seq(_, view1Unblinded) = example.transactionTree.rootViews.unblindedElements
        val informeeTree = example.fullInformeeTree.tree
        val Seq(_, view1) = informeeTree.rootViews.unblindedElements

        val view1WithParticipantDataUnblinded =
          view1.tryCopy(
            viewParticipantData = view1Unblinded.viewParticipantData
          )
        val rootViews = MerkleSeq.fromSeq(factory.cryptoOps, testedProtocolVersion)(
          Seq(view1WithParticipantDataUnblinded)
        )

        val treeWithViewMetadataUnblinded =
          informeeTree.copy(rootViews = rootViews)

        val corruptedViewMetadataMessage = "(?s)" +
          "The view participant data in an informee tree must be blinded\\. Found .*\\."

        FullInformeeTree
          .create(treeWithViewMetadataUnblinded, testedProtocolVersion)
          .left
          .value should fullyMatch regex corruptedViewMetadataMessage

        FullInformeeTree
          .create(treeWithViewMetadataUnblinded, testedProtocolVersion)
          .left
          .value should fullyMatch regex corruptedViewMetadataMessage
      }
    }

    "a view is blinded" should {
      "reject creation" in {
        // Keep metadata of view0 and view1 unblinded, blind every other view
        val hashesOfUnblindedViews = Set(example.view0.viewHash, example.view1.viewHash)

        val partiallyBlindedTree =
          example.fullInformeeTree.tree.blind {
            case _: GenTransactionTree => RevealIfNeedBe
            case _: CommonMetadata => RevealSubtree
            case _: SubmitterMetadata => RevealSubtree

            case v: TransactionView =>
              if (hashesOfUnblindedViews.contains(v.viewHash))
                RevealIfNeedBe // Necessary to reveal view0 and view1
              else BlindSubtree // This will blind every other view
            case _: ViewCommonData => RevealSubtree // Necessary to reveal view0 and view1
          }.tryUnwrap

        FullInformeeTree
          .create(partiallyBlindedTree, testedProtocolVersion)
          .left
          .value should fullyMatch regex "(?s)All views in a full informee tree must be unblinded\\. Found .*\\."
      }
    }

    "a view common data is blinded" should {
      "reject creation" in {
        val fullInformeeTree = example.fullInformeeTree.tree
        val rootViews = fullInformeeTree.rootViews.unblindedElements

        val rootViewsWithCommonDataBlinded =
          rootViews.map(view =>
            view.tryCopy(
              viewCommonData = ExampleTransactionFactory.blinded(view.viewCommonData)
            )
          )

        val viewCommonDataBlinded =
          fullInformeeTree.copy(rootViews =
            MerkleSeq.fromSeq(factory.cryptoOps, testedProtocolVersion)(
              rootViewsWithCommonDataBlinded
            )
          )

        FullInformeeTree
          .create(viewCommonDataBlinded, testedProtocolVersion)
          .left
          .value should fullyMatch regex "(?s)The view common data in a full informee tree must be unblinded\\. Found .*\\.\n" +
          "The view common data in a full informee tree must be unblinded\\. Found .*\\."
      }
    }
  }

  "Witnesses" must {
    import GenTransactionTreeTest.*

    "correctly compute recipients from witnesses" in {
      def mkWitnesses(setup: NonEmpty[Seq[Set[Int]]]): Witnesses =
        Witnesses(setup.map(_.map(informee)))

      // Maps parties to participants; parties have IDs that start at 1, participants have IDs that start at 11
      val topologyMap = Map(
        1 -> Set(11),
        2 -> Set(12),
        3 -> Set(13),
        4 -> Set(14),
        5 -> Set(11, 12, 13, 15),
        6 -> Set(16),
      ).map { case (partyId, participantIds) =>
        party(partyId) -> participantIds
          .map(id => participant(id) -> ParticipantPermission.Submission)
          .toMap
      }

      val topology = mock[PartyTopologySnapshotClient]
      when(topology.activeParticipantsOfParties(any[List[LfPartyId]])(anyTraceContext))
        .thenAnswer[Seq[LfPartyId]] { parties =>
          FutureUnlessShutdown.pure(topologyMap.collect {
            case (party, map) if parties.contains(party) => (party, map.keySet)
          })
        }

      val witnesses = mkWitnesses(
        NonEmpty(Seq, Set(1, 2), Set(1, 3), Set(2, 4), Set(1, 2, 5), Set(6))
      )

      val recipients = witnesses
        .toRecipients(topology)
        .valueOr(err => fail(err.message))
        .futureValueUS

      // The participants of all witnessed parties are looked up with a single call
      verify(topology, times(1)).activeParticipantsOfParties(any[Seq[LfPartyId]])(anyTraceContext)

      recipients shouldBe Recipients(
        NonEmpty(
          Seq,
          RecipientsTree.ofRecipients(
            NonEmpty.mk(Set, MemberRecipient(participant(16))),
            Seq(
              RecipientsTree.ofMembers(
                NonEmpty(Set, 11, 12, 13, 15).map(participant),
                Seq(
                  RecipientsTree.ofMembers(
                    NonEmpty.mk(Set, participant(12), participant(14)),
                    Seq(
                      RecipientsTree.ofRecipients(
                        NonEmpty.mk(
                          Set,
                          MemberRecipient(participant(11)),
                          MemberRecipient(participant(13)),
                        ),
                        Seq(
                          RecipientsTree.leaf(NonEmpty.mk(Set, participant(11), participant(12)))
                        ),
                      )
                    ),
                  )
                ),
              )
            ),
          ),
        )
      )
    }
  }
}

object GenTransactionTreeTest {
  private[data] def party(i: Int): LfPartyId = LfPartyId.assertFromString(s"party$i::1")

  private[data] def informee(i: Int): LfPartyId = party(i)

  private[data] def participant(i: Int): ParticipantId = ParticipantId(s"participant$i")
}
