// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.*
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.data.LightTransactionViewTree.SubviewReferenceAndKey
import com.digitalasset.canton.data.ViewPosition.MerklePathElement
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.protocol.{SynchronizerLimits, ViewHash, v30, v31}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.{ParsingResult, parseNonNegativeInt}
import com.digitalasset.canton.util.RoseTree
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.*
import com.digitalasset.nonempty.NonEmpty
import monocle.PLens

import scala.annotation.{tailrec, unused}
import scala.collection.mutable

/** Wraps a `GenTransactionTree` where exactly one view is unblinded. The direct subviews of the
  * unblinded view are blinded - this is why the class name is prefixed "Light".
  *
  * The `commonMetadata` and `participantMetadata` are also unblinded. The `submitterMetadata` is
  * unblinded if and only if the unblinded view is a root view.
  *
  * @param subviewReferencesAndKeys
  *   contains references of direct subviews together with their view encryption keys. The view
  *   encryption keys are already sent as part of
  *   [[com.digitalasset.canton.protocol.messages.EncryptedViewMessage]]. They need to be sent again
  *   as part of this class, because a participant that receives this view but does not host an
  *   informee of a subview will not receive the view encryption key as part of
  *   [[com.digitalasset.canton.protocol.messages.EncryptedViewMessage]].
  *
  * @throws LightTransactionViewTree$.InvalidLightTransactionViewTree
  *   if [[tree]] is not a light transaction view tree (i.e. the wrong set of nodes is blinded)
  */
sealed abstract case class LightTransactionViewTree private[data] (
    tree: GenTransactionTree,
    subviewReferencesAndKeys: Seq[SubviewReferenceAndKey],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      LightTransactionViewTree.type
    ]
) extends TransactionViewTree
    with HasProtocolVersionedWrapper[LightTransactionViewTree] {

  // This sequence contains the references of the direct subviews.
  // By definition, all these subviews are blinded, therefore we can only store their references.
  // Depending on the protocol version, the reference can either be a view hash or a ciphertext ID (PV`transparency`+).
  private val subviewReferences: Seq[ViewReference] =
    subviewReferencesAndKeys.map(_.subviewReference)

  @tailrec
  private[data] override def findTheView(
      viewsWithIndex: Seq[(TransactionView, MerklePathElement)],
      viewPosition: ViewPosition = ViewPosition.root,
  ): Either[String, (TransactionView, ViewPosition)] =
    viewsWithIndex match {
      case Seq() =>
        Left("A light transaction view tree must contain an unblinded view.")
      case Seq((singleView, index)) if singleView.hasAllLeavesBlinded =>
        findTheView(singleView.subviews.unblindedElementsWithIndex, index +: viewPosition)
      case Seq((singleView, index))
          if singleView.viewCommonData.isFullyUnblinded && singleView.viewParticipantData.isFullyUnblinded && singleView.subviews.areFullyBlinded =>
        Right((singleView, index +: viewPosition))
      case Seq((singleView, _)) =>
        Left(s"Invalid blinding in a light transaction view tree: $singleView")
      case multipleViews =>
        Left(
          s"A transaction view tree must not contain several (partially) unblinded views: " +
            s"${multipleViews.map(_._1)}"
        )
    }

  override def validated: Either[String, this.type] = for {
    _ <- super[TransactionViewTree].validated
    _ <- Either.cond(
      subviewReferences.forall {
        case ByViewHash(_) =>
          representativeProtocolVersion < LightTransactionViewTree.rpvCiphertextIdEncryption
        case ByCiphertextId(_, _) =>
          representativeProtocolVersion >= LightTransactionViewTree.rpvCiphertextIdEncryption
      },
      (),
      s"Invalid subview reference types for protocol version $representativeProtocolVersion",
    )
    // For view hash references, verify consistency against the subviews' root hash.
    // For ciphertext ID references, hash consistency cannot be checked.
    // In both cases, verify structure: subview references and the subview root
    // hash must both be present or both be empty.
    _ <- Either.cond(
      (representativeProtocolVersion >= LightTransactionViewTree.rpvCiphertextIdEncryption ||
        view.subviewHashesConsistentWith(
          subviewReferences.collect { case ByViewHash(vh) => vh }
        )) &&
        subviewReferences.isEmpty === view.subviews.subviews.rootHashO.isEmpty,
      (),
      s"The provided subview references are inconsistent with the provided view (view: ${view.viewHash} at position: $viewPosition)",
    )
  } yield this

  @transient override protected lazy val companionObj: LightTransactionViewTree.type =
    LightTransactionViewTree

  def toProtoV30: v30.LightTransactionViewTree =
    v30.LightTransactionViewTree(
      tree = Some(tree.toProtoV30),
      subviewHashesAndKeys = subviewReferencesAndKeys.map {
        case SubviewReferenceAndKey(ByViewHash(viewHash), key) =>
          v30.ViewHashAndKey(viewHash.toProtoPrimitive, key.getCryptographicEvidence)
        case SubviewReferenceAndKey(_: ByCiphertextId, _) =>
          throw new IllegalStateException(
            "CiphertextId-based subview references cannot be serialized to proto V30."
          )
      },
    )

  def toProtoV31: v31.LightTransactionViewTree =
    v31.LightTransactionViewTree(
      tree = Some(tree.toProtoV30),
      subviewKeysByCiphertextId = subviewReferencesAndKeys.map {
        case SubviewReferenceAndKey(ByCiphertextId(ciphertextId, index), key) =>
          v31.CiphertextIdAndKey(
            ciphertextId.getCryptographicEvidence,
            index.unwrap,
            key.getCryptographicEvidence,
          )
        case SubviewReferenceAndKey(_: ByViewHash, _) =>
          throw new IllegalStateException(
            "ViewHash-based subview references cannot be serialized to proto V31"
          )
      },
    )

  override def prettyCompanion: PrettyPrintingCompanion[LightTransactionViewTree] =
    LightTransactionViewTree
}

final case class LightTransactionViewTreeDeserializationContext(
    hashOps: HashOps,
    expectedLength: Int,
    synchronizerLimits: SynchronizerLimits,
)

object LightTransactionViewTree
    extends VersioningCompanionContextPVValidation2[
      LightTransactionViewTree,
      LightTransactionViewTreeDeserializationContext,
    ]
    with PrettyPrintingCompanion[LightTransactionViewTree] {
  override val name: String = "LightTransactionViewTree"

  override protected val pretty: Pretty[LightTransactionViewTree] = prettyOfClass(
    unnamedParam(_.tree)
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.LightTransactionViewTree)(
      supportedProtoVersionPVV(_)((pvv, context, proto) => fromProtoV30(pvv, context)(proto)),
      _.toProtoV30,
    ),
    ProtoVersion(31) -> VersionedProtoCodec(ProtocolVersion.transparencyAndCiphertextId)(
      v31.LightTransactionViewTree
    )(
      supportedProtoVersionPVV(_)((pvv, context, proto) => fromProtoV31(pvv, context)(proto)),
      _.toProtoV31,
    ),
  )

  // From v`transparency` onwards, ciphertext IDs are used.
  private val rpvCiphertextIdEncryption =
    LightTransactionViewTree.protocolVersionRepresentativeFor(
      ProtocolVersion.transparencyAndCiphertextId
    )

  final case class InvalidLightTransactionViewTree(message: String)
      extends RuntimeException(message)

  /** @throws InvalidLightTransactionViewTree
    *   if the tree is not a legal lightweight transaction view tree
    */
  def tryCreate(
      tree: GenTransactionTree,
      subviewReferencesAndKeys: Seq[SubviewReferenceAndKey],
      protocolVersion: ProtocolVersion,
  ): LightTransactionViewTree =
    create(
      tree,
      subviewReferencesAndKeys,
      protocolVersionRepresentativeFor(protocolVersion),
    )
      .valueOr(err => throw InvalidLightTransactionViewTree(err))

  def create(
      tree: GenTransactionTree,
      subviewReferencesAndKeys: Seq[SubviewReferenceAndKey],
      representativeProtocolVersion: RepresentativeProtocolVersion[LightTransactionViewTree.type],
  ): Either[String, LightTransactionViewTree] =
    new LightTransactionViewTree(tree, subviewReferencesAndKeys)(
      representativeProtocolVersion
    ) {}.validated

  private def fromProtoV30(
      pvv: ProtocolVersionValidation,
      context: (LightTransactionViewTreeDeserializationContext, ProtocolVersion),
  )(
      protoT: v30.LightTransactionViewTree
  ): ParsingResult[LightTransactionViewTree] =
    for {
      protoTree <- ProtoConverter.required("tree", protoT.tree)
      (
        LightTransactionViewTreeDeserializationContext(hashOps, expectedLength, synchronizerLimits),
        protocolVersion,
      ) = context
      tree <- GenTransactionTree.fromProtoV30(
        pvv,
        (GenTransactionTreeDeserializationContext(hashOps, synchronizerLimits), protocolVersion),
        protoTree,
      )
      subviewReferencesAndKeys <- ProtoValidation
        .validateLengthThen(
          protoT.subviewHashesAndKeys,
          "subview_hashes_and_keys",
          pvv,
          ProtoValidation.MaxCollectionSize,
        ) { case (v30.ViewHashAndKey(viewHashT, keyT), _) =>
          for {
            viewHash <- ByViewHash.fromProtoPrimitive(viewHashT)
            key <- SecureRandomness
              .fromByteString(expectedLength)(keyT)
              .leftMap[ProtoDeserializationError](
                ProtoDeserializationError.CryptoDeserializationError.apply
              )
          } yield SubviewReferenceAndKey(viewHash, key)
        }
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
      result <- LightTransactionViewTree
        .create(tree, subviewReferencesAndKeys, rpv)
        .leftMap(e =>
          ProtoDeserializationError
            .InvariantViolation("tree", s"Unable to create transaction tree: $e")
        )
    } yield result

  @unused
  private def fromProtoV31(
      pvv: ProtocolVersionValidation,
      context: (LightTransactionViewTreeDeserializationContext, ProtocolVersion),
  )(
      protoT: v31.LightTransactionViewTree
  ): ParsingResult[LightTransactionViewTree] =
    for {
      protoTree <- ProtoConverter.required("tree", protoT.tree)
      (
        LightTransactionViewTreeDeserializationContext(hashOps, expectedLength, synchronizerLimits),
        protocolVersion,
      ) = context
      tree <- GenTransactionTree.fromProtoV30(
        pvv,
        (GenTransactionTreeDeserializationContext(hashOps, synchronizerLimits), protocolVersion),
        protoTree,
      )
      subviewReferencesAndKeys <- ProtoValidation
        .validateLengthThen(
          protoT.subviewKeysByCiphertextId,
          "subview_keys_by_ciphertext_id",
          pvv,
          ProtoValidation.MaxCollectionSize,
        ) { case (v31.CiphertextIdAndKey(ciphertextIdT, indexT, keyT), _) =>
          for {
            ciphertextId <- Hash.fromProtoPrimitive(ciphertextIdT)
            index <- parseNonNegativeInt("index", indexT)
            key <- SecureRandomness
              .fromByteString(expectedLength)(keyT)
              .leftMap[ProtoDeserializationError](
                ProtoDeserializationError.CryptoDeserializationError.apply
              )
          } yield SubviewReferenceAndKey(ByCiphertextId(ciphertextId, index), key)
        }
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(31))
      result <- LightTransactionViewTree
        .create(tree, subviewReferencesAndKeys, rpv)
        .leftMap(e =>
          ProtoDeserializationError
            .InvariantViolation("tree", s"Unable to create transaction tree: $e")
        )
    } yield result

  /** Converts a sequence of light transaction view trees to the corresponding full view trees. A
    * light transaction view tree can be converted to its corresponding full view tree if and only
    * if all descendants can be converted.
    *
    * To make the method more generic, light view trees are represented as `A` and full view trees
    * as `B` and the `lens` parameter is used to convert between these types, as needed.
    *
    * For PV`transparency`+, the recipients check may tag a copy with an ancestor position p. This
    * means that some informee participant of p did not receive this copy, so the copy can only be
    * used in views strictly below p.
    *
    * A full view is built from its own copy plus one copy of each descendant, and it must contain
    * all the descendants.
    *
    * For example, if a view's own copy is tagged with [[ViewPosition.root]], but the child is
    * tagged with this view, the full view is not constructed. A full view is used as a subview of a
    * parent only if its tag is strictly above the parent.
    *
    * Several copies of the same view (same ciphertext ID and key, e.g. from several envelopes)
    * contain exactly the same view, so only one is kept: the one that can be used highest up. For
    * example, a copy tagged with [[ViewPosition.root]] is kept over a copy that cannot be used
    * inside the parent. On a tie, the first copy processed is kept. The other copies are dropped if
    * the view is a subview, and reported as a duplicate if it is a root view. This is ok because,
    * for a subview, currently nothing more is needed from it: (1) its recipients were already
    * checked, and only root views make use of the submitter's signature.
    *
    * A full view that is not used as a subview is returned as a root view.
    *
    * '''WARNING:''' From PV`transparency`+, several envelopes may carry copies of the same view
    * with different metadata (recipients, submitter signature). Which copy is kept depends on the
    * validity tags, which are computed from this participant's projection of the recipients trees.
    * Different participants may see different projections and therefore keep different copies. So
    * the envelope metadata of the returned views MUST NOT be used for anything that must be
    * consistent across participants. Only the view contents may be used. (The submitter signature
    * of root views is still used; see TODO(#37604).)
    *
    * @tparam C
    *   Additional data associated with [[LightTransactionViewTree]]s. Each
    *   [[FullTransactionViewTree]] in the result aggregates the data from all aggregated
    *   [[LightTransactionViewTree]]s in preorder.
    * @param lightViewTrees
    *   the light transaction view trees to convert, with the ciphertext ID and key they were
    *   decrypted with (PV`transparency`+), and the position strictly below which the copy is valid
    *   ([[ViewPosition.root]] if valid at all levels, as no view sits at the root)
    */
  def toFullViewTrees[A, B, C](
      lens: PLens[A, B, (LightTransactionViewTree, C), (FullTransactionViewTree, RoseTree[C])],
      protocolVersion: ProtocolVersion,
      hashOps: HashOps,
      // For PV`transparency`+, during decryption we assign a reference to each [[LightTransactionViewTree]]
      // based on the ciphertext ID (hash) containing it, its relative position within that ciphertext
      // and the key used to decrypt it. For protocol versions lower than PV`transparency`, where no
      // ciphertext ID is available, we must use the view hash instead.
      // We prefer ciphertext IDs over view hashes because view hashes are not guaranteed
      // to be unique during decryption.
      lightViewTrees: Seq[(A, Option[ByCiphertextIdAndKey], ViewPosition)],
  ): ToFullViewTreesResult[A, B] = {

    // From PV`transparency`+, views are referenced by ciphertext ID, so further copies of a view
    // used as a subview can be dropped silently.
    val dropDuplicateSubviews = protocolVersion >= ProtocolVersion.transparencyAndCiphertextId

    // Identifies a full view: the reference and, for PV`transparency`+, the key used to decrypt it.
    type FullViewKey = (ViewReference, Option[SecureRandomness])

    def subviewKey(subview: SubviewReferenceAndKey): FullViewKey = subview.subviewReference match {
      case byCiphertextId: ByCiphertextId =>
        (byCiphertextId, Some(subview.viewEncryptionKeyRandomness))
      case byViewHash: ByViewHash => (byViewHash, None)
    }

    // A view is a subview of `parent` only if it is valid strictly below an ancestor of
    // `parent`. The tag is an ancestor of the view, and the view is only used directly below
    // `parent` (its position is checked when resolving the subview references). So the tag and
    // `parent` are on the same path, and comparing the depths suffices.
    def usableBelow(parent: ViewPosition)(validOnlyBelow: ViewPosition): Boolean =
      validOnlyBelow.position.sizeCompare(parent.position.size) < 0

    // A reconstructed full view, with the converted full view tree (boxed), the position
    // below which it is valid, accounting for the views used for its descendants, and its own
    // position.
    final case class Converted(
        fullView: TransactionView,
        cs: RoseTree[C],
        fullViewTreeBoxed: B,
        validOnlyBelow: ViewPosition,
        lightViewTreeBoxed: A,
        position: ViewPosition,
    )

    val lightViewTreesBoxedInPostOrder = lightViewTrees.sortBy { case (a, _, _) =>
      lens.get(a)._1.viewPosition
    }(ViewPosition.orderViewPosition.toOrdering).reverse

    // All reconstructed full views, in post-order. Replacing a value keeps its position.
    val fullViewByKey = mutable.LinkedHashMap.empty[FullViewKey, Converted]
    // All light view trees, boxed, that could not be reconstructed to full view trees, due to missing
    // or inconsistent descendants
    val invalidLightViewTreesB = Seq.newBuilder[A]
    // All further copies of a reconstructed view, boxed, paired with their view hash
    val duplicateLightViewTreesB = mutable.ListBuffer.empty[(ViewHash, A)]
    // The view hashes of all subviews of reconstructed full view trees
    val subviewHashesB = Set.newBuilder[ViewHash]
    // The keys of all converted views used as subviews of reconstructed full view trees
    val usedSubviewKeys = mutable.Set.empty[FullViewKey]

    lightViewTreesBoxedInPostOrder.foreach {
      case (lightViewTreeBoxed, referenceO, ownValidOnlyBelow) =>
        val (lightViewTree, c) = lens.get(lightViewTreeBoxed)
        val usable: ViewPosition => Boolean = usableBelow(lightViewTree.viewPosition)
        val subviewReferences = lightViewTree.subviewReferencesAndKeys.toList
        // A subview must sit at the position that its reference has in the parent. Otherwise, a
        // view could be used several times, by one parent or by several, and the reconstructed
        // views would no longer be bounded by the number of light view trees.
        val fullSubviewsO =
          subviewReferences.zip(TransactionSubviews.indices(subviewReferences.size)).traverse {
            case (subview, index) =>
              fullViewByKey
                .get(subviewKey(subview))
                .filter(sub =>
                  usable(sub.validOnlyBelow) && sub.position === index +: lightViewTree.viewPosition
                )
          }

        fullSubviewsO match {
          // A subview decrypted with the key listed in the parent always has the hash the parent
          // committed to, unless the submitter is malicious.
          case Some(fullSubviewsConverted)
              if lightViewTree.view.subviewHashesConsistentWith(
                fullSubviewsConverted.map(_.fullView.viewHash)
              ) =>
            val fullSubviewsSeq = fullSubviewsConverted.map(_.fullView)
            val fullSubviews = TransactionSubviews(fullSubviewsSeq)(protocolVersion, hashOps)
            val fullView =
              lightViewTree.view.tryCopy(subviews = fullSubviews)

            val fullViewKey: FullViewKey = referenceO match {
              case Some(ByCiphertextIdAndKey(byCiphertextId, key)) => (byCiphertextId, Some(key))
              case None => (ByViewHash(fullView.viewHash), None)
            }

            // Keeps the more restrictive tag (higher rank, i.e. deeper).
            val validOnlyBelow =
              NonEmpty(Seq, ownValidOnlyBelow, fullSubviewsConverted.map(_.validOnlyBelow)*)
                .maxBy1(_.position.size)

            subviewHashesB ++= fullSubviewsSeq.map(_.viewHash)
            usedSubviewKeys ++= lightViewTree.subviewReferencesAndKeys.map(subviewKey)

            def converted: Converted = {
              val fullViewTree = FullTransactionViewTree.tryCreate(
                lightViewTree.tree.mapUnblindedRootViews(
                  _.replace(fullView.viewHash, fullView)
                )
              )
              val cs = RoseTree(c, fullSubviewsConverted.map(_.cs)*)
              val fullViewTreeBoxed = lens.replace(fullViewTree -> cs)(lightViewTreeBoxed)
              Converted(
                fullView,
                cs,
                fullViewTreeBoxed,
                validOnlyBelow,
                lightViewTreeBoxed,
                lightViewTree.viewPosition,
              )
            }

            fullViewByKey.get(fullViewKey) match {
              // For PV`transparency`+, copies with the same ciphertext ID and key contain the same
              // view, e.g. because several envelopes carry the same ciphertext. Keep the copy that
              // is valid highest up and treat the other one as a duplicate.
              case Some(existing)
                  if validOnlyBelow.position.sizeCompare(existing.validOnlyBelow.position) < 0 =>
                duplicateLightViewTreesB += (existing.fullView.viewHash -> existing.lightViewTreeBoxed)
                fullViewByKey.update(fullViewKey, converted)
              case Some(_) =>
                duplicateLightViewTreesB += (fullView.viewHash -> lightViewTreeBoxed)
              case None => fullViewByKey.update(fullViewKey, converted)
            }

          case _ => invalidLightViewTreesB += lightViewTreeBoxed
        }
    }

    // A view used as a subview is not a root view.
    val allSubviewHashes = subviewHashesB.result()
    // For PV`transparency`+, copies of a view decrypted from a different ciphertext or with a
    // different key (e.g., the same view re-encrypted into another envelope) are converted
    // separately. An honest submitter encrypts each view only once, so such copies are reported as
    // duplicates, whether the view is a subview or a root view. The copy used as a subview is kept;
    // otherwise the first root copy is kept.
    val (allRootsInPreorder, duplicateCopies, _) = fullViewByKey.toVector.reverseIterator
      .foldLeft((Vector.empty[Converted], Vector.empty[A], Set.empty[ViewHash])) {
        case (acc @ (roots, duplicates, seenRoots), (fullViewKey, converted)) =>
          val viewHash = converted.fullView.viewHash
          if (usedSubviewKeys.contains(fullViewKey)) acc
          else if (!allSubviewHashes.contains(viewHash) && !seenRoots.contains(viewHash))
            (roots :+ converted, duplicates, seenRoots + viewHash)
          else (roots, duplicates :+ converted.lightViewTreeBoxed, seenRoots)
      }
    // TODO(#37121): Fix projection problem
    val allFullViewTreesInPreorder = allRootsInPreorder.map(_.fullViewTreeBoxed)

    // A duplicate is dropped silently only if both of these hold:
    //   - it's droppable (PV`transparency`+), and
    //   - its view was used as a subview.
    // TODO(#37604): Copies of a root view from several envelopes may differ in their signature or
    //  recipients. Reporting them is only seen by the nodes that received several copies.
    val duplicateLightViewTrees = duplicateLightViewTreesB.result().collect {
      case (viewHash, lightViewTreeBoxed)
          if !(dropDuplicateSubviews && allSubviewHashes.contains(viewHash)) =>
        lightViewTreeBoxed
    }

    ToFullViewTreesResult(
      allFullViewTreesInPreorder,
      invalidLightViewTreesB.result().reverse,
      duplicateLightViewTrees.reverse ++ duplicateCopies,
    )
  }

  /** The result of the conversion from [[LightTransactionViewTree]]s to
    * [[FullTransactionViewTree]]s. The view trees in the output are sorted by view position,
    * i.e., in pre-order. If the input contains the same view several times, then
    * [[ToFullViewTreesResult.convertedFullViews]] contains one occurrence and
    * [[ToFullViewTreesResult.duplicateLightViews]] every other occurrence of the view.
    *
    * @param convertedFullViews
    *   the full view trees that could be converted
    * @param lightViewsWithMissingDescendants
    *   the light view trees that could not be converted due to missing descendants
    * @param duplicateLightViews
    *   duplicate light view trees in the input.
    */
  final case class ToFullViewTreesResult[+A, +B](
      convertedFullViews: Seq[B],
      lightViewsWithMissingDescendants: Seq[A],
      duplicateLightViews: Seq[A],
  )

  /** Turns a full transaction view tree into a lightweight one. Not stack-safe. */
  private def fromTransactionViewTree(
      tvt: FullTransactionViewTree,
      subviewKeys: Seq[SecureRandomness],
      byCiphertextIdMapO: Option[Map[ViewHash, ByCiphertextId]],
      protocolVersion: ProtocolVersion,
  ): Either[String, LightTransactionViewTree] = {
    val withBlindedSubviews =
      tvt.view.tryCopy(subviews = tvt.view.subviews.blindFully)
    val genTransactionTree =
      tvt.tree.mapUnblindedRootViews(
        _.replace(tvt.viewHash, withBlindedSubviews)
      )
    // you must have one key for each subview (to be able to decrypt them)
    for {
      _ <- Either.cond(
        subviewKeys.sizeCompare(tvt.subviewHashes) === 0,
        (),
        s"Expected ${tvt.subviewHashes.size} subview keys, but got ${subviewKeys.size}",
      )
      subviewReferencesAndKeys <-
        // By definition, the view in a TransactionViewTree has all subviews unblinded
        tvt.subviewHashes
          .lazyZip(subviewKeys)
          .toList
          .traverse { case (viewHash, key) =>
            byCiphertextIdMapO match {
              case Some(byCiphertextIdMap) =>
                // For PV`transparency`+, we use the ciphertext ID as the reference for subviews. The ciphertext ID is a hash of the
                // ciphertext (generated by encrypting all views with the same recipient tree) combined with its
                // relative "position" before encryption. We no longer use the view hash as a reference in PV`transparency`+,
                // since the view hash is not guaranteed to be unique during decryption.
                byCiphertextIdMap.get(viewHash) match {
                  case Some(ref) => Right(SubviewReferenceAndKey(ref, key))
                  case None =>
                    Left(
                      s"Expected to find a ciphertext ID for view hash ${viewHash.unwrap} in the provided " +
                        s"map, but it was not found."
                    )
                }
              case _ => Right(SubviewReferenceAndKey(ByViewHash(viewHash), key))
            }
          }
    } yield LightTransactionViewTree.tryCreate(
      genTransactionTree,
      subviewReferencesAndKeys,
      protocolVersion,
    )
  }

  /** Builds a LightTransactionViewTree using ViewHash-based references (legacy mode).
    *
    * Subviews are identified using their ViewHash, and assumes stability and uniqueness during
    * encryption/decryption.
    *
    * This mode is used for protocol versions <= v35.
    */
  def fromTransactionViewTreeUsingViewHashReference(
      tvt: FullTransactionViewTree,
      subviewKeys: Seq[SecureRandomness],
      protocolVersion: ProtocolVersion,
  ): Either[String, LightTransactionViewTree] =
    fromTransactionViewTree(tvt, subviewKeys, None, protocolVersion)

  /** Builds a LightTransactionViewTree using Ciphertext ID-based references (PV`transparency`+
    * mode).
    *
    * Subviews are identified using deterministic ciphertext IDs derived from encryption output,
    * ensuring correctness even when ViewHash is not unique during decryption.
    *
    * This mode is required for protocol versions > v35.
    */
  def fromTransactionViewTreeUsingCiphertextIdReference(
      tvt: FullTransactionViewTree,
      subviewKeys: Seq[SecureRandomness],
      byCiphertextIdMap: Map[ViewHash, ByCiphertextId],
      protocolVersion: ProtocolVersion,
  ): Either[String, LightTransactionViewTree] =
    fromTransactionViewTree(tvt, subviewKeys, Some(byCiphertextIdMap), protocolVersion)

  /** A view hash and its corresponding encryption key.
    *
    * @param subviewReference
    *   identifies the subview this key applies to. It can either be a view hash or a ciphertext ID,
    *   depending on how the view was referenced during encryption/decryption.
    * @param viewEncryptionKeyRandomness
    *   the view key is encoded as SecureRandomness to have a portable representation.
    *   [[com.digitalasset.canton.crypto.SynchronizerCryptoPureApi.createSymmetricKey]] is used to
    *   derive the symmetric key.
    */
  final case class SubviewReferenceAndKey(
      subviewReference: ViewReference,
      viewEncryptionKeyRandomness: SecureRandomness,
  )

  /** Identifies a decrypted view (PV`transparency`+) by the ciphertext that carried it and the key
    * used to decrypt it. We have to use the key as an identifier because AES-GCM is not
    * key-committing, the same ciphertext may decrypt to different views under different keys.
    */
  final case class ByCiphertextIdAndKey(
      reference: ByCiphertextId,
      key: SecureRandomness,
  )
}
