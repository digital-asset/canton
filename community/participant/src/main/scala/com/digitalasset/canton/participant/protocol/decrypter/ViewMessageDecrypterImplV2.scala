// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.decrypter

import cats.Monoid
import cats.data.{Chain, EitherT}
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import cats.syntax.semigroup.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.SyncCryptoError.SyncCryptoEncryptionError
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  EncryptionPublicKey,
  Hash,
  HashAlgorithm,
  HashPurpose,
  SecureRandomness,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.LightTransactionViewTree.{
  ByCiphertextIdAndKey,
  SubviewReferenceAndKey,
}
import com.digitalasset.canton.data.ViewType.TransactionViewType
import com.digitalasset.canton.data.{
  ByCiphertextId,
  ByViewHash,
  LightTransactionViewTree,
  LightTransactionViewTreeDeserializationContext,
  ViewTree,
}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, PromiseUnlessShutdown}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.protocol.ProcessingSteps.{
  DecryptedViewData,
  DecryptedViews,
}
import com.digitalasset.canton.participant.protocol.TransactionProcessor.TransactionProcessorError
import com.digitalasset.canton.participant.protocol.decrypter.ViewMessageDecrypterImplV2.{
  CiphertextIdAndKey,
  DecryptedViewsChained,
  Envelope,
}
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.messages.{
  EncryptedViewMessage,
  EncryptedViewMessageError,
  MultipleViewTrees,
}
import com.digitalasset.canton.protocol.{SynchronizerLimits, ViewHash}
import com.digitalasset.canton.sequencing.protocol.{OpenEnvelope, WithRecipients}
import com.digitalasset.canton.serialization.DefaultDeserializationError
import com.digitalasset.canton.store.ConfirmationRequestSessionKeyStore
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EqInstances.eqByteString
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil, MonadUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}

/** Decrypts encrypted transaction views and recursively resolves all referenced subviews using
  * ciphertext-ID-based references introduced in PV`transparency`+.
  *
  * The decrypter:
  *   - decrypts view randomness for any view that can be decrypted with its own private key.
  *   - recursively decrypts referenced subviews
  *   - accumulates all successfully decrypted views and decryption errors
  *
  * Decryption results are accumulated independently of failures so that partial decryption progress
  * can still be returned even if some subviews fail to decrypt.
  *
  * '''WARNING: an instance of this class is bound to the batch. [[decryptViews]] MUST be called
  * exactly once, and the instance discarded afterwards.''' The internal state
  * (`attemptedDecryptions`, `ciphertextIdsMap`) is only meaningful within a single batch:
  *   - '''Correctness:''' the same ciphertext ID may legitimately appear in different
  *     transactions/batches and be associated with a different secure randomness in each. This
  *     could cause participants to reach different verdicts on the same request, i.e., a ledger
  *     fork.
  *     - '''Idempotency:''' `attemptedDecryptions` records every (envelope, key) pair, so a second
  *       call to [[decryptViews]] would return no views.
  */
private[decrypter] class ViewMessageDecrypterImplV2(
    batch: NonEmpty[Seq[OpenEnvelope[EncryptedViewMessage[TransactionViewType]]]],
    participantId: ParticipantId,
    sessionKeyStore: ConfirmationRequestSessionKeyStore,
    snapshot: SynchronizerSnapshotSyncCryptoApi,
    synchronizerLimits: SynchronizerLimits,
    withTransparencyChecks: Boolean,
    protocolVersion: ProtocolVersion,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends NamedLogging {

  private val pureCrypto = snapshot.pureCrypto

  /** The (envelope, key) pairs that have already been processed.
    *
    * Each pair is processed at most once, even if several parents reference the envelope with the
    * same key. Only the first attempt emits the decrypted views and errors.
    */
  private val attemptedDecryptions: TrieMap[(Envelope, CiphertextIdAndKey), Unit] = TrieMap.empty

  /** Symmetric decryptions, cached per (ciphertext, key), so that several envelopes carrying the
    * same ciphertext and processed with the same key decrypt it only once.
    *
    * We accept that the same ciphertext may be decrypted with several keys (e.g., if different
    * envelopes or parents list different keys for it). Because AES-GCM is not key-committing, each
    * (ciphertext, key) pair is decrypted and validated on its own.
    */
  private val decryptions: TrieMap[CiphertextIdAndKey, FutureUnlessShutdown[
    Either[Chain[EncryptedViewMessageError], MultipleViewTrees[LightTransactionViewTree]]
  ]] = TrieMap.empty

  /** Stores the distinct envelopes of the batch indexed by ciphertext ID, in batch order.
    *
    * Identical envelopes yield identical results, so it is safe to drop the duplicates.
    *
    * Several envelopes may share the same ciphertext ID, but differ in their metadata (e.g.,
    * recipients, signatures, or encrypted randomness). This is not expected from an honest
    * submitter. Still, we must not reject any of them here, because a node that receives only one
    * of these envelopes cannot notice the conflict. So we keep all of them and process each
    * envelope on its own (see [[decryptWithDescendants]]). Later stages deal with the resulting
    * duplicate views.
    */
  private val ciphertextIdsMap: Map[Hash, NonEmpty[Seq[Envelope]]] =
    batch
      .groupBy1(_.protocolMessage.computeCiphertextId(pureCrypto, protocolVersion))
      .forgetNE
      .map { case (ciphertextId, envelopes) => ciphertextId -> envelopes.distinct }

  def decryptViews()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TransactionProcessorError, DecryptedViews[
    LightTransactionViewTree
  ]] = {

    val duplicateEnvelopes = batch.size - ciphertextIdsMap.values.map(_.size).sum
    if (duplicateEnvelopes > 0)
      SyncServiceAlarm
        .Warn(
          s"Discarding $duplicateEnvelopes duplicate envelope(s) for participant $participantId"
        )
        .report()

    EitherT.right {
      for {
        ownKeyIds <- snapshot.ipsSnapshot
          .encryptionKeys(participantId)
          .map(_.map(_.id).toSet)

        // An envelope is directly decryptable by this participant iff its encrypted randomness
        // map lists one of the participant's encryption keys. We deliberately ignore the
        // envelope's recipients here, because the transparency checks look only at the map and
        // the informees.
        decryptableEnvelopes = ciphertextIdsMap.view.flatMap { case (ciphertextId, envelopes) =>
          envelopes.forgetNE.collect {
            case envelope
                if envelope.protocolMessage.viewEncryptionKeyRandomness
                  .exists(encrypted => ownKeyIds.contains(encrypted.encryptedFor)) =>
              (ciphertextId, envelope)
          }
        }.toSeq
        res <-
          if (decryptableEnvelopes.isEmpty) {
            FutureUnlessShutdown.pure(
              DecryptedViewsChained(
                views = Chain.empty[DecryptedViewData[LightTransactionViewTree]],
                decryptionErrors = Chain.one[EncryptedViewMessageError](
                  EncryptedViewMessageError.MissingParticipantKey(participantId)
                ),
              )
            )
          } else {
            // we start by decrypting all envelopes directly decryptable by this participant and then
            // recursively decrypt any subviews referenced by those views. If either the decryption of
            // the envelope or the transparency checks fail, we record the error and continue with the
            // next envelope.
            MonadUtil
              .parTraverseWithLimit(pureCrypto.encryptionParallelism)(decryptableEnvelopes) {
                case (ciphertextId, encryptedViewsEnvelope) =>
                  val encryptedViewMessage = encryptedViewsEnvelope.protocolMessage
                  EncryptedViewMessage
                    .decryptRandomness(
                      snapshot,
                      sessionKeyStore,
                      encryptedViewMessage,
                      participantId,
                    )
                    .value
                    .flatMap {
                      case Right(randomness) =>
                        decryptWithDescendants(
                          encryptedViewsEnvelope,
                          CiphertextIdAndKey(ciphertextId, randomness),
                        )
                      // Every other informee rejects the message too: either on its own (static synchronizer
                      // parameters), or, with transparency checks, by re-encrypting the randomness and comparing it
                      // to its entry. So it is safe to treat it as malformed.
                      case Left(error) if error.isSafeToReject(withTransparencyChecks) =>
                        FutureUnlessShutdown.pure(
                          DecryptedViewsChained[LightTransactionViewTree](
                            Chain.empty,
                            Chain.one(error),
                          )
                        )
                      // Local failure (e.g., key store or KMS problem), or no transparency checks: other informees
                      // may accept the message, so treating it as malformed could fork the ledger. We must crash.
                      case Left(e) =>
                        ErrorUtil.internalError(
                          new IllegalArgumentException(
                            s"Can't decrypt the randomness of the message with " +
                              s"hash(es) ${encryptedViewMessage.viewHashes} whose encrypted " +
                              s"randomness map lists one of my keys. $e"
                          )
                        )
                    }
              }
              .map(_.combineAll)
          }
      } yield {
        // Later stages keep the first of several copies of a view (e.g., copies of a root view
        // with different signatures), so the order must not depend on the order in which the
        // envelopes were received or processed. We sort by the views' serialized metadata.
        // TODO(#38159): Remove the sort once the metadata is discarded or included in the ciphertext
        val views = sortDeterministically(res.views.toList.distinct)
        DecryptedViews(views, res.decryptionErrors.toList.distinct)
      }
    }
  }

  /** Decrypts the envelope and the descendants of the views there contained using the provided
    * randomness key. The views are emitted only with this envelope, and only if it passes the
    * transparency checks.
    *
    * Each envelope is processed with every key it is reached with: its own randomness if it lists
    * one of our keys (by [[decryptViews]]), and every key that a parent lists for its ciphertext.
    * The views are paired only with the key that decrypted them.
    *
    * If multiple callers attempt the same (envelope, key) pair, only the first caller emits the
    * decrypted views and errors.
    */
  private def decryptWithDescendants(
      envelope: Envelope,
      ciphertextIdAndKey: CiphertextIdAndKey,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[DecryptedViewsChained[LightTransactionViewTree]] = {

    def decryptF = {
      val promise = PromiseUnlessShutdown.unsupervised[
        Either[Chain[EncryptedViewMessageError], MultipleViewTrees[LightTransactionViewTree]]
      ]()
      decryptions.putIfAbsent(ciphertextIdAndKey, promise.futureUS) match {
        case Some(existing) => existing
        case None =>
          promise
            .completeWithUS(
              EncryptedViewMessage
                .decryptFor(
                  snapshot,
                  sessionKeyStore,
                  envelope.protocolMessage,
                  participantId,
                  Some(ciphertextIdAndKey.key),
                )(
                  LightTransactionViewTree
                    .fromByteString(
                      LightTransactionViewTreeDeserializationContext(
                        pureCrypto,
                        EncryptedViewMessage.computeRandomnessLength(pureCrypto),
                        synchronizerLimits,
                      ),
                      protocolVersion,
                    )(_)
                    .leftMap(err => DefaultDeserializationError(err.message))
                )
                .leftMap(Chain.one)
                .value
            )
            .discard
          promise.futureUS
      }
    }

    // If the envelope fails any of the checks below (decryption, view hashes, randomness map and,
    // if enabled, transparency checks), we skip its subviews.
    // Leaf recipients of a subview decrypt it on their own; other nodes need
    // it only to rebuild the rejected parent.
    // This outcome may differ across nodes, depending on which envelope copies they
    // received. This is equivalent to a node being unable to decrypt the envelope (e.g., due
    // to a bad asymmetric encryption), which later stages (recipients validation) must
    // handle anyway.
    def decryptSubtreeF: FutureUnlessShutdown[DecryptedViewsChained[LightTransactionViewTree]] = {
      val checkedViewTrees = for {
        lightTransactionMultiViewTree <- EitherT(decryptF)
        _ <- checkViewHashes(envelope, lightTransactionMultiViewTree)
        entriesWithKeys <- checkRandomnessMapEncryptionKeys(
          lightTransactionMultiViewTree,
          envelope.protocolMessage.viewEncryptionKeyRandomness,
        )
        _ <- EitherTUtil.ifThenET(withTransparencyChecks)(
          runTransparencyChecks(
            ciphertextIdAndKey.key,
            lightTransactionMultiViewTree.viewTrees.map(_.viewHash).forgetNE,
            entriesWithKeys,
          )
        )
      } yield lightTransactionMultiViewTree.viewTrees.forgetNE

      // We only decrypt the subviews if we can: (1) decrypt the envelope; (2) pass the randomness
      // map check; and (3) pass the transparency checks (if enabled).
      checkedViewTrees.foldF(
        err => FutureUnlessShutdown.pure(DecryptedViewsChained(Chain.empty, err)),
        viewTrees => decryptSubviewsAndMergeResults(viewTrees, ciphertextIdAndKey, envelope),
      )
    }

    // Only the first attempt per (envelope, randomness) decrypts and emits the results.
    if (attemptedDecryptions.putIfAbsent((envelope, ciphertextIdAndKey), ()).isEmpty)
      decryptSubtreeF
    else FutureUnlessShutdown.pure(DecryptedViewsChained.empty)
  }

  /** Decrypt each envelope of the referenced ciphertext with the key listed in the parent,
    * including envelopes that list one of our keys. Because AES-GCM is not key-committing, the same
    * ciphertext listed with different keys may decrypt to different subviews. Subviews whose
    * ciphertext is not in the batch are skipped: whether this node received the envelope depends
    * only on its recipients, which it cannot validate. Later stages (e.g. building full view trees)
    * deal with parents whose subviews are missing.
    */
  private def decryptSubviewsAndMergeResults(
      parentViewTrees: Seq[LightTransactionViewTree],
      parentId: CiphertextIdAndKey,
      parentEnvelope: Envelope,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[DecryptedViewsChained[LightTransactionViewTree]] =
    MonadUtil
      .parTraverseWithLimit(pureCrypto.encryptionParallelism)(parentViewTrees.zipWithIndex) {
        case (viewTree, viewIndex) =>
          val viewReference = ByCiphertextIdAndKey(
            ByCiphertextId(parentId.ciphertextId, NonNegativeInt.tryCreate(viewIndex)),
            parentId.key,
          )
          val parentView = DecryptedViewsChained[LightTransactionViewTree](
            Chain.one(
              DecryptedViewData(
                WithRecipients(viewTree, parentEnvelope.recipients),
                Some(viewReference),
                parentEnvelope.protocolMessage.submittingParticipantSignature,
              )
            ),
            Chain.empty,
          )

          // Decrypt each envelope of the referenced ciphertext with the key listed in the parent.
          // Because AES-GCM is not key-committing, the same ciphertext listed with different keys
          // may decrypt to different subviews.
          // Envelopes listing one of our keys are skipped: they are processed only with their own
          // randomness, by [[decryptViews]].
          // Subviews whose ciphertext is not in the batch are skipped: whether this node received
          // the envelope depends only on its recipients, which it cannot validate. Later stages
          // (e.g. building full view trees) deal with parents whose subviews are missing.
          val subviewsToDecrypt = viewTree.subviewReferencesAndKeys.flatMap {
            case SubviewReferenceAndKey(ByCiphertextId(ciphertextId, _), subviewKey) =>
              ciphertextIdsMap
                .get(ciphertextId)
                .toList
                .flatMap(_.forgetNE)
                .map(_ -> CiphertextIdAndKey(ciphertextId, subviewKey))
            // PV<transparency>+ invariant: subview references must be ciphertext-based.
            // View-hash-based references are considered invalid in this decryption mode.
            case SubviewReferenceAndKey(ByViewHash(_), _) =>
              ErrorUtil.invalidState(
                s"Invalid subview reference in view ${viewTree.viewHash}: expected a ciphertext ID, but got a view hash"
              )
          }

          MonadUtil
            .parTraverseWithLimit(pureCrypto.encryptionParallelism)(subviewsToDecrypt) {
              case (envelope, ciphertextIdAndKey) =>
                decryptWithDescendants(envelope, ciphertextIdAndKey)
            }
            .map(subviewOutputs => parentView |+| subviewOutputs.combineAll)
      }
      .map(_.combineAll)

  /** Checks that the view hashes listed in the envelope match the decrypted view trees.
    *
    * This check is specific to the envelope, so it must run for every envelope and must not be part
    * of the cached decryption ([[decryptions]]), which is shared by all envelopes with the same
    * ciphertext and key.
    *
    * An honest sender lists exactly the view hashes of the view trees in the envelope, in the same
    * order (`viewTrees.map(_.viewHash)`), so any mismatch, makes the envelope malformed. Every
    * informee that can decrypt the envelope sees the same mismatch, so they all reach the same
    * conclusion.
    */
  private def checkViewHashes(
      envelope: Envelope,
      decryptedViews: MultipleViewTrees[LightTransactionViewTree],
  ): EitherT[FutureUnlessShutdown, Chain[EncryptedViewMessageError], Unit] = {
    val decryptedViewHashes = decryptedViews.viewTrees.map(_.viewHash)
    val envelopeViewHashes = envelope.protocolMessage.viewHashes
    // An honest sender lists the hashes in the order of the view trees, so compare position-wise
    val hashesMatch = decryptedViewHashes.forgetNE === envelopeViewHashes.forgetNE

    if (!hashesMatch)
      EitherT.leftT(
        Chain.one(
          EncryptedViewMessageError.ViewHashesMismatch(
            viewTreeHashes = decryptedViewHashes,
            envelopeViewHashes = envelopeViewHashes,
          )
        )
      )
    else EitherT.rightT(())
  }

  private def checkRandomnessMapEncryptionKeys(
      decryptedViews: MultipleViewTrees[LightTransactionViewTree],
      viewEncryptionKeyRandomness: NonEmpty[Seq[AsymmetricEncrypted[SecureRandomness]]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    Chain[EncryptedViewMessageError],
    Set[(AsymmetricEncrypted[SecureRandomness], EncryptionPublicKey)],
  ] =
    for {
      // Context-dependent check, never cached: every informee participant in the current topology
      // snapshot must have an entry for one of its keys. This keeps the outcome deterministic
      // across participants, e.g. under key rotations.
      // TODO(#36418): Redo this check with the topology at submission time
      informeeParticipants <- getInformeeParticipants(decryptedViews).leftMap(Chain.one)
      keysByMember <- EitherT.right(
        snapshot.ipsSnapshot.encryptionKeys(informeeParticipants.toSeq)
      )

      // Index the first entry per key id once: reverse so that, in toMap, the earliest entry wins
      // A participant decrypts the first entry for one of its keys (see
      // `EncryptedViewMessage.decryptRandomness`), so that is the only entry we need to check.
      firstEntryByKey = viewEncryptionKeyRandomness.forgetNE.zipWithIndex.reverse.map {
        case (entry, idx) => entry.encryptedFor -> (entry, idx)
      }.toMap

      // Distinct participants may share the same key (e.g., the same KMS key), so the same entry
      // and key can be found for several members; each pair is checked only once.
      (missingKeyErrors, entriesWithKeys) = informeeParticipants
        .partitionMap { pId =>
          // A participant decrypts the first entry (by position) matching any of its keys
          keysByMember
            .getOrElse(pId, Seq.empty)
            .flatMap(key =>
              firstEntryByKey.get(key.id).map { case (entry, idx) => (idx, entry, key) }
            )
            .minByOption { case (idx, _, _) => idx }
            .map { case (_, entry, key) => entry -> key }
            .toRight[EncryptedViewMessageError](
              EncryptedViewMessageError.MissingParticipantKeyInRandomnessMap(pId)
            )
        }

      // The submitter creates one entry per informee participant, so more entries than informee
      // participants, or an entry for a key no informee participant has, is surplus.
      informeeKeyIds = informeeParticipants.flatMap(pId =>
        keysByMember.getOrElse(pId, Seq.empty).map(_.id)
      )
      _ = if (
        missingKeyErrors.isEmpty && (
          viewEncryptionKeyRandomness.forgetNE.sizeCompare(informeeParticipants.size) > 0 ||
            viewEncryptionKeyRandomness.forgetNE
              .exists(entry => !informeeKeyIds.contains(entry.encryptedFor))
        )
      )
        SyncServiceAlarm
          .Warn("Randomness map contains entries that no informee participant decrypts")
          .report()

      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        missingKeyErrors.isEmpty,
        Chain.fromSeq(missingKeyErrors.toSeq),
      )

      // Check that all entries in the randomness map use an encryption algorithm that is allowed by
      // the synchronizer.
      allowedSpecs = pureCrypto.staticSynchronizerParameters.requiredEncryptionSpecs.algorithms
      unsupportedSchemes = entriesWithKeys.collect {
        case (entry, _) if !allowedSpecs.contains(entry.encryptionAlgorithmSpec) =>
          entry.encryptionAlgorithmSpec
      }
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        unsupportedSchemes.isEmpty,
        Chain.one(
          EncryptedViewMessageError.UnsupportedEncryptionAlgorithmSpecs(
            unsupportedSchemes,
            allowedSpecs,
          ): EncryptedViewMessageError
        ),
      )

    } yield entriesWithKeys

  /** Runs transparency checks by verifying that other nodes receiving a given randomness value can
    * decrypt it.
    *
    * Uses deterministic encryption to re-encrypt the randomness with the other public keys and
    * compares the resulting ciphertext against the one in the message. Because deterministic
    * encryption is used, the ciphertexts must be the same.
    *
    * Successful checks are cached by the hash of the randomness and the encrypted randomness
    * values. The randomness must be part of the key: it may come from a parent's subview key rather
    * than from the list itself, and because AES-GCM is not key-committing, the same ciphertext may
    * decrypt under several keys. The cache does NOT cover the envelope's recipients or the views'
    * informees: whether each key belongs to an informee is always checked against the current
    * snapshot.
    */
  private def runTransparencyChecks(
      randomness: SecureRandomness,
      viewHashes: Seq[ViewHash],
      entriesWithKeys: Set[(AsymmetricEncrypted[SecureRandomness], EncryptionPublicKey)],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Chain[EncryptedViewMessageError], Unit] = {
    lazy val viewContext =
      s"for message with hash(es) ${viewHashes.mkString(", ")}"

    val viewEncryptionKeyRandomness = entriesWithKeys.map { case (ct, _) => ct }

    // Cache key for the (context-independent) re-encryption check. Must cover everything the
    // re-encryption depends on: ciphertext and key. Each entry is checked on its own,
    // so the outcome depends only on the set of entries: we normalize by sorting and deduplicating.
    val entryHashes = viewEncryptionKeyRandomness
      .map(_.computeHash(HashAlgorithm.Sha256))
      .toSeq
      .sorted
    val builder = Hash.build(HashPurpose.Transparency, HashAlgorithm.Sha256)
    builder.addByteString(randomness.unwrap)
    builder.addIterator(entryHashes.iterator, entryHashes.size)((hb, entryHash) =>
      hb.addHash(entryHash, "encrypted randomness")
    )
    val viewEncryptionKeyRandomnessHash = builder.finish()

    if (sessionKeyStore.hasTransparencyCheck(viewEncryptionKeyRandomnessHash))
      EitherTUtil.unitUS[Chain[EncryptedViewMessageError]]
    else
      for {
        errors <- EitherT.right(
          MonadUtil
            .parTraverseFilterWithLimit(pureCrypto.encryptionParallelism)(entriesWithKeys) {
              case (encrypted, key) =>
                FutureUnlessShutdown.outcomeF(Future {
                  pureCrypto.encryptDeterministicWith(
                    randomness,
                    key,
                    encrypted.encryptionAlgorithmSpec,
                  ) match {
                    case Right(reEncrypted) if reEncrypted.ciphertext === encrypted.ciphertext =>
                      Option.empty[EncryptedViewMessageError]
                    case Right(_) =>
                      Some(
                        EncryptedViewMessageError.TransparencyCheckError(
                          s"Re-encrypted randomness does not match the encrypted randomness for recipient key ID ${encrypted.encryptedFor} $viewContext"
                        )
                      )
                    case Left(err) =>
                      Some(
                        EncryptedViewMessageError.SyncCryptoEncryptError(
                          SyncCryptoEncryptionError(err)
                        )
                      )
                  }
                })
            }
        )
        _ <- EitherT.cond[FutureUnlessShutdown](errors.isEmpty, (), Chain.fromSeq(errors))
      } yield sessionKeyStore.saveTransparencyCheck(viewEncryptionKeyRandomnessHash)
  }

  private def getInformeeParticipants(
      decryptedViews: MultipleViewTrees[LightTransactionViewTree]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptedViewMessageError, Set[ParticipantId]] = {
    // get all the informees of the decrypted views
    val informeeParties = decryptedViews.viewTrees.forgetNE.flatMap { viewTree =>
      viewTree.informees
    }
    // get the active participants of the informees
    snapshot.ipsSnapshot
      .activeParticipantsOfAll(informeeParties.toList)
      .bimap(
        missingParties =>
          EncryptedViewMessageError.TransparencyCheckError(
            s"Failed to get active participants for informee parties: $missingParties"
          ),
        activeParticipants => activeParticipants,
      )
  }

  private val byteStringOrdering: Ordering[ByteString] =
    Ordering.comparatorToOrdering(ByteString.unsignedLexicographicalComparator())

  private type ViewSortKey = (Hash, Option[ByteString], ByteString)

  private val viewSortKeyOrdering: Ordering[ViewSortKey] =
    Ordering.Tuple3(Ordering[Hash], Ordering.Option(byteStringOrdering), byteStringOrdering)

  /** Orders views by hash, then by their envelope metadata (signature, recipients). The keys are
    * computed once per view, because serialization is not memoized.
    */
  @SuppressWarnings(Array("com.digitalasset.canton.ProtobufToByteString"))
  private def sortDeterministically(
      views: Seq[DecryptedViewData[LightTransactionViewTree]]
  ): Seq[DecryptedViewData[LightTransactionViewTree]] =
    views
      .map { v =>
        val key: ViewSortKey = (
          v.view.unwrap.viewHash.unwrap,
          v.signatureO.map(_.toByteString(protocolVersion)),
          v.view.recipients.toProtoV30.toByteString,
        )
        key -> v
      }
      .sortBy(_._1)(viewSortKeyOrdering)
      .map(_._2)
}

private object ViewMessageDecrypterImplV2 {

  type Envelope = OpenEnvelope[EncryptedViewMessage[TransactionViewType]]

  final case class DecryptedViewsChained[V <: ViewTree](
      views: Chain[DecryptedViewData[V]],
      decryptionErrors: Chain[EncryptedViewMessageError],
  )

  /** Identifies one symmetric decryption of a ciphertext. */
  final case class CiphertextIdAndKey(
      ciphertextId: Hash,
      key: SecureRandomness,
  )

  object DecryptedViewsChained {

    def empty[V <: ViewTree]: DecryptedViewsChained[V] =
      DecryptedViewsChained(Chain.empty, Chain.empty)

    implicit def monoid[V <: ViewTree]: Monoid[DecryptedViewsChained[V]] =
      new Monoid[DecryptedViewsChained[V]] {

        override def empty: DecryptedViewsChained[V] =
          DecryptedViewsChained.empty[V]

        override def combine(
            x: DecryptedViewsChained[V],
            y: DecryptedViewsChained[V],
        ): DecryptedViewsChained[V] =
          DecryptedViewsChained(
            x.views ++ y.views,
            x.decryptionErrors ++ y.decryptionErrors,
          )
      }
  }

}
