// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.transaction

import cats.Eq
import cats.data.EitherT
import cats.instances.order.*
import cats.instances.seq.*
import cats.syntax.either.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.config.CryptoParallelismConfig
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.{TopologyLimitsView, v30}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.store.db.DbSerializationException
import com.digitalasset.canton.topology.TopologyManager.assignExpectedUsageToKeys
import com.digitalasset.canton.topology.store.TopologyTransactionRejection
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyTransaction.TxHash
import com.digitalasset.canton.topology.{SynchronizerId, TopologyManagerError}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.*
import com.digitalasset.nonempty.NonEmptyReturningOps.*
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import slick.jdbc.{GetResult, PositionedParameters, SetParameter}

import java.util.IdentityHashMap
import scala.concurrent.ExecutionContext
import scala.reflect.ClassTag

/** A signed topology transaction
  *
  * Every topology transaction needs to be authorized by an appropriate key. This object represents
  * such an authorization, where there is a signature of a given key of the given topology
  * transaction.
  *
  * Whether the key is eligible to authorize the topology transaction depends on the topology state.
  *
  * Invariant: All `signatures` have a different fingerprint.
  */
@SuppressWarnings(Array("org.wartremover.warts.FinalCaseClass")) // This class is mocked in tests
case class SignedTopologyTransaction[+Op <: TopologyChangeOp, +M <: TopologyMapping] private (
    transaction: TopologyTransaction[Op, M],
    // All signatures from both the single and multi transaction hashes
    // May or may not cover the transaction hash.
    signatures: NonEmpty[Set[TopologyTransactionSignature]],
    isProposal: Boolean,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      SignedTopologyTransaction.type
    ]
) extends HasProtocolVersionedWrapper[
      SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]
    ]
    with DelegatedTopologyTransactionLike[Op, M]
    with Product
    with Serializable
    with PrettyPrintingFromCompanion {
  {
    val duplicateSigningKeys = signatures.toSeq
      .map(_.authorizingLongTermKey)
      .groupBy1(identity)
      .filter(_._2.sizeIs > 1)
      .keySet
    require(duplicateSigningKeys.isEmpty, s"Duplicate signing keys used: $duplicateSigningKeys")
  }

  def nextSerial(implicit elc: ErrorLoggingContext): Either[TopologyManagerError, PositiveInt] =
    transaction.nextSerial

  def nextSerialOrRejection: Either[TopologyTransactionRejection, PositiveInt] =
    transaction.nextSerialOrRejection

  def allUnvalidatedSignaturesCoveringHash: Set[TopologyTransactionSignature] =
    signatures.filter(_.coversHash(transaction.hash))

  private val singleHashSignatures: Set[Signature] =
    signatures.collect { case SingleTransactionSignature(_, signature) =>
      signature
    }

  /** Computes a set of hash -> signature pairs for all signatures.
    *
    * Multi-transaction signatures originating from the same protobuf entry share the same set of
    * covered hashes. Since computing the combined hash requires sorting all covered hashes, it is
    * computed only once per shared hash set instance. The cache is keyed by reference (identity),
    * so that the hash set itself never needs to be hashed or compared.
    */
  def signaturesWithHash(
      hashOps: HashOps
  ): Set[(Hash, TopologyTransactionSignature)] = {
    val combinedHashCache = new IdentityHashMap[NonEmpty[Set[TxHash]], Hash]()

    signatures.map {
      case multiTransactionSignature: MultiTransactionSignature =>
        val combinedHash = combinedHashCache.computeIfAbsent(
          multiTransactionSignature.transactionHashes,
          transactionHashes =>
            MultiTransactionSignature.computeCombinedHash(transactionHashes, hashOps),
        )
        combinedHash -> multiTransactionSignature
      case singleTransactionSignature: SingleTransactionSignature =>
        // Do not cache: computeHashForSignatureVerification is a direct O(1) field read.
        // Looking it up in IdentityHashMap would add unnecessary overhead.
        singleTransactionSignature.computeHashForSignatureVerification(
          hashOps
        ) -> singleTransactionSignature
    }
  }

  override protected def transactionLikeDelegate: TopologyTransactionLike[Op, M] = transaction

  def hashOfSignatures(protocolVersion: ProtocolVersion): Hash = {
    val builder = Hash.build(HashPurpose.TopologyTransactionSignature, HashAlgorithm.Sha256)
    signatures.toList
      .sortBy(_.authorizingLongTermKey.toProtoPrimitive)
      .foreach(signature =>
        builder.addByteString(signature.signature.toByteString(protocolVersion))
      )
    builder.finish()
  }

  /** Add new signatures into the existing ones. Important: this method DOES NOT check that the
    * added signatures are consistent with this transaction, and specifically does not check that
    * multi-transaction signatures cover this transaction hash. New signatures from signing keys,
    * which have already signed the transaction, are discarded.
    */
  def addSignatures(
      newSignatures: NonEmpty[Set[TopologyTransactionSignature]]
  ): SignedTopologyTransaction[Op, M] = {
    val signingKeysOfExistingSignatures = signatures.map(_.authorizingLongTermKey)
    SignedTopologyTransaction(
      transaction,
      signatures ++ newSignatures.filter(newSig =>
        !signingKeysOfExistingSignatures.contains(newSig.authorizingLongTermKey)
      ),
      isProposal,
    )(representativeProtocolVersion)
  }

  /** Add new signature into the existing ones. Important: this method DOES NOT check that the added
    * signatures are consistent with this transaction, and specifically does not check that
    * multi-transaction signatures cover this transaction hash. New signatures from signing keys,
    * which have already signed the transaction, are discarded.
    */
  def addSingleSignature(
      newSignature: Signature
  ): SignedTopologyTransaction[Op, M] = addSingleSignatures(NonEmpty.mk(Set, newSignature))

  /** Add new signatures into the existing ones. Important: this method DOES NOT check that the
    * added signatures are consistent with this transaction, and specifically does not check that
    * multi-transaction signatures cover this transaction hash.
    */
  def addSingleSignatures(
      newSignatures: NonEmpty[Set[Signature]]
  ): SignedTopologyTransaction[Op, M] =
    addSignatures(newSignatures.map(SingleTransactionSignature(transaction.hash, _)))

  def removeSignatures(keys: Set[Fingerprint]): Option[SignedTopologyTransaction[Op, M]] = {
    val updatedSignatures =
      signatures.filterNot(sig => keys.contains(sig.authorizingLongTermKey))

    NonEmpty
      .from(updatedSignatures)
      .map(updatedSignaturesNE => copy(signatures = updatedSignaturesNE))
  }

  @transient override protected lazy val companionObj: SignedTopologyTransaction.type =
    SignedTopologyTransaction

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def selectMapping[TargetMapping <: TopologyMapping: ClassTag]
      : Option[SignedTopologyTransaction[Op, TargetMapping]] =
    transaction
      .selectMapping[TargetMapping]
      .map(_ => this.asInstanceOf[SignedTopologyTransaction[Op, TargetMapping]])

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def selectOp[TargetOp <: TopologyChangeOp: ClassTag]
      : Option[SignedTopologyTransaction[TargetOp, M]] =
    transaction
      .selectOp[TargetOp]
      .map(_ => this.asInstanceOf[SignedTopologyTransaction[TargetOp, M]])

  def select[TargetOp <: TopologyChangeOp: ClassTag, TargetMapping <: TopologyMapping: ClassTag]
      : Option[SignedTopologyTransaction[TargetOp, TargetMapping]] =
    selectMapping[TargetMapping].flatMap(_.selectOp[TargetOp])

  def toProtoV30: v30.SignedTopologyTransaction = {
    // Collect the multi transaction signatures and group them by multi-hash to avoid creating multiple
    // proto objects for signatures covering the same multi-hash
    val multiHashSignatures = signatures.collect { case sig: MultiTransactionSignature => sig }
    val multiTransactionSignatures = {
      multiHashSignatures.groupBy(_.transactionHashes).view.map { case (hashes, signatures) =>
        v30.MultiTransactionSignatures(
          transactionHashes = hashes.map(_.hash.getCryptographicEvidence).toSeq,
          signatures = signatures.toSeq.map(_.signature.toProtoV30),
        )
      }
    }.toSeq

    v30.SignedTopologyTransaction(
      transaction = transaction.getCryptographicEvidence,
      signatures = singleHashSignatures.map(_.toProtoV30).toSeq,
      proposal = isProposal,
      multiTransactionSignatures = multiTransactionSignatures,
    )
  }

  override def prettyCompanion
      : PrettyPrintingCompanion[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    SignedTopologyTransaction

  def restrictedToSynchronizer: Option[SynchronizerId] =
    transaction.mapping.restrictedToSynchronizer

  @VisibleForTesting
  def copy[Op2 <: TopologyChangeOp, M2 <: TopologyMapping](
      transaction: TopologyTransaction[Op2, M2] = this.transaction,
      signatures: NonEmpty[Set[TopologyTransactionSignature]] = this.signatures,
      isProposal: Boolean = this.isProposal,
  ): SignedTopologyTransaction[Op2, M2] =
    new SignedTopologyTransaction[Op2, M2](transaction, signatures, isProposal)(
      representativeProtocolVersion
    )

  def updateIsProposal(isProposal: Boolean) =
    new SignedTopologyTransaction(this.transaction, this.signatures, isProposal)(
      representativeProtocolVersion
    )
}

object SignedTopologyTransaction
    extends VersioningCompanionContext[
      SignedTopologyTransaction[TopologyChangeOp, TopologyMapping],
      TopologyTransactionDeserializationContext,
    ]
    with PrettyPrintingCompanion[
      SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]
    ] {

  implicit def eqSignedTopologyTransaction[Op <: TopologyChangeOp, M <: TopologyMapping]
      : Eq[SignedTopologyTransaction[Op, M]] = Eq.fromUniversalEquals

  override protected val pretty
      : Pretty[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    prettyOfClass(
      unnamedParam(_.transaction),
      // just calling `signatures.map(_.signedBy)` hides the fact that there could be
      // multiple (possibly invalid) signatures by the same key
      param("signatures", _.signatures.toSeq.map(_.authorizingLongTermKey).sorted),
      paramIfTrue("proposal", _.isProposal),
    )

  val InitialTopologySequencingTime: CantonTimestamp = CantonTimestamp.MinValue.immediateSuccessor

  override val name: String = "SignedTopologyTransaction"

  type GenericSignedTopologyTransaction =
    SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]

  type PositiveSignedTopologyTransaction =
    SignedTopologyTransaction[TopologyChangeOp.Replace, TopologyMapping]

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(
      v30.SignedTopologyTransaction
    )(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  def withTopologySignatures[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      signatures: NonEmpty[Seq[TopologyTransactionSignature]],
      isProposal: Boolean,
      protocolVersion: ProtocolVersion,
  ): SignedTopologyTransaction[Op, M] = SignedTopologyTransaction(
    transaction = transaction,
    signatures = TopologyTransactionSignature.distinctTopologySignatures(signatures),
    isProposal = isProposal,
  )(protocolVersionRepresentativeFor(protocolVersion))

  def withSignature[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      signature: Signature,
      isProposal: Boolean,
      protocolVersion: ProtocolVersion,
  ): SignedTopologyTransaction[Op, M] =
    withSignatures(
      transaction,
      NonEmpty.mk(Seq, signature),
      isProposal = isProposal,
      protocolVersion,
    )

  def withSignatures[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      signatures: NonEmpty[Seq[Signature]],
      isProposal: Boolean,
      protocolVersion: ProtocolVersion,
  ): SignedTopologyTransaction[Op, M] =
    SignedTopologyTransaction(
      transaction = transaction,
      signatures = TopologyTransactionSignature.distinctTopologySignatures(
        signatures.map(SingleTransactionSignature(transaction.hash, _))
      ),
      isProposal = isProposal,
    )(protocolVersionRepresentativeFor(protocolVersion))

  def duplicateSigningKeys(
      signatures: NonEmpty[Set[TopologyTransactionSignature]]
  ): Set[Fingerprint] = signatures.toSeq
    .map(_.authorizingLongTermKey)
    .groupBy1(identity)
    .filter(_._2.sizeIs > 1)
    .keySet

  def create[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      signatures: NonEmpty[Set[TopologyTransactionSignature]],
      isProposal: Boolean,
      protocolVersion: ProtocolVersion,
  ): Either[String, SignedTopologyTransaction[Op, M]] = {
    val duplicates = duplicateSigningKeys(signatures)
    Either.cond(
      duplicates.isEmpty,
      SignedTopologyTransaction[Op, M](
        transaction,
        signatures,
        isProposal,
      )(protocolVersionRepresentativeFor(protocolVersion)),
      s"Transaction has duplicate signatures: ${duplicates.mkString(", ")}",
    )
  }

  private def signAndCreateWithAssignedKeyUsages[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      keysWithUsage: NonEmpty[Map[Fingerprint, NonEmpty[Set[SigningKeyUsage]]]],
      isProposal: Boolean,
      crypto: CryptoPrivateApi,
      protocolVersion: ProtocolVersion,
      multiTxAndHashOps: Option[(NonEmpty[Set[TxHash]], HashOps)],
      signingParallelism: PositiveInt,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, SigningError, SignedTopologyTransaction[Op, M]] =
    for {
      hash <- EitherT.fromEither[FutureUnlessShutdown](
        multiTxAndHashOps
          .traverse { case (hashes, ops) =>
            Either.cond(
              hashes.contains(transaction.hash),
              MultiTransactionSignature.computeCombinedHash(hashes, ops),
              SigningError.InvariantViolation(
                s"Multi hash set ${hashes.map(_.hash.toHexString).mkString(", ")} does not contain transaction hash ${transaction.hash.hash.toHexString}"
              ),
            )
          }
          .map(_.getOrElse(transaction.hash.hash))
      )
      // One signing operation per key; with a KMS each one is an external call.
      signatures <- MonadUtil.parTraverseWithLimit(signingParallelism)(keysWithUsage.toSeq) {
        case (keyId, usage) => crypto.sign(hash, keyId, usage)
      }
      representativeProtocolVersion = versioningTable.protocolVersionRepresentativeFor(
        protocolVersion
      )
      // `keysWithUsage` is non-empty, so there is at least one signature
      topologyTransactionSignatures = NonEmptyUtil.fromUnsafe(
        multiTxAndHashOps
          .map { case (hashes, _) =>
            signatures.map[TopologyTransactionSignature](MultiTransactionSignature(hashes, _))
          }
          .getOrElse(
            signatures
              .map[TopologyTransactionSignature](SingleTransactionSignature(transaction.hash, _))
          )
          .toSet
      )
    } yield SignedTopologyTransaction(transaction, topologyTransactionSignatures, isProposal)(
      representativeProtocolVersion
    )

  @VisibleForTesting
  def signAndCreateWithAssignedKeyUsages[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      keysWithUsage: NonEmpty[Map[Fingerprint, NonEmpty[Set[SigningKeyUsage]]]],
      isProposal: Boolean,
      crypto: CryptoPrivateApi,
      protocolVersion: ProtocolVersion,
      signingParallelism: PositiveInt =
        CryptoParallelismConfig.defaultSignatureVerificationParallelism,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, SigningError, SignedTopologyTransaction[Op, M]] =
    signAndCreateWithAssignedKeyUsages(
      transaction,
      keysWithUsage,
      isProposal,
      crypto,
      protocolVersion,
      None,
      signingParallelism,
    )

  /** Sign the given topology transaction.
    * @param multiHash,
    *   if provided the multi hash will be signed instead of the transaction hash
    */
  def signAndCreate[Op <: TopologyChangeOp, M <: TopologyMapping](
      transaction: TopologyTransaction[Op, M],
      signingKeys: NonEmpty[Set[Fingerprint]],
      isProposal: Boolean,
      crypto: CryptoPrivateApi,
      protocolVersion: ProtocolVersion,
      multiHash: Option[(NonEmpty[Set[TxHash]], HashOps)] = None,
      signingParallelism: PositiveInt =
        CryptoParallelismConfig.defaultSignatureVerificationParallelism,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, SigningError, SignedTopologyTransaction[Op, M]] = {
    val keysWithUsage = assignExpectedUsageToKeys(
      transaction.mapping,
      signingKeys,
      forSigning = true,
    )
    signAndCreateWithAssignedKeyUsages(
      transaction,
      keysWithUsage,
      isProposal,
      crypto,
      protocolVersion,
      multiHash,
      signingParallelism,
    )
  }

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      context: TopologyTransactionDeserializationContext,
      transactionP: v30.SignedTopologyTransaction,
  ): ParsingResult[GenericSignedTopologyTransaction] = {
    val v30.SignedTopologyTransaction(
      txBytes,
      signaturesP,
      isProposal,
      multiTransactionSignaturesPO,
    ) = transactionP
    val topologyLimits = context.topologyLimits
    val maxSignatures = ValidationParam(
      ProtocolVersion.v38 -> topologyLimits.maxSignaturesPerTransaction
    )
    for {
      // An entry needs at least one signature, so the signature bound also bounds the entries.
      multiTransactionSignaturesP <- ProtoValidation.validateLength(
        multiTransactionSignaturesPO,
        "multi_transaction_signatures",
        pvv,
        maxSignatures,
      )
      signatureCount = signaturesP.size + multiTransactionSignaturesP.map(_.signatures.size).sum
      _ <- ProtoValidation.validateCondition(pvv, maxSignatures)(
        max => signatureCount <= max.unwrap,
        max =>
          ProtoDeserializationError.InvariantViolation(
            "signatures",
            s"$signatureCount single and multi transaction signatures exceed the maximum of ${max.unwrap}",
          ),
      )
      transaction <- TopologyTransaction.fromByteString(pvv, context, txBytes)

      singleSignatures <- ProtoValidation
        .validateLengthThen(
          signaturesP,
          "signatures",
          pvv,
          maxSignatures,
        )((element, _) => Signature.fromProtoV30(pvv, element))
        .map(
          _.map(SingleTransactionSignature(transaction.hash, _))
        )

      multiTransactionHashes <- multiTransactionSignaturesP.flatTraverse(
        MultiTransactionSignature
          .fromProtoV30(
            pvv,
            maxSignatures,
            topologyLimits.maxTransactionHashesPerMultiSignature,
            _,
            transaction.hash,
          )
          .map(_.forgetNE)
      )

      allSignaturesWithDuplicates <- NonEmpty
        .from(singleSignatures ++ multiTransactionHashes)
        .toRight(
          ProtoDeserializationError
            .InvariantViolation("signatures", "At least one signature must be provided")
        )

      /*
      Added as part of https://github.com/DACH-NY/canton-network-internal/issues/1063
      Some signature schemes (e.g., EC-DSA) are non-deterministic which means that one key
      can lead to arbitrary many signatures. Due to a bug in the validation, we accumulated
      many signatures for the same key, leading to high validation time and memory usage.
      As a workaround, we discard duplicate signatures.
       */
      allSignaturesWithoutDuplicates = TopologyTransactionSignature.distinctTopologySignatures(
        allSignaturesWithDuplicates
      )

      rpv <- versioningTable.protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield SignedTopologyTransaction(transaction, allSignaturesWithoutDuplicates, isProposal)(rpv)
  }

  def createGetResultSynchronizerTopologyTransaction(implicit
      getByteString: GetResult[ByteString]
  ): GetResult[GenericSignedTopologyTransaction] =
    GetResult { r =>
      // Trusted bytes from the node's own store, so the validators pass the content through and
      // the limits in the context are never read.
      fromTrustedByteString(TopologyTransactionDeserializationContext(TopologyLimitsView.default))(
        r.<<[ByteString]
      ).valueOr { err =>
        throw new DbSerializationException(
          s"Failed to deserialize SignedTopologyTransaction: $err"
        )
      }
    }

  implicit def setParameterTopologyTransaction(implicit
      setParameterByteArray: SetParameter[Array[Byte]]
  ): SetParameter[GenericSignedTopologyTransaction] =
    (d: GenericSignedTopologyTransaction, pp: PositionedParameters) => pp >> d.toByteArray
}

final case class SignedTopologyTransactions[
    +Op <: TopologyChangeOp,
    +M <: TopologyMapping,
](transactions: Seq[SignedTopologyTransaction[Op, M]])(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      SignedTopologyTransactions.type
    ]
) extends HasProtocolVersionedWrapper[SignedTopologyTransactions[TopologyChangeOp, TopologyMapping]]
    with PrettyPrintingFromCompanion {

  @transient override protected lazy val companionObj: SignedTopologyTransactions.type =
    SignedTopologyTransactions

  override def prettyCompanion
      : PrettyPrintingCompanion[SignedTopologyTransactions[TopologyChangeOp, TopologyMapping]] =
    SignedTopologyTransactions

  def toProtoV30: v30.SignedTopologyTransactions = v30.SignedTopologyTransactions(
    transactions.map(_.toByteString)
  )

  def collectOfType[T <: TopologyChangeOp: ClassTag]: SignedTopologyTransactions[T, M] =
    SignedTopologyTransactions(
      transactions.mapFilter(_.selectOp[T])
    )(representativeProtocolVersion)

  def collectOfMapping[T <: TopologyMapping: ClassTag]: SignedTopologyTransactions[Op, T] =
    SignedTopologyTransactions(
      transactions.mapFilter(_.selectMapping[T])
    )(representativeProtocolVersion)
}

object SignedTopologyTransactions
    extends VersioningCompanionContext[
      SignedTopologyTransactions[TopologyChangeOp, TopologyMapping],
      TopologyTransactionDeserializationContext,
    ]
    with PrettyPrintingCompanion[
      SignedTopologyTransactions[TopologyChangeOp, TopologyMapping]
    ] {

  override protected val pretty
      : Pretty[SignedTopologyTransactions[TopologyChangeOp, TopologyMapping]] = prettyOfParam(
    _.transactions
  )
  override val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(
      v30.SignedTopologyTransactions
    )(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  override def name: String = "SignedTopologyTransactions"

  type PositiveSignedTopologyTransactions =
    Seq[SignedTopologyTransaction[TopologyChangeOp.Replace, TopologyMapping]]

  def apply[Op <: TopologyChangeOp, M <: TopologyMapping](
      transactions: Seq[SignedTopologyTransaction[Op, M]],
      protocolVersion: ProtocolVersion,
  ): SignedTopologyTransactions[Op, M] =
    SignedTopologyTransactions(transactions)(
      versioningTable.protocolVersionRepresentativeFor(protocolVersion)
    )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      context: TopologyTransactionDeserializationContext,
      proto: v30.SignedTopologyTransactions,
  ): ParsingResult[SignedTopologyTransactions[TopologyChangeOp, TopologyMapping]] =
    for {
      signedTransactionsP <- ProtoValidation.validateLength(
        proto.signedTransactions,
        "signed_transactions",
        pvv,
        ValidationParam(
          ProtocolVersion.v38 -> context.topologyLimits.maxTransactionsPerBroadcast
        ),
      )
      transactions <- signedTransactionsP
        .traverse(
          SignedTopologyTransaction.fromByteString(
            pvv,
            context,
            _,
          )
        )
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield SignedTopologyTransactions(transactions)(rpv)

  /** Merges the signatures of transactions with the same transaction hash, while maintaining the
    * order of the first occurrence of each hash.
    *
    * For example:
    * {{{
    * val original = Seq(hash_A, hash_B, hash_A, hash_C, hash_B)
    * compact(original) == Seq(hash_A, hash_B, hash_C)
    * }}}
    */
  def compact(
      txs: Seq[GenericSignedTopologyTransaction]
  ): Seq[GenericSignedTopologyTransaction] =
    txs.zipWithIndex
      .groupBy1 { case (tx, _) => tx.hash }
      .values
      .toSeq
      .view
      .map(
        _.reduceLeft[(GenericSignedTopologyTransaction, Int)] {
          case ((tx1, index1), (tx2, index2)) =>
            (tx1.addSignatures(tx2.signatures), index1.min(index2))
        }
      )
      .sortBy { case (_, index) => index }
      .map { case (tx, _) => tx }
      .toSeq

  def collectOfMapping[Op <: TopologyChangeOp, M <: TopologyMapping: ClassTag](
      transactions: Seq[SignedTopologyTransaction[Op, TopologyMapping]]
  ): Seq[SignedTopologyTransaction[Op, M]] =
    transactions.mapFilter(_.selectMapping[M])
}
