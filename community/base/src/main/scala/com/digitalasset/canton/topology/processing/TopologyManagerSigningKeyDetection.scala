// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.processing

import cats.data.EitherT
import cats.instances.order.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import com.digitalasset.canton.crypto.store.{CryptoPrivateStore, CryptoPrivateStoreError}
import com.digitalasset.canton.crypto.{CryptoPureApi, Fingerprint}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.topology.cache.{
  StoreBasedTopologyStateLookupByNamespace,
  TopologyStateLookupByNamespace,
}
import com.digitalasset.canton.topology.store.{TopologyStore, TopologyStoreId}
import com.digitalasset.canton.topology.transaction.TopologyMapping.{Code, ReferencedAuthorizations}
import com.digitalasset.canton.topology.transaction.TopologyTransaction.GenericTopologyTransaction
import com.digitalasset.canton.topology.transaction.{NamespaceDelegation, TopologyMapping}
import com.digitalasset.canton.topology.{Namespace, TopologyManagerError}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
import com.google.common.annotations.VisibleForTesting

import scala.concurrent.ExecutionContext

/** Component that determines the signing keys both relevant for the transaction and available on
  * the node.
  *
  * The selection rules are as follows:
  *
  * General objectives:
  *   - the selected keys must be in the node's private crypto store
  *   - if possible, select a key other than the root certificate key
  *
  * For '''namespaces''': select the key with the longest certificate chain from the root
  * certificate. This way we always favor keys that are not the root certificate key. We define
  * chainLength(ns, k) as number of namespace delegations required to construct a valid certificate
  * chain from the root certificate of namespace ns to the target key k.
  *
  * If there are multiple keys with the same chainLength, sort the keys lexicographically and take
  * the last one. While this decision is arbitrary (because there is no other criteria easily
  * available), it is deterministic.
  *
  * Example:
  *
  * Given:
  *   - NSD(ns1, target k1, signedBy = k1) // root certificate
  *   - NSD(ns1, target = k2, signedBy = k1)
  *   - NSD(ns1, target = k3, signedBy = k2)
  *
  * Then:
  *   - chainLength(ns1, k1) = 1
  *   - chainLength(ns1, k2) = 2
  *   - chainLength(ns1, k3) = 3
  *
  * For '''decentralized namespaces''': apply the mechanism used for determining keys for namespaces
  * separately for each of the decentralized namespace owners' namespace.
  *
  * If there are multiple keys with the same chainLength, sort the keys lexicographically and take
  * the last one. While this decision is arbitrary (because there is no other criteria easily
  * available), it is deterministic.
  */
class TopologyManagerSigningKeyDetection[+PureCrypto <: CryptoPureApi](
    @VisibleForTesting val store: TopologyStore[TopologyStoreId],
    protected val pureCrypto: PureCrypto,
    protected val cryptoPrivateStore: CryptoPrivateStore,
    val loggerFactory: NamedLoggerFactory,
)(implicit override val executionContext: ExecutionContext)
    extends TransactionAuthorizationCache[PureCrypto]
    with NamedLogging {

  override val warnAboutDanglingKeys: Boolean = true

  override protected val lookup: TopologyStateLookupByNamespace =
    new StoreBasedTopologyStateLookupByNamespace(store)

  private def filterKnownKeysForNamespace(
      namespace: Namespace,
      mappingToAuthorize: TopologyMapping,
      returnAllValidKeys: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, CryptoPrivateStoreError, Seq[Fingerprint]] = {
    // Group and pre-filter candidates, extracting only what's needed (fingerprint and level).
    // If `namespace` happens to be a decentralized namespace, we must check the "highest level"
    // for each namespace separately.
    val candidatesPerOwnerNamespace: List[(Namespace, List[(Fingerprint, Int)])] =
      tryGetAuthorizationCheckForNamespace(namespace)
        .authorizedDelegations(
          keyToAuthorizeO = mappingToAuthorize.select[NamespaceDelegation].map(_.target.fingerprint)
        )
        .view
        .map { case (ownerNamespace, delegations) =>
          val candidates = delegations.view.collect {
            case (delegation, level) if delegation.mapping.canSign(mappingToAuthorize.code) =>
              (delegation.mapping.target.fingerprint, level)
          }.toList
          (ownerNamespace, candidates)
        }
        .filter { case (_, candidates) => candidates.nonEmpty }
        .toList

    // Flatten to extract unique fingerprints for the pointwise lookup query.
    // We deduplicate because distinct owner namespaces might delegate to the same key
    // (e.g., when a node acts on behalf of multiple owners).
    //
    // Example scenario:
    // - Decentralized Namespace D is owned by Namespace A and Namespace B.
    // - Both Namespace A and Namespace B have a NamespaceDelegation authorizing Fingerprint X.
    val uniqueCandidates = candidatesPerOwnerNamespace.flatMap { case (_, candidates) =>
      candidates.map { case (fingerprint, _) => fingerprint }
    }.distinct

    // Unbounded parallelism is deliberate: one existence check per distinct candidate key.
    MonadUtil
      .parFilterAUnbounded(uniqueCandidates) { fingerprint =>
        cryptoPrivateStore.existsSigningKey(fingerprint)
      }
      .map { usableKeysSeq =>
        val usableKeysSet = usableKeysSeq.toSet

        candidatesPerOwnerNamespace.flatMap { case (_, candidates) =>
          val usableKeys = candidates.filter { case (fingerprint, _) =>
            usableKeysSet.contains(fingerprint)
          }

          if (returnAllValidKeys) {
            usableKeys.map { case (fingerprint, _) => fingerprint }
          } else {
            // find the highest level, and within the level the lexicographically highest fingerprint
            usableKeys
              .maxByOption { case (fingerprint, level) => (level, fingerprint) }
              .map { case (fingerprint, _) => fingerprint }
              .toList
          }
        }
      }
  }

  /** @param asOfExclusive
    *   the timestamp used to query topology state
    * @param toSign
    *   the topology transaction to sign
    * @param inStore
    *   the latest fully authorized topology transaction with the same unique key as `toSign`
    * @param namespacesToSignFor
    *   if non empty, only keys for the specified namespaces are returned
    * @param returnAllValidKeys
    *   if true, returns all keys that can be used to sign. if false, only returns the most specific
    *   keys per namespace/uid.
    * @return
    *   fingerprints of keys the node can use to sign the topology transaction `toSign`
    */
  def getValidSigningKeysForTransaction(
      asOfExclusive: CantonTimestamp,
      toSign: GenericTopologyTransaction,
      inStore: Option[GenericTopologyTransaction],
      namespacesToSignFor: Seq[Namespace],
      returnAllValidKeys: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    TopologyManagerError,
    (ReferencedAuthorizations, Seq[Fingerprint]),
  ] = {
    val result = for {
      _ <- EitherT
        .right(
          populateCaches(
            asOfExclusive,
            toSign,
            inStore,
            relaxChecksForBackwardsCompatibility = false,
          )
        )
      requestedAuthScope = Option.when(namespacesToSignFor.nonEmpty)(
        ReferencedAuthorizations(namespaces = namespacesToSignFor.toSet)
      )

      referencedAuth = requestedAuthScope.getOrElse(
        requiredAuthFor(
          toSign,
          inStore,
          relaxChecksForBackwardsCompatibility = false,
        ).referenced
      )

      // Unbounded: one lookup per namespace required by the transaction. Each lookup runs its own
      // unbounded check over its candidate keys, so these traversals are nested.
      // TODO(#39268): check the candidate keys of all namespaces with a single lookup.
      knownNsKeys = MonadUtil
        .parFlatTraverseUnbounded(referencedAuth.namespaces.toSeq)(namespace =>
          filterKnownKeysForNamespace(namespace, toSign.mapping, returnAllValidKeys)
            .map { keys =>
              if (keys.nonEmpty) logger.debug(s"Keys for $namespace: $keys")
              keys
            }
        )

      // Unbounded parallelism is deliberate: one existence check per extra key required by the
      // transaction.
      knownExtraKeys = MonadUtil
        .parFilterAUnbounded(referencedAuth.extraKeys.toSeq) { key =>
          cryptoPrivateStore.existsSigningKey(key)
        }
        .map { keys =>
          if (keys.nonEmpty) logger.debug(s"Keys for extra keys: $keys")
          keys
        }
      selfSigned = EitherT.rightT[FutureUnlessShutdown, CryptoPrivateStoreError](
        toSign.mapping match {
          case nsd @ NamespaceDelegation(ns, target, _)
              if ns.fingerprint === target.fingerprint && nsd
                .canSign(Code.NamespaceDelegation) && referencedAuth.namespaces.contains(ns) =>
            Seq(target.fingerprint)
          case _ => Seq.empty
        }
      )

      allKnownKeysEligibleForSigning <- Seq(
        knownNsKeys,
        knownExtraKeys,
        selfSigned,
      ).combineAll
    } yield (referencedAuth, allKnownKeysEligibleForSigning)

    result.leftMap(err =>
      TopologyManagerError.InvalidSignatureError
        .KeyStoreFailure(err): TopologyManagerError
    )
  }

}
