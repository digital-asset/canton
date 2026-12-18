// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.validation

import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.store.ContractLookup
import com.digitalasset.canton.protocol.{CantonContractIdVersion, LfContractId, LfHash}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EqInstances.{eqFatContractInstance, eqLfHashingMethod}
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.daml.lf.transaction.FatContractInstance
import com.digitalasset.daml.lf.value.GenValue

import scala.concurrent.ExecutionContext

/** Compares the contracts of a request against the copies in the local contract store.
  *
  * Contract id version V11 hashes contracts with `UpgradeFriendlyUnsafe`, so that different
  * payloads can authenticate under the same contract id. A request must therefore not be trusted to
  * carry the payload that this participant has stored for a contract id.
  *
  * Background:
  *   - https://github.com/DACH-NY/canton/issues/32688
  *   - https://github.com/DACH-NY/canton/issues/32765
  *   - https://github.com/DACH-NY/canton/issues/32950
  */
// TODO(i33170): Remove this workaround together with UpgradeFriendlyUnsafe.
sealed trait LegacyContractV11StoreCheck extends Product with Serializable {

  /** @return
    *   the ids of those `contracts` that are prone to a hash collision and differ from the copy in
    *   the contract store. A contract without a stored copy is not reported, because there is
    *   nothing to compare it with.
    */
  def mismatches(contracts: Seq[FatContractInstance])(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[Seq[LfContractId]]
}

object LegacyContractV11StoreCheck {

  /** @param parallelism
    *   limits the number of concurrent lookups in the contract store
    */
  final case class Enabled(contractLookup: ContractLookup, parallelism: PositiveInt)
      extends LegacyContractV11StoreCheck {
    override def mismatches(contracts: Seq[FatContractInstance])(implicit
        ec: ExecutionContext,
        traceContext: TraceContext,
    ): FutureUnlessShutdown[Seq[LfContractId]] =
      MonadUtil
        .parTraverseWithLimit(parallelism)(contracts.filter(requiresStoreComparison).distinct) {
          contract =>
            // No batching needed, as contractLookup uses BatchAggregator internally.
            contractLookup
              .lookupFatContract(contract.contractId)
              .filter(contract =!= _)
              .map(_ => contract.contractId)
              .value
        }
        .map(_.flatten)
  }

  case object Disabled extends LegacyContractV11StoreCheck {
    override def mismatches(contracts: Seq[FatContractInstance])(implicit
        ec: ExecutionContext,
        traceContext: TraceContext,
    ): FutureUnlessShutdown[Seq[LfContractId]] = FutureUnlessShutdown.pure(Seq.empty)
  }

  def apply(
      contractLookup: ContractLookup,
      participantNodeParameters: ParticipantNodeParameters,
  ): LegacyContractV11StoreCheck =
    if (participantNodeParameters.validateLegacyContractsV11) {
      val aggregatorConfig = participantNodeParameters.batchingConfig.aggregator
      // Chosen so that the BatchAggregator used by ContractLookup.lookup can be fully loaded.
      Enabled(contractLookup, aggregatorConfig.maximumBatchSize * aggregatorConfig.maximumInFlight)
    } else Disabled

  def mismatchMessage(contractId: LfContractId): String =
    s"Contract data mismatch: The input contract in the request ($contractId) does not match the version in the contract store. Rejecting request."

  private[validation] def requiresStoreComparison(contract: FatContractInstance): Boolean =
    CantonContractIdVersion
      .extractCantonContractIdVersion(contract.contractId)
      // Also include the contract, if the contract id version cannot be determined.
      .forall(_.contractHashingMethod === LfHash.HashingMethod.UpgradeFriendlyUnsafe) &&
      proneToHashCollision(contract.createArg)

  private[validation] def proneToHashCollision(value: GenValue[?]): Boolean =
    // Note that TransactionCoder.decodeFatContractInstance enforces a depth limit, therefore naive recursion can be used here.
    value match {
      // Vulnerable types, see #32765
      case GenValue.TextMap(_) => true
      case GenValue.GenMap(_) => true
      // Collection types, call recursively
      case GenValue.Record(_, fields) =>
        fields.iterator.exists { case (_, v) => proneToHashCollision(v) }
      case GenValue.Variant(_, _, value) => proneToHashCollision(value)
      case GenValue.List(values) => values.iterator.exists(proneToHashCollision)
      case GenValue.Optional(value) => value.exists(proneToHashCollision)
      // Atomic types, nothing to do
      case _: GenValue.CidLessAtom => false
      case GenValue.ContractId(_) => false
      // Not supported by the vulnerable hash function
      case GenValue.Blob(_) => false
      case GenValue.Any(_, _) => false
      case GenValue.TypeRep(_) => false
    }
}
