// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.validation

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.participant.store.ContractLookup
import com.digitalasset.canton.participant.store.memory.InMemoryContractStore
import com.digitalasset.canton.protocol.{
  AuthenticatedContractIdVersionV11,
  AuthenticatedContractIdVersionV12,
  CantonContractIdV1Version,
  ContractInstance,
  ExampleContractFactory,
  LfContractId,
}
import com.digitalasset.canton.{BaseTest, HasExecutionContext, LfPartyId}
import com.digitalasset.daml.lf.data.ImmArray
import com.digitalasset.daml.lf.transaction.CreationTime
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.{ValueGenMap, ValueInt64, ValueRecord}
import org.scalatest.wordspec.AnyWordSpec

class LegacyContractV11StoreCheckTest extends AnyWordSpec with BaseTest with HasExecutionContext {
  import LegacyContractV11StoreCheckTest.*

  private def mismatches(
      requested: ContractInstance,
      stored: Option[ContractInstance],
      check: ContractLookup => LegacyContractV11StoreCheck =
        LegacyContractV11StoreCheck.Enabled(_, PositiveInt.one),
  ): Seq[LfContractId] = {
    val store = new InMemoryContractStore(timeouts, loggerFactory)
    (for {
      _ <- store.storeContracts(stored.toList)
      result <- check(store).mismatches(Seq(requested.inst))
    } yield result).futureValueUS
  }

  "LegacyContractV11StoreCheck" should {
    "report a V11 contract with maps that differs from the stored copy" in {
      val (contract, swapped) = contractWithSwappedMaps()
      mismatches(swapped, Some(contract)) shouldBe Seq(contract.contractId)
    }

    "accept a contract that equals the stored copy" in {
      val (contract, _) = contractWithSwappedMaps()
      mismatches(contract, Some(contract)) shouldBe empty
    }

    "accept a contract without a stored copy" in {
      val (_, swapped) = contractWithSwappedMaps()
      mismatches(swapped, None) shouldBe empty
    }

    "not compare contracts with a later contract id version" in {
      val (contract, swapped) = contractWithSwappedMaps(AuthenticatedContractIdVersionV12)
      mismatches(swapped, Some(contract)) shouldBe empty
    }

    "not compare V11 contracts without maps" in {
      val contract = ExampleContractFactory.build[CreationTime.CreatedAt](
        cantonContractIdVersion = AuthenticatedContractIdVersionV11
      )
      val modified = ExampleContractFactory.modify(contract, arg = Some(ValueInt64(-1)))
      mismatches(modified, Some(contract)) shouldBe empty
    }

    "report nothing when disabled" in {
      val (contract, swapped) = contractWithSwappedMaps()
      mismatches(swapped, Some(contract), _ => LegacyContractV11StoreCheck.Disabled) shouldBe empty
    }
  }
}

object LegacyContractV11StoreCheckTest {
  private val emptyMap: Value = ValueGenMap(ImmArray.empty)
  private val nonEmptyMap: Value = ValueGenMap(ImmArray(ValueInt64(0) -> ValueInt64(42)))

  private def twoMaps(first: Value, second: Value): Value =
    ValueRecord(None, ImmArray(None -> first, None -> second))

  /** @return
    *   a contract with two map fields, and a copy with the same contract id whose maps are swapped
    */
  def contractWithSwappedMaps(
      contractIdVersion: CantonContractIdV1Version = AuthenticatedContractIdVersionV11,
      signatories: Set[LfPartyId] = Set(ExampleContractFactory.signatory),
      stakeholders: Set[LfPartyId] =
        Set(ExampleContractFactory.signatory, ExampleContractFactory.observer),
  ): (ContractInstance, ContractInstance) = {
    val contract = ExampleContractFactory.build[CreationTime.CreatedAt](
      argument = twoMaps(emptyMap, nonEmptyMap),
      signatories = signatories,
      stakeholders = stakeholders,
      cantonContractIdVersion = contractIdVersion,
    )
    contract -> ExampleContractFactory.modify(contract, arg = Some(twoMaps(nonEmptyMap, emptyMap)))
  }
}
