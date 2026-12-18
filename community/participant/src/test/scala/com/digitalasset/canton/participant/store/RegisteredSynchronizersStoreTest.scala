// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.store

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.participant.store.SynchronizerAliasAndIdStore.InconsistentLogicalSynchronizerIds
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, SynchronizerId, UniqueIdentifier}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{BaseTest, FailOnShutdown, SynchronizerAlias}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AsyncWordSpec

trait RegisteredSynchronizersStoreTest extends FailOnShutdown {
  this: AsyncWordSpec & BaseTest =>

  protected implicit def traceContext: TraceContext

  private def alias(a: String): SynchronizerAlias = SynchronizerAlias.tryCreate(a)
  private def id(a: String, serial: Int = 0): PhysicalSynchronizerId = PhysicalSynchronizerId(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive(s"$a::default")),
    NonNegativeInt.tryCreate(serial),
    testedProtocolVersion,
  )

  def registeredSynchronizersStore(mk: () => RegisteredSynchronizersStore): Unit = {
    "be able to retrieve a map from alias to synchronizer ids" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("first"), id("first")))("first")
        _ <- valueOrFail(sut.addMapping(alias("second"), id("second")))("second")
        map <- sut.aliasToSynchronizerIdMap
        expectedResult = Map(
          alias("first") -> NonEmpty.mk(Set, id("first")),
          alias("second") -> NonEmpty.mk(Set, id("second")),
        )
      } yield map shouldBe expectedResult
    }

    "be idempotent" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), id("foo")))("foo 1")
        _ <- valueOrFail(sut.addMapping(alias("alias"), id("foo")))("foo 2")
      } yield succeed
    }

    "allow to register several physical synchronizers for the same logical synchronizer" in {
      val sut = mk()

      val psid0 = id("foo", serial = 0)
      val psid1 = id("foo", serial = 1)
      val incompatiblePsid = id("incompatible")

      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), psid0))("foo 0")
        _ <- valueOrFail(sut.addMapping(alias("alias"), psid1))("foo 1")
        queried1 <- sut.aliasToSynchronizerIdMap

        expectedResult = Map(
          alias("alias") -> NonEmpty.mk(Set, psid0, psid1)
        )
        _ = queried1 shouldBe expectedResult

        res <- sut.addMapping(alias("alias"), incompatiblePsid).value
        _ = res.left.value shouldBe InconsistentLogicalSynchronizerIds(
          alias("alias"),
          incompatiblePsid,
          psid0,
        )

        queried2 <- sut.aliasToSynchronizerIdMap
        _ = queried2 shouldBe expectedResult

      } yield succeed
    }

    "error if trying to add the same alias with a different logical synchronizer" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), id("foo")))("foo")
        result <- sut.addMapping(alias("alias"), id("bar")).value
      } yield result shouldBe Left(
        InconsistentLogicalSynchronizerIds(
          alias("alias"),
          newPsid = id("bar"),
          existingPsid = id("foo"),
        )
      )
    }

    "error if trying to add the same synchronizer id again for a different alias" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("foo"), id("id")))("foo -> id")
        result <- sut.addMapping(alias("bar"), id("id")).value
      } yield result shouldBe Left(
        SynchronizerAliasAndIdStore.SynchronizerIdAlreadyAdded(id("id"), alias("foo"))
      )
    }

    "error if trying to add a different alias for the same logical synchronizer" in {
      val sut = mk()
      val psid0 = id("foo", serial = 0)
      val psid1 = id("foo", serial = 1)
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), psid0))("alias -> foo 0")
        result <- sut.addMapping(alias("other-alias"), psid1).value
        map <- sut.aliasToSynchronizerIdMap
      } yield {
        // The mapping alias <-> logical synchronizer id must be a bijection
        result.left.value shouldBe SynchronizerAliasAndIdStore.LogicalSynchronizerIdAlreadyAdded(
          psid1,
          alias("other-alias"),
          alias("alias"),
        )
        map shouldBe Map(alias("alias") -> NonEmpty.mk(Set, psid0))
      }
    }

    "remove a mapping and keep the other physical synchronizers of the alias" in {
      val sut = mk()
      val psid0 = id("foo", serial = 0)
      val psid1 = id("foo", serial = 1)
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), psid0))("alias -> foo 0")
        _ <- valueOrFail(sut.addMapping(alias("alias"), psid1))("alias -> foo 1")
        _ <- valueOrFail(sut.addMapping(alias("other"), id("bar")))("other -> bar")
        _ <- sut.removeMapping(psid0)
        map <- sut.aliasToSynchronizerIdMap
      } yield map shouldBe Map(
        alias("alias") -> NonEmpty.mk(Set, psid1),
        alias("other") -> NonEmpty.mk(Set, id("bar")),
      )
    }

    "remove the alias when its last physical synchronizer is removed" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), id("foo")))("alias -> foo")
        _ <- valueOrFail(sut.addMapping(alias("other"), id("bar")))("other -> bar")
        _ <- sut.removeMapping(id("foo"))
        map <- sut.aliasToSynchronizerIdMap
      } yield map shouldBe Map(alias("other") -> NonEmpty.mk(Set, id("bar")))
    }

    "do nothing when removing an unknown physical synchronizer" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), id("foo")))("alias -> foo")
        _ <- sut.removeMapping(id("unknown"))
        _ <- sut.removeMapping(id("foo", serial = 1))
        map <- sut.aliasToSynchronizerIdMap
      } yield map shouldBe Map(alias("alias") -> NonEmpty.mk(Set, id("foo")))
    }

    "allow to register a removed physical synchronizer again under another alias" in {
      val sut = mk()
      for {
        _ <- valueOrFail(sut.addMapping(alias("alias"), id("foo")))("alias -> foo")
        _ <- sut.removeMapping(id("foo"))
        _ <- valueOrFail(sut.addMapping(alias("other"), id("foo")))("other -> foo")
        map <- sut.aliasToSynchronizerIdMap
      } yield map shouldBe Map(alias("other") -> NonEmpty.mk(Set, id("foo")))
    }

  }
}
