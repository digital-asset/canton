// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.daml.testing.utils.PekkoBeforeAndAfterAll
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.platform.Party
import com.digitalasset.canton.platform.config.StringInterningConfig
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import com.digitalasset.daml.lf.data.Ref
import org.scalatest.Assertion
import org.scalatest.flatspec.AsyncFlatSpec

import scala.concurrent.Future
import scala.util.Try

class StringInterningImplSpec
    extends AsyncFlatSpec
    with BaseTest
    with PekkoBeforeAndAfterAll
    with HasExecutionContext {

  import StringInterningImplSpec.*

  behavior of "internalize"

  it should "resolve strings of fully covering domains without a database lookup" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "p|alice"))
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(1))
      lookup <- interning.internalize(Seq(provideParties(Seq(aliceParty, charlieParty))))
    } yield {
      lookup.party.lookupIfExists(aliceParty) shouldBe Some(1)
      lookup.party.lookupIfExists(charlieParty) shouldBe None
      reader.internalIdLookups shouldBe empty
    }
  }

  it should "keep the ids of a party and a user id with the same name apart" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "u|alice", 2 -> "p|alice"))
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(2))
      lookup <- interning.internalize(
        Seq(provideParties(Seq(aliceParty)), provideUserIds(Seq(alice)))
      )
    } yield {
      lookup.party.lookupIfExists(aliceParty) shouldBe Some(2)
      lookup.userId.lookupIfExists(alice) shouldBe Some(1)
    }
  }

  behavior of "externalize"

  it should "resolve ids of fully loaded domains without a database lookup" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "p|alice"))
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(1))
      lookup <- interning.externalize(Seq(provideInternedParties(Seq(1))))
    } yield {
      lookup.party.lookup(1) shouldBe aliceParty
      a[NoSuchElementException] should be thrownBy lookup.party.lookup(2)
      reader.externalStringLookups shouldBe empty
    }
  }

  it should "keep the strings of a party and a user id with the same name apart" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "u|alice", 2 -> "p|alice"))
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(2))
      lookup <- interning.externalize(
        Seq(provideInternedParties(Seq(2)), provideInternedUserIds(Seq(1)))
      )
    } yield {
      lookup.party.lookup(2) shouldBe aliceParty
      lookup.userId.lookup(1) shouldBe alice
    }
  }

  behavior of "internalizingBuilderForIndexing"

  it should "not assign new ids to strings interned by a batch indexed in parallel" in {
    // both builders collect the same new parties before either of them interns, as two batches
    // which are input-mapped in parallel do; the second one gets the ids of the first one as
    // recently interned
    val reader = new TestRawStringInterningReader(Seq.empty)
    val interning = newStringInterning(reader)
    val parties = (1 to 1000).map(i => Ref.Party.assertFromString(s"party$i"))

    val first = interning.internalizingBuilderForIndexing
    val second = interning.internalizingBuilderForIndexing
    parties.foreach(first.party.add)
    parties.foreach(second.party.add)

    for {
      _ <- first.resolve
      _ <- second.resolve
    } yield {
      val (firstInterned, firstLastId) = first.internNewRawStringsForIndexing(Map.empty)
      val recentlyInterned = firstInterned.map(_.swap).toMap
      val (secondInterned, secondLastId) =
        second.internNewRawStringsForIndexing(recentlyInterned)

      firstInterned.map(_._1) should contain theSameElementsAs (1 to 1000)
      firstLastId shouldBe 1000
      secondInterned shouldBe empty
      secondLastId shouldBe 1000
      parties.map(second.party.lookup) shouldBe parties.map(first.party.lookup)
    }
  }

  it should "assign consecutive new ids only to new parties" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "p|alice"))
    val interning = newStringInterning(reader)

    val onlyKnown = interning.internalizingBuilderForIndexing
    val mixed = interning.internalizingBuilderForIndexing

    for {
      _ <- interning.update(Some(1))
      _ = onlyKnown.party.add(aliceParty)
      _ <- onlyKnown.resolve
      _ = Seq(aliceParty, bobParty, charlieParty, bobParty).foreach(mixed.party.add)
      _ <- mixed.resolve
    } yield {
      onlyKnown.internNewRawStringsForIndexing(Map.empty) shouldBe (Vector.empty -> 1)

      val (interned, lastId) = mixed.internNewRawStringsForIndexing(Map.empty)
      // which new party gets which id depends on the iteration order of a hash set
      interned.map(_._1) should contain theSameElementsAs Seq(2, 3)
      interned.map(_._2) should contain theSameElementsAs Seq("p|bob", "p|charlie")
      lastId shouldBe 3
      mixed.party.lookup(aliceParty) shouldBe 1
      interned.foreach { case (id, rawString) =>
        mixed.party.lookup(Ref.Party.assertFromString(rawString.stripPrefix("p|"))) shouldBe id
      }
      reader.internalIdLookups shouldBe empty
    }
  }

  it should "continue from the strings interned by a previous builder" in {
    val reader = new TestRawStringInterningReader(Seq.empty)
    val interning = newStringInterning(reader)

    val first = interning.internalizingBuilderForIndexing
    first.party.add(bobParty)

    for {
      _ <- first.resolve
      firstInterned = first.internNewRawStringsForIndexing(Map.empty)
      // created after the first builder interned, so it sees bobParty as known
      second = interning.internalizingBuilderForIndexing
      _ = Seq(bobParty, charlieParty).foreach(second.party.add)
      _ <- second.resolve
    } yield {
      firstInterned shouldBe (Vector(1 -> "p|bob") -> 1)
      second.internNewRawStringsForIndexing(Map.empty) shouldBe (Vector(2 -> "p|charlie") -> 2)
      second.party.lookup(bobParty) shouldBe 1
      second.party.lookup(charlieParty) shouldBe 2
    }
  }

  it should "reassign the ids dropped by an update to a lower id" in {
    // e.g. when the indexer restarts behind the strings it interned before
    val reader = new TestRawStringInterningReader(Seq.empty)
    val interning = newStringInterning(reader)

    val first = interning.internalizingBuilderForIndexing
    Seq(bobParty, charlieParty).foreach(first.party.add)

    for {
      _ <- first.resolve
      (firstInterned, _) = first.internNewRawStringsForIndexing(Map.empty)
      kept = firstInterned.collectFirst { case (1, rawString) => rawString }.value
      dropped = firstInterned.collectFirst { case (2, rawString) => rawString }.value
      // an update to the id reached by the builder changes nothing
      _ <- interning.update(Some(2))
      afterSameId = interning.internalizingBuilderForIndexing
      _ = Seq(bobParty, charlieParty).foreach(afterSameId.party.add)
      _ <- afterSameId.resolve
      afterSameIdInterned = afterSameId.internNewRawStringsForIndexing(Map.empty)
      // an update to a lower id drops the strings above it
      _ <- interning.update(Some(1))
      afterLowerId = interning.internalizingBuilderForIndexing
      _ = Seq(bobParty, charlieParty).foreach(afterLowerId.party.add)
      _ <- afterLowerId.resolve
      afterLowerIdInterned = afterLowerId.internNewRawStringsForIndexing(Map.empty)
    } yield {
      afterSameIdInterned shouldBe (Vector.empty -> 2)
      afterLowerIdInterned shouldBe (Vector(2 -> dropped) -> 2)
      afterLowerId.party.lookup(Ref.Party.assertFromString(kept.stripPrefix("p|"))) shouldBe 1
    }
  }

  it should "guard the order of add, resolve, internNewRawStringsForIndexing and lookup" in {
    val interning = newStringInterning(new TestRawStringInterningReader(Seq.empty))

    val builder = interning.internalizingBuilderForIndexing
    builder.party.add(bobParty)
    builder.resolve.map { _ =>
      // lookup before interning
      an[AssertionError] should be thrownBy builder.party.lookup(bobParty)
      builder.internNewRawStringsForIndexing(Map.empty).discard
      // add after interning
      an[AssertionError] should be thrownBy builder.party.add(charlieParty)
    }
  }

  behavior of "StringInterningImpl.update"

  it should "not load anything on an update to the same id" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "p|alice"))
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(1))
      _ <- interning.update(Some(1))
    } yield {
      reader.entryLoads shouldBe Seq(0 -> 1)
      reader.rangeLoads shouldBe empty
    }
  }

  it should "drop all entries on an update to none" in {
    val reader = new TestRawStringInterningReader(Seq(1 -> "p|alice", 2 -> "u|alice"))
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(2))
      _ <- interning.update(None)
      lookup <- interning.internalize(
        Seq(provideParties(Seq(aliceParty)), provideUserIds(Seq(alice)))
      )
      builder = interning.internalizingBuilderForIndexing
      _ = builder.party.add(bobParty)
      _ <- builder.resolve
    } yield {
      lookup.party.lookupIfExists(aliceParty) shouldBe None
      lookup.userId.lookupIfExists(alice) shouldBe None
      // the last id is back at 0
      builder.internNewRawStringsForIndexing(Map.empty) shouldBe (Vector(1 -> "p|bob") -> 1)
    }
  }

  it should "load fully loaded domains page by page" in {
    val parties = Seq("alice", "bob", "charlie", "dave", "eve").map(Ref.Party.assertFromString)
    val packageIds = Seq("pkg1", "pkg2", "pkg3").map(Ref.PackageId.assertFromString)
    val reader = new TestRawStringInterningReader(
      Seq(
        1 -> "p|alice",
        2 -> "i|pkg1",
        3 -> "p|bob",
        4 -> "u|alice",
        5 -> "p|charlie",
        6 -> "i|pkg2",
        7 -> "p|dave",
        8 -> "i|pkg3",
        9 -> "p|eve",
      )
    )
    val interning = newStringInterning(
      reader,
      batchLoadingThreshold = PositiveInt.one,
      initializationMaxBatchSize = PositiveInt.tryCreate(2),
    )

    for {
      _ <- interning.update(Some(9))
      lookup <- interning.internalize(
        Seq(provideParties(parties), providePackageIds(packageIds), provideUserIds(Seq(alice)))
      )
    } yield {
      parties.map(lookup.party.lookupIfExists) shouldBe Seq(1, 3, 5, 7, 9).map(Some(_))
      packageIds.map(lookup.packageId.lookupIfExists) shouldBe Seq(2, 6, 8).map(Some(_))
      lookup.userId.lookupIfExists(alice) shouldBe Some(4)
      // pages of at most 2 strings per prefix, domain by domain (package ids, parties, user ids);
      // no pages for prefixes without entries
      reader.rangeLoads shouldBe Seq(
        "i|" -> "i|pkg2",
        "i|pkg2" -> "i|pkg3",
        "p|" -> "p|bob",
        "p|bob" -> "p|dave",
        "p|dave" -> "p|eve",
        "u|" -> "u|alice",
      )
      reader.entryLoads shouldBe empty
      reader.internalIdLookups shouldBe empty
    }
  }

  it should "ignore the entries above the target id when loading page by page" in {
    // e.g. after a crash, when string interning entries were written but the ledger end was not
    val reader = new TestRawStringInterningReader(
      Seq(1 -> "p|alice", 2 -> "p|bob", 3 -> "p|charlie", 4 -> "p|dave")
    )
    val interning = newStringInterning(reader, batchLoadingThreshold = PositiveInt.one)
    val daveParty = Ref.Party.assertFromString("dave")

    for {
      _ <- interning.update(Some(3))
      lookup <- interning.internalize(
        Seq(provideParties(Seq(aliceParty, bobParty, charlieParty, daveParty)))
      )
    } yield {
      // the page includes dave, but its id is above the target
      reader.rangeLoads should contain("p|" -> "p|dave")
      lookup.party.lookupIfExists(aliceParty) shouldBe Some(1)
      lookup.party.lookupIfExists(bobParty) shouldBe Some(2)
      lookup.party.lookupIfExists(charlieParty) shouldBe Some(3)
      lookup.party.lookupIfExists(daveParty) shouldBe None
    }
  }

  behavior of "domain conversions"

  it should "store the values of each domain with its prefix" in {
    val interning = newStringInterning(new TestRawStringInterningReader(Seq.empty))
    val builder = interning.internalizingBuilderForIndexing
    builder.templateId.add(templateId)
    builder.packageId.add(packageId)
    builder.party.add(aliceParty)
    builder.synchronizerId.add(synchronizerId)
    builder.userId.add(alice)
    builder.participantId.add(participantId)
    builder.choiceName.add(choiceName)
    builder.interfaceId.add(interfaceId)

    builder.resolve.map { _ =>
      val (interned, _) = builder.internNewRawStringsForIndexing(Map.empty)
      // the format persisted in lapi_string_interning
      interned.map(_._2) should contain theSameElementsAs storedStrings
    }
  }

  it should "load the values of each domain by its prefix" in {
    val reader = new TestRawStringInterningReader(storedStrings.zipWithIndex.map {
      case (storedString, index) => (index + 1) -> storedString
    })
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(storedStrings.size))
      internalized <- interning.internalize(Seq(new StringInternalizingProvider {
        override def provideStrings(builder: StringInternalizingBuilder): Unit = {
          builder.templateId.add(templateId)
          builder.packageId.add(packageId)
          builder.party.add(aliceParty)
          builder.synchronizerId.add(synchronizerId)
          builder.userId.add(alice)
          builder.participantId.add(participantId)
          builder.choiceName.add(choiceName)
          builder.interfaceId.add(interfaceId)
        }
      }))
      externalized <- interning.externalize(Seq(new StringExternalizingProvider {
        override def provideIds(builder: StringExternalizingBuilder): Unit = {
          builder.templateId.add(1)
          builder.packageId.add(2)
          builder.party.add(3)
          builder.synchronizerId.add(4)
          builder.userId.add(5)
          builder.participantId.add(6)
          builder.choiceName.add(7)
          builder.interfaceId.add(8)
        }
      }))
    } yield {
      Seq(
        internalized.templateId.lookupIfExists(templateId),
        internalized.packageId.lookupIfExists(packageId),
        internalized.party.lookupIfExists(aliceParty),
        internalized.synchronizerId.lookupIfExists(synchronizerId),
        internalized.userId.lookupIfExists(alice),
        internalized.participantId.lookupIfExists(participantId),
        internalized.choiceName.lookupIfExists(choiceName),
        internalized.interfaceId.lookupIfExists(interfaceId),
      ) shouldBe (1 to 8).map(Some(_))
      externalized.templateId.lookup(1) shouldBe templateId
      externalized.packageId.lookup(2) shouldBe packageId
      externalized.party.lookup(3) shouldBe aliceParty
      externalized.synchronizerId.lookup(4) shouldBe synchronizerId
      externalized.userId.lookup(5) shouldBe alice
      externalized.participantId.lookup(6) shouldBe participantId
      externalized.choiceName.lookup(7) shouldBe choiceName
      externalized.interfaceId.lookup(8) shouldBe interfaceId
    }
  }

  behavior of "domain accessors"

  it should "provide the interned values through the domains" in {
    val interning = newStringInterning(new TestRawStringInterningReader(Seq.empty))

    intern(interning)(allDomainValues).map { ids =>
      ids.keySet shouldBe allDomainRawStrings
      ids.values.toSet shouldBe (1 to allDomainRawStrings.size).toSet
      assertAllDomainValuesPresent(interning, ids)
      assertUnknownValuesAbsent(interning)
    }
  }

  it should "extend the interned values with the ones of a later builder" in {
    val interning = newStringInterning(new TestRawStringInterningReader(Seq.empty))

    for {
      firstIds <- intern(interning) { builder =>
        Seq("p1", "p2", "22::same:name").map(Ref.Party.assertFromString).foreach(builder.party.add)
        builder.templateId.add(Ref.NameTypeConRef.assertFromString("#22:t:a"))
        Seq("x::synchronizer1", "x::synchronizer2")
          .map(SynchronizerId.tryFromString)
          .foreach(builder.synchronizerId.add)
        builder.packageId.add(Ref.PackageId.assertFromString("pkg-1"))
        builder.userId.add(Ref.UserId.assertFromString("usr1"))
        Seq("pn-1", "pn-2")
          .map(Ref.ParticipantId.assertFromString)
          .foreach(builder.participantId.add)
        builder.choiceName.add(Ref.ChoiceName.assertFromString("ChoiceName"))
        builder.interfaceId.add(Ref.Identifier.assertFromString("pkg:inter:face"))
      }
      _ = assertAbsent(interning.templateId, "#22:t:b", Ref.NameTypeConRef.assertFromString)
      _ = assertAbsent(interning.synchronizerId, "22::same:name", SynchronizerId.tryFromString)
      _ = assertAbsent(interning.packageId, "pkg-2", Ref.PackageId.assertFromString)
      _ = assertAbsent(interning.userId, "usr2", Ref.UserId.assertFromString)
      secondIds <- intern(interning)(allDomainValues)
    } yield {
      firstIds.values.toSet shouldBe (1 to 12).toSet
      // only the values unknown after the first builder get new ids, continuing from it
      secondIds.keySet shouldBe allDomainRawStrings -- firstIds.keySet
      secondIds.values.toSet shouldBe (13 to allDomainRawStrings.size).toSet
      assertAllDomainValuesPresent(interning, firstIds ++ secondIds)
      assertUnknownValuesAbsent(interning)
    }
  }

  it should "provide the loaded values through the domains" in {
    val reader = new TestRawStringInterningReader(
      Seq(
        1 -> "p|p1",
        2 -> "p|p2",
        3 -> "p|22::same:name",
        4 -> "d|x::synchronizer1",
        5 -> "d|x::synchronizer2",
        6 -> "d|22::same:name",
        7 -> "i|pkg-1",
        8 -> "i|pkg-2",
      )
    )
    val interning = newStringInterning(reader)

    interning.update(Some(8)).map { _ =>
      reader.entryLoads shouldBe Seq(0 -> 8)
      assertPresent(interning.party, "p1", 1, Ref.Party.assertFromString)
      assertPresent(interning.party, "p2", 2, Ref.Party.assertFromString)
      assertPresent(interning.party, "22::same:name", 3, Ref.Party.assertFromString)
      assertAbsent(interning.party, "unknown", Ref.Party.assertFromString)
      assertPresent(interning.synchronizerId, "x::synchronizer1", 4, SynchronizerId.tryFromString)
      assertPresent(interning.synchronizerId, "x::synchronizer2", 5, SynchronizerId.tryFromString)
      assertPresent(interning.synchronizerId, "22::same:name", 6, SynchronizerId.tryFromString)
      assertAbsent(interning.templateId, "#22:unk:nown", Ref.NameTypeConRef.assertFromString)
      assertPresent(interning.packageId, "pkg-1", 7, Ref.PackageId.assertFromString)
      assertPresent(interning.packageId, "pkg-2", 8, Ref.PackageId.assertFromString)
      assertAbsent(interning.packageId, "pkg-unknown", Ref.PackageId.assertFromString)
    }
  }

  it should "extend the loaded values on an update to a higher id" in {
    val reader = new TestRawStringInterningReader(
      Seq(
        1 -> "p|p1",
        2 -> "p|p2",
        3 -> "c|ChoiceName",
        4 -> "i|pkg-1",
        5 -> "n|pn-1",
        6 -> "p|22:same:name",
        7 -> "t|#22:t:a",
        8 -> "t|#22:t:b",
        9 -> "t|#22:same:name",
        10 -> "i|pkg-2",
      )
    )
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(4))
      _ = assertPresent(interning.party, "p1", 1, Ref.Party.assertFromString)
      _ = assertPresent(interning.packageId, "pkg-1", 4, Ref.PackageId.assertFromString)
      _ = assertAbsent(interning.party, "22:same:name", Ref.Party.assertFromString)
      _ = assertAbsent(interning.templateId, "#22:t:a", Ref.NameTypeConRef.assertFromString)
      _ = assertAbsent(interning.packageId, "pkg-2", Ref.PackageId.assertFromString)
      _ <- interning.update(Some(10))
    } yield {
      reader.entryLoads shouldBe Seq(0 -> 4, 4 -> 10)
      assertPresent(interning.party, "p1", 1, Ref.Party.assertFromString)
      assertPresent(interning.party, "p2", 2, Ref.Party.assertFromString)
      assertPresent(interning.choiceName, "ChoiceName", 3, Ref.ChoiceName.assertFromString)
      assertPresent(interning.packageId, "pkg-1", 4, Ref.PackageId.assertFromString)
      assertPresent(interning.participantId, "pn-1", 5, Ref.ParticipantId.assertFromString)
      assertPresent(interning.party, "22:same:name", 6, Ref.Party.assertFromString)
      assertPresent(interning.templateId, "#22:t:a", 7, Ref.NameTypeConRef.assertFromString)
      assertPresent(interning.templateId, "#22:t:b", 8, Ref.NameTypeConRef.assertFromString)
      assertPresent(interning.templateId, "#22:same:name", 9, Ref.NameTypeConRef.assertFromString)
      assertPresent(interning.packageId, "pkg-2", 10, Ref.PackageId.assertFromString)
      assertAbsent(interning.party, "unknown", Ref.Party.assertFromString)
      assertAbsent(interning.packageId, "pkg-unknown", Ref.PackageId.assertFromString)
    }
  }

  it should "remove the values above the id of an update to a lower id" in {
    val reader = new TestRawStringInterningReader(
      Seq(
        1 -> "p|p1",
        2 -> "p|p2",
        3 -> "p|22::same:name",
        4 -> "t|#22:t:a",
        5 -> "t|#22:t:b",
        6 -> "d|22::same:name",
        7 -> "d|x::synchronizer1",
        8 -> "d|x::synchronizer2",
        9 -> "i|pkg-1",
      )
    )
    val interning = newStringInterning(reader)

    for {
      _ <- interning.update(Some(9))
      _ = assertPresent(interning.templateId, "#22:t:b", 5, Ref.NameTypeConRef.assertFromString)
      _ = assertPresent(interning.packageId, "pkg-1", 9, Ref.PackageId.assertFromString)
      _ <- interning.update(Some(4))
    } yield {
      // nothing is loaded for an update to a lower id
      reader.entryLoads shouldBe Seq(0 -> 9)
      assertPresent(interning.party, "p1", 1, Ref.Party.assertFromString)
      assertPresent(interning.party, "p2", 2, Ref.Party.assertFromString)
      assertPresent(interning.party, "22::same:name", 3, Ref.Party.assertFromString)
      assertPresent(interning.templateId, "#22:t:a", 4, Ref.NameTypeConRef.assertFromString)
      assertAbsent(interning.templateId, "#22:t:b", Ref.NameTypeConRef.assertFromString)
      assertAbsent(interning.synchronizerId, "22::same:name", SynchronizerId.tryFromString)
      assertAbsent(interning.synchronizerId, "x::synchronizer1", SynchronizerId.tryFromString)
      assertAbsent(interning.synchronizerId, "x::synchronizer2", SynchronizerId.tryFromString)
      assertAbsent(interning.packageId, "pkg-1", Ref.PackageId.assertFromString)
    }
  }

  /** Interns the values provided with a new builder, returning the new ids by raw string */
  private def intern(interning: StringInterningImpl)(
      provide: StringInternalizingBuilder => Unit
  ): Future[Map[String, Int]] = {
    val builder = interning.internalizingBuilderForIndexing
    provide(builder)
    builder.resolve.map { _ =>
      val (interned, _) = builder.internNewRawStringsForIndexing(Map.empty)
      interned.map(_.swap).toMap
    }
  }

  private def assertAllDomainValuesPresent(
      interning: StringInterningImpl,
      ids: Map[String, Int],
  ): Assertion = {
    Seq("p1", "p2", "22::same:name").foreach(party =>
      assertPresent(interning.party, party, ids(s"p|$party"), Ref.Party.assertFromString)
    )
    Seq("#22:t:a", "#22:t:b").foreach(templateId =>
      assertPresent(
        interning.templateId,
        templateId,
        ids(s"t|$templateId"),
        Ref.NameTypeConRef.assertFromString,
      )
    )
    Seq("22::same:name", "x::synchronizer1", "x::synchronizer2", "x::synchronizer3").foreach(
      synchronizerId =>
        assertPresent(
          interning.synchronizerId,
          synchronizerId,
          ids(s"d|$synchronizerId"),
          SynchronizerId.tryFromString,
        )
    )
    Seq("pkg-1", "pkg-2").foreach(packageId =>
      assertPresent(
        interning.packageId,
        packageId,
        ids(s"i|$packageId"),
        Ref.PackageId.assertFromString,
      )
    )
    Seq("usr1", "usr2").foreach(userId =>
      assertPresent(interning.userId, userId, ids(s"u|$userId"), Ref.UserId.assertFromString)
    )
    Seq("pn-1", "pn-2", "pn-3").foreach(participantId =>
      assertPresent(
        interning.participantId,
        participantId,
        ids(s"n|$participantId"),
        Ref.ParticipantId.assertFromString,
      )
    )
    assertPresent(
      interning.choiceName,
      "ChoiceName",
      ids("c|ChoiceName"),
      Ref.ChoiceName.assertFromString,
    )
    Seq("pkg:inter:face", "pkg:inter:face2").foreach(interfaceId =>
      assertPresent(
        interning.interfaceId,
        interfaceId,
        ids(s"f|$interfaceId"),
        Ref.Identifier.assertFromString,
      )
    )
    succeed
  }

  private def assertUnknownValuesAbsent(interning: StringInterningImpl): Assertion = {
    assertAbsent(interning.party, "unknown", Ref.Party.assertFromString)
    assertAbsent(interning.templateId, "#22:unkno:wn", Ref.NameTypeConRef.assertFromString)
    assertAbsent(interning.synchronizerId, "x::synchronizerunknown", SynchronizerId.tryFromString)
    assertAbsent(interning.packageId, "pkg-unknown", Ref.PackageId.assertFromString)
    assertAbsent(interning.userId, "usr-unknown", Ref.UserId.assertFromString)
    assertAbsent(interning.participantId, "pn-unknown", Ref.ParticipantId.assertFromString)
    assertAbsent(interning.choiceName, "CnUnknown", Ref.ChoiceName.assertFromString)
    assertAbsent(interning.interfaceId, "inter:face:unknown", Ref.Identifier.assertFromString)
  }

  private def assertPresent[T](
      domain: StringInterningDomain[T],
      value: String,
      id: Int,
      toTypedValue: String => T,
  ): Assertion = {
    val typedValue = toTypedValue(value)
    domain.internalize(typedValue) shouldBe id
    domain.tryInternalize(typedValue) shouldBe Some(id)
    domain.externalize(id) shouldBe typedValue
    domain.tryExternalize(id) shouldBe Some(typedValue)
    domain.unsafe.internalize(value) shouldBe id
    domain.unsafe.tryInternalize(value) shouldBe Some(id)
    domain.unsafe.externalize(id) shouldBe value
    domain.unsafe.tryExternalize(id) shouldBe Some(value)
  }

  private def assertAbsent[T](
      domain: StringInterningDomain[T],
      value: String,
      toTypedValue: String => T,
  ): Assertion = {
    val typedValue = toTypedValue(value)
    Try(domain.internalize(typedValue)).isFailure shouldBe true
    domain.tryInternalize(typedValue) shouldBe None
    Try(domain.unsafe.internalize(value)).isFailure shouldBe true
    domain.unsafe.tryInternalize(value) shouldBe None
  }

  private def newStringInterning(
      reader: RawStringInterningReader,
      batchLoadingThreshold: PositiveInt = PositiveInt.tryCreate(1000),
      initializationMaxBatchSize: PositiveInt = PositiveInt.tryCreate(10),
  ): StringInterningImpl =
    new StringInterningImpl(
      stringInterningReader = reader,
      config = StringInterningConfig(
        initializationParallelism = PositiveInt.one,
        initializationMaxBatchSize = initializationMaxBatchSize,
        batchLoadingThreshold = batchLoadingThreshold,
      ),
      loggerFactory = loggerFactory,
    )
}

object StringInterningImplSpec {

  private val allDomainValues: StringInternalizingBuilder => Unit = { builder =>
    Seq("p1", "p2", "22::same:name").map(Ref.Party.assertFromString).foreach(builder.party.add)
    Seq("#22:t:a", "#22:t:b")
      .map(Ref.NameTypeConRef.assertFromString)
      .foreach(builder.templateId.add)
    Seq("22::same:name", "x::synchronizer1", "x::synchronizer2", "x::synchronizer3")
      .map(SynchronizerId.tryFromString)
      .foreach(builder.synchronizerId.add)
    Seq("pkg-1", "pkg-2").map(Ref.PackageId.assertFromString).foreach(builder.packageId.add)
    Seq("usr1", "usr2").map(Ref.UserId.assertFromString).foreach(builder.userId.add)
    Seq("pn-1", "pn-2", "pn-3")
      .map(Ref.ParticipantId.assertFromString)
      .foreach(builder.participantId.add)
    builder.choiceName.add(Ref.ChoiceName.assertFromString("ChoiceName"))
    Seq("pkg:inter:face", "pkg:inter:face2")
      .map(Ref.Identifier.assertFromString)
      .foreach(builder.interfaceId.add)
  }

  /** The stored form of allDomainValues */
  private val allDomainRawStrings: Set[String] = Set(
    "p|p1",
    "p|p2",
    "p|22::same:name",
    "t|#22:t:a",
    "t|#22:t:b",
    "d|22::same:name",
    "d|x::synchronizer1",
    "d|x::synchronizer2",
    "d|x::synchronizer3",
    "i|pkg-1",
    "i|pkg-2",
    "u|usr1",
    "u|usr2",
    "n|pn-1",
    "n|pn-2",
    "n|pn-3",
    "c|ChoiceName",
    "f|pkg:inter:face",
    "f|pkg:inter:face2",
  )

  private val alice: Ref.UserId = Ref.UserId.assertFromString("alice")
  private val aliceParty: Party = Ref.Party.assertFromString("alice")
  private val bobParty: Party = Ref.Party.assertFromString("bob")
  private val charlieParty: Party = Ref.Party.assertFromString("charlie")
  private val templateId: Ref.NameTypeConRef =
    Ref.NameTypeConRef.assertFromString("#pkg-name:Mod:Template")
  private val packageId: Ref.PackageId = Ref.PackageId.assertFromString("pkg1")
  private val synchronizerId: SynchronizerId = SynchronizerId.tryFromString("x::synchronizer1")
  private val participantId: Ref.ParticipantId = Ref.ParticipantId.assertFromString("participant1")
  private val choiceName: Ref.ChoiceName = Ref.ChoiceName.assertFromString("Archive")
  private val interfaceId: Ref.Identifier = Ref.Identifier.assertFromString("pkgId1:Mod:I")

  private val storedStrings: Seq[String] = Seq(
    "t|#pkg-name:Mod:Template",
    "i|pkg1",
    "p|alice",
    "d|x::synchronizer1",
    "u|alice",
    "n|participant1",
    "c|Archive",
    "f|pkgId1:Mod:I",
  )

  private def provideParties(parties: Seq[Party]): StringInternalizingProvider =
    new StringInternalizingProvider {
      override def provideStrings(builder: StringInternalizingBuilder): Unit =
        parties.foreach(builder.party.add)
    }

  private def provideUserIds(userIds: Seq[Ref.UserId]): StringInternalizingProvider =
    new StringInternalizingProvider {
      override def provideStrings(builder: StringInternalizingBuilder): Unit =
        userIds.foreach(builder.userId.add)
    }

  private def providePackageIds(packageIds: Seq[Ref.PackageId]): StringInternalizingProvider =
    new StringInternalizingProvider {
      override def provideStrings(builder: StringInternalizingBuilder): Unit =
        packageIds.foreach(builder.packageId.add)
    }

  private def provideInternedParties(ids: Seq[Int]): StringExternalizingProvider =
    new StringExternalizingProvider {
      override def provideIds(builder: StringExternalizingBuilder): Unit =
        ids.foreach(builder.party.add)
    }

  private def provideInternedUserIds(ids: Seq[Int]): StringExternalizingProvider =
    new StringExternalizingProvider {
      override def provideIds(builder: StringExternalizingBuilder): Unit =
        ids.foreach(builder.userId.add)
    }
}
