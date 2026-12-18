// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.daml.metrics.CacheMetrics
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.CacheConfigWithSizeOnly
import com.digitalasset.canton.config.RequireTypes.PositiveLong
import org.scalatest.flatspec.AsyncFlatSpec

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable

class CaffeineCacheBasedStringInterningDomainSpec extends AsyncFlatSpec with BaseTest {

  import CaffeineCacheBasedStringInterningDomainSpec.*

  behavior of "CaffeineCacheBasedStringInterningDomain"

  it should "keep the added values in the cache" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    domain.add(1, one)

    domain.internalizeIfPresent(one) shouldBe Some(1)
    domain.externalizeIfPresent(1) shouldBe Some(one)
    domain.internalizeIfPresent(two) shouldBe None
    domain.externalizeIfPresent(2) shouldBe None
  }

  it should "handle an unknown value" in {
    // three is neither cached nor in the database
    val reader = new TestRawStringInterningReader(Seq.empty)
    val domain = newDomain(reader)

    for {
      internalized <- domain.internalizeAsync(three)
      externalized <- domain.externalizeAsync(3)
      unsafeInternalized <- domain.unsafe.internalizeAsync("three")
      unsafeExternalized <- domain.unsafe.externalizeAsync(3)
    } yield {
      internalized shouldBe None
      externalized shouldBe None
      unsafeInternalized shouldBe None
      unsafeExternalized shouldBe None
      reader.internalIdLookups shouldBe Seq(Set("b|three"), Set("b|three"))
      reader.externalStringLookups shouldBe Seq(Set(3), Set(3))
    }
  }

  it should "clear the whole cache on reset" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    domain.add(1, one)
    domain.add(2, two)

    // unlike the fully loaded domains, the entries up to the given id are dropped as well
    domain.resetTo(2)

    domain.internalizeIfPresent(one) shouldBe None
    domain.internalizeIfPresent(two) shouldBe None
    domain.externalizeIfPresent(1) shouldBe None
    domain.externalizeIfPresent(2) shouldBe None
  }

  it should "internalize the values which are not cached by a single database lookup" in {
    val reader = new TestRawStringInterningReader(Seq(2 -> "b|two"))
    val domain = newDomain(reader)
    domain.add(1, one)

    domain.internalizeManyAsync(Seq(one, two, three)).map { result =>
      // three is neither cached nor in the database
      result shouldBe Map(one -> 1, two -> 2)
      reader.internalIdLookups shouldBe Seq(Set("b|two", "b|three"))
    }
  }

  it should "externalize the ids which are not cached by a single database lookup" in {
    val reader = new TestRawStringInterningReader(Seq(2 -> "b|two"))
    val domain = newDomain(reader)
    domain.add(1, one)

    domain.externalizeManyAsync(Seq(1, 2, 3)).map { result =>
      // 3 is neither cached nor in the database
      result shouldBe Map(1 -> one, 2 -> two)
      reader.externalStringLookups shouldBe Seq(Set(2, 3))
    }
  }

  it should "cache the values found in the database" in {
    val reader = new TestRawStringInterningReader(Seq(2 -> "b|two", 3 -> "b|three"))
    val domain = newDomain(reader)

    for {
      firstInternalized <- domain.internalizeAsync(two)
      secondInternalized <- domain.internalizeAsync(two)
      firstExternalized <- domain.externalizeAsync(3)
      secondExternalized <- domain.externalizeAsync(3)
    } yield {
      firstInternalized shouldBe Some(2)
      secondInternalized shouldBe Some(2)
      firstExternalized shouldBe Some(three)
      secondExternalized shouldBe Some(three)
      domain.internalizeIfPresent(two) shouldBe Some(2)
      domain.externalizeIfPresent(2) shouldBe Some(two)
      domain.internalizeIfPresent(three) shouldBe Some(3)
      domain.externalizeIfPresent(3) shouldBe Some(three)
      reader.internalIdLookups shouldBe Seq(Set("b|two"))
      reader.externalStringLookups shouldBe Seq(Set(3))
    }
  }

  it should "not externalize an id whose string has another prefix" in {
    val reader = new TestRawStringInterningReader(Seq(2 -> "a|two"))
    val domain = newDomain(reader)

    domain.externalizeAsync(2).map { result =>
      result shouldBe None
      reader.externalStringLookups shouldBe Seq(Set(2))
    }
  }

  it should "convert the values of the unsafe accessor" in {
    val reader = new TestRawStringInterningReader(Seq(2 -> "b|two"))
    val domain = newDomain(reader)
    domain.add(1, one)

    for {
      internalized <- domain.unsafe.internalizeAsync("one")
      internalizedMany <- domain.unsafe.internalizeManyAsync(Seq("one", "two"))
      externalized <- domain.unsafe.externalizeAsync(1)
      externalizedMany <- domain.unsafe.externalizeManyAsync(Seq(1, 2))
    } yield {
      internalized shouldBe Some(1)
      internalizedMany shouldBe Map("one" -> 1, "two" -> 2)
      externalized shouldBe Some("one")
      externalizedMany shouldBe Map(1 -> "one", 2 -> "two")
    }
  }

  behavior of "CacheBasedStringInternalizingBuilderDomain"

  it should "collect only the values not in the cache, each once" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    domain.add(1, one)
    val unknownRawStrings = mutable.HashSet.empty[String]
    val builderDomain =
      newInternalizingBuilderDomain(domain, unknownRawStrings, new AtomicBoolean(false))

    Seq(one, two, two, three).foreach(builderDomain.add)

    unknownRawStrings shouldBe Set("b|two", "b|three")
  }

  it should "add only the resolved raw strings with the prefix of its domain, to the cache and its lookup" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    val builderDomain =
      newInternalizingBuilderDomain(domain, mutable.HashSet.empty[String], new AtomicBoolean(false))

    builderDomain.resolvedRawString(2, "b|two")
    builderDomain.resolvedRawString(3, "a|three")

    domain.internalizeIfPresent(two) shouldBe Some(2)
    domain.externalizeIfPresent(3) shouldBe None
    builderDomain.lookupIfExists(two) shouldBe Some(2)
    builderDomain.lookupIfExists(three) shouldBe None
  }

  it should "look up only the values provided to it, even if the cache drops them" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    domain.add(1, one)
    domain.add(2, two)
    val readyForLookup = new AtomicBoolean(false)
    val builderDomain =
      newInternalizingBuilderDomain(domain, mutable.HashSet.empty[String], readyForLookup)
    builderDomain.add(one)

    domain.resetTo(0)
    readyForLookup.set(true)

    builderDomain.lookup(one) shouldBe 1
    // cached when the builder was used, but not provided to it
    a[NoSuchElementException] should be thrownBy builderDomain.lookup(two)
  }

  it should "look up whether a value exists only once no value is left to resolve" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    val unknownRawStrings = mutable.HashSet.empty[String]
    val builderDomain =
      newInternalizingBuilderDomain(domain, unknownRawStrings, new AtomicBoolean(false))
    builderDomain.add(two)

    an[AssertionError] should be thrownBy builderDomain.lookupIfExists(two)

    unknownRawStrings.clear()
    builderDomain.lookupIfExists(two) shouldBe None
  }

  it should "guard the order of collecting, resolving and looking up" in {
    val readyForLookup = new AtomicBoolean(false)
    val builderDomain = newInternalizingBuilderDomain(
      newDomain(new TestRawStringInterningReader(Seq.empty)),
      mutable.HashSet.empty[String],
      readyForLookup,
    )

    an[AssertionError] should be thrownBy builderDomain.lookup(one)
    readyForLookup.set(true)
    an[AssertionError] should be thrownBy builderDomain.add(one)
    an[AssertionError] should be thrownBy builderDomain.resolvedRawString(1, "b|one")
  }

  behavior of "CacheBasedStringExternalizingBuilderDomain"

  it should "collect only the ids not in the cache, each once" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    domain.add(1, one)
    val unknownIds = mutable.HashSet.empty[Int]
    val builderDomain =
      newExternalizingBuilderDomain(domain, unknownIds, new AtomicBoolean(false))

    Seq(1, 2, 2, 3).foreach(builderDomain.add)

    unknownIds shouldBe Set(2, 3)
  }

  it should "add only the resolved raw strings with the prefix of its domain, to the cache and its lookup" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    val readyForLookup = new AtomicBoolean(false)
    val builderDomain =
      newExternalizingBuilderDomain(domain, mutable.HashSet.empty[Int], readyForLookup)

    builderDomain.resolvedRawString(2, "b|two")
    builderDomain.resolvedRawString(3, "a|three")
    readyForLookup.set(true)

    domain.externalizeIfPresent(2) shouldBe Some(two)
    domain.externalizeIfPresent(3) shouldBe None
    builderDomain.lookup(2) shouldBe two
    a[NoSuchElementException] should be thrownBy builderDomain.lookup(3)
  }

  it should "look up only the ids provided to it, even if the cache drops them" in {
    val domain = newDomain(new TestRawStringInterningReader(Seq.empty))
    domain.add(1, one)
    domain.add(2, two)
    val readyForLookup = new AtomicBoolean(false)
    val builderDomain =
      newExternalizingBuilderDomain(domain, mutable.HashSet.empty[Int], readyForLookup)
    builderDomain.add(1)

    domain.resetTo(0)
    readyForLookup.set(true)

    builderDomain.lookup(1) shouldBe one
    // cached when the builder was used, but not provided to it
    a[NoSuchElementException] should be thrownBy builderDomain.lookup(2)
  }

  it should "guard the order of collecting, resolving and looking up" in {
    val readyForLookup = new AtomicBoolean(false)
    val builderDomain = newExternalizingBuilderDomain(
      newDomain(new TestRawStringInterningReader(Seq.empty)),
      mutable.HashSet.empty[Int],
      readyForLookup,
    )

    an[AssertionError] should be thrownBy builderDomain.lookup(1)
    readyForLookup.set(true)
    an[AssertionError] should be thrownBy builderDomain.add(1)
    an[AssertionError] should be thrownBy builderDomain.resolvedRawString(1, "b|one")
  }

  private def newDomain(
      reader: RawStringInterningReader
  ): CaffeineCacheBasedStringInterningDomain[StringBox] =
    new CaffeineCacheBasedStringInterningDomain[StringBox](
      to = StringBox(_),
      from = _.value,
      prefix = "b|",
      cacheConfigToInternal = CacheConfigWithSizeOnly(PositiveLong.tryCreate(10)),
      cacheMetricsToInternal = new CacheMetrics("internal", NoOpMetricsFactory),
      cacheConfigToExternal = CacheConfigWithSizeOnly(PositiveLong.tryCreate(10)),
      cacheMetricsToExternal = new CacheMetrics("external", NoOpMetricsFactory),
      stringInterningReader = reader,
      loggerFactory = loggerFactory,
    )
  private def newInternalizingBuilderDomain(
      domain: CaffeineCacheBasedStringInterningDomain[StringBox],
      unknownRawStrings: mutable.HashSet[String],
      readyForLookup: AtomicBoolean,
  ): CacheBasedStringInternalizingBuilderDomain[StringBox] =
    new CacheBasedStringInternalizingBuilderDomain[StringBox](
      domain = domain,
      unknownRawStrings = unknownRawStrings,
      readyForLookup = () => readyForLookup.get(),
    )

  private def newExternalizingBuilderDomain(
      domain: CaffeineCacheBasedStringInterningDomain[StringBox],
      unknownIds: mutable.HashSet[Int],
      readyForLookup: AtomicBoolean,
  ): CacheBasedStringExternalizingBuilderDomain[StringBox] =
    new CacheBasedStringExternalizingBuilderDomain[StringBox](
      domain = domain,
      unknownIds = unknownIds,
      readyForLookup = () => readyForLookup.get(),
    )
}

object CaffeineCacheBasedStringInterningDomainSpec {

  private final case class StringBox(value: String)

  private val one = StringBox("one")
  private val two = StringBox("two")
  private val three = StringBox("three")
}
