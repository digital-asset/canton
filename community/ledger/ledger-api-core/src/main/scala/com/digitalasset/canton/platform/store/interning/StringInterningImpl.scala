// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.Party
import com.digitalasset.canton.platform.config.StringInterningConfig
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  Identifier,
  NameTypeConRef,
  PackageId,
  ParticipantId,
  UserId,
}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}

class StringInterningImpl(
    stringInterningReader: RawStringInterningReader,
    config: StringInterningConfig,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext, m: Materializer)
    extends UpdatingStringInterning
    with StringInterningDomains[CommonStringInterningDomainInt]
    with NamedLogging {

  import StringInterningImpl.*

  private val globalLock = new Mutex()
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  @volatile private var lastId: Int = 0

  override val templateId: StringInterningDomainInt[NameTypeConRef] =
    new CoveringCacheBasedStringInterningDomain[NameTypeConRef](
      to = NameTypeConRef.assertFromString,
      from = _.toString,
      prefix = TemplatePrefix,
    )

  override val party: StringInterningDomainInt[Party] =
    new CoveringCacheBasedStringInterningDomain[Party](
      to = Party.assertFromString,
      from = identity,
      prefix = PartyPrefix,
    )

  override val synchronizerId: StringInterningDomainInt[SynchronizerId] =
    new CoveringCacheBasedStringInterningDomain[SynchronizerId](
      to = SynchronizerId.tryFromString,
      from = _.toProtoPrimitive,
      prefix = SynchronizerIdPrefix,
    )

  override val packageId: StringInterningDomainInt[PackageId] =
    new CoveringCacheBasedStringInterningDomain[PackageId](
      to = PackageId.assertFromString,
      from = identity,
      prefix = PackageIdPrefix,
    )

  override val userId: StringInterningDomainInt[UserId] =
    new CoveringCacheBasedStringInterningDomain[UserId](
      to = UserId.assertFromString,
      from = identity,
      prefix = UserIdPrefix,
    )

  override val participantId: StringInterningDomainInt[ParticipantId] =
    new CoveringCacheBasedStringInterningDomain[ParticipantId](
      to = ParticipantId.assertFromString,
      from = identity,
      prefix = ParticipantIdPrefix,
    )

  override val choiceName: StringInterningDomainInt[ChoiceName] =
    new CoveringCacheBasedStringInterningDomain[ChoiceName](
      to = ChoiceName.assertFromString,
      from = identity,
      prefix = ChoicePrefix,
    )

  override val interfaceId: StringInterningDomainInt[Identifier] =
    new CoveringCacheBasedStringInterningDomain[Identifier](
      to = Identifier.assertFromString,
      from = _.toString,
      prefix = InterfacePrefix,
    )

  private def _interningBuilder: StringInternalizingBuilderInt = new StringInternalizingBuilderInt {
    val unknownRawStrings: mutable.HashSet[String] = mutable.HashSet.empty
    private val newRawStrings: mutable.HashSet[String] = mutable.HashSet.empty
    private val readyForLookup: AtomicBoolean = new AtomicBoolean(false)

    override def resolve(implicit
        traceContext: TraceContext
    ): Future[InternalIdLookup] = {
      assert(!readyForLookup.get())
      stringInterningReader
        .batchLookupInternalIds(unknownRawStrings)
        .map { resolved =>
          resolveUnknownRawStrings(resolved)
          this
        }
    }

    private def resolveUnknownRawStrings(rawStrings: Iterable[(String, Int)]): Unit = {
      assert(!readyForLookup.get())
      rawStrings.foreach { case (rawString, id) =>
        if (unknownRawStrings.contains(rawString)) {
          unknownRawStrings.remove(rawString).discard
          allDomains.foreach(_.resolvedRawString(id, rawString))
        }
      }
      newRawStrings.addAll(unknownRawStrings)
      unknownRawStrings.clear()
    }

    override def internNewRawStringsForIndexing(
        recentlyInternedNewRawStrings: scala.collection.Map[String, Int]
    ): (Iterable[(Int, String)], Int) = {
      assert(
        unknownRawStrings.isEmpty,
        "By the time internNewRawStrings is used, all unknownRawStrings should have been resolved.",
      )
      assert(!readyForLookup.get())
      val alreadyInterned = newRawStrings.iterator
        .flatMap(rawString => recentlyInternedNewRawStrings.get(rawString).map(_ -> rawString))
        .toVector
      alreadyInterned.foreach { case (id, rawString) =>
        newRawStrings.remove(rawString).discard
        allDomains.foreach(_.resolvedRawString(id, rawString))
      }
      globalLock.exclusive {
        val result = newRawStrings.iterator.map { rawString =>
          if (lastId == Int.MaxValue)
            throw new ArithmeticException(
              s"String interning overflow: too many strings interned. Last id = $lastId"
            )
          lastId += 1
          allDomains.foreach(_.resolvedRawString(lastId, rawString))
          lastId -> rawString
        }.toVector -> lastId
        // only switching here as resolvedRawString assumes not ready for lookup
        readyForLookup.set(true)
        result
      }
    }

    override val templateId: StringInternalizingBuilderDomainInt[NameTypeConRef] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.templateId,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val packageId: StringInternalizingBuilderDomainInt[PackageId] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.packageId,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val party: StringInternalizingBuilderDomainInt[Party] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.party,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val synchronizerId: StringInternalizingBuilderDomainInt[SynchronizerId] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.synchronizerId,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val userId: StringInternalizingBuilderDomainInt[UserId] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.userId,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val participantId: StringInternalizingBuilderDomainInt[ParticipantId] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.participantId,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val choiceName: StringInternalizingBuilderDomainInt[ChoiceName] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.choiceName,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )

    override val interfaceId: StringInternalizingBuilderDomainInt[Identifier] =
      new CoveringCacheBasedStringInternalizingBuilderDomain(
        domain = StringInterningImpl.this.interfaceId,
        newRawStrings = newRawStrings,
        readyForLookup = () => readyForLookup.get(),
      )
  }

  private def _externingBuilder: StringExternalizingBuilderInt = new StringExternalizingBuilderInt {
    val unknownIds: mutable.HashSet[Int] = mutable.HashSet.empty
    private val readyForLookup: AtomicBoolean = new AtomicBoolean(false)

    override def resolve(implicit
        traceContext: TraceContext
    ): Future[ExternalStringLookup] = {
      assert(!readyForLookup.get())
      stringInterningReader
        .batchLookupExternalStrings(unknownIds)
        .map(resolveAllUnknownIds)
        .map(_ => this)
    }

    private def resolveAllUnknownIds(rawStrings: Iterable[(Int, String)]): Unit = {
      assert(!readyForLookup.get())
      rawStrings.foreach { case (id, rawString) =>
        if (unknownIds.contains(id)) {
          unknownIds.remove(id).discard
          allDomains.foreach(_.resolvedRawString(id, rawString))
        }
      }
      assert(unknownIds.isEmpty)
      readyForLookup.set(true)
    }

    override val templateId: StringExternalizingBuilderDomainInt[NameTypeConRef] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[NameTypeConRef](
        domain = StringInterningImpl.this.templateId
      )

    override val packageId: StringExternalizingBuilderDomainInt[PackageId] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[PackageId](
        domain = StringInterningImpl.this.packageId
      )

    override val party: StringExternalizingBuilderDomainInt[Party] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[Party](
        domain = StringInterningImpl.this.party
      )

    override val synchronizerId: StringExternalizingBuilderDomainInt[SynchronizerId] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[SynchronizerId](
        domain = StringInterningImpl.this.synchronizerId
      )

    override val userId: StringExternalizingBuilderDomainInt[UserId] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[UserId](
        domain = StringInterningImpl.this.userId
      )

    override val participantId: StringExternalizingBuilderDomainInt[ParticipantId] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[ParticipantId](
        domain = StringInterningImpl.this.participantId
      )

    override val choiceName: StringExternalizingBuilderDomainInt[ChoiceName] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[ChoiceName](
        domain = StringInterningImpl.this.choiceName
      )

    override val interfaceId: StringExternalizingBuilderDomainInt[Identifier] =
      new CoveringCacheBasedStringExternalizingBuilderDomain[Identifier](
        domain = StringInterningImpl.this.interfaceId
      )
  }

  private def load[T](
      domain: CommonStringInterningDomainInt[T],
      rangeFromInclusiveId: Int,
      rangeToInclusiveId: Int,
  )(implicit traceContext: TraceContext): Future[Unit] = if (domain.initializationRequired) {
    logger.info(s"Batch loading domain ${domain.prefix}...")
    Source
      .unfoldAsync(domain.prefix) { fromExclusive =>
        val start = System.nanoTime()
        stringInterningReader
          .lastExternalStringInRange(
            prefix = domain.prefix,
            fromExclusive = fromExclusive,
            limit = config.initializationMaxBatchSize.unwrap,
          )
          .map { result =>
            logger.debug(
              s"Load next ${config.initializationMaxBatchSize.unwrap} bound took ${(System
                  .nanoTime() - start) / 1_000_000}ms"
            )
            result
          }
          .map(_.map(lastString => lastString -> (fromExclusive -> lastString)))
      }
      .mapAsync(config.initializationParallelism.unwrap) { case (fromExclusive, toInclusive) =>
        val start = System.nanoTime()
        stringInterningReader
          .loadStringInterningEntriesRange(
            fromExclusive = fromExclusive,
            toInclusive = toInclusive,
          )
          .map { result =>
            logger.debug(
              s"Load next ${result.size} batch took ${(System.nanoTime() - start) / 1_000_000}ms"
            )
            result
          }
          .map(_.foreach { case (id, stringWithPrefix) =>
            if (id >= rangeFromInclusiveId && id <= rangeToInclusiveId) {
              domain.addPrefixed(id, stringWithPrefix)
            }
          })
      }
      .run()
      .map { _ =>
        logger.info(
          s"Batch loading domain ${domain.prefix} finished."
        )
        ()
      }
  } else {
    logger.info(
      s"Skipping initialization for domain ${domain.prefix}..."
    )
    Future.unit
  }

  override def update(
      lastStringInterningId: Option[Int]
  )(implicit traceContext: TraceContext): Future[Unit] =
    globalLock
      .exclusive {
        val currentLastId = lastId
        val newLastId = lastStringInterningId.getOrElse(0)
        lastId = newLastId
        if (newLastId <= currentLastId) {
          if (newLastId < currentLastId) allDomains.foreach(_.resetTo(newLastId))
          None
        } else {
          val rangeFromInclusiveId = currentLastId + 1
          val rangeToInclusiveId = newLastId
          Some(rangeFromInclusiveId -> rangeToInclusiveId)
        }
      }
      .map { case (rangeFromInclusiveId, rangeToInclusiveId) =>
        val rangeSize = rangeToInclusiveId - rangeFromInclusiveId + 1
        val rangeLog =
          s"Range [$rangeFromInclusiveId, $rangeToInclusiveId] size: $rangeSize threshold: ${config.batchLoadingThreshold.unwrap}"
        if (rangeSize > config.batchLoadingThreshold.unwrap) {
          logger.info(s"$rangeLog, batch initialization of string interning caches...")
          allDomains.foldLeft(Future.unit) { case (f, domain) =>
            f.flatMap(_ =>
              load(
                domain = domain,
                rangeFromInclusiveId = rangeFromInclusiveId,
                rangeToInclusiveId = rangeToInclusiveId,
              )
            )
          }
        } else {
          logger.info(s"$rangeLog, populating string interning caches without batching...")
          val start = System.nanoTime()
          stringInterningReader
            .loadStringInterningEntries(
              fromIdExclusive = rangeFromInclusiveId - 1,
              untilIdInclusive = rangeToInclusiveId,
            )
            .map { result =>
              logger.debug(
                s"Loaded total range ($rangeSize) took ${(System.nanoTime() - start) / 1_000_000}ms"
              )
              result
            }
            .map(_.foreach(addPrefixed))
        }
      }
      .getOrElse(Future.unit)

  private val addPrefixed: ((Int, String)) => Unit = { case (id, prefixed) =>
    allDomains.foreach(_.addPrefixed(id, prefixed))
  }

  override def internalizingBuilderForIndexing: StringInternalizingBuilderForIndexing =
    _interningBuilder

  override def externalize(
      providers: Iterable[StringExternalizingProvider]
  )(implicit traceContext: TraceContext): Future[ExternalStringLookup] =
    Future {
      val builder = _externingBuilder
      providers.foreach(_.provideIds(builder))
      builder
    }.flatMap(_.resolve)

  override def internalize(
      providers: Iterable[StringInternalizingProvider]
  )(implicit traceContext: TraceContext): Future[InternalIdLookup] =
    Future {
      val builder = _interningBuilder
      providers.foreach(_.provideStrings(builder))
      builder
    }.flatMap(_.resolve)

}

object StringInterningImpl {
  val TemplatePrefix = "t|"
  val PartyPrefix = "p|"
  val SynchronizerIdPrefix = "d|"
  val PackageIdPrefix = "i|"
  val UserIdPrefix = "u|"
  val ParticipantIdPrefix = "n|"
  val ChoicePrefix = "c|"
  val InterfacePrefix = "f|"
}
