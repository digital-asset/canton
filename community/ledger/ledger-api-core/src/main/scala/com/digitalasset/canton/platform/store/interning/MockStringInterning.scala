// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  Identifier,
  NameTypeConRef,
  PackageId,
  ParticipantId,
  Party,
  UserId,
}
import com.google.common.annotations.VisibleForTesting

import scala.concurrent.Future

/** This StringInterning implementation is interning in a transparent way everything it sees. This
  * is only for test purposes.
  */
@SuppressWarnings(Array("org.wartremover.warts.OptionPartial", "org.wartremover.warts.Var"))
@VisibleForTesting
class MockStringInterning extends UpdatingStringInterning {
  @volatile private var idToString: Map[Int, String] = Map.empty
  @volatile private var stringToId: Map[String, Int] = Map.empty
  @volatile private var autoIntern: Boolean = true
  @volatile private var lastId: Int = 0
  private val lock = new Mutex()

  private val rawStringInterning: StringInterningAccessor[String] =
    new StringInterningAccessor[String] {
      override def internalize(t: String): Int = tryInternalize(t).get

      override def tryInternalize(t: String): Option[Int] = lock.exclusive {
        stringToId.get(t) match {
          case Some(id) => Some(id)
          case None if autoIntern =>
            lastId += 1
            idToString = idToString + (lastId -> t)
            stringToId = stringToId + (t -> lastId)
            Some(lastId)
          case None => None
        }
      }

      override def externalize(id: Int): String = tryExternalize(id).get

      override def tryExternalize(id: Int): Option[String] = idToString.get(id)

    }

  override val templateId: StringInterningDomain[Ref.NameTypeConRef] =
    new MockDomain(Ref.NameTypeConRef.assertFromString, _.toString)

  override val packageId: StringInterningDomain[Ref.PackageId] =
    new MockDomain(Ref.PackageId.assertFromString, _.toString)

  override def party: StringInterningDomain[Party] =
    new MockDomain(Party.assertFromString, _.toString)

  override val synchronizerId: StringInterningDomain[SynchronizerId] =
    new MockDomain(SynchronizerId.tryFromString, _.toProtoPrimitive)

  override val userId: StringInterningDomain[Ref.UserId] =
    new MockDomain(Ref.UserId.assertFromString, _.toString)

  override val participantId: StringInterningDomain[Ref.ParticipantId] =
    new MockDomain(Ref.ParticipantId.assertFromString, _.toString)

  override val choiceName: StringInterningDomain[Ref.ChoiceName] =
    new MockDomain(Ref.ChoiceName.assertFromString, _.toString)

  override val interfaceId: StringInterningDomain[Ref.Identifier] =
    new MockDomain(Ref.Identifier.assertFromString, _.toString)

  private class MockDomain[T](
      val to: String => T,
      val from: T => String,
  ) extends StringInterningDomain[T]
      with CachedStringInterningDomain[T] {
    override val unsafe: StringInterningAccessor[String] = rawStringInterning
    override def internalize(t: T): Int = unsafe.internalize(from(t))
    override def externalize(id: Int): T = to(unsafe.externalize(id))
    override def tryInternalize(t: T): Option[Int] = unsafe.tryInternalize(from(t))
    override def tryExternalize(id: Int): Option[T] = unsafe.tryExternalize(id).map(to)
  }

  private implicit class DomainDecorator[T](domain: StringInterningDomain[T]) {
    def internalizingBuilder: StringInternalizingBuilderDomainForIndexing[T] =
      new StringInternalizingBuilderDomainForIndexing[T] {
        override def add(t: T): Unit = domain.internalize(t).discard
        override def lookup(t: T): Int = domain.internalize(t)
      }

    def externalizingBuilder: StringExternalizingBuilderDomainInt[T] =
      new StringExternalizingBuilderDomainInt[T] {
        override def add(id: Int): Unit = ()
        override def lookup(id: Int): T = domain.externalize(id)
        override def resolvedRawString(id: Int, rawString: String): Unit = ()
      }
  }

  override val internalizingBuilderForIndexing: StringInternalizingBuilderForIndexing =
    new StringInternalizingBuilderForIndexing {
      override def templateId: StringInternalizingBuilderDomainForIndexing[NameTypeConRef] =
        MockStringInterning.this.templateId.internalizingBuilder
      override def packageId: StringInternalizingBuilderDomainForIndexing[PackageId] =
        MockStringInterning.this.packageId.internalizingBuilder
      override def party: StringInternalizingBuilderDomainForIndexing[Party] =
        MockStringInterning.this.party.internalizingBuilder
      override def synchronizerId: StringInternalizingBuilderDomainForIndexing[SynchronizerId] =
        MockStringInterning.this.synchronizerId.internalizingBuilder
      override def userId: StringInternalizingBuilderDomainForIndexing[UserId] =
        MockStringInterning.this.userId.internalizingBuilder
      override def participantId: StringInternalizingBuilderDomainForIndexing[ParticipantId] =
        MockStringInterning.this.participantId.internalizingBuilder
      override def choiceName: StringInternalizingBuilderDomainForIndexing[ChoiceName] =
        MockStringInterning.this.choiceName.internalizingBuilder
      override def interfaceId: StringInternalizingBuilderDomainForIndexing[Identifier] =
        MockStringInterning.this.interfaceId.internalizingBuilder

      override def resolve(implicit
          traceContext: TraceContext
      ): Future[InternalIdLookup] =
        throw new UnsupportedOperationException()

      override def internNewRawStringsForIndexing(
          recentlyInternedNewRawStrings: collection.Map[String, Int]
      ): (Iterable[(Int, String)], Int) =
        throw new UnsupportedOperationException()
    }

  private val internalizingBuilder = internalizingBuilderForIndexing

  private val externalizingBuilder = new StringExternalizingBuilderInt {
    override def templateId: StringExternalizingBuilderDomainInt[NameTypeConRef] =
      MockStringInterning.this.templateId.externalizingBuilder
    override def packageId: StringExternalizingBuilderDomainInt[PackageId] =
      MockStringInterning.this.packageId.externalizingBuilder
    override def party: StringExternalizingBuilderDomainInt[Party] =
      MockStringInterning.this.party.externalizingBuilder
    override def synchronizerId: StringExternalizingBuilderDomainInt[SynchronizerId] =
      MockStringInterning.this.synchronizerId.externalizingBuilder
    override def userId: StringExternalizingBuilderDomainInt[UserId] =
      MockStringInterning.this.userId.externalizingBuilder
    override def participantId: StringExternalizingBuilderDomainInt[ParticipantId] =
      MockStringInterning.this.participantId.externalizingBuilder
    override def choiceName: StringExternalizingBuilderDomainInt[ChoiceName] =
      MockStringInterning.this.choiceName.externalizingBuilder
    override def interfaceId: StringExternalizingBuilderDomainInt[Identifier] =
      MockStringInterning.this.interfaceId.externalizingBuilder

    override def resolve(implicit
        traceContext: TraceContext
    ): Future[ExternalStringLookup] = Future.successful(this)
  }

  override def update(lastStringInterningId: Option[Int])(implicit
      traceContext: TraceContext
  ): Future[Unit] =
    Future.unit

  private[store] def reset(): Unit = lock.exclusive {
    idToString = Map.empty
    stringToId = Map.empty
    autoIntern = true
    lastId = 0
  }

  private[store] def setAutoIntern(newAutoIntern: Boolean): Unit = lock.exclusive {
    autoIntern = newAutoIntern
  }

  override def externalize(
      providers: Iterable[StringExternalizingProvider]
  )(implicit traceContext: TraceContext): Future[ExternalStringLookup] =
    externalizingBuilder.resolve

  override def internalize(
      providers: Iterable[StringInternalizingProvider]
  )(implicit traceContext: TraceContext): Future[InternalIdLookup] =
    internalizingBuilder.resolve
}
