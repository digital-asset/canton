// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.version

import cats.Id
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.util.LoggerUtil
import com.google.protobuf.ByteString
import org.reflections.Reflections
import org.scalacheck.Arbitrary
import org.scalatest.Assertion
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.lang.reflect.Modifier
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.reflect.{ClassTag, classTag}
import scala.util.chaining.scalaUtilChainingOps

import SerializationDeserializationTestHelpers.*

trait SerializationDeserializationTestHelpers extends BaseTest with ScalaCheckPropertyChecks {

  /** Configures the herein contained `forAll` method behaviour for the
    * serialization/deserialization tests explicitly.
    *
    * The `minSuccessful` parameter affects how many test data samples will be generated and tested
    * per test case. Consequently, it determines how long a test case such as `test(AcsCommitment,
    * version)` will take, for example.
    */
  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 10)

  // Classes for which we ran the (de)serialization tests
  // Populated by the methods `testVersioned` and friends
  lazy val testedClasses: scala.collection.mutable.Set[String] = mutable.Set.empty

  /** Deserialization-only companions which were tested with the trait class of and the names of the
    * concrete subclasses tested through it. Populated by `testDeserializationOnly`.
    */
  lazy val testedDeserializationOnlyTraitCompanions
      : mutable.Map[String, (Class[?], mutable.Set[String])] = mutable.Map.empty

  /** We use 10 seconds default for `warnWhenTestRunsLongerThan` to have a very generous buffer to
    * prevent test flakiness. On CI, tests should normally finish within 1 to 3 seconds.
    */
  private val maxDurationWarning: Duration = 20.seconds

  /** Test for classes extending `HasVersionedWrapper` (protocol version passed to the serialization
    * method), without context for deserialization.
    */
  protected def testVersioned[T <: HasVersionedWrapper[?]](
      companion: HasVersionedMessageCompanion[T],
      protocolVersion: ProtocolVersion,
      defaults: List[DefaultValueUntilExclusive[T]] = Nil,
  )(implicit arb: Arbitrary[T]): Assertion =
    testVersionedCommon[Id, T](
      companion,
      protocolVersion,
      companion.fromTrustedByteString,
      defaults,
    )(
      arb,
      identity,
    )

  /** Test for classes extending `HasVersionedWrapperE` (protocol version passed to the
    * serialization method, which can fail), without context for deserialization. Serialization must
    * succeed for the given protocol version.
    */
  protected def testVersionedE[T <: HasVersionedWrapperE[?]](
      companion: HasVersionedMessageCompanionE[T],
      protocolVersion: ProtocolVersion,
  )(implicit
      arb: Arbitrary[T],
      getByteStringValue: Either[String, ByteString] => ByteString,
  ): Assertion =
    testVersionedCommon(companion, protocolVersion, companion.fromTrustedByteString, Nil)

  protected def testVersionedJson[T <: HasVersionedJsonWrapper[?]](
      companion: HasVersionedJsonMessageCompanion[T],
      protocolVersion: ProtocolVersion,
  )(implicit
      arb: Arbitrary[T]
  ): Assertion =
    testVersionedCommonJson(companion, protocolVersion, companion.fromTrustedJsonString, Nil)

  /** Test for classes extending `HasProtocolVersionedWrapper` (protocol version embedded in the
    * instance).
    */
  protected def test[
      F[_],
      T <: HasProtocolVersionedWrapperF[F, T],
      DeserializedValueClass <: HasRepresentativeProtocolVersion,
  ](
      companion: BaseVersioningCompanionF[F, T, Unit, DeserializedValueClass, Unit],
      protocolVersion: ProtocolVersion,
      warnWhenTestRunsLongerThan: Duration = maxDurationWarning,
  )(implicit arb: Arbitrary[T], getByteStringValue: F[ByteString] => ByteString): Assertion =
    testProtocolVersionedCommon(
      companion = companion,
      deserializer = companion.fromByteString(protocolVersion, ()),
      warnWhenTestRunsLongerThan = warnWhenTestRunsLongerThan,
    )

  protected def testContext[F[
      _
  ], T <: HasProtocolVersionedWrapperF[F, T], DeserializedValueClass <: HasRepresentativeProtocolVersion, Context, Dependency](
      companion: BaseVersioningCompanionF[F, T, Context, DeserializedValueClass, Dependency],
      context: Context,
      protocolVersion: ProtocolVersion,
      warnWhenTestRunsLongerThan: Duration = maxDurationWarning,
  )(implicit arb: Arbitrary[T], getByteStringValue: F[ByteString] => ByteString): Assertion =
    testProtocolVersionedCommon(
      companion,
      companion.fromByteString(protocolVersion, context),
      warnWhenTestRunsLongerThan,
    )

  /** Tests deserialization-only companions of a trait `T`.
    *
    * Such companions dispatch deserialization to the concrete subclass companions and throw an
    * [[java.lang.IllegalStateException]] when used for serialization.
    *
    * For all instances of the concrete subclass `S` the following checks are performed:
    *   - serializing with the subclass and deserializing with the trait companion yields the same
    *     instance (of the same class and representative protocol version);
    *   - every serializer of the trait companion's versioning table throws an exception.
    *
    * @tparam F
    *   Effect of the serialization (for example `Either[String, *]` or no effect (Id))
    * @tparam T
    *   Trait whose companion is deserialization-only (dispatches to the subclass companions)
    * @tparam S
    *   Concrete subclass of `T` under test, serialized via its own companion
    * @tparam Context
    *   Context required by the trait companion for deserialization
    */
  protected def testDeserializationOnly[
      F[_],
      T <: HasRepresentativeProtocolVersion: ClassTag,
      S <: T & HasProtocolVersionedWrapperF[F, S]: ClassTag,
      Context,
  ](
      traitCompanion: BaseVersioningCompanionF[F, T, Context, T, ?],
      context: Context,
      protocolVersion: ProtocolVersion,
  )(implicit arb: Arbitrary[S], getByteStringValue: F[ByteString] => ByteString): Assertion = {
    val companionClassName = traitCompanion.getClass.getName
    val subclass = classTag[S].runtimeClass
    testedClasses.add(companionClassName)
    testedDeserializationOnlyTraitCompanions
      .getOrElseUpdate(companionClassName, (classTag[T].runtimeClass, mutable.Set.empty))
      .pipe { case (_, subclasses) => subclasses.add(subclass.getName) }

    forAll { (originalInstance: S) =>
      val concreteClass = s"${subclass.getSimpleName}"

      val byteString =
        clue(s"Serializing $concreteClass")(getByteStringValue(originalInstance.toByteString))

      val deserializedInstance =
        clue(s"Deserializing $concreteClass via ${traitCompanion.name}")(
          traitCompanion.fromByteString(protocolVersion, context)(byteString).value
        )

      withClue(
        s"Comparing original and deserialized instances of $concreteClass for pv=$protocolVersion"
      ) {
        deserializedInstance.getClass shouldBe subclass
        deserializedInstance shouldBe originalInstance
        deserializedInstance.representativeProtocolVersion shouldBe
          originalInstance.representativeProtocolVersion
      }

      traitCompanion.versioningTable.converters.foreach { case (protoVersion, codec) =>
        val exception = clue(
          s"Serializing $concreteClass via ${traitCompanion.name} to proto version $protoVersion"
        ) {
          the[IllegalStateException] thrownBy getByteStringValue(codec.serializer(originalInstance))
        }
        exception.getMessage should include("cannot serialize")
      }
      succeed
    }
  }

  /*
    Shared test code for classes extending `HasVersionedWrapperF` (protocol version passed to the serialization method),
    with/without context for deserialization.
   */
  private def testVersionedCommon[F[_], T <: HasVersionedWrapperF[F, ?]](
      companion: HasVersionedMessageCompanionCommonF[F, T],
      protocolVersion: ProtocolVersion,
      deserializer: ByteString => ParsingResult[T],
      defaults: List[DefaultValueUntilExclusive[T]],
  )(implicit arb: Arbitrary[T], getByteStringValue: F[ByteString] => ByteString): Assertion =
    testVersionedCommonGeneric(companion, protocolVersion, deserializer, defaults)(
      arb,
      getByteStringValue,
      (instance, version) => instance.toByteString(version),
    )

  /*
    Shared test code for classes extending `HasVersionedJsonWrapperF` (protocol version passed to the serialization method),
    with/without context for deserialization.
   */
  private def testVersionedCommonJson[F[_], T <: HasVersionedJsonWrapperF[F, ?]](
      companion: HasVersionedMessageCompanionCommonF[F, T],
      protocolVersion: ProtocolVersion,
      deserializer: String => ParsingResult[T],
      defaults: List[DefaultValueUntilExclusive[T]],
  )(implicit arb: Arbitrary[T], getJsonStringValue: F[String] => String): Assertion =
    testVersionedCommonGeneric(companion, protocolVersion, deserializer, defaults)(
      arb,
      getJsonStringValue,
      (instance, version) => instance.toJsonString(version),
    )

  /** Shared logic for `testVersionedCommon` and `testVersionedCommonJson`.
    * @tparam F
    *   Type of the effect (for example `Either[String, *]` or no effect (identity))
    * @tparam T
    *   Type of the object being serialized/deserialized
    * @tparam S
    *   Type of the serialized value
    */
  private def testVersionedCommonGeneric[F[_], T, S](
      companion: HasVersionedMessageCompanionCommonF[F, T],
      protocolVersion: ProtocolVersion,
      deserializer: S => ParsingResult[T],
      defaults: List[DefaultValueUntilExclusive[T]],
  )(implicit
      arb: Arbitrary[T],
      extractSerialized: F[S] => S,
      getSerializedValue: (T, ProtocolVersion) => F[S],
  ): Assertion = {
    val className = companion.getClass.getName
    testedClasses.add(className)

    forAll { (instance: T) =>
      val serialized1 = clue(s"Serializing ${companion.name} for pv=$protocolVersion")(
        extractSerialized(getSerializedValue(instance, protocolVersion))
      )

      val deserializedInstance = clue(s"Deserializing serialized ${companion.name}")(
        deserializer(serialized1).value
      )

      val updatedInstance = defaults.foldLeft(instance) {
        case (instance, DefaultValueUntilExclusive(transformer, untilExclusive)) =>
          if (protocolVersion < untilExclusive) transformer(instance) else instance
      }

      val serialized2 = extractSerialized(getSerializedValue(instance, protocolVersion))

      withClue(
        s"Comparing ${companion.name} with (de)serialization done for pv=$protocolVersion"
      ) {
        updatedInstance shouldBe deserializedInstance
      }

      withClue(
        s"Comparing serialized results for ${companion.name} with (de)serialization done for pv=$protocolVersion"
      ) {
        serialized2 shouldBe serialized1
      }
    }
  }

  /*
     Shared test code for classes extending `HasProtocolVersionedWrapperF` (protocol version embedded in the instance),
     with/without context for deserialization.
   */
  protected def testProtocolVersionedCommon[
      F[_],
      T <: HasProtocolVersionedWrapperF[F, T],
      DeserializedValueClass <: HasRepresentativeProtocolVersion,
  ](
      companion: BaseVersioningCompanionF[F, T, ?, DeserializedValueClass, ?],
      deserializer: ByteString => ParsingResult[DeserializedValueClass],
      warnWhenTestRunsLongerThan: Duration = maxDurationWarning,
  )(implicit arb: Arbitrary[T], getByteStringValue: F[ByteString] => ByteString): Assertion = {
    val className = companion.getClass.getName
    testedClasses.add(className)

    val start = System.nanoTime()
    val result = forAll { (instance: T) =>
      val byteString1 =
        clue(s"Serializing instance of ${companion.name}")(instance.toByteString)

      val deserializedInstance =
        clue(s"Deserializing serialized ${companion.name}")(deserializer(byteString1).value)

      withClue(
        s"Comparing ${companion.name} with representative ${instance.representativeProtocolVersion}"
      ) {
        instance shouldBe deserializedInstance
        instance.representativeProtocolVersion shouldBe deserializedInstance.representativeProtocolVersion
      }

      val byteString2 = deserializedInstance.asInstanceOf[T].toByteString

      withClue(
        s"Comparing bytestrings for ${companion.name} with (de)serialization done with representative ${instance.representativeProtocolVersion}"
      ) {
        byteString2 shouldBe byteString1
      }
    }

    val elapsed = Duration.fromNanos(System.nanoTime() - start)

    if (elapsed > warnWhenTestRunsLongerThan)
      logger.warn(
        s"Test for $className took ${LoggerUtil.roundDurationForHumans(elapsed)} to run, instead of the allotted $warnWhenTestRunsLongerThan.\n" +
          "Likely causes: Generating unbounded lists, getting a quadratic size from combining bounded, nested lists, ..."
      )
    result
  }

  protected def findBaseVersioningCompanionSubClasses(): Seq[Class[?]] =
    findSubClassesOf(classOf[BaseVersioningCompanion[?, ?, ?, ?]])

  protected def findHasVersionedMessageCompanionCommonSubclasses(): Seq[Class[?]] =
    findSubClassesOf(
      classOf[HasVersionedMessageCompanionCommon[?]]
    )
}

object SerializationDeserializationTestHelpers {
  final case class DefaultValueUntilExclusive[ValueClass](
      transformer: ValueClass => ValueClass,
      untilExclusive: ProtocolVersion,
  )

  /* Find all subclasses of `parent` com.digitalasset.canton */
  def findSubClassesOf[T](parent: Class[T]): Seq[Class[? <: T]] = {
    val reflections = new Reflections("com.digitalasset.canton")

    val classes: Seq[Class[? <: T]] =
      reflections.getSubTypesOf(parent).asScala.toSeq

    // Exclude abstract classes as they cannot be true companion objects, but rather just helper traits
    def isAbstract(c: Class[?]): Boolean = Modifier.isAbstract(c.getModifiers)
    // Exclude anonymous companion objects as they should only appear in tests
    def isAnonymous(c: Class[?]): Boolean = c.isAnonymousClass

    classes.filterNot(c => isAbstract(c) || isAnonymous(c))
  }
}

/** Marker trait for companion objects of [[HasProtocolVersionedWrapper]] classes that we don't need
  * to check serialization/deserialization for. Since this trait is defined in the test scope, it
  * cannot be used for classes in production code.
  */
trait IgnoreInSerializationTestExhaustivenessCheck
