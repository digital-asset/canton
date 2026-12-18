// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.version

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functor.*
import com.digitalasset.canton.Errors.raiseCannotSerialize
import com.digitalasset.canton.ProtoDeserializationError.{OtherError, UnknownProtoVersion}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.transaction.TopologyTransaction
import com.digitalasset.canton.{ProtoDeserializationError, checked}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}

import scala.collection.immutable
import scala.collection.immutable.SortedMap
import scala.math.Ordered.orderingToOrdered

// In the versioning framework, such calls are legitimate
@SuppressWarnings(Array("com.digitalasset.canton.NoLiftedRepresentativeProtocolVersion"))
final case class SupportedProtoVersions[F[
    _
], ValueClass, Context, DeserializedValueClass, Comp, Dependency] private (
    // Sorted with descending order
    converters: NonEmpty[immutable.SortedMap[
      ProtoVersion,
      ProtoCodec[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency],
    ]],
    name: String,
) {

  type Codec = ProtoCodec[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency]

  val (higherProtoVersion, higherConverter) = converters.head1

  type Deserializer =
    (
        ProtocolVersionValidation,
        Context,
        OriginalByteString,
        DataByteString,
    ) => ParsingResult[DeserializedValueClass]

  def converterFor(
      protocolVersion: ProtocolVersion
  ): Codec =
    converters
      .collectFirst {
        case (_, converter) if protocolVersion >= converter.fromInclusive.representative =>
          converter
      }
      .getOrElse(raiseCannotSerialize(name, protocolVersion))

  def deserializerFor(
      protoVersion: ProtoVersion
  ): ParsingResult[Deserializer] =
    converters.get(protoVersion).map(_.deserializer) match {
      case Some(deserializer) => deserializer.asRight

      case None =>
        /*
          We want to fail here. However, we have on MainNet a topology transaction with protobuf version 29.
          Hence, for topology transactions, we make an exception.
         */

        // Converters are sorted in descending order, so the lowest supported version is the last one
        val (lowestSupportedProtoVersion, lowestProtoCodec) = converters.last1

        if (name === TopologyTransaction.name && protoVersion < lowestSupportedProtoVersion)
          lowestProtoCodec.deserializer.asRight
        else
          OtherError(
            s"Unable to find deserializer for version $protoVersion and message $name. This indicates that the node is trying to parse a message with a proto version that is not supported anymore."
          ).asLeft
    }

  def protoVersionFor(
      protocolVersion: RepresentativeProtocolVersion[Comp]
  ): Either[String, ProtoVersion] = converters
    .collectFirst {
      case (protoVersion, converter) if protocolVersion >= converter.fromInclusive =>
        protoVersion
    }
    .toRight(s"Unable to find proto version for $name for protocol version $protocolVersion")

  def converterFor(
      protocolVersion: RepresentativeProtocolVersion[Comp]
  ): ParsingResult[Codec] = converters
    .collectFirst {
      case (_, converter) if protocolVersion >= converter.fromInclusive =>
        converter
    }
    .toRight(
      ProtoDeserializationError.OtherError(
        s"Unable to find code for representative protocol version $protocolVersion"
      )
    )

  def protocolVersionRepresentativeFor(
      protoVersion: ProtoVersion
  ): ParsingResult[RepresentativeProtocolVersion[Comp]] =
    table.get(protoVersion).toRight(UnknownProtoVersion(protoVersion, name))

  def protocolVersionRepresentativeFor(
      protocolVersion: ProtocolVersion
  ): RepresentativeProtocolVersion[Comp] = converterFor(
    protocolVersion
  ).fromInclusive

  lazy val table: Map[ProtoVersion, RepresentativeProtocolVersion[Comp]] =
    converters.forgetNE.fmap(_.fromInclusive)
}

// In the versioning framework, such calls are legitimate
@SuppressWarnings(Array("com.digitalasset.canton.NoLiftedRepresentativeProtocolVersion"))
object SupportedProtoVersions {

  def apply[F[_], ValueClass, Context, DeserializedValueClass, Comp, Dependency](name: String)(
      head: (
          ProtoVersion,
          ProtoCodec[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency],
      ),
      tail: (
          ProtoVersion,
          ProtoCodec[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency],
      )*
  ): SupportedProtoVersions[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency] =
    SupportedProtoVersions.fromNonEmpty(name)(NonEmpty.mk(Seq, head, tail*))

  /*
   Throws an error if a protocol version or a protobuf version is used twice.
   This indicates an error in the converters list:
   - Each protobuf version should appear only once.
   - Each protobuf version should use a different minimum protocol version.
   */
  private def ensureNoDuplicates[F[_]](
      converters: NonEmpty[Seq[(ProtoVersion, ProtoCodec[F, ?, ?, ?, ?, ?])]],
      name: String,
  ): Unit = {

    val versions: Seq[(ProtoVersion, ProtocolVersion)] = converters.forgetNE.map {
      case (protoVersion, codec) =>
        (protoVersion, codec.fromInclusive.representative)
    }

    def getDuplicates[T](
        proj: ((ProtoVersion, ProtocolVersion)) => T
    ): Option[NonEmpty[List[T]]] = {
      val duplicates = versions
        .groupBy(proj)
        .toList
        .collect {
          case (_, groupedVersions) if groupedVersions.lengthCompare(1) > 0 =>
            groupedVersions.map(proj)
        }
        .flatten

      NonEmpty.from(duplicates)
    }

    val duplicatedProtoVersion = getDuplicates(_._1)
    val duplicatedProtocolVersion = getDuplicates(_._2)

    duplicatedProtoVersion.foreach { duplicates =>
      throw new IllegalArgumentException(
        s"Some protobuf versions appear several times in `$name`: $duplicates"
      )
    }.discard

    duplicatedProtocolVersion.foreach { duplicates =>
      throw new IllegalArgumentException(
        s"Some protocol versions appear several times in `$name`: $duplicates"
      )
    }.discard
  }

  private[version] def fromNonEmpty[F[
      _
  ], ValueClass, Context, DeserializedValueClass, Comp, Dependency](
      name: String,
      expectedMinimumPv: ProtocolVersion = ProtocolVersion.minimum,
  )(
      converters: NonEmpty[Seq[
        (
            ProtoVersion,
            ProtoCodec[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency],
        )
      ]]
  ): SupportedProtoVersions[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency] = {
    ensureNoDuplicates(converters, name)

    val sortedConverters: NonEmpty[SortedMap[
      ProtoVersion,
      ProtoCodec[F, ValueClass, Context, DeserializedValueClass, Comp, Dependency],
    ]] = checked(
      NonEmptyUtil.fromUnsafe(
        immutable.SortedMap.from(converters)(implicitly[Ordering[ProtoVersion]].reverse)
      )
    )
    val (_, lowestCodec) = sortedConverters.last1

    // If you are hitting this require failing when your message doesn't exist in PV.minimum,
    // remember to specify that explicitly by adding to the SupportedProtoVersions:
    // ProtoVersion(-1) -> UnsupportedProtoCodec(ProtocolVersion.minimum),
    require(
      lowestCodec.fromInclusive.representative === expectedMinimumPv,
      s"ProtocolVersion corresponding to lowest proto version should be $expectedMinimumPv, found ${lowestCodec.fromInclusive}",
    )

    SupportedProtoVersions(sortedConverters, name)
  }
}
