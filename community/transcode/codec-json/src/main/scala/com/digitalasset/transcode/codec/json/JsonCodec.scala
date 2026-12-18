// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.codec.json

import com.digitalasset.transcode.schema.*
import com.digitalasset.transcode.schema.CodecVisitor.*
import com.digitalasset.transcode.{
  IncorrectVariantRepresentationException,
  MissingFieldsException,
  UnexpectedFieldsException,
}
import io.circe.{Json, JsonNumber}

import java.math.BigDecimal
import java.time.*
import java.time.format.DateTimeFormatter

/** Json Codec.
  *
  * @param encodeNumericAsString
  *   encode numeric as string (true) or as a json number (false). The latter might be useful for
  *   querying and mathematical operations.
  * @param encodeInt64AsString
  *   encode int64 as a string (true) or as a json number (false). The latter might be useful for
  *   querying and mathematical operations.
  * @param allowMissingFields
  *   allow missing fields in records or throw, Canton uses this for testing only
  * @param removeTrailingNonesInRecords
  *   if true, trailing nones are removed from the record values
  */
class JsonCodec(
    encodeNumericAsString: Boolean = true,
    encodeInt64AsString: Boolean = true,
    allowMissingFields: Boolean = false,
    removeTrailingNonesInRecords: Boolean = false,
) extends CodecVisitor[Json]:
  import JsonCodec.*

  override def record(fields: Seq[(FieldName, Type)]): Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      val obj = asObject(v)

      val missingFields = fields.collect {
        case (name, c) if !c.isOptional => name
      }.toSet -- obj.keys

      if !allowMissingFields && missingFields.nonEmpty then
        throw MissingFieldsException(missingFields)

      val unexpectedFields = obj.toIterable.collect {
        case (name, v) if !v.isNull => name
      }.toSet -- fields.map(_._1)

      if unexpectedFields.nonEmpty then throw new UnexpectedFieldsException(unexpectedFields)

      val values = fields.view.map((name, c) => c.toDynamicValue(obj(name).getOrElse(Json.Null)))
      if removeTrailingNonesInRecords then
        DynamicValue.Record(values.reverse.dropWhile(_.isEmpty).toSeq.reverse)
      else DynamicValue.Record(values)
    end toDynamicValue

    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      dv.checkRecordSize(fields.size)
      val iterator =
        if allowMissingFields then dv.recordIterator else dv.recordIteratorPadded(fields.size)
      val values = iterator.zip(fields).map { case (f, (name, c)) => name -> c.fromDynamicValue(f) }
      if removeTrailingNonesInRecords then
        Json.fromFields(values.toSeq.reverse.dropWhile((_, v) => v.isNull).reverse)
      else Json.fromFields(values.toSeq)
  end record

  override def variant(cases: Seq[(VariantConName, Type)]): Type = new Type:
    private val caseList = cases.map((name, codec) => name.variantConName -> codec).toArray
    private val caseMap = cases.zipWithIndex.map { case ((n, c), ix) =>
      n.variantConName -> (ix, c)
    }.toMap
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      (for
        obj <- v.asObject
        tag <- obj("tag")
        value <- obj("value")
      yield (tag, value)) match
        case Some((tag, value)) =>
          val tagName = asString(tag)
          val (ctorIx, valueCodec) = caseMap
            .getOrElse(
              tagName,
              throw new IncorrectVariantRepresentationException(
                s"Unexpected variant tag: $tagName"
              ),
            )
          DynamicValue.Variant(ctorIx, valueCodec.toDynamicValue(value))
        case _ =>
          throw new IncorrectVariantRepresentationException(
            s"Variant type json must have 'tag' and 'value' fields."
          )
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      val (ctorIx, value) = dv.variant
      val (ctorName, valueCodec) = caseList.getMaybe(ctorIx)
      Json.obj("tag" -> Json.fromString(ctorName), "value" -> valueCodec.fromDynamicValue(value))
  end variant

  override def enumeration(cases: Seq[EnumConName]): Type = new Type:
    private val caseList = cases.map(_.enumConName).toArray
    private val caseMap = cases.map(_.enumConName).zipWithIndex.toMap
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Enumeration(caseMap.getMaybe(asString(v)))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromString(caseList.getMaybe(dv.enumeration))
  end enumeration

  override def list(elem: Type): Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.List(asArray(v).view.map(elem.toDynamicValue))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromValues(dv.list.iterator.map(elem.fromDynamicValue).toSeq)
  end list

  override def optional(elem: Type): Type = new OptionalProcessor(elem)

  private class OptionalProcessor(elem: Type) extends Type {
    override def isOptional(using VarMap[Decoder[Json]]): Boolean = true

    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue = elem match
      case _: OptionalProcessor => toDynamicValueNested(v)
      case _ => toDynamicValueSimple(v)

    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      elem match
        case _: OptionalProcessor => fromDynamicValueNested(dv)
        case _ => fromDynamicValueSimple(dv)

    private def toDynamicValueSimple(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Optional(Option.unless(v.isNull)(elem.toDynamicValue(v)))

    private def fromDynamicValueSimple(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      dv.optional.fold(Json.Null)(v => elem.fromDynamicValue(v))

    private def toDynamicValueNested(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      val array = asArray(v)
      DynamicValue.Optional(
        if array.isEmpty then None else Some(toDynamicValueNext(elem)(array(0)))
      )

    private def fromDynamicValueNested(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      dv.optional.fold(Json.arr())(v => Json.arr(fromDynamicValueNext(elem)(v)))

    private def toDynamicValueNext(e: Type)(using VarMap[Decoder[Json]]) = e match
      case elem: OptionalProcessor => elem.toDynamicValueNested
      case elem => elem.toDynamicValue

    private def fromDynamicValueNext(e: Type)(using VarMap[Encoder[Json]]) = e match
      case elem: OptionalProcessor => elem.fromDynamicValueNested
      case elem => elem.fromDynamicValue
  }

  override def textMap(value: Type): Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.TextMap(asObject(v).toIterable.view.map((k, e) => k -> value.toDynamicValue(e)))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromFields(dv.textMap.iterator.map((k, v) => k -> value.fromDynamicValue(v)).toSeq)
  end textMap

  override def genMap(key: Type, value: Type): Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.GenMap(
        asArray(v).view.map { e =>
          val entry = asArray(e)
          key.toDynamicValue(entry(0)) -> value.toDynamicValue(entry(1))
        }
      )
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromValues(
        dv.genMap.iterator
          .map((k, v) => Json.arr(key.fromDynamicValue(k), value.fromDynamicValue(v)))
          .toSeq
      )
  end genMap

  override def unit: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Unit
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.obj()

  override def bool: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Bool(v.asBoolean.getOrElse(throw mismatch("boolean", v)))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromBoolean(dv.bool)

  override def text: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Text(asString(v))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromString(dv.text)

  override def int64: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Int64(
        if encodeInt64AsString then asString(v).toLong
        else asNumber(v).toLong.getOrElse(throw mismatch("int64", v))
      )
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      if encodeInt64AsString then Json.fromString(String.valueOf(dv.int64))
      else Json.fromLong(dv.int64)

  override def numeric(scale: Int): Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Numeric(
        if encodeNumericAsString then
          v.asString
            .orElse(v.asNumber.map(_.toString))
            .getOrElse(throw mismatch("string or number", v))
        else numericFromJsonNumber(v)
      )
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      if encodeNumericAsString then Json.fromString(dv.numeric)
      else numericAsJsonNumber(dv.numeric)

  override def party: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Party(asString(v))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromString(dv.party)

  override def timestamp: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      val time = DateTimeFormatter.ISO_DATE_TIME.parse(asString(v), ZonedDateTime.from)
      DynamicValue.Timestamp(time.toEpochSecond * 1_000_000 + time.getNano / 1_000)
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      val time = LocalDateTime
        .ofEpochSecond(dv.timestamp / 1_000_000, 0, ZoneOffset.UTC)
        .plusNanos(dv.timestamp % 1_000_000 * 1_000)
        .atZone(ZoneOffset.UTC)
      Json.fromString(DateTimeFormatter.ISO_DATE_TIME.format(time))

  override def date: Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.Date(
        DateTimeFormatter.ISO_LOCAL_DATE.parse(asString(v), LocalDate.from).toEpochDay.intValue
      )
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromString(
        DateTimeFormatter.ISO_LOCAL_DATE.format(LocalDate.ofEpochDay(dv.date.longValue))
      )

  override def contractId(template: Type): Type = new Type:
    override def toDynamicValue(v: Json)(using VarMap[Decoder[Json]]): DynamicValue =
      DynamicValue.ContractId(asString(v))
    override def fromDynamicValue(dv: DynamicValue)(using VarMap[Encoder[Json]]): Json =
      Json.fromString(dv.contractId)

end JsonCodec

object JsonCodec:
  private def asObject(json: Json) = json.asObject.getOrElse(throw mismatch("object", json))
  private def asArray(json: Json) = json.asArray.getOrElse(throw mismatch("array", json))
  private def asString(json: Json) = json.asString.getOrElse(throw mismatch("string", json))
  private def asNumber(json: Json) = json.asNumber.getOrElse(throw mismatch("number", json))

  /** Renders the exact value as a plain decimal JSON number. Parsing through BigDecimal normalizes
    * the ledger's scale-0 rendering (`42.` -> `42`), so it can be parsed as a valid JSON number.
    */
  private def numericAsJsonNumber(value: String): Json =
    val plain = new BigDecimal(value)
      // Drop trailing zeros to preserve normalized rendering historically used in PQS
      .stripTrailingZeros.toPlainString

    JsonNumber
      .fromString(plain)
      .map(Json.fromJsonNumber)
      .getOrElse(throw new IllegalArgumentException(s"Cannot encode $value as a JSON number"))

  private def numericFromJsonNumber(v: Json): String =
    asNumber(v).toBigDecimal
      .map(_.bigDecimal.toPlainString)
      .getOrElse(throw mismatch("numeric", v))

  private def mismatch(expected: String, actual: Json): JsonTypeMismatchException =
    new JsonTypeMismatchException(
      expected,
      actual.fold("null", _ => "boolean", _ => "number", _ => "string", _ => "array", _ => "object"),
    )
