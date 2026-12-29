// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package speedy

import com.daml.nameof.NameOf
import com.digitalasset.daml.lf.crypto.Hash.{HashingMethod, hashContractInstance}
import com.digitalasset.daml.lf.crypto.{Hash, SValueHash}
import com.digitalasset.daml.lf.data.*
import com.digitalasset.daml.lf.data.Numeric.Scale
import com.digitalasset.daml.lf.data.Ref.*
import com.digitalasset.daml.lf.data.support.*
import com.digitalasset.daml.lf.interpretation.Error as IE
import com.digitalasset.daml.lf.language.Ast
import com.digitalasset.daml.lf.speedy.SExpr as runTime
import com.digitalasset.daml.lf.speedy.SExpr.*
import com.digitalasset.daml.lf.speedy.SValue.{SValue as SV, *}
import com.digitalasset.daml.lf.speedy.Speedy.*
import com.digitalasset.daml.lf.speedy.compiler.SExpr0 as compileTime
import com.digitalasset.daml.lf.transaction.{
  FatContractInstance,
  GlobalKeyWithMaintainers,
  KeyMapping,
  MaxContractKeyFetches,
  NeedKey,
  SerializationVersion,
  TransactionError,
}
import com.digitalasset.daml.lf.value.Value as V
import com.google.common.annotations.VisibleForTesting

import java.nio.charset.StandardCharsets
import java.security.spec.{InvalidKeySpecException, X509EncodedKeySpec}
import java.security.{
  InvalidKeyException,
  KeyFactory,
  NoSuchAlgorithmException,
  NoSuchProviderException,
  PublicKey,
  SignatureException,
}
import java.time.Duration
import java.time.temporal.ChronoUnit
import scala.annotation.nowarn
import scala.collection.immutable.{ArraySeq, TreeSet}
import scala.math.Ordering.Implicits.infixOrderingOps

/** Speedy builtins represent LF functional forms. As such, they *always* have a non-zero arity.
  *
  * Speedy builtins are stratified into two layers: Parent: `SBuiltin`, (which are effectful), and
  * child: `SBuiltinPure` (which are pure).
  *
  * Effectful builtin functions may ask questions of the ledger or change machine state. Pure
  * builtins can be treated specially because their evaluation is immediate. This fact is used by
  * the execution of the ANF expression form: `SELet1Builtin`.
  *
  * Most builtins are pure, and so they extend `SBuiltinPure`
  */
private[speedy] sealed abstract class SBuiltinFun(val arity: Int) {

  // Helper for constructing expressions applying this builtin.
  // E.g. SBCons(SEVar(1), SEVar(2))

  // TODO: move this into the speedy compiler code
  private[lf] def apply(args: compileTime.SExpr*): compileTime.SExpr =
    compileTime.SEApp(compileTime.SEBuiltin(this), args.toList)

  // TODO: avoid constructing application expression at run time
  // This helper is used (only?) by TransactinVersionTest.
  private[lf] def apply(args: runTime.SExprAtomic*): runTime.SExpr =
    runTime.SEAppAtomic(runTime.SEBuiltinFun(this), args.to(ArraySeq))

  /** Execute the builtin with 'arity' number of arguments in 'args'. Updates the machine state
    * accordingly.
    */
  private[speedy] def execute[Q](args: ArraySeq[SValue], machine: Machine[Q]): Control[Q]
}

private[speedy] sealed abstract class SBuiltinPure(arity: Int) extends SBuiltinFun(arity) {

  /** Pure builtins do not modify the machine state and do not ask questions of the ledger. As a
    * result, pure builtin execution is immediate.
    *
    * @param args
    *   arguments for executing the pure builtin
    * @param machine
    *   the Speedy machine (machine state may be modified by the builtin)
    * @return
    *   the pure builtin's resulting value (wrapped as a Control value)
    */
  private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SValue

  private[speedy] final override def execute[Q](
      args: ArraySeq[SValue],
      machine: Machine[Q],
  ): Control.Value =
    Control.Value(executePure(args, machine))

}

private[speedy] sealed abstract class UpdateBuiltin(arity: Int)
    extends SBuiltinFun(arity)
    with Product {

  /** On ledger builtins may reference the Speedy machine's ledger state.
    *
    * @param args
    *   arguments for executing the builtin
    * @param machine
    *   the Speedy machine (machine state may be modified by the builtin)
    * @return
    *   the builtin execution's resulting control value
    */
  protected def executeUpdate(
      args: ArraySeq[SValue],
      machine: UpdateMachine,
  ): Control[Question.Update]

  override private[speedy] final def execute[Q](
      args: ArraySeq[SValue],
      machine: Machine[Q],
  ): Control[Q] =
    machine.asUpdateMachine(productPrefix)(executeUpdate(args, _))
}

private[speedy] sealed abstract class CmdBuiltin(arity: Int)
    extends SBuiltinFun(arity + 1)
    with Product {

  /** Command builtins used by the transaction conductor.
    *
    * @param args
    *   arguments for executing the builtin
    * @return
    *   the builtin execution's resulting control value
    */
  protected def executeCmd(
      args: ArraySeq[SValue],
      machine: CmdMachine,
  ): Question.Cmd

  override private[speedy] final def execute[Q](
      args: ArraySeq[SValue],
      machine: Machine[Q],
  ): Control[Q] =
    machine.asCmdMachine(productPrefix)(machine => Control.Question(executeCmd(args, machine)))
}

private[lf] object SBuiltinFun {

  def executeExpression[Q](machine: Machine[Q], expr: SExpr)(
      f: SValue => Control[Q]
  ): Control[Q] = {
    machine.pushKont(KPure(f))
    Control.Expression(expr)
  }

  protected def crash(msg: String): Nothing =
    throw SError.Crash(getClass.getCanonicalName, msg)

  protected def unexpectedType(i: Int, expected: String, found: SValue): Nothing =
    crash(s"type mismatch of argument $i: expect $expected but got $found")

  final protected def getSBool(args: ArraySeq[SValue], i: Int): Boolean =
    args(i) match {
      case SBool(value) => value
      case otherwise => unexpectedType(i, "SBool", otherwise)
    }

  final protected def getSUnit(args: ArraySeq[SValue], i: Int): Unit =
    args(i) match {
      case SUnit => ()
      case otherwise => unexpectedType(i, "SUnit", otherwise)
    }

  final protected def getSInt64(args: ArraySeq[SValue], i: Int): Long =
    args(i) match {
      case SInt64(value) => value
      case otherwise => unexpectedType(i, "SInt64", otherwise)
    }

  final protected def getSText(args: ArraySeq[SValue], i: Int): String =
    args(i) match {
      case SText(value) => value
      case otherwise => unexpectedType(i, "SText", otherwise)
    }

  final protected def getSNumeric(args: ArraySeq[SValue], i: Int): Numeric =
    args(i) match {
      case SNumeric(value) => value
      case otherwise => unexpectedType(i, "SNumeric", otherwise)
    }

  final protected def getSDate(args: ArraySeq[SValue], i: Int): Time.Date =
    args(i) match {
      case SDate(value) => value
      case otherwise => unexpectedType(i, "SDate", otherwise)
    }

  final protected def getSTimestamp(args: ArraySeq[SValue], i: Int): Time.Timestamp =
    args(i) match {
      case STimestamp(value) => value
      case otherwise => unexpectedType(i, "STimestamp", otherwise)
    }

  final protected def getSScale(args: ArraySeq[SValue], i: Int): Numeric.Scale =
    Numeric.scale(getSNumeric(args, i))

  final protected def getSParty(args: ArraySeq[SValue], i: Int): Party =
    args(i) match {
      case SParty(value) => value
      case otherwise => unexpectedType(i, "SParty", otherwise)
    }

  final protected def getSContractId(args: ArraySeq[SValue], i: Int): V.ContractId =
    args(i) match {
      case SContractId(value) => value
      case otherwise => unexpectedType(i, "SContractId", otherwise)
    }

  final protected def getSBigNumeric(args: ArraySeq[SValue], i: Int): java.math.BigDecimal =
    args(i) match {
      case SBigNumeric(value) => value
      case otherwise => unexpectedType(i, "SBigNumeric", otherwise)
    }

  final protected def getSUint256(args: ArraySeq[SValue], i: Int): data.Uint256.Uint256 =
    args(i) match {
      case SUint256(value) => value
      case otherwise => unexpectedType(i, "SUint256", otherwise)
    }

  final protected def getSList(args: ArraySeq[SValue], i: Int): FrontStack[SValue] =
    args(i) match {
      case SList(value) => value
      case otherwise => unexpectedType(i, "SList", otherwise)
    }

  final protected def getSOptional(args: ArraySeq[SValue], i: Int): Option[SValue] =
    args(i) match {
      case SOptional(value) => value
      case otherwise => unexpectedType(i, "SOptional", otherwise)
    }

  final protected def getSMap(args: ArraySeq[SValue], i: Int): SMap =
    args(i) match {
      case genMap: SMap => genMap
      case otherwise => unexpectedType(i, "SMap", otherwise)
    }

  final protected def getSMapKey(args: ArraySeq[SValue], i: Int): SValue = {
    val key = args(i)
    SMap.comparable(key)
    key
  }

  final protected def getSRecord(args: ArraySeq[SValue], i: Int): SRecord =
    args(i) match {
      case record: SRecord => record
      case otherwise => unexpectedType(i, "SRecord", otherwise)
    }

  final protected def getSStruct(args: ArraySeq[SValue], i: Int): SStruct =
    args(i) match {
      case struct: SStruct => struct
      case otherwise => unexpectedType(i, "SStruct", otherwise)
    }

  final protected def getSAny(args: ArraySeq[SValue], i: Int): SAny =
    args(i) match {
      case any: SAny => any
      case otherwise => unexpectedType(i, "SAny", otherwise)
    }

  final protected def getSTypeRep(args: ArraySeq[SValue], i: Int): Ast.Type =
    args(i) match {
      case STypeRep(ty) => ty
      case otherwise => unexpectedType(i, "STypeRep", otherwise)
    }

  final protected def getSAnyException(args: ArraySeq[SValue], i: Int): SRecord =
    args(i) match {
      case SAnyException(exception) => exception
      case otherwise => unexpectedType(i, "Exception", otherwise)
    }

  final protected def getSAnyContract(
      args: ArraySeq[SValue],
      i: Int,
  ): (TypeConId, SRecord) =
    args(i) match {
      case SAny(Ast.TTyCon(tyCon), record: SRecord) =>
        assert(tyCon == record.id)
        (tyCon, record)
      case otherwise => unexpectedType(i, "AnyContract", otherwise)
    }

  final protected def getSPAP(values: ArraySeq[SValue], i: Int): SPAP =
    values(i) match {
      case pap: SPAP => pap
      case otherwise => unexpectedType(i, "SPAP", otherwise)
    }

  final protected def checkToken(args: ArraySeq[SValue], i: Int): Unit =
    args(i) match {
      case SToken => ()
      case otherwise => unexpectedType(i, "SToken", otherwise)
    }

  //
  // Arithmetic
  //

  private[this] def handleArithmeticException[X](x: => X): Option[X] =
    try {
      Some(x)
    } catch {
      case _: ArithmeticException =>
        None
    }

  private[this] def add(x: Long, y: Long): Option[Long] =
    handleArithmeticException(Math.addExact(x, y))

  private[this] def div(x: Long, y: Long): Option[Long] =
    if (y == 0 || x == Long.MinValue && y == -1)
      None
    else
      Some(x / y)

  private[this] def mult(x: Long, y: Long): Option[Long] =
    handleArithmeticException(Math.multiplyExact(x, y))

  private[this] def sub(x: Long, y: Long): Option[Long] =
    handleArithmeticException(Math.subtractExact(x, y))

  private[this] def mod(x: Long, y: Long): Option[Long] =
    if (y == 0)
      None
    else
      Some(x % y)

  private[this] val SomeOne = Some(1L)

  // Exponentiation by squaring
  // https://en.wikipedia.org/wiki/Exponentiation_by_squaring
  private[this] def exp(base: Long, exponent: Long): Option[Long] =
    if (exponent < 0)
      None
    else if (exponent == 0) SomeOne
    else
      handleArithmeticException {
        var x = base
        var y = 1L
        var n = exponent

        while (n > 1) {
          if (n % 2 == 1)
            y = Math.multiplyExact(y, x)
          x = Math.multiplyExact(x, x)
          n = n >> 1
        }

        Math.multiplyExact(x, y)
      }

  sealed abstract class SBuiltinArithmetic(val name: String, arity: Int)
      extends SBuiltinFun(arity) {
    private[speedy] def compute(args: ArraySeq[SValue], machine: Machine[?]): Option[SValue]

    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] =
      compute(args, machine) match {
        case Some(value) =>
          Control.Value(value)
        case None =>
          machine.throwException(Speedy.SArithmeticError(name, args))
      }
  }

  sealed abstract class SBBinaryOpInt64(
      name: String,
      op: (Long, Long) => Option[Long],
  ) extends SBuiltinArithmetic(name, 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SValue] = {
      val x = getSInt64(args, 0)
      val y = getSInt64(args, 1)
      // no need to charge the wrapping option since it gets unwrapped by caller immediately
      machine.gasMeter = machine.gasMeter.charge(machine.costModel.BInt64BInt64Default())
      op(x, y).map(SInt64(_))
    }
  }

  final case object SBAddInt64 extends SBBinaryOpInt64("ADD_INT64", add)
  final case object SBSubInt64 extends SBBinaryOpInt64("SUB_INT64", sub)
  final case object SBMulInt64 extends SBBinaryOpInt64("MUL_INT64", mult)
  final case object SBDivInt64 extends SBBinaryOpInt64("DIV_INT64", div)
  final case object SBModInt64 extends SBBinaryOpInt64("MOD_INT64", mod)
  final case object SBExpInt64 extends SBBinaryOpInt64("EXP_INT64", exp)

  // Numeric Arithmetic

  private[this] def add(x: Numeric, y: Numeric): Option[Numeric] =
    Numeric.add(x, y).toOption

  private[this] def subtract(x: Numeric, y: Numeric): Option[Numeric] =
    Numeric.subtract(x, y).toOption

  private[this] def multiply(scale: Scale, x: Numeric, y: Numeric): Option[Numeric] =
    Numeric.multiply(scale, x, y).toOption

  private[this] def divide(scale: Scale, x: Numeric, y: Numeric): Option[Numeric] =
    if (y.signum() == 0)
      None
    else
      Numeric.divide(scale, x, y).toOption

  sealed abstract class SBBinaryOpNumeric(
      name: String,
      op: (Numeric, Numeric) => Option[Numeric],
  ) extends SBuiltinArithmetic(name, 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SValue] = {
      val a = getSNumeric(args, 0)
      val b = getSNumeric(args, 1)
      machine.gasMeter = machine.gasMeter.charge(machine.costModel.BNumericDefault())
      op(a, b).map(SNumeric(_))
    }
  }

  sealed abstract class SBBinaryOpNumeric2(
      name: String,
      op: (Scale, Numeric, Numeric) => Option[Numeric],
  ) extends SBuiltinArithmetic(name, 3) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SValue] = {
      val scale = getSScale(args, 0)
      val a = getSNumeric(args, 1)
      val b = getSNumeric(args, 2)
      machine.gasMeter = machine.gasMeter.charge(machine.costModel.BNumericDefault())
      op(scale, a, b).map(SNumeric(_))
    }
  }

  final case object SBAddNumeric extends SBBinaryOpNumeric("ADD_NUMERIC", add)
  final case object SBSubNumeric extends SBBinaryOpNumeric("SUB_NUMERIC", subtract)
  final case object SBMulNumeric extends SBBinaryOpNumeric2("MUL_NUMERIC", multiply)
  final case object SBDivNumeric extends SBBinaryOpNumeric2("DIV_NUMERIC", divide)

  final case object SBRoundNumeric extends SBuiltinArithmetic("ROUND_NUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SNumeric] = {
      val prec = getSInt64(args, 0)
      val x = getSNumeric(args, 1)
      machine.gasMeter = machine.gasMeter.charge(machine.costModel.BNumericDefault())
      Numeric.round(prec, x).toOption.map(SNumeric(_))
    }
  }

  final case object SBCastNumeric extends SBuiltinArithmetic("CAST_NUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SNumeric] = {
      val outputScale = getSScale(args, 0)
      val x = getSNumeric(args, 1)
      machine.gasMeter = machine.gasMeter.charge(machine.costModel.BNumericDefault())
      Numeric.fromBigDecimal(outputScale, x).toOption.map(SNumeric(_))
    }
  }

  final case object SBShiftNumeric extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SNumeric = {
      val outputScale = getSScale(args, 0)
      val x = getSNumeric(args, 1)
      machine.gasMeter = machine.gasMeter.charge(machine.costModel.BNumericDefault())
      val inputScale = x.scale
      SNumeric(
        Numeric.assertFromBigDecimal(outputScale, x.scaleByPowerOfTen(inputScale - outputScale))
      )
    }
  }

  //
  // Text functions
  //
  final case object SBExplodeText extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList = {
      val arg0 = getSText(args, 0)

      machine.updateGasBudget(_.BExplodeText.cost(arg0))

      SList(FrontStack.from(Utf8.explode(arg0).map(SText.apply)))
    }
  }

  final case object SBImplodeText extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SText = {
      val xs = getSList(args, 0)
      val ts = xs.map {
        case SText(t) => t
        case v => crash(s"type mismatch implodeText: expected SText, got $v")
      }

      machine.updateGasBudget(_.BImplodeText.cost(xs))

      SText(Utf8.implode(ts.toImmArray))
    }
  }

  final case object SBAppendText extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SText = {
      val arg0 = getSText(args, 0)
      val arg1 = getSText(args, 1)

      machine.updateGasBudget(_.BAppendText.cost(arg0, arg1))

      SText(arg0 + arg1)
    }
  }

  private[speedy] def litToText(location: String, x: SValue): String =
    x match {
      case SBool(b) => b.toString
      case SInt64(i) => i.toString
      case STimestamp(t) => t.toString
      case SText(t) => t
      case SParty(p) => p
      case SUnit => s"<unit>"
      case SDate(date) => date.toString
      case SBigNumeric(x) => Numeric.toUnscaledString(x)
      case SNumeric(x) => Numeric.toUnscaledString(x)
      case SUint256(x) => data.Uint256.toString(x)
      case _: SContractId | SToken | _: SAny | _: SEnum | _: SList | _: SMap | _: SOptional |
          _: SPAP | _: SRecord | _: SStruct | _: STypeRep | _: SVariant =>
        throw SError.Crash(location, s"litToText: unexpected $x")
    }

  final case object SBToText extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SText =
      SText(litToText(NameOf.qualifiedNameOfCurrentFunc, args(0)))
  }

  final case object SBContractIdToText extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val coid = getSContractId(args, 0).coid
      machine match {
        case _: PureMachine =>
          SOptional(Some(SText(coid)))
        case _: UpdateMachine | _: CmdMachine =>
          SValue.SValue.None
      }
    }
  }

  final case object SBPartyToQuotedText extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SText = {
      val arg0 = getSParty(args, 0)

      machine.updateGasBudget(_.BPartyToText.cost(arg0))

      SText(s"'${arg0: String}'")
    }
  }

  final case object SBCodePointsToText extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SText = {
      val codePoints = getSList(args, 0).map(_.asInstanceOf[SInt64].value)

      machine.updateGasBudget(_.BCodePointsToText.cost(codePoints))

      Utf8.pack(codePoints.toImmArray) match {
        case Right(value) =>
          SText(value)
        case Left(cp) =>
          crash(s"invalid code point 0x${cp.toHexString}.")
      }
    }
  }

  final case object SBTextToParty extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val arg0 = getSText(args, 0)

      machine.updateGasBudget(_.BTextToParty.cost(arg0))

      Party.fromString(arg0) match {
        case Left(_) => SV.None
        case Right(p) => SOptional(Some(SParty(p)))
      }
    }
  }

  final case object SBTextToInt64 extends SBuiltinPure(1) {
    private val pattern = """[+-]?\d+""".r.pattern

    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val s = getSText(args, 0)

      machine.updateGasBudget(_.BTextToInt64.cost(s))

      if (pattern.matcher(s).matches())
        try {
          SOptional(Some(SInt64(java.lang.Long.parseLong(s))))
        } catch {
          case _: NumberFormatException =>
            SV.None
        }
      else
        SV.None
    }
  }

  // The specification of FromTextNumeric is lenient about the format of the string it should
  // accept and convert. In particular it should convert any string with an arbitrary number of
  // leading and trailing '0's as long as the corresponding number fits a Numeric without loss of
  // precision. We should take care not calling String to BigDecimal conversion on huge strings.
  final case object SBTextToNumeric extends SBuiltinPure(2) {
    // The integer part is either a single '0' or starts with a non-zero digit, so that it cannot
    // compete with the leading `0*` for zeros. With the more natural `0*(\d+)`, a failing match
    // on a long run of zeros (e.g. "000...0x") backtracks over every way of splitting the zeros
    // between `0*` and `\d+`, which takes time quadratic in the length of the input.
    private[speedy] val validFormat =
      """([+-]?)0*(0|[1-9]\d*)(\.(\d*[1-9]|0)0*)?""".r

    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val scale = getSScale(args, 0)
      val string = getSText(args, 1)

      machine.updateGasBudget(_.BTextToNumeric.cost(scale, string))

      string match {
        case validFormat(signPart, intPart, _, decPartOrNull) =>
          val decPart = Option(decPartOrNull).filterNot(_ == "0").getOrElse("")
          // First, we count the number of significant digits to avoid the conversion attempts that
          // are doomed to failure.
          val significantIntDigits = if (intPart == "0") 0 else intPart.length
          val significantDecDigits = decPart.length
          if (
            significantIntDigits <= Numeric.maxPrecision - scale && significantDecDigits <= scale
          ) {
            // Then, we reconstruct the string dropping non significant '0's to avoid unnecessary and
            // potentially very costly String to BigDecimal conversions. Take for example the String
            // "1." followed by millions of '0's
            val newString = s"$signPart$intPart.${Option(decPartOrNull).getOrElse("")}"
            SOptional(Some(SNumeric(Numeric.assertFromBigDecimal(scale, BigDecimal(newString)))))
          } else {
            SV.None
          }
        case _ =>
          SV.None
      }
    }
  }

  final case object SBTextToCodePoints extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList = {
      val string = getSText(args, 0)

      machine.updateGasBudget(_.BTextToCodePoints.cost(string))

      val codePoints = Utf8.unpack(string)
      SList(FrontStack.from(codePoints.map(SInt64.apply)))
    }
  }

  final case object SBTextToContractId extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val arg0 = getSText(args, 0)

      machine.updateGasBudget(_.BTextToContractId.cost(arg0))

      V.ContractId.fromString(arg0) match {
        case Right(coid) if coid.isAbsolute => SOptional(Some(SContractId(coid)))
        case _ => SV.None
      }
    }
  }

  final case object SBSHA256Text extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SText = {

      machine.updateGasBudget(_.BSHA256Text.cost(getSText(args, 0)))

      SText(Utf8.sha256(Utf8.getBytes(getSText(args, 0))))
    }
  }

  final case object SBSHA256Hex extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Nothing] = {
      val hex = getSText(args, 0)

      machine.updateGasBudget(_.BSHA256Text.cost(hex))

      Ref.HexString.fromString(hex) match {
        case Right(s) =>
          Control.Value(SText(Utf8.sha256(Ref.HexString.decode(s))))
        case Left(_) =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedByteEncoding(hex, "can not parse hex string")
            )
          )
      }
    }
  }

  final case object SBKECCAK256Text extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] =
      try {
        Control.Value(
          SText(crypto.MessageDigest.digest(Ref.HexString.assertFromString(getSText(args, 0))))
        )
      } catch {
        case _: IllegalArgumentException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedByteEncoding(getSText(args, 0), "can not parse hex string")
            )
          )
      }
  }

  final case object SBSECP256K1Bool extends SBuiltinFun(3) {
    private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val arg1 = getSText(args, 1)

      Ref.HexString.fromString(arg1) match {
        case Right(message) =>
          val messageDigest = Utf8.sha256(Ref.HexString.decode(message))
          SBSECP256K1WithEcdsaBool.execute(args.updated(1, SText(messageDigest)), machine)

        case Left(_) =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedByteEncoding(
                arg1,
                cause = "can not parse message hex string",
              )
            )
          )
      }
    }
  }

  final case object SBSECP256K1WithEcdsaBool extends SBuiltinFun(3) {
    private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] =
      try {
        val result = for {
          signature <- Ref.HexString
            .fromString(getSText(args, 0))
            .left
            .map(_ =>
              IE.Crypto(
                IE.Crypto.MalformedByteEncoding(
                  getSText(args, 0),
                  cause = "can not parse signature hex string",
                )
              )
            )
          message <- Ref.HexString
            .fromString(getSText(args, 1))
            .left
            .map(_ =>
              IE.Crypto(
                IE.Crypto.MalformedByteEncoding(
                  getSText(args, 1),
                  cause = "can not parse message hex string",
                )
              )
            )
          derEncodedPublicKey <- Ref.HexString
            .fromString(getSText(args, 2))
            .left
            .map(_ =>
              IE.Crypto(
                IE.Crypto.MalformedByteEncoding(
                  getSText(args, 2),
                  cause = "can not parse DER encoded public key hex string",
                )
              )
            )
          publicKey = ECPublicKeyUtil.extractPublicKey(derEncodedPublicKey)
        } yield {
          SBool(crypto.MessageSignature.verify(signature, message, publicKey))
        }

        result.fold(Control.Error.apply, Control.Value.apply)
      } catch {
        case _: IllegalArgumentException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedByteEncoding(
                getSText(args, 2),
                cause = "can not parse DER encoded public key hex string",
              )
            )
          )
        case exn: InvalidKeyException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedKey(getSText(args, 2), exn.getMessage)
            )
          )
        case exn: InvalidKeySpecException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedKey(getSText(args, 2), exn.getMessage)
            )
          )
        case exn: SignatureException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedSignature(getSText(args, 0), exn.getMessage)
            )
          )
        case _: NoSuchProviderException =>
          crash("JCE Provider BouncyCastle not found")
        case _: NoSuchAlgorithmException =>
          crash("BouncyCastle provider fails to support SECP256K1")
      }
  }

  @VisibleForTesting
  private[speedy] object ECPublicKeyUtil {

    @throws(classOf[NoSuchAlgorithmException])
    @throws(classOf[InvalidKeySpecException])
    def decodePublicKey(bytes: Array[Byte]): PublicKey = {
      checkProviders
      checkDerHeader(bytes)
      KeyFactory.getInstance("EC").generatePublic(new X509EncodedKeySpec(bytes))
    }

    // Check that the JCE providers for EC KeyFactory are exactly SunEC and BC in this order.
    // This ensures that the behavior of decodePublicKey is not changed by unexpected provider registrations.
    private lazy val checkProviders: Unit = {
      val ecProviders = java.security.Security.getProviders
        .filter(_.getService("KeyFactory", "EC") != null)
        .map(_.getName)
        .toList
      if (ecProviders != List("SunEC", "BC"))
        throw SError.Crash(
          getClass.getCanonicalName,
          s"Unexpected JCE security provider order for EC KeyFactory. " +
            s"Expected exactly [SunEC, BC] in this order, but found [${ecProviders.mkString(", ")}]. " +
            s"SunEC must have higher priority than BouncyCastle. " +
            s"Fix: Update your JVM's 'java.security' config and disable overriding hardware drivers (e.g., SunPKCS11, SunMSCAPI).",
        )
    }

    /** Sanitizes the DER encoded key to enforce ASN.1 TLV encoding and prevent JDK-specific parser
      * malleability.
      */
    @throws(classOf[InvalidKeySpecException])
    def checkDerHeader(bytes: Array[Byte]): Unit = {
      // Minimum 2 bytes required for ASN.1 Type-Length-Value (Tag and Length)
      if (bytes.length < 2)
        throw new InvalidKeySpecException("public key is too short to contain a DER header")
// 0x30 is the ASN.1 tag for SEQUENCE (required for X.509 SubjectPublicKeyInfo)
      if (bytes(0) != 0x30.toByte)
        throw new InvalidKeySpecException("public key does not start with DER SEQUENCE tag 0x30")
// Read length byte as an unsigned 8-bit integer
      val firstLength = bytes(1) & 0xff
      // Short form (< 0x80): single length byte. Long form: 0x80 | n, followed by n length bytes.
      val (headerLength, contentLength) =
        if (firstLength < 0x80) (2, firstLength)
        else {
          // Long-form: highest bit is 1, remaining 7 bits indicate how many bytes hold the length
          val n = firstLength & 0x7f
// Prevent indefinite length (0), oversized keys (>16MB), and buffer overruns
          if (n == 0 || n > 3 || bytes.length < 2 + n)
            throw new InvalidKeySpecException("public key has an invalid DER length encoding")
// Length must use the shortest possible byte representation (no leading zeros)
          if (bytes(2) == 0)
            throw new InvalidKeySpecException("public key has a non-canonical DER length")
          val length = bytes.slice(2, 2 + n).foldLeft(0)((acc, b) => (acc << 8) | (b & 0xff))
          if (length < 0x80)
            throw new InvalidKeySpecException("public key has a non-canonical DER length")
          (2 + n, length)
        }
// Rejects trailing garbage bytes to prevent parser discrepancies
// across Java versions (e.g., JDK 17 permissively ignores trailing bytes, while JDK 21
// throws an exception). See https://bugs.openjdk.org/browse/JDK-8308010.
      if (bytes.length != headerLength + contentLength)
        throw new InvalidKeySpecException(
          s"Public key length ${bytes.length} does not match declared DER length ${headerLength + contentLength}"
        )
    }

    @throws(classOf[IllegalArgumentException])
    @throws(classOf[NoSuchAlgorithmException])
    @throws(classOf[InvalidKeySpecException])
    private[speedy] def extractPublicKey(hexEncodedPublicKey: Ref.HexString): PublicKey = {
      val byteEncodedPublicKey = Ref.HexString.decode(hexEncodedPublicKey).toByteArray

      ECPublicKeyUtil.decodePublicKey(byteEncodedPublicKey)
    }
  }

  final case object SBSECP256K1ValidateKey extends SBuiltinFun(1) {
    private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] =
      try {
        val result = for {
          derEncodedPublicKey <- Ref.HexString
            .fromString(getSText(args, 0))
            .left
            .map(_ =>
              IE.Crypto(
                IE.Crypto.MalformedByteEncoding(
                  getSText(args, 0),
                  cause = "can not parse DER encoded public key hex string",
                )
              )
            )
          publicKey = ECPublicKeyUtil.extractPublicKey(derEncodedPublicKey)
        } yield {
          SBool(crypto.MessageSignature.validateKey(publicKey))
        }

        result.fold(Control.Error.apply, Control.Value.apply)
      } catch {
        case _: IllegalArgumentException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedByteEncoding(
                getSText(args, 0),
                cause = "can not parse DER encoded public key hex string",
              )
            )
          )
        case exn: InvalidKeyException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedKey(getSText(args, 0), exn.getMessage)
            )
          )
        case exn: InvalidKeySpecException =>
          Control.Error(
            IE.Crypto(
              IE.Crypto.MalformedKey(getSText(args, 0), exn.getMessage)
            )
          )
        case _: NoSuchProviderException =>
          crash("JCE Provider BouncyCastle not found")
        case _: NoSuchAlgorithmException =>
          crash("BouncyCastle provider fails to support SECP256K1")
      }
  }

  final case object SBDecodeHex extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val arg = getSText(args, 0)

      Ref.HexString
        .fromString(arg)
        .fold(
          _ =>
            Control.Error(
              IE.Crypto(
                IE.Crypto.MalformedByteEncoding(
                  arg,
                  cause = "can not parse hex string argument",
                )
              )
            ),
          hexArg => {
            val result =
              new String(Ref.HexString.decode(hexArg).toByteArray, StandardCharsets.UTF_8)
            Control.Value(SText(result))
          },
        )
    }
  }

  final case object SBEncodeHex extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SValue = {
      val arg0 = getSText(args, 0)

      machine.updateGasBudget(_.BEncodeHex.cost(arg0))

      val hexArg = Ref.HexString.encode(Bytes.fromStringUtf8(arg0))
      SText(hexArg)
    }
  }

  final case object SBExternalCall extends UpdateBuiltin(5) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val extensionId = getSText(args, 0)
      val functionId = getSText(args, 1)
      val configHex = getSText(args, 2)
      val inputHex = getSText(args, 3)
      checkToken(args, 4)

      machine.updateGasBudget(_.BExternalCall.cost(functionId))

      // Validate hex encoding before making the external call
      (Bytes.fromString(configHex), Bytes.fromString(inputHex)) match {
        case (Right(config), Right(input)) =>
          // Ask the host for the external-call result.
          machine.needExternalCall(
            extensionId = extensionId,
            functionId = functionId,
            configHash = configHex,
            input = inputHex,
          ) {
            case Right(responseBodyRaw) =>
              Bytes.fromString(responseBodyRaw) match {
                case Right(output) =>
                  val updatedPtx = machine.ptx
                    .recordExternalCallResult(
                      extensionId = extensionId,
                      functionId = functionId,
                      config = config,
                      input = input,
                      output = output,
                    )
                    .getOrElse(
                      crash(
                        s"lost enclosing exercise context while resuming external call " +
                          s"(extensionId=$extensionId, functionId=$functionId)"
                      )
                    )
                  machine.ptx = updatedPtx
                  Control.Value(SText(responseBodyRaw))
                case Left(_) =>
                  Control.Error(
                    IE.ExternalCall(
                      IE.ExternalCall.ExecutionFailed(
                        extensionId,
                        functionId,
                        IE.ExternalCall.ExecutionFailed.InvalidOutput(
                          "Invalid external call output: expected canonical lowercase hex"
                        ),
                      )
                    )
                  )
              }
            case Left(error) =>
              Control.Error(
                IE.ExternalCall(
                  IE.ExternalCall.ExecutionFailed(
                    extensionId,
                    functionId,
                    IE.ExternalCall.ExecutionFailed.CallFailed(error.message),
                  )
                )
              )
          }
        case _ =>
          Control.Error(
            IE.ExternalCall(
              IE.ExternalCall.PreparationFailed(
                extensionId,
                functionId,
                "Invalid external call config or input: expected canonical lowercase hex",
              )
            )
          )
      }
    }
  }

  final case object SBFoldl extends SBuiltinFun(3) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Value = {
      val func = getSPAP(args, 0)
      val init = args(1)
      val list = getSList(args, 2)
      machine.pushKont(KFoldl(machine, func, list))
      Control.Value(init)
    }
  }

  final case object SBFoldr extends SBuiltinFun(3) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val func = getSPAP(args, 0)
      val init = args(1)
      val list = getSList(args, 2)
      val array = list.toImmArray
      machine.pushKont(KFoldr(machine, func, array, array.length))
      Control.Value(init)
    }
  }

  final case object SBMapToList extends SBuiltinPure(1) {

    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList = {
      val arg0 = getSMap(args, 0)

      if (arg0.isTextMap) {
        machine.updateGasBudget(_.BTextMapToList.cost(arg0))
      } else {
        machine.updateGasBudget(_.BGenMapToList.cost(arg0))
      }

      SValue.toList(arg0.entries)
    }
  }

  final case object SBMapInsert extends SBuiltinPure(3) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SMap = {
      val arg0 = getSMapKey(args, 0)
      val arg1 = args(1)
      val arg2 = getSMap(args, 2)

      if (arg2.isTextMap) {
        machine.updateGasBudget(_.BTextMapInsert.cost(arg0, arg1, arg2))
      } else {
        machine.updateGasBudget(_.BGenMapInsert.cost(arg0, arg1, arg2))
      }

      arg2.insert(arg0, arg1)
    }
  }

  final case object SBMapLookup extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val arg0 = getSMapKey(args, 0)
      val arg1 = getSMap(args, 1)

      if (arg1.isTextMap) {
        machine.updateGasBudget(_.BTextMapLookup.cost(arg0, arg1))
      } else {
        machine.updateGasBudget(_.BGenMapLookup.cost(arg0, arg1))
      }

      SOptional(arg1.get(arg0))
    }
  }

  final case object SBMapDelete extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SMap = {
      val arg0 = getSMapKey(args, 0)
      val arg1 = getSMap(args, 1)

      if (arg1.isTextMap) {
        machine.updateGasBudget(_.BTextMapDelete.cost(arg0, arg1))
      } else {
        machine.updateGasBudget(_.BGenMapDelete.cost(arg0, arg1))
      }

      arg1.delete(arg0)
    }
  }

  final case object SBMapKeys extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList = {
      val arg0 = getSMap(args, 0)

      machine.updateGasBudget(_.BGenMapKeys.cost(arg0))

      SList(arg0.entries.keys.to(FrontStack))
    }
  }

  final case object SBMapValues extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList = {
      val arg0 = getSMap(args, 0)

      machine.updateGasBudget(_.BGenMapValues.cost(arg0))

      SList(arg0.entries.values.to(FrontStack))
    }
  }

  final case object SBMapSize extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SInt64 = {
      val arg0 = getSMap(args, 0)

      if (arg0.isTextMap) {
        machine.updateGasBudget(_.BTextMapSize.cost(arg0))
      } else {
        machine.updateGasBudget(_.BGenMapSize.cost(arg0))
      }

      SInt64(arg0.entries.size.toLong)
    }
  }

  //
  // Conversions
  //

  final case object SBInt64ToNumeric extends SBuiltinArithmetic("INT64_TO_NUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SNumeric] = {
      val scale = getSScale(args, 0)
      val x = getSInt64(args, 1)
      Numeric.fromLong(scale, x).toOption.map { r =>
        machine.gasMeter = machine.gasMeter.charge(machine.costModel.BNumericDefault())
        SNumeric(r)
      }
    }
  }

  final case object SBNumericToInt64 extends SBuiltinArithmetic("NUMERIC_TO_INT64", 1) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SInt64] = {
      val x = getSNumeric(args, 0)
      Numeric.toLong(x).toOption.map { r =>
        machine.gasMeter = machine.gasMeter.charge(machine.costModel.BInt64BInt64Default())
        SInt64(r)
      }
    }
  }

  final case object SBDateToUnixDays extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SInt64 = {
      val date = getSDate(args, 0)

      machine.updateGasBudget(_.BDateToUnixDays.cost(date))

      SInt64(date.days.toLong)
    }
  }

  final case object SBUnixDaysToDate extends SBuiltinArithmetic("UNIX_DAYS_TO_DATE", 1) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SDate] = {
      val days = getSInt64(args, 0)
      Time.Date.asInt(days).flatMap(Time.Date.fromDaysSinceEpoch).toOption.map { r =>
        machine.gasMeter = machine.gasMeter.charge(machine.costModel.BUnixDaysToDate(days))
        SDate(r)
      }
    }
  }

  final case object SBTimestampToUnixMicroseconds extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SInt64 = {
      val arg0 = getSTimestamp(args, 0)

      machine.updateGasBudget(_.BTimestampToUnixMicroseconds.cost(arg0))

      SInt64(arg0.micros)
    }
  }

  final case object SBUnixMicrosecondsToTimestamp
      extends SBuiltinArithmetic("UNIX_MICROSECONDS_TO_TIMESTAMP", 1) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[STimestamp] = {
      val micros = getSInt64(args, 0)
      Time.Timestamp.fromLong(micros).toOption.map { r =>
        machine.gasMeter =
          machine.gasMeter.charge(machine.costModel.BUnixMicrosecondsToTimestamp(micros))
        STimestamp(r)
      }
    }
  }

  //
  // Equality and comparisons
  //
  final case object SBEqual extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SBool = {
      val arg0 = args(0)
      val arg1 = args(1)

      machine.updateGasBudget(_.BEqual.cost(arg0, arg1))

      SBool(svalue.Equality.areEqual(arg0, arg1))
    }
  }

  sealed abstract class SBCompare(pred: Int => Boolean) extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SBool = {
      val arg0 = args(0)
      val arg1 = args(1)

      machine.updateGasBudget(_.BEqual.cost(arg0, arg1))

      SBool(pred(svalue.Ordering.compare(arg0, arg1)))
    }
  }

  final case object SBLess extends SBCompare(_ < 0)
  final case object SBLessEq extends SBCompare(_ <= 0)
  final case object SBGreater extends SBCompare(_ > 0)
  final case object SBGreaterEq extends SBCompare(_ >= 0)

  /** $consMany[n] :: a -> ... -> List a -> List a */
  final case class SBConsMany(n: Int) extends SBuiltinPure(1 + n) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList =
      SList(args.view.slice(0, n).to(ImmArray) ++: getSList(args, n))
  }

  /** $cons :: a -> List a -> List a */
  final case object SBCons extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SList = {
      val headSValue = args(0)
      val tailSList = getSList(args, 1)
      SList(headSValue +: tailSList)
    }
  }

  /** $some :: a -> Optional a */
  final case object SBSome extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional =
      SOptional(Some(args(0)))
  }

  /** $rcon[R, fields] :: a -> b -> ... -> R */
  final case class SBRecCon(id: Identifier, fields: ImmArray[Name])
      extends SBuiltinPure(fields.length) {
    override private[speedy] final def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SValue =
      SRecord(id, fields, args)
  }

  /** $rupd[R, field] :: R -> a -> R */
  final case class SBRecUpd(id: Identifier, field: Int) extends SBuiltinPure(2) {
    override private[speedy] final def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SValue = {
      val record = getSRecord(args, 0)
      if (record.id != id) {
        crash(s"type mismatch on record update: expected $id, got record of type ${record.id}")
      }
      record.copy(values = record.values.updated(field, args(1)))
    }
  }

  /** $rupdmulti[R, [field_1, ..., field_n]] :: R -> a_1 -> ... -> a_n -> R */
  final case class SBRecUpdMulti(id: Identifier, updateFields: List[Int])
      extends SBuiltinPure(1 + updateFields.length) {
    override private[speedy] final def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SValue = {
      val record = getSRecord(args, 0)
      if (record.id != id) {
        crash(s"type mismatch on record update: expected $id, got record of type ${record.id}")
      }
      val values2 = record.values.toArray
      (updateFields.iterator zip args.iterator.drop(1)).foreach { case (updateField, arg) =>
        values2(updateField) = arg
      }
      record.copy(values = ArraySeq.unsafeWrapArray(values2))
    }
  }

  /** $rproj[R, field] :: R -> a */
  final case class SBRecProj(id: Identifier, field: Int) extends SBuiltinPure(1) {
    override private[speedy] final def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SValue =
      getSRecord(args, 0).values(field)
  }

  // SBStructCon sorts the field after evaluation of its arguments to preserve
  // evaluation order of unordered fields.
  /** $tcon[fields] :: a -> b -> ... -> Struct */
  final case class SBStructCon(inputFieldsOrder: Struct[Int])
      extends SBuiltinPure(inputFieldsOrder.size) {
    private[this] val fieldNames = inputFieldsOrder.mapValues(_ => ())
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SStruct = {
      val sortedFields = new Array[SValue](inputFieldsOrder.size)
      var j = 0
      inputFieldsOrder.values.foreach { i =>
        sortedFields(j) = args(i)
        j += 1
      }
      SStruct(fieldNames, ArraySeq.unsafeWrapArray(sortedFields))
    }
  }

  /** $tproj[field] :: Struct -> a */
  final case class SBStructProj(field: Ast.FieldName) extends SBuiltinPure(1) {
    // The variable `fieldIndex` is used to cache the (logarithmic) evaluation
    // of `struct.fieldNames.indexOf(field)` at the first call in order to
    // avoid its reevaluations, hence obtaining an amortized constant
    // complexity.
    private[this] var fieldIndex = -1
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SValue = {
      val struct = getSStruct(args, 0)
      if (fieldIndex < 0) fieldIndex = struct.fieldNames.indexOf(field)
      struct.values(fieldIndex)
    }
  }

  /** $tupd[field] :: Struct -> a -> Struct */
  final case class SBStructUpd(field: Ast.FieldName) extends SBuiltinPure(2) {

    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SStruct = {
      val struct = getSStruct(args, 0)

      machine.updateGasBudget(_.EStructUp.cost(struct.values.size))

      struct.copy(values = struct.values.updated(struct.fieldNames.indexOf(field), args(1)))
    }
  }

  /** $vcon[V, variant] :: a -> V */
  final case class SBVariantCon(id: Identifier, variant: Ast.VariantConName, constructorRank: Int)
      extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SVariant = {

      machine.updateGasBudget(_.EVariantCon.cost)

      SVariant(id, variant, constructorRank, args(0))
    }
  }

  final object SBScaleBigNumeric extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SInt64 = {
      val arg0 = getSBigNumeric(args, 0)

      SInt64(arg0.scale().toLong)
    }
  }

  final object SBPrecisionBigNumeric extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SInt64 = {
      val arg0 = getSBigNumeric(args, 0)

      SInt64(arg0.precision().toLong)
    }
  }

  final object SBAddBigNumeric extends SBuiltinArithmetic("ADD_BIGNUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SBigNumeric] = {
      val x = getSBigNumeric(args, 0)
      val y = getSBigNumeric(args, 1)
      SBigNumeric.fromBigDecimal(x add y).toOption
      // no gas because dev-only
    }
  }

  final object SBSubBigNumeric extends SBuiltinArithmetic("SUB_BIGNUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SBigNumeric] = {
      val x = getSBigNumeric(args, 0)
      val y = getSBigNumeric(args, 1)
      SBigNumeric.fromBigDecimal(x subtract y).toOption
      // no gas because dev-only
    }
  }

  final object SBMulBigNumeric extends SBuiltinArithmetic("MUL_BIGNUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SBigNumeric] = {
      val x = getSBigNumeric(args, 0)
      val y = getSBigNumeric(args, 1)
      SBigNumeric.fromBigDecimal(x multiply y).toOption
      // no gas because dev-only
    }
  }

  final object SBDivBigNumeric extends SBuiltinArithmetic("DIV_BIGNUMERIC", 4) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SBigNumeric] = {
      val unchekedScale = getSInt64(args, 0)
      val unchekedRoundingMode = getSInt64(args, 1)
      val x = getSBigNumeric(args, 2)
      val y = getSBigNumeric(args, 3)
      for {
        scale <- SBigNumeric.checkScale(unchekedScale).toOption
        roundingModeIndex <- scala.util.Try(Math.toIntExact(unchekedRoundingMode)).toOption
        roundingMode <- java.math.RoundingMode.values().lift(roundingModeIndex)
        uncheckedResult <- handleArithmeticException(x.divide(y, scale, roundingMode))
        result <- SBigNumeric.fromBigDecimal(uncheckedResult).toOption
      } yield result
      // no gas because dev-only
    }
  }

  final object SBShiftRightBigNumeric extends SBuiltinArithmetic("SHIFT_RIGHT_BIGNUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SBigNumeric] = {

      // no gas because dev-only

      val shifting = getSInt64(args, 0)
      val x = getSBigNumeric(args, 1)
      if (x.signum() == 0)
        Some(SBigNumeric.Zero)
      else if (shifting.abs > SBigNumeric.MaxPrecision)
        None
      else
        SBigNumeric.fromBigDecimal(x.scaleByPowerOfTen(-shifting.toInt)).toOption
    }
  }

  final object SBNumericToBigNumeric extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SBigNumeric = {
      val x = getSNumeric(args, 0)

      SBigNumeric.fromNumeric(x)
    }
  }

  final object SBBigNumericToNumeric extends SBuiltinArithmetic("BIGNUMERIC_TO_NUMERIC", 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SNumeric] = {
      val scale = getSScale(args, 0)
      val x = getSBigNumeric(args, 1)
      Numeric.fromBigDecimal(scale, x).toOption.map { r =>
        // no gas because dev-only
        SNumeric(r)
      }
    }
  }

  final case class SBUCreate(templateId: Identifier) extends UpdateBuiltin(1) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val templateArg: SValue = args(0)

      val contractContU = for {
        contract <- computeContractInfo(
          machine,
          templateId,
          templateArg,
          allowCatchingContractInfoErrors = true,
        )
        _ <- contract.keyOpt match {
          case Some(contractKey) if contractKey.maintainers.isEmpty =>
            ContU.throwError[Unit](
              IE.CreateEmptyContractKeyMaintainers(
                contract.templateId,
                contract.createArg,
                contractKey.value,
              )
            )
          case _ =>
            ContU.Unit
        }
      } yield contract

      contractContU.run { contract =>
        machine.ptx
          .insertCreate(
            preparationTime = machine.preparationTime,
            contract = contract,
            optLocation = machine.getLastLocation,
            contractIdVersion = machine.contractIdVersion,
          ) match {
          case Right((createNode, newPtx)) =>
            val coid = createNode.coid
            machine.storeLocalContract(coid, templateId, templateArg)
            machine.ptx = newPtx
            machine.insertContractInfoCache(coid, contract)
            machine.metrics.increment(_.txNodeCount)()
            Control.Value(SContractId(coid))

          case Left((newPtx, err)) =>
            machine.ptx = newPtx // Seems wrong. But one test in ScriptService requires this.
            Control.Error(err)
        }
      }
    }
  }

  /** $beginExercise :: arg 0 (choice argument)
    * -> ContractId arg 1 (contract to exercise)
    * -> List Party 2 (choice controllers)
    * -> List Party 3 (choice observers)
    * -> List Party 4 (choice authorizers)
    * -> ()
    */
  final case class SBUBeginExercise(
      templateId: TypeConId,
      interfaceId: Option[TypeConId],
      choiceId: ChoiceName,
      consuming: Boolean,
      byKey: Boolean,
      explicitChoiceAuthority: Boolean,
  ) extends UpdateBuiltin(6) {

    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {

      val coid = getSContractId(args, 1)
      val templateArg: SValue = args(5)

      getContractInfo(
        machine,
        coid,
        templateId,
        templateArg,
      ).run { contract =>
        val pkgName = machine.tmplId2PackageName(templateId)
        val exerciseVersion = machine.assignSerializationVersion(hasKey = contract.keyOpt.isDefined)
        val chosenValue = args(0).toNormalizedValue
        val controllers = extractParties(NameOf.qualifiedNameOfCurrentFunc, args(2))
        val obsrs = extractParties(NameOf.qualifiedNameOfCurrentFunc, args(3))
        val choiceAuthorizers =
          if (explicitChoiceAuthority) {
            val authorizers = extractParties(NameOf.qualifiedNameOfCurrentFunc, args(4))
            Some(authorizers)
          } else {
            require(args(4) == SValue.SValue.EmptyList)
            None
          }

        machine.ptx
          .beginExercises(
            packageName = pkgName,
            templateId = templateId,
            targetId = coid,
            contract = contract,
            interfaceId = interfaceId,
            choiceId = choiceId,
            optLocation = machine.getLastLocation,
            consuming = consuming,
            actingParties = controllers,
            choiceObservers = obsrs,
            choiceAuthorizers = choiceAuthorizers,
            byKey = byKey,
            chosenValue = chosenValue,
            version = exerciseVersion,
          ) match {
          case Right(ptx) =>
            machine.ptx = ptx
            machine.metrics.increment(_.txNodeCount)()
            Control.Value(SUnit)
          case Left(err) =>
            Control.Error(err)
        }
      }
    }
  }

  private[this] def getInterfaceInstance(
      machine: Machine[?],
      interfaceId: TypeConId,
      templateId: TypeConId,
  ): Option[InterfaceInstanceDefRef] = {
    def mkRef(parent: TypeConId) =
      InterfaceInstanceDefRef(parent, interfaceId, templateId)

    List(mkRef(templateId), mkRef(interfaceId)) find { ref =>
      machine.compiledPackages.getDefinition(ref).nonEmpty
    }
  }

  private[this] def interfaceInstanceExists(
      machine: Machine[?],
      interfaceId: TypeConId,
      templateId: TypeConId,
  ): Boolean =
    getInterfaceInstance(machine, interfaceId, templateId).nonEmpty

  final case object SBExtractSAnyValue extends UpdateBuiltin(1) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val (_, record) = getSAnyContract(args, 0)
      Control.Value(record)
    }
  }

  /** Fetches the requested contract ID, casts its to the requested interface, computes its view and
    * returns it as an SAny. In addition, if [[soft]] is true, then upgrades the contract to the
    * preferred template version for the same package name, and compares its computed view to that
    * of the old contract. If the two views agree then the upgraded contract is cached and returned.
    */
  final case class SBFetchInterface(interfaceId: TypeConId) extends UpdateBuiltin(1) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val coid = getSContractId(args, 0)
      fetchInterface(machine, coid, interfaceId).run(Control.Value.apply)
    }
  }

  /** Fetches the requested contract ID and:
    *   - authenticates the contract against its contract ID if the contract ID uses a legacy
    *     hashing method
    *   - ensures that the contract is still active according to the contract state machine
    *   - pulls the preferred template with the same package name and qualified ID as that of the
    *     contract
    *   - loads the package of the preferred template
    *   - verifies that the preferred template implements the requested interface
    *   - typechecks and converts to an SValue the argument of the source contract according to the
    *     preferred template
    *   - computes the metadata of the contract according to the preferred template (including the
    *     ensure clause), caches the result, and verifies that it matches the metadata of the source
    *     contract
    *   - authenticates the contract against its contract ID if the contract ID uses the
    *     TypedNormalForm hashing method
    *   - returns the converted argument wrapped in an SAny
    */
  private[this] def fetchInterface(
      machine: UpdateMachine,
      coid: V.ContractId,
      interfaceId: TypeConId,
  ): ContU[SAny] = {

    def processSrcContract(
        srcPackageName: Ref.PackageName,
        srcTmplId: TypeConId,
        srcMetadata: ContractMetadata,
        srcArg: V,
        mbTypedNormalFormAuthenticator: Option[Hash => Boolean],
        forbidLocalContractIds: Boolean,
        forbidTrailingNones: Boolean,
    ): ContU[SAny] =
      for {
        pkgId <- ContU.from(
          machine.packageResolution
            .get(srcPackageName)
            .toRight(IE.UnresolvedPackageName(srcPackageName))
        )
        dstTmplId = srcTmplId.copy(pkg = pkgId)
        _ <- machine.ensurePackageIsLoaded(
          NameOf.qualifiedNameOfCurrentFunc,
          dstTmplId.packageId,
          language.Reference.Template(dstTmplId.toRef),
        )
        _ <- ContU.assert(
          interfaceInstanceExists(machine, interfaceId, dstTmplId),
          IE.ContractDoesNotImplementInterface(interfaceId, coid, dstTmplId),
        )
        dstSArg <- importCreateArg(
          machine,
          Some(coid),
          srcTmplId,
          dstTmplId,
          srcArg,
          forbidLocalContractIds = forbidLocalContractIds,
          forbidTrailingNones = forbidTrailingNones,
        )
        _ <- ensureContractActive(machine, coid, dstTmplId)
        result <- unpackValidateDstContract(
          machine,
          coid,
          srcTmplId,
          srcPackageName,
          srcMetadata,
          dstTmplId,
          dstSArg,
          mbTypedNormalFormAuthenticator,
        )
        (dstTmplId, dstArg, _) = result
      } yield SAny(Ast.TTyCon(dstTmplId), dstArg)

    machine.getIfLocalContract(coid) match {
      case Some((srcTmplId, srcSArg)) =>
        for {
          _ <- ensureContractActive(machine, coid, srcTmplId)
          // We retrieve (or compute for the first time) the contract info of the local contract in order to extract
          // its metadata.
          // We do not need to load the package of srcTmplId because if the contract was created locally, then the
          // package is already loaded.
          srcContractInfo <- getContractInfo(machine, coid, srcTmplId, srcSArg)
          result <- processSrcContract(
            srcPackageName = srcContractInfo.packageName,
            srcTmplId = srcTmplId,
            srcMetadata = srcContractInfo.metadata,
            srcArg = srcContractInfo.createArg,
            mbTypedNormalFormAuthenticator = Some(_ == srcContractInfo.hash),
            forbidLocalContractIds = false,
            forbidTrailingNones = true,
          )
        } yield result
      case None =>
        for {
          entry <- machine.lookupContract(coid)
          (coinst, hashingMethod, authenticator) = entry
          // If hashingMethod is one of the legacy methods, we need to authenticate the contract before normalizing it.
          _ <- authenticateIfLegacyContract(coid, coinst, hashingMethod, authenticator)
          _ <- ensureContractActive(machine, coid, coinst.templateId)
          result <- processSrcContract(
            srcPackageName = coinst.packageName,
            srcTmplId = coinst.templateId,
            srcMetadata = ContractMetadata(
              coinst.signatories,
              coinst.nonSignatoryStakeholders,
              coinst.contractKeyWithMaintainers,
            ),
            srcArg = coinst.createArg,
            mbTypedNormalFormAuthenticator = hashingMethod match {
              case HashingMethod.TypedNormalForm => Some(authenticator)
              case HashingMethod.Legacy | HashingMethod.UpgradeFriendlyUnsafe => None
            },
            forbidLocalContractIds = true,
            forbidTrailingNones = hashingMethod match {
              case HashingMethod.Legacy => false
              case HashingMethod.UpgradeFriendlyUnsafe | HashingMethod.TypedNormalForm => true
            },
          )
        } yield result
    }
  }

  /** $fetchTemplate[T] :: ContractId a
    * -> Optional {key: key, maintainers: List Party} (template key, if present)
    * -> a
    */

  final case class SBFetchTemplate(templateId: TypeConId) extends UpdateBuiltin(1) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val coid = getSContractId(args, 0)
      fetchTemplate(machine, templateId, coid).run(Control.Value.apply)
    }
  }

  final case class SBResolveSBUBeginExercise(
      interfaceId: TypeConId,
      choiceName: ChoiceName,
      consuming: Boolean,
      byKey: Boolean,
      explicitChoiceAuthority: Boolean,
  ) extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Expression = {
      val e = SEBuiltinFun(
        SBUBeginExercise(
          templateId = getSAnyContract(args, 0)._1,
          interfaceId = Some(interfaceId),
          choiceId = choiceName,
          consuming = consuming,
          byKey = false,
          explicitChoiceAuthority = explicitChoiceAuthority,
        )
      )
      Control.Expression(e)
    }
  }

  final case class SBResolveSBUInsertFetchNode(
      interfaceId: TypeConId
  ) extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Expression = {
      val e = SEBuiltinFun(
        SBUInsertFetchNode(
          getSAnyContract(args, 0)._1,
          byKey = false,
          interfaceId = Some(interfaceId),
        )
      )
      Control.Expression(e)
    }
  }

  // Return a definition matching the templateId of a given payload
  sealed class SBResolveVirtual(toDef: Ref.Identifier => SDefinitionRef) extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Expression = {
      val (ty, record) = getSAnyContract(args, 0)
      val e = SEApp(SEVal(toDef(ty)), ArraySeq(record))
      Control.Expression(e)
    }
  }

  final case object SBResolveCreate extends SBResolveVirtual(CreateDefRef.apply)

  // Cmd-mode counterpart of SBResolveCreate: resolves the concrete template from the interface
  // payload and routes the create through CmdCreateDefRef (which emits the Question.Cmd.Create
  // builtin) so that a CmdMachine can interpret it.
  final case object SBCResolveCreate extends SBResolveVirtual(CmdCreateDefRef.apply)

  final case class SBSignatoryInterface(ifaceId: TypeConId)
      extends SBResolveVirtual(SignatoriesDefRef.apply)

  final case class SBObserverInterface(ifaceId: TypeConId)
      extends SBResolveVirtual(ObserversDefRef.apply)

  // This wraps a contract record into an SAny where the type argument corresponds to
  // the record's templateId.
  final case class SBToAnyContract(tplId: TypeConId) extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SAny =
      SAnyContract(tplId, getSRecord(args, 0))
  }

  // Convert an interface to a given template type if possible. Since interfaces are represented
  // by an SAny wrapping the underlying template, we need to check that the SAny type constructor
  // matches the template type, and then return the SAny internal value.
  final case class SBFromInterface(
      dstTplId: TypeConId
  ) extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val (srcTplId, srcArg) = getSAnyContract(args, 0)
      fromInterface(machine, srcTplId, srcArg, dstTplId)
    }
  }

  private[this] def fromInterface[Q](
      machine: Machine[Q],
      srcTplId: TypeConId,
      srcArg: SRecord,
      dstTplId: TypeConId,
  ): Control[Q] =
    if (dstTplId == srcTplId) {
      Control.Value(SOptional(Some(srcArg)))
    } else if (dstTplId.qualifiedName == srcTplId.qualifiedName) {
      val srcPkgName = machine.tmplId2PackageName(dstTplId)
      val dstPkgName = machine.tmplId2PackageName(srcTplId)
      if (srcPkgName == dstPkgName) {
        // This isn't ideal as it's a large uncached computation in a non Update primitive.
        // Ideally this would run in Update, and not iterate the value twice
        // i.e. using an upgrade transformation function directly on SValues
        importCreateArg(
          machine,
          None,
          srcTplId,
          dstTplId,
          srcArg.toNormalizedValue,
          forbidLocalContractIds = false,
          forbidTrailingNones = true,
        ).run(templateArg => Control.Value(SOptional(Some(templateArg))))
      } else {
        Control.Value(SValue.SValue.None)
      }
    } else {
      Control.Value(SValue.SValue.None)
    }

  // Convert an interface to a given template type if possible. Since interfaces are represented
  // by an SAny wrapping the underlying template, we need to check that the SAny type constructor
  // matches the template type, and then return the SAny internal value.
  final case class SBUnsafeFromInterface(
      tplId: TypeConId
  ) extends SBuiltinFun(2) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Nothing] = {
      val coid = getSContractId(args, 0)
      val (tyCon, record) = getSAnyContract(args, 1)
      machine.warn("unsafeFromInterface is deprecated, use fromInterface instead.")
      if (tplId == tyCon) {
        Control.Value(record)
      } else {
        Control.Error(IE.WronglyTypedContract(coid, tplId, tyCon))
      }
    }
  }

  // Convert an interface value to another interface `requiringIfaceId`, if
  // the underlying template implements `requiringIfaceId`. Else return `None`.
  final case class SBFromRequiredInterface(
      requiringIfaceId: TypeConId
  ) extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val (actualTemplateId, record) = getSAnyContract(args, 0)
      if (interfaceInstanceExists(machine, requiringIfaceId, actualTemplateId))
        SOptional(Some(SAnyContract(actualTemplateId, record)))
      else
        SOptional(None)
    }
  }

  // Convert an interface `requiredIfaceId`  to another interface `requiringIfaceId`, if
  // the underlying template implements `requiringIfaceId`. Else throw a fatal
  // `ContractDoesNotImplementRequiringInterface` exception.
  final case class SBUnsafeFromRequiredInterface(
      requiredIfaceId: TypeConId,
      requiringIfaceId: TypeConId,
  ) extends SBuiltinFun(2) {

    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Nothing] = {
      val coid = getSContractId(args, 0)
      val (actualTmplId, record) = getSAnyContract(args, 1)
      if (!interfaceInstanceExists(machine, requiringIfaceId, actualTmplId)) {
        Control.Error(
          IE.ContractDoesNotImplementRequiringInterface(
            requiringIfaceId,
            requiredIfaceId,
            coid,
            actualTmplId,
          )
        )
      } else {
        Control.Value(SAnyContract(actualTmplId, record))
      }
    }
  }

  final case class SBCallInterface(
      ifaceId: TypeConId,
      methodName: MethodName,
  ) extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Nothing] = {
      val (templateId, record) = getSAnyContract(args, 0)
      val ref = getInterfaceInstance(machine, ifaceId, templateId).fold(
        crash(
          s"Attempted to call interface $ifaceId method $methodName on a wrapped " +
            s"template of type $ifaceId, but there's no matching interface instance."
        )
      )(iiRef => InterfaceInstanceMethodDefRef(iiRef, methodName))
      val e = SEApp(SEVal(ref), ArraySeq(record))
      Control.Expression(e)
    }
  }

  final case class SBViewInterface(
      ifaceId: TypeConId
  ) extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val (templateId, record) = getSAnyContract(args, 0)

      val ref = getInterfaceInstance(machine, ifaceId, templateId).fold(
        crash(
          s"Attempted to call view for interface $ifaceId on a wrapped " +
            s"template of type $ifaceId, but there's no matching interface instance."
        )
      )(iiRef => InterfaceInstanceViewDefRef(iiRef))
      executeExpression(machine, SEApp(SEVal(ref), ArraySeq(record))) { view =>
        // Check that the view is serializable
        val _ = view.toNormalizedValue
        Control.Value(view)
      }
    }
  }

  /** $insertFetch[tid] :: ContractId a
    * -> Optional {key: key, maintainers: List Party} (template key, if present)
    * -> a
    */
  final case class SBUInsertFetchNode(
      templateId: TypeConId,
      byKey: Boolean,
      interfaceId: Option[TypeConId],
  ) extends UpdateBuiltin(1) {

    protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val coid = getSContractId(args, 0)
      val resultContU = for {
        templateArg <- fetchTemplate(machine, templateId, coid)
        contract <- getContractInfo(machine, coid, templateId, templateArg)
      } yield (contract, templateArg)
      resultContU.run { case (contract, templateArg) =>
        val version = machine.assignSerializationVersion(hasKey = contract.keyOpt.isDefined)
        machine.ptx.insertFetch(
          coid = coid,
          contract = contract,
          optLocation = machine.getLastLocation,
          byKey = byKey,
          version = version,
          interfaceId = interfaceId,
        ) match {
          case Right(ptx) =>
            machine.ptx = ptx
            machine.metrics.increment(_.txNodeCount)()
            machine.metrics.increment(_.fetchNodeCount)()
            Control.Value(templateArg)
          case Left(err) =>
            Control.Error(err)
        }
      }
    }
  }

  final case class SBUUnpackTemplate(dstTmplId: TypeConId) extends UpdateBuiltin(2) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val coid = getSContractId(args, 0)
      val resultContU = for {
        templateArg <- unpackContract(machine, dstTmplId, coid)
        contract <- getContractInfo(machine, coid, dstTmplId, templateArg)
      } yield (contract, templateArg)
      resultContU.run { case (contract, templateArg) =>
        machine.ptx = machine.ptx.insertUnpack(
          coid = coid,
          contract = contract,
          optLocation = machine.getLastLocation,
        )
        Control.Value(templateArg)
      }
    }

    private[this] def unpackContract(
        machine: UpdateMachine,
        dstTmplId: TypeConId,
        coid: V.ContractId,
    ): ContU[SValue] = {

      def processSrcContract(
          srcTmplId: TypeConId,
          srcPkgName: Ref.PackageName,
          srcMetadata: ContractMetadata,
          srcArg: V,
          mbTypedNormalFormAuthenticator: Option[Hash => Boolean],
          forbidLocalContractIds: Boolean,
          forbidTrailingNones: Boolean,
      ): ContU[SValue] =
        if (srcTmplId.qualifiedName != dstTmplId.qualifiedName)
          ContU.throwError(
            IE.WronglyTypedContract(coid, dstTmplId, srcTmplId)
          )
        else
          for {
            _ <- machine.ensurePackageIsLoaded(
              NameOf.qualifiedNameOfCurrentFunc,
              dstTmplId.packageId,
              language.Reference.Template(dstTmplId.toRef),
            )
            dstSArg <- importCreateArg(
              machine,
              Some(coid),
              srcTmplId,
              dstTmplId,
              srcArg,
              forbidLocalContractIds = forbidLocalContractIds,
              forbidTrailingNones = forbidTrailingNones,
            )
            result <- unpackValidateDstContract(
              machine,
              coid,
              srcTmplId,
              srcPkgName,
              srcMetadata,
              dstTmplId,
              dstSArg,
              mbTypedNormalFormAuthenticator,
            )
            (_, value, _) = result
          } yield value

      machine.getIfLocalContract(coid) match {
        case Some((srcTmplId, srcSArg)) =>
          if (srcTmplId == dstTmplId)
            ContU.pure(srcSArg)
          else
            for {
              srcContractInfo <- getContractInfo(
                machine,
                coid,
                srcTmplId,
                srcSArg,
              )
              result <- processSrcContract(
                srcTmplId = srcTmplId,
                srcPkgName = srcContractInfo.packageName,
                srcMetadata = srcContractInfo.metadata,
                srcArg = srcContractInfo.createArg,
                mbTypedNormalFormAuthenticator = Some(_ == srcContractInfo.hash),
                forbidLocalContractIds = false,
                forbidTrailingNones = true,
              )
            } yield result
        case None =>
          for {
            entry <- machine.lookupContract(coid)
            (coinst, hashingMethod, authenticator) = entry
            _ <- authenticateIfLegacyContract(coid, coinst, hashingMethod, authenticator)
            result <- processSrcContract(
              srcTmplId = coinst.templateId,
              srcPkgName = coinst.packageName,
              srcMetadata = ContractMetadata(
                coinst.signatories,
                coinst.nonSignatoryStakeholders,
                coinst.contractKeyWithMaintainers,
              ),
              srcArg = coinst.createArg,
              mbTypedNormalFormAuthenticator = hashingMethod match {
                case HashingMethod.TypedNormalForm => Some(authenticator)
                case HashingMethod.Legacy | HashingMethod.UpgradeFriendlyUnsafe => None
              },
              forbidLocalContractIds = true,
              forbidTrailingNones = hashingMethod match {
                case HashingMethod.Legacy => false
                case HashingMethod.UpgradeFriendlyUnsafe | HashingMethod.TypedNormalForm => true
              },
            )
          } yield result
      }
    }
  }

  final case class SBUUnpackInterface(ifaceId: TypeConId) extends UpdateBuiltin(2) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      val coid = getSContractId(args, 0)
      val resultContU = for {
        iface <- unpackIface(machine, ifaceId, coid)
        scrTmplId = iface.ty match {
          case Ast.TTyCon(tycon) => tycon
          case other => crash(s"unexpected type ${other.pretty} in interface")
        }
        contract <- getContractInfo(machine, coid, scrTmplId, iface.value)
      } yield (contract, iface)
      resultContU.run { case (contract, templateArg) =>
        machine.ptx = machine.ptx.insertUnpack(
          coid = coid,
          contract = contract,
          optLocation = machine.getLastLocation,
        )
        Control.Value(templateArg)
      }
    }

    private[this] def unpackIface(
        machine: UpdateMachine,
        ifaceId: TypeConId,
        coid: V.ContractId,
    ): ContU[SAny] = {

      def processSrcContract(
          srcPackageName: Ref.PackageName,
          srcTmplId: TypeConId,
          srcMetadata: ContractMetadata,
          srcArg: V,
          mbTypedNormalFormAuthenticator: Option[Hash => Boolean],
          forbidLocalContractIds: Boolean,
          forbidTrailingNones: Boolean,
      ): ContU[SAny] =
        for {
          pkgId <- ContU.from(
            machine.packageResolution
              .get(srcPackageName)
              .toRight(IE.UnresolvedPackageName(srcPackageName))
          )
          dstTmplId = srcTmplId.copy(pkg = pkgId)
          _ <- machine.ensurePackageIsLoaded(
            NameOf.qualifiedNameOfCurrentFunc,
            dstTmplId.packageId,
            language.Reference.Template(dstTmplId.toRef),
          )
          _ <- ContU.assert(
            interfaceInstanceExists(machine, ifaceId, dstTmplId),
            IE.ContractDoesNotImplementInterface(ifaceId, coid, dstTmplId),
          )
          dstSArg <- importCreateArg(
            machine,
            Some(coid),
            srcTmplId,
            dstTmplId,
            srcArg,
            forbidLocalContractIds = forbidLocalContractIds,
            forbidTrailingNones = forbidTrailingNones,
          )
          result <- unpackValidateDstContract(
            machine,
            coid,
            srcTmplId,
            srcPackageName,
            srcMetadata,
            dstTmplId,
            dstSArg,
            mbTypedNormalFormAuthenticator,
          )
          (dstTmplId, dstArg, _) = result
        } yield SAny(Ast.TTyCon(dstTmplId), dstArg)

      machine.getIfLocalContract(coid) match {
        case Some((srcTmplId, srcSArg)) =>
          for {
            srcContractInfo <- getContractInfo(machine, coid, srcTmplId, srcSArg)
            result <- processSrcContract(
              srcPackageName = srcContractInfo.packageName,
              srcTmplId = srcTmplId,
              srcMetadata = srcContractInfo.metadata,
              srcArg = srcContractInfo.createArg,
              mbTypedNormalFormAuthenticator = Some(_ == srcContractInfo.hash),
              forbidLocalContractIds = false,
              forbidTrailingNones = true,
            )
          } yield result
        case None =>
          for {
            entry <- machine.lookupContract(coid)
            (coinst, hashingMethod, authenticator) = entry
            // If hashingMethod is one of the legacy methods, we need to authenticate the contract before normalizing it.
            _ <- authenticateIfLegacyContract(coid, coinst, hashingMethod, authenticator)
            result <- processSrcContract(
              srcPackageName = coinst.packageName,
              srcTmplId = coinst.templateId,
              srcMetadata = ContractMetadata(
                coinst.signatories,
                coinst.nonSignatoryStakeholders,
                coinst.contractKeyWithMaintainers,
              ),
              srcArg = coinst.createArg,
              mbTypedNormalFormAuthenticator = hashingMethod match {
                case HashingMethod.TypedNormalForm => Some(authenticator)
                case HashingMethod.Legacy | HashingMethod.UpgradeFriendlyUnsafe => None
              },
              forbidLocalContractIds = true,
              forbidTrailingNones = hashingMethod match {
                case HashingMethod.Legacy => false
                case HashingMethod.UpgradeFriendlyUnsafe | HashingMethod.TypedNormalForm => true
              },
            )
          } yield result
      }
    }
  }

  private[this] abstract class KeyOperation(
      final val name: String,
      // if false, feed n with 1
      // if true, take n as snd argument on the stack
      final val needN: Boolean,
  ) {
    val templateId: TypeConId

    final val arity: Int = if (needN) 2 else 1

    def handleKnownInputKey(
        machine: UpdateMachine,
        key: GlobalKeyWithMaintainers,
        result: KeyMapping,
        payloads: List[SValue],
    ): Control[Nothing]

    def authorizeLookup(
        machine: UpdateMachine,
        key: GlobalKeyWithMaintainers,
    ): Either[IE, Unit]

  }

  object SPair {
    private val fieldNames =
      ImmArray(Ref.Name.assertFromString("_1"), Ref.Name.assertFromString("_2"))

    def apply(fst: SValue, snd: SValue) =
      SValue.SRecord(
        stablepackages.StablePackagesV2.Tuple2,
        fieldNames,
        ArraySeq(fst, snd),
      )
  }

  private[this] object KeyOperation {
    final class Fetch(override val templateId: TypeConId)
        extends KeyOperation("FetchByKey", needN = false) {

      override def handleKnownInputKey(
          machine: UpdateMachine,
          key: GlobalKeyWithMaintainers,
          result: KeyMapping,
          payloads: List[SValue],
      ): Control[Nothing] =
        result.queue.headOption match {
          case Some(coid) =>
            Control.Value(SContractId(coid))
          case None =>
            Control.Error(IE.ContractKeyNotFound(key.globalKey))
        }

      override def authorizeLookup(
          machine: UpdateMachine,
          key: GlobalKeyWithMaintainers,
      ): Right[Nothing, Unit] =
        Right(())
    }

    final class QueryNByKey(override val templateId: TypeConId)
        extends KeyOperation("QueryNByKey", needN = true) {

      override def handleKnownInputKey(
          machine: UpdateMachine,
          key: GlobalKeyWithMaintainers,
          result: KeyMapping,
          payloads: List[SValue],
      ): Control[Nothing] = {
        machine.ptx = machine.ptx.insertQueryByKey(
          optLocation = machine.getLastLocation,
          key = key,
          result = result,
          keyVersion = machine.assignSerializationVersion(hasKey = true),
        )
        machine.metrics.increment(_.txNodeCount)()
        Control.Value(
          SOptional(
            Some(
              SList(
                (result.queue.view.map(SContractId(_)) zip payloads)
                  .map { case (cid, payload) => SValue.SPair(cid, payload) }
                  .to(FrontStack)
              )
            )
          )
        )
      }

      override def authorizeLookup(
          machine: UpdateMachine,
          key: GlobalKeyWithMaintainers,
      ): Either[IE, Unit] =
        machine.ptx.authorizeQueryByKey(machine.getLastLocation, key)
    }
  }

  private[speedy] sealed abstract class SBUKeyBuiltin(
      operation: KeyOperation
  ) extends UpdateBuiltin(operation.arity) {

    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {

      import cats.implicits.*
      val templateId = operation.templateId
      val keyValue = args(0)

      val n =
        if (operation.needN)
          (getSInt64(args, 1) min MaxContractKeyFetches.toLong).toInt
        else
          1

      if (n < 1) {
        // TODO (#31849): add a proper error
        crash(s"Invalid argument n for ${operation.name}: $n. Expected a positive integer.")
      }

      val pkgName = machine.tmplId2PackageName(templateId)
      val cachedKey =
        extractKey(NameOf.qualifiedNameOfCurrentFunc, pkgName, templateId, keyValue)
      val gkey = cachedKey.globalKey

      def loop(
          queryResult: Either[
            NeedKey[CSMJournal],
            Either[TransactionError, (KeyMapping, CSMJournal)],
          ]
      ): ContU[(KeyMapping, List[SValue])] =
        queryResult match {
          case Left(NeedKey(m, mbToken, resume)) =>
            for {
              entry <- machine.needKeys(
                NameOf.qualifiedNameOfCurrentFunc,
                cachedKey.globalKey,
                m,
                mbToken,
              )
              (result, newMbtoken) = entry
              // This check is superseded by `checkContractUpgradable`. We keep it here only when
              // `errorOnContractKeyHashMismatch` is off (PV36) to be 100% sure we do not break
              // backward compatibility.
              _ = if (!machine.interpretationConfig.errorOnContractKeyHashMismatch)
                result.foreach { case (contract, _, _) =>
                  if (contract.contractKeyWithMaintainers.forall(_.globalKey != gkey))
                    crash(
                      s"""Contract key mismatch: the ledger returned a contract whose key does not match the requested key.
                         | Requested key: $gkey
                         | Returned contract id: ${contract.contractId}
                         | Returned contract template: ${contract.templateId}
                         | Returned contract key: ${contract.contractKeyWithMaintainers
                          .map(_.globalKey)
                          .getOrElse("<no key>")}
                         |""".stripMargin
                    )
                }
              result <- loop(resume(result.view.map(_._1.contractId), newMbtoken))
            } yield result
          case Right(Right((mapping, next))) =>
            for {
              payloads <- mapping.queue.toList.traverse(fetchTemplate(machine, templateId, _))
              _ = machine.ptx = machine.ptx.copy(csmJournal = next)
            } yield (mapping, payloads)
          case Right(Left(error)) =>
            ContU.throwError(convTxError(machine.ptx.nodes, operation.name, error))
        }

      val resultContU = for {
        _ <- ContU.assert(
          cachedKey.maintainers.nonEmpty,
          IE.FetchEmptyContractKeyMaintainers(
            cachedKey.globalKey.templateId,
            cachedKey.value,
            cachedKey.globalKey.packageName,
          ),
        )
        _ <- ContU.from(operation.authorizeLookup(machine, cachedKey))
        result <- loop(machine.ptx.csmJournal.queryNByKey(gkey, n))
      } yield result

      resultContU.run { case (keyMapping, payloads) =>
        operation.handleKnownInputKey(machine, cachedKey, keyMapping, payloads)
      }
    }
  }

  /** $fetchKey[T] :: { key: key, maintainers: List Party }
    * -> ContractId T Does not insert node.
    */
  final case class SBUFetchKey(
      templateId: TypeConId
  ) extends SBUKeyBuiltin(new KeyOperation.Fetch(templateId))

  /** $queryNByKey[T] :: { key: key, n: Int, maintainers: List Party }
    * -> Maybe (ContractId T) Inserts a QueryByKey node
    */
  final case class SBUQueryNByKey(
      templateId: TypeConId
  ) extends SBUKeyBuiltin(new KeyOperation.QueryNByKey(templateId))

  /** $getTime :: Token -> Timestamp */
  final case object SBUGetTime extends UpdateBuiltin(1) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      checkToken(args, 0)
      machine.needTime.run { time =>
        machine.setTimeBoundaries(Time.Range(time, time))
        Control.Value(STimestamp(time))
      }
    }
  }

  /** $ledgerTimeLT: Timestamp -> Token -> Bool */
  final case object SBULedgerTimeLT extends UpdateBuiltin(2) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      checkToken(args, 1)

      val time = getSTimestamp(args, 0)

      machine.needTime.run { now =>
        val Time.Range(lb, ub) = machine.getTimeBoundaries

        if (now < time) {
          machine.setTimeBoundaries(
            Time.Range(lb, ub.min(time.subtract(Duration.of(1, ChronoUnit.MICROS))))
          )

          Control.Value(SBool(true))
        } else {
          machine.setTimeBoundaries(Time.Range(lb.max(time), ub))

          Control.Value(SBool(false))
        }
      }
    }
  }

  /** $pure :: a -> Token -> a */
  final case object SBPure extends SBuiltinFun(2) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Value = {
      checkToken(args, 1)
      Control.Value(args(0))
    }
  }

  /** $trace :: Text -> a -> a */
  final case object SBTrace extends SBuiltinFun(2) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Value = {
      val message = getSText(args, 0)
      machine.trace(message)
      Control.Value(args(1))
    }
  }

  /** $userError :: Text -> Error */
  final case object SBUserError extends SBuiltinFun(1) {

    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Error =
      Control.Error(IE.UserError(getSText(args, 0)))
  }

  final class NotImplement(description: String, arity: Int) extends SBuiltinFun(arity) {

    /** Execute the builtin with 'arity' number of arguments in 'args'. Updates the machine state
      * accordingly.
      */
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] =
      crash(s"$description not implemented")
  }

  /** $templatePreconditionViolated[T] :: T -> Error */
  final case class SBTemplatePreconditionViolated(templateId: Identifier) extends SBuiltinFun(1) {

    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control.Error =
      Control.Error(
        IE.TemplatePreconditionViolated(templateId, None, args(0).toUnnormalizedValue)
      )
  }

  /** $throw :: AnyException -> a */
  final case object SBThrow extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val excep = getSAny(args, 0)
      machine.throwException(excep)
    }
  }

  /** $try-handler :: Optional (Token -> a) -> AnyException -> Token -> a (or re-throw) */
  final case object SBTryHandler extends SBuiltinFun(3) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val opt = getSOptional(args, 0)
      val excep = getSAny(args, 1)
      checkToken(args, 2)
      opt match {
        case None =>
          machine.lookForNextHandler(excep) // re-throw
        case Some(handler) =>
          machine.exceptionCaught()
          handler match {
            case handler: SPAP => machine.enterApplication(handler, ArraySeq(SEValue(SToken)))
            case _ => crash(s"Expected SPAP, got $handler")
          }
      }
    }
  }

  /** $any-exception-message :: AnyException -> Text */
  final case object SBAnyExceptionMessage extends SBuiltinFun(1) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Nothing] = {
      val exception = getSAnyException(args, 0)
      exception.id match {
        case ValueArithmeticError.tyCon =>
          Control.Value(exception.values(0))
        case tyCon =>
          val e = SEApp(SEVal(ExceptionMessageDefRef(tyCon)), ArraySeq(exception))
          Control.Expression(e)
      }
    }
  }

  /** $to_any :: t
    * -> Any (where t = ty)
    */
  final case class SBToAny(ty: Ast.Type) extends SBuiltinPure(1) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SAny =
      SAny(ty, args(0))
  }

  /** $from_any :: Any
    * -> Optional t (where t = expectedType)
    */
  final case class SBFromAny(expectedTy: Ast.Type) extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val any = getSAny(args, 0)
      if (any.ty == expectedTy) SOptional(Some(any.value)) else SValue.SValue.None
    }
  }

  /** $interface_template_type_rep :: t
    * -> TypeRep (where t = TTyCon(_))
    */
  final case class SBInterfaceTemplateTypeRep(tycon: TypeConId) extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): STypeRep = {
      val (tyCon, _) = getSAnyContract(args, 0)
      STypeRep(Ast.TTyCon(tyCon))
    }
  }

  /** $type_rep_ty_con_name :: TypeRep
    * -> Optional Text
    */
  final case object SBTypeRepTyConName extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional =
      getSTypeRep(args, 0) match {
        case Ast.TTyCon(name) => SOptional(Some(SText(name.toString)))
        case _ => SOptional(None)
      }
  }

  /** EQUAL_LIST :: (a -> a -> Bool) -> [a] -> [a] -> Bool */
  final case object SBEqualList extends SBuiltinFun(3) {

    private val equalListBody: SExpr =
      SECaseAtomic( // case xs of
        SELocA(1),
        ArraySeq(
          SCaseAlt(
            SCPNil, // nil ->
            SECaseAtomic( // case ys of
              SELocA(2),
              ArraySeq(
                SCaseAlt(SCPNil, SEValue.True), // nil -> True
                SCaseAlt(SCPDefault, SEValue.False),
              ),
            ), // default -> False
          ),
          SCaseAlt( // cons x xss ->
            SCPCons,
            SECaseAtomic( // case ys of
              SELocA(2),
              ArraySeq(
                SCaseAlt(SCPNil, SEValue.False), // nil -> False
                SCaseAlt( // cons y yss ->
                  SCPCons,
                  SELet1( // let sub = (f y x) in
                    SEAppAtomicGeneral(
                      SELocA(0), // f
                      ArraySeq(
                        SELocS(2), // y
                        SELocS(4),
                      ),
                    ), // x
                    SECaseAtomic( // case (f y x) of
                      SELocS(1),
                      ArraySeq(
                        SCaseAlt(
                          SCPBuiltinCon(Ast.BCTrue), // True ->
                          SEAppAtomicGeneral(
                            SEBuiltinFun(SBEqualList), // single recursive occurrence
                            ArraySeq(
                              SELocA(0), // f
                              SELocS(2), // yss
                              SELocS(4),
                            ),
                          ), // xss
                        ),
                        SCaseAlt(SCPBuiltinCon(Ast.BCFalse), SEValue.False), // False -> False
                      ),
                    ),
                  ),
                ),
              ),
            ),
          ),
        ),
      )

    private val closure: SPAP = {
      val frame = ArraySeq.empty[SValue]
      val arity = 3
      SPAP(PClosure(Profile.LabelUnset, equalListBody, frame), ArraySeq.empty, arity)
    }

    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Q] = {
      val f = args(0)
      val xs = args(1)
      val ys = args(2)
      machine.enterApplication(
        closure,
        ArraySeq(SEValue(f), SEValue(xs), SEValue(ys)),
      )
    }

  }

  /** $failWithStatus :: Text -> FailureCategory (Int64) -> Text -> TextMap Text -> a */
  final case object SBFailWithStatus extends SBuiltinFun(4) {
    override private[speedy] def execute[Q](
        args: ArraySeq[SValue],
        machine: Machine[Q],
    ): Control[Nothing] = {
      val errorId = getSText(args, 0)
      val categoryId = getSInt64(args, 1)
      val errorMessage = getSText(args, 2)
      val meta = getSMap(args, 3) match {
        case smap @ SMap(true, treeMap) =>
          treeMap.toMap.map {
            case (SText(key), SText(value)) => (key, value)
            case _ => unexpectedType(0, "TextMap Text", smap)
          }
        case otherwise => unexpectedType(0, "TextMap Text", otherwise)
      }

      Control.Error(IE.FailureStatus(errorId, categoryId.toInt, errorMessage, meta))
    }
  }

  final case class SBCCreate(tmplId: TypeConId) extends CmdBuiltin(1) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val record = getSRecord(args, 0)
      Question.Cmd.Create(tmplId, record, machine.getLastLocation)
    }
  }

  final case class SBCFetchTemplate(tmplId: TypeConId) extends CmdBuiltin(1) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val coid = getSContractId(args, 0)
      Question.Cmd.FetchTemplate(tmplId, coid, machine.getLastLocation)
    }
  }

  final case class SBCFetchByKey(tmplId: TypeConId) extends CmdBuiltin(1) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val key = args(0)
      Question.Cmd.FetchByKey(tmplId, key, machine.getLastLocation)
    }
  }

  final case class SBCExerciseTemplate(ifaceId: TypeConId, choiceName: ChoiceName)
      extends CmdBuiltin(2) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val coid = getSContractId(args, 0)
      val arg = args(1)
      Question.Cmd.ExerciseTemplate(ifaceId, coid, choiceName, arg, machine.getLastLocation)
    }
  }

  final case class SBCFetchInterface(ifaceId: TypeConId) extends CmdBuiltin(1) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val coid = getSContractId(args, 0)
      Question.Cmd.FetchInterface(ifaceId, coid, machine.getLastLocation)
    }
  }

  final case class SBCExerciseInterface(ifaceId: TypeConId, choiceName: ChoiceName)
      extends CmdBuiltin(2) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val coid = getSContractId(args, 0)
      val arg = args(1)
      Question.Cmd.ExerciseInterface(ifaceId, coid, choiceName, arg, machine.getLastLocation)
    }
  }

  final case class SBCQueryContractKey(tmplId: TypeConId) extends CmdBuiltin(2) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val n = (getSInt64(args, 0) min MaxContractKeyFetches.toLong).toInt
      val key = args(1)
      Question.Cmd.QueryContractKey(tmplId, key, n, machine.getLastLocation)
    }
  }

  final case class SBCExerciseByKey(
      tmplId: TypeConId,
      choiceName: ChoiceName,
  ) extends CmdBuiltin(2) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val key = args(0)
      val arg = args(1)
      Question.Cmd.ExerciseByKey(tmplId, key, choiceName, arg, machine.getLastLocation)
    }
  }

  final case object SBCNeedExternalCall extends CmdBuiltin(4) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val extensionId = getSText(args, 0)
      val functionId = getSText(args, 1)
      val configHex = getSText(args, 2)
      val inputHex = getSText(args, 3)
      Question.Cmd.ExternalCall(extensionId, functionId, configHex, inputHex)
    }
  }

  final case object SBCGetTime extends CmdBuiltin(0) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = Question.Cmd.GetTime
  }

  final case object SBCCheckLedgerTimeLT extends CmdBuiltin(1) {
    override protected def executeCmd(
        args: ArraySeq[SValue],
        machine: CmdMachine,
    ): Question.Cmd = {
      val time = getSTimestamp(args, 0)
      Question.Cmd.CheckLedgerTimeLT(time)
    }
  }

  object SBExperimental {

    private final object SBExperimentalAnswer extends SBuiltinFun(1) {
      override private[speedy] def execute[Q](
          args: ArraySeq[SValue],
          machine: Machine[Q],
      ): Control.Value =
        Control.Value(SInt64(42L))
    }

    // Test-only fault injection: a well-typed program cannot otherwise reach an internal error.
    private final object SBExperimentalInternalError extends SBuiltinFun(1) {
      override private[speedy] def execute[Q](
          args: ArraySeq[SValue],
          machine: Machine[Q],
      ): Control.Value =
        throw new Error("InternalError")
    }

    // TODO: move this into the speedy compiler code
    private val mapping: Map[String, compileTime.SExpr] =
      List(
        "ANSWER" -> SBExperimentalAnswer,
        "INTERNAL_ERROR" -> SBExperimentalInternalError,
      ).view.map { case (name, builtin) => name -> compileTime.SEBuiltin(builtin) }.toMap

    def apply(name: String): compileTime.SExpr =
      mapping.getOrElse(
        name,
        SBUserError(compileTime.SEValue(SText(s"experimental $name not supported."))),
      )

  }

  final case class SBUSetLastCommand(cmd: Command) extends UpdateBuiltin(1) {
    override protected def executeUpdate(
        args: ArraySeq[SValue],
        machine: UpdateMachine,
    ): Control[Question.Update] = {
      machine.lastCommand = Some(cmd)
      Control.Value(args(0))
    }
  }

  private[this] def extractParties(where: String, v: SValue): TreeSet[Party] =
    v match {
      case SList(vs) =>
        TreeSet.empty(Party.ordering) ++ vs.iterator.map {
          case SParty(p) => p
          case x =>
            throw SError.Crash(where, s"non-party value in list: $x")
        }
      case SParty(p) =>
        TreeSet(p)(Party.ordering)
      case _ =>
        throw SError.Crash(where, s"value not a list of parties or party: $v")
    }

  private[this] val keyWithMaintainersStructFields: Struct[Unit] =
    Struct.assertFromNameSeq(List(Ast.keyFieldName, Ast.maintainersFieldName))

  private[this] val keyIdx = keyWithMaintainersStructFields.indexOf(Ast.keyFieldName)
  private[this] val maintainerIdx = keyWithMaintainersStructFields.indexOf(Ast.maintainersFieldName)

  private[this] def extractKey(
      location: String,
      pkgName: PackageName,
      templateId: TypeConId,
      v: SValue,
  ): GlobalKeyWithMaintainers =
    v match {
      case SStruct(_, vals) =>
        val keyValue = vals(keyIdx)
        val gkey = Speedy.Machine.assertGlobalKey(pkgName, templateId, keyValue)
        GlobalKeyWithMaintainers(
          gkey,
          extractParties(NameOf.qualifiedNameOfCurrentFunc, vals(maintainerIdx)),
        )
      case _ => throw SError.Crash(location, s"Invalid key with maintainers: $v")
    }

  private[this] val contractInfoStructFieldNames =
    List("type", "value", "signatories", "observers", "mbKey").map(
      Ref.Name.assertFromString
    )

  private[this] val contractInfoPositionStruct =
    Struct.assertFromSeq(contractInfoStructFieldNames.zipWithIndex)

  private[this] val List(
    contractInfoStructTypeFieldIdx,
    contractInfoStructArgIdx,
    contractInfoStructSignatoriesIdx,
    contractInfoStructObserversIdx,
    contractInfoStructKeyIdx,
  ) = contractInfoStructFieldNames.map(contractInfoPositionStruct.indexOf): @nowarn(
    "msg=match may not be exhaustive"
  )

  private[speedy] val SBuildContractInfoStruct =
    SBuiltinFun.SBStructCon(contractInfoPositionStruct)

  private[this] def extractContractInfo(
      assignSerializationVersion: Boolean => SerializationVersion,
      tmplId2PackageName: TypeConId => PackageName,
      contractInfoStruct: SValue,
  ): ContractInfo =
    contractInfoStruct match {
      case SStruct(_, vals) if vals.size == contractInfoPositionStruct.size =>
        val templateId = vals(contractInfoStructTypeFieldIdx) match {
          case STypeRep(Ast.TTyCon(tycon)) => tycon
          case v =>
            throw SError.Crash(
              NameOf.qualifiedNameOfCurrentFunc,
              s"Invalid contract info struct: $v",
            )
        }
        val pkgName = tmplId2PackageName(templateId)
        val mbKey = vals(contractInfoStructKeyIdx) match {
          case SOptional(mbKey) =>
            mbKey.map(
              extractKey(NameOf.qualifiedNameOfCurrentFunc, pkgName, templateId, _)
            )
          case v =>
            throw SError.Crash(
              NameOf.qualifiedNameOfCurrentFunc,
              s"Expected optional key with maintainers, got: $v",
            )
        }
        val svalue = vals(contractInfoStructArgIdx)
        val hash = SValueHash.assertHashContractInstance(pkgName, templateId.qualifiedName, svalue)
        ContractInfo(
          version = assignSerializationVersion(mbKey.isDefined),
          packageName = pkgName,
          templateId = templateId,
          createArg = svalue.toNormalizedValue,
          hash = hash,
          signatories = extractParties(
            NameOf.qualifiedNameOfCurrentFunc,
            vals(contractInfoStructSignatoriesIdx),
          ),
          observers = extractParties(
            NameOf.qualifiedNameOfCurrentFunc,
            vals(contractInfoStructObserversIdx),
          ),
          keyOpt = mbKey,
        )
      case v =>
        throw SError.Crash(NameOf.qualifiedNameOfCurrentFunc, s"Invalid contract info struct: $v")
    }

  /** Fetches the requested contract ID and:
    *   - authenticates the contract against its contract ID if the contract ID uses a legacy
    *     hashing method
    *   - ensures that the contract is still active according to the contract state machine
    *   - verifies that the source template's qualified name matches that of the target template
    *   - loads the package of the target template
    *   - typechecks and converts to an SValue the argument of the source contract according to the
    *     target template
    *   - computes the metadata of the contract according to the target template (including the
    *     ensure clause), caches the result, and verifies that it matches the metadata of the source
    *     contract
    *   - authenticates the contract against its contract ID if the contract ID uses the
    *     TypedNormalForm hashing method
    *   - returns the converted argument
    */
  private[this] def fetchTemplate(
      machine: UpdateMachine,
      dstTmplId: TypeConId,
      coid: V.ContractId,
  ): ContU[SValue] = {

    def processSrcContract(
        srcTmplId: TypeConId,
        srcPkgName: Ref.PackageName,
        srcMetadata: ContractMetadata,
        srcArg: V,
        mbTypedNormalFormAuthenticator: Option[Hash => Boolean],
        forbidLocalContractIds: Boolean,
        forbidTrailingNones: Boolean,
    ): ContU[SValue] =
      if (srcTmplId.qualifiedName != dstTmplId.qualifiedName)
        ContU.throwError(
          IE.WronglyTypedContract(coid, dstTmplId, srcTmplId)
        )
      else
        for {
          _ <- machine.ensurePackageIsLoaded(
            NameOf.qualifiedNameOfCurrentFunc,
            dstTmplId.packageId,
            language.Reference.Template(dstTmplId.toRef),
          )
          dstSArg <- importCreateArg(
            machine,
            Some(coid),
            srcTmplId,
            dstTmplId,
            srcArg,
            forbidLocalContractIds = forbidLocalContractIds,
            forbidTrailingNones = forbidTrailingNones,
          )
          _ <- ensureContractActive(machine, coid, dstTmplId)
          result <- unpackValidateDstContract(
            machine,
            coid,
            srcTmplId,
            srcPkgName,
            srcMetadata,
            dstTmplId,
            dstSArg,
            mbTypedNormalFormAuthenticator,
          )
          (_, value, _) = result
        } yield value

    machine.getIfLocalContract(coid) match {
      case Some((srcTmplId, srcSArg)) =>
        ensureContractActive(machine, coid, srcTmplId).flatMap { _ =>
          // If the local contract has the same package ID as the target template ID, then we don't need to
          // import its value and validate its contract info again.
          if (srcTmplId == dstTmplId)
            ContU.pure(srcSArg)
          else
            // We retrieve (or compute for the first time) the contract info of the local contract in order to extract
            // its metadata.
            // We do not need to load the package of srcTmplId because if the contract was created locally, then the
            // package is already loaded.
            for {
              srcContractInfo <- getContractInfo(
                machine,
                coid,
                srcTmplId,
                srcSArg,
              )
              result <- processSrcContract(
                srcTmplId = srcTmplId,
                srcPkgName = srcContractInfo.packageName,
                srcMetadata = srcContractInfo.metadata,
                srcArg = srcContractInfo.createArg,
                mbTypedNormalFormAuthenticator = Some(_ == srcContractInfo.hash),
                forbidLocalContractIds = false,
                forbidTrailingNones = true,
              )
            } yield result
        }
      case None =>
        for {
          entry <- machine.lookupContract(coid)
          (coinst, hashingMethod, authenticator) = entry
          _ <- authenticateIfLegacyContract(coid, coinst, hashingMethod, authenticator)
          _ <- ensureContractActive(machine, coid, coinst.templateId)
          result <- processSrcContract(
            srcTmplId = coinst.templateId,
            srcPkgName = coinst.packageName,
            srcMetadata = ContractMetadata(
              coinst.signatories,
              coinst.nonSignatoryStakeholders,
              coinst.contractKeyWithMaintainers,
            ),
            srcArg = coinst.createArg,
            mbTypedNormalFormAuthenticator = hashingMethod match {
              case HashingMethod.TypedNormalForm => Some(authenticator)
              case HashingMethod.Legacy | HashingMethod.UpgradeFriendlyUnsafe => None
            },
            forbidLocalContractIds = true,
            forbidTrailingNones = hashingMethod match {
              case HashingMethod.Legacy => false
              case HashingMethod.UpgradeFriendlyUnsafe | HashingMethod.TypedNormalForm => true
            },
          )
        } yield result
    }
  }

  /** A method called after fetching and upgrading a contract, which:
    *   - computes the metadata of the contract according to the target template (including the
    *     ensure clause), caches the result, and verifies that it matches the metadata of the source
    *     contract
    *   - enforces limits on input contracts, signatories, and observers
    *   - if [mbTypedNormalFormAuthenticator] is defined, authenticates the contract info using
    *     SValueHash
    *
    * Assumes that the package of [dstTmplId] is already loaded.
    */
  private[this] def unpackValidateDstContract(
      machine: UpdateMachine,
      coid: V.ContractId,
      srcTmplId: TypeConId,
      srcPkgName: Ref.PackageName,
      srcContractMetadata: ContractMetadata,
      dstTmplId: TypeConId,
      dstTmplArg: SValue,
      mbTypedNormalFormAuthenticator: Option[Hash => Boolean],
  ): ContU[(TypeConId, SValue, ContractInfo)] =
    for {
      dstContract <- getContractInfo(machine, coid, dstTmplId, dstTmplArg)
      _ <- checkContractUpgradable(
        coid,
        srcTmplId,
        dstTmplId,
        srcPkgName,
        dstContract.packageName,
        srcContractMetadata,
        dstContract.metadata,
        machine,
      )
      _ <- mbTypedNormalFormAuthenticator match {
        case Some(authenticator) =>
          ContU.assert(
            authenticator(
              SValueHash.assertHashContractInstance(
                srcPkgName,
                dstContract.templateId.qualifiedName,
                dstTmplArg,
              )
            ),
            IE.Upgrade(
              IE.Upgrade.AuthenticationFailed(
                coid = coid,
                srcTemplateId = srcTmplId,
                dstTemplateId = dstTmplId,
                createArg = dstContract.createArg,
                msg = s"failed to authenticate contract",
              )
            ),
          )
        case None => ContU.Unit
      }
    } yield (dstTmplId, dstTmplArg, dstContract)

  /** Authenticates the provided FatContractInstance using [hashingMethod] if [hashingMethod] is one
    * of [[HashingMethod.Legacy]] or [[HashingMethod.UpgradeFriendlyUnsafe]]. Does nothing if the
    * hashing method is [[HashingMethod.TypedNormalForm]].
    */
  private[this] def authenticateIfLegacyContract(
      coid: V.ContractId,
      coinst: FatContractInstance,
      hashingMethod: Hash.HashingMethod,
      authenticator: Hash => Boolean,
  ): ContU[Unit] = {
    def authError(msg: String): ContU[Unit] =
      ContU.throwError(
        IE.Upgrade(
          IE.Upgrade.AuthenticationFailed(
            coid = coid,
            srcTemplateId = coinst.templateId,
            dstTemplateId = coinst.templateId,
            createArg = coinst.createArg,
            msg = msg,
          )
        )
      )

    hashingMethod match {
      // Not a legacy contract, will be authenticated after translation to SValue.
      case HashingMethod.TypedNormalForm =>
        ContU.Unit
      case _ =>
        val upgradeFriendlyUnsafe = hashingMethod == HashingMethod.UpgradeFriendlyUnsafe
        hashContractInstance(
          coinst.templateId,
          coinst.createArg,
          coinst.packageName,
          upgradeFriendlyUnsafe = upgradeFriendlyUnsafe,
        ) match {
          case Right(hash) if authenticator(hash) =>
            ContU.Unit
          case Right(_) =>
            authError("failed to authenticate contract")
          case Left(msg) =>
            authError(msg)
        }
    }
  }

  /** Checks that the metadata of [original] and [recomputed] are the same, fails with a
    * [Control.Error] if not.
    */
  private def checkContractUpgradable(
      coid: V.ContractId,
      srcTemplateId: TypeConId,
      recomputedTemplateId: TypeConId,
      srcPkgName: Ref.PackageName,
      dstPkgName: Ref.PackageName,
      original: ContractMetadata,
      recomputed: ContractMetadata,
      machine: UpdateMachine,
  ): ContU[Unit] = {

    def check[T](getter: ContractMetadata => T, desc: String): Option[String] =
      Option.when(getter(recomputed) != getter(original))(
        s"$desc mismatch: $original vs $recomputed"
      )

    val keyHashMismatchError: Option[String] =
      if (original.keyOpt.map(_.globalKey.hash) == recomputed.keyOpt.map(_.globalKey.hash)) {
        None
      } else if (machine.interpretationConfig.errorOnContractKeyHashMismatch) {
        check(_.keyOpt.map(_.globalKey.hash), "key hash")
      } else {
        machine.recordContractKeyMismatch(coid, original.keyOpt, recomputed.keyOpt)
        None
      }

    List(
      check(_.signatories, "signatories"),
      check(_.nonSignatoryStakeholders, "nonSignatoryStakeholders"),
      check(_.keyOpt.map(_.maintainers), "key maintainers"),
      check(_.keyOpt.map(_.globalKey.key), "key value"),
      keyHashMismatchError,
      Option.when(srcPkgName != dstPkgName)(
        s"package name mismatch: $srcPkgName vs $dstPkgName"
      ),
    ).flatten match {
      case Nil => ContU.Unit
      case errors =>
        ContU.throwError(
          IE.Upgrade(
            IE.Upgrade.ValidationFailed(
              coid = coid,
              srcTemplateId = srcTemplateId,
              dstTemplateId = recomputedTemplateId,
              srcPackageName = srcPkgName,
              dstPackageName = dstPkgName,
              originalSignatories = original.signatories,
              originalNonSignatoryStakeholders = original.nonSignatoryStakeholders,
              originalKeyOpt = original.keyOpt,
              recomputedSignatories = recomputed.signatories,
              recomputedNonSignatoryStakeholders = recomputed.nonSignatoryStakeholders,
              recomputedKeyOpt = recomputed.keyOpt,
              msg = errors.mkString("['", "', '", "']"),
            )
          )
        )
    }
  }

  /** Type-checks [createArg] against [dstTmplId] and converts it to an SValue. The [coid] and
    * [srcTmplId] parameters are used for error reporting only.
    */
  private[this] def importCreateArg[Q](
      machine: Machine[Q],
      coidOpt: Option[V.ContractId],
      srcTmplId: TypeConId,
      dstTmplId: TypeConId,
      createArg: V,
      forbidLocalContractIds: Boolean,
      forbidTrailingNones: Boolean,
  ): Cont[Q, SValue] = cats.data.ContT { (k: SValue => Control[Q]) =>
    new ValueTranslator(
      machine.compiledPackages.pkgInterface,
      forbidLocalContractIds = forbidLocalContractIds,
      forbidTrailingNones = forbidTrailingNones,
    )
      .translateValue(Ast.TTyCon(dstTmplId), createArg)
      .fold(
        translationError =>
          Control.Error(
            IE.Upgrade(
              IE.Upgrade
                .TranslationFailed(coidOpt, srcTmplId, dstTmplId, createArg, translationError)
            )
          ),
        k,
      )
  }

  // Get the contract info for a contract, computing if not in our cache
  private[this] def getContractInfo(
      machine: UpdateMachine,
      coid: V.ContractId,
      templateId: Identifier,
      templateArg: SValue,
  ): ContU[ContractInfo] =
    machine.contractInfoCache.get((coid, templateId.packageId)) match {
      case Some(contract) =>
        // sanity check
        assert(contract.templateId == templateId)
        ContU.pure(contract)
      case None =>
        computeContractInfo(
          machine,
          templateId,
          templateArg,
          allowCatchingContractInfoErrors = false,
        ).map { contract =>
          machine.insertContractInfoCache(coid, contract)
          contract
        }
    }

  private[this] def computeContractInfo(
      machine: UpdateMachine,
      templateId: Identifier,
      templateArg: SValue,
      allowCatchingContractInfoErrors: Boolean,
  ): ContU[ContractInfo] = ContU.wrap1[ContractInfo] { k =>
    val e: SExpr = SEApp(
      SEVal(ToContractInfoDefRef(templateId)),
      ArraySeq(templateArg),
    )
    executeExpression(machine, if (allowCatchingContractInfoErrors) e else SEPreventCatch(e)) {
      contractInfoStruct =>
        val contract = extractContractInfo(
          machine.assignSerializationVersion,
          machine.tmplId2PackageName,
          contractInfoStruct,
        )
        k(contract)
    }
  }

  // ---------------------------------------------------------------------------
  // Uint256 builtins
  // ---------------------------------------------------------------------------

  private type Uint256 = data.Uint256.Uint256

  // Unsafe (modular / wrapping) binary operations — always succeed
  sealed abstract class SBBinaryOpUint256Unsafe(op: (Uint256, Uint256) => Uint256)
      extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 =
      SUint256(op(getSUint256(args, 0), getSUint256(args, 1)))
  }

  final case object SBAddUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.add)
  final case object SBSubUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.sub)
  final case object SBMulUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.mul)
  final case object SBDivUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.div)
  final case object SBModUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.mod)
  final case object SBExpUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.exp)

  // Safe (throwing) binary operations — throw ArithmeticError on overflow
  sealed abstract class SBBinaryOpUint256Safe(name: String, op: (Uint256, Uint256) => Uint256)
      extends SBuiltinArithmetic(name, 2) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SValue] =
      handleArithmeticException(SUint256(op(getSUint256(args, 0), getSUint256(args, 1))))
  }

  // Bitwise operations
  final case object SBAndUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.and)
  final case object SBOrUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.or)
  final case object SBXorUint256 extends SBBinaryOpUint256Unsafe(data.Uint256.xor)

  final case object SBNotUint256 extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 =
      SUint256(data.Uint256.not(getSUint256(args, 0)))
  }

  final case object SBShlUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 = {
      val x = getSUint256(args, 0)
      val n = getSUint256(args, 1)
      val shift =
        try { (n: java.math.BigInteger).intValueExact() }
        catch { case _: ArithmeticException => 256 }
      SUint256(data.Uint256.shl(x, shift))
    }
  }

  final case object SBShrUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 = {
      val x = getSUint256(args, 0)
      val n = getSUint256(args, 1)
      val shift =
        try { (n: java.math.BigInteger).intValueExact() }
        catch { case _: ArithmeticException => 256 }
      SUint256(data.Uint256.shr(x, shift))
    }
  }

  final case object SBTextToUint256 extends SBuiltinPure(1) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SOptional = {
      val text = getSText(args, 0)
      SOptional(data.Uint256.fromString(text).toOption.map(SUint256.apply))
    }
  }

  final case object SBInt64ToUint256 extends SBuiltinArithmetic("INT64_TO_UINT256", 1) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SValue] =
      data.Uint256.fromLong(getSInt64(args, 0)).toOption.map(SUint256.apply)
  }

  final case object SBUint256ToInt64 extends SBuiltinArithmetic("UINT256_TO_INT64", 1) {
    override private[speedy] def compute(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): Option[SValue] = {
      val x = getSUint256(args, 0)
      try {
        Some(SInt64((x: java.math.BigInteger).longValueExact()))
      } catch {
        case _: ArithmeticException => None
      }
    }
  }

  // EVM-specific operations
  final case object SBAddModUint256 extends SBuiltinPure(3) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 =
      SUint256(
        data.Uint256.addMod(getSUint256(args, 0), getSUint256(args, 1), getSUint256(args, 2))
      )
  }

  final case object SBMulModUint256 extends SBuiltinPure(3) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 =
      SUint256(
        data.Uint256.mulMod(getSUint256(args, 0), getSUint256(args, 1), getSUint256(args, 2))
      )
  }

  final case object SBSDivUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 =
      SUint256(data.Uint256.sDiv(getSUint256(args, 0), getSUint256(args, 1)))
  }

  final case object SBSModUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 =
      SUint256(data.Uint256.sMod(getSUint256(args, 0), getSUint256(args, 1)))
  }

  final case object SBSltUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SBool =
      SBool(data.Uint256.slt(getSUint256(args, 0), getSUint256(args, 1)))
  }

  final case object SBSgtUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(args: ArraySeq[SValue], machine: Machine[?]): SBool =
      SBool(data.Uint256.sgt(getSUint256(args, 0), getSUint256(args, 1)))
  }

  final case object SBSarUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 = {
      val x = getSUint256(args, 0)
      val n = getSUint256(args, 1)
      val shift =
        try { (n: java.math.BigInteger).intValueExact() }
        catch { case _: ArithmeticException => 256 }
      SUint256(data.Uint256.sar(x, shift))
    }
  }

  final case object SBByteUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 = {
      val i = getSUint256(args, 0)
      val x = getSUint256(args, 1)
      val idx =
        try { (i: java.math.BigInteger).intValueExact() }
        catch { case _: ArithmeticException => 32 }
      SUint256(data.Uint256.byteAt(x, idx))
    }
  }

  final case object SBSignExtendUint256 extends SBuiltinPure(2) {
    override private[speedy] def executePure(
        args: ArraySeq[SValue],
        machine: Machine[?],
    ): SUint256 = {
      val b = getSUint256(args, 0)
      val x = getSUint256(args, 1)
      val byteNum =
        try { (b: java.math.BigInteger).intValueExact() }
        catch { case _: ArithmeticException => 31 }
      SUint256(data.Uint256.signExtend(x, byteNum))
    }
  }

  private[this] def ensureContractActive(
      machine: UpdateMachine,
      coid: V.ContractId,
      templateId: Identifier,
  ): ContU[Unit] =
    machine.ptx.consumedByOrInactive(coid) match {
      case Some(Left(nid)) =>
        ContU.throwError(IE.ContractNotActive(coid, templateId, nid))
      case Some(Right(())) =>
        ContU.throwError(IE.ContractNotFound(coid))
      case None =>
        ContU.Unit
    }

}
