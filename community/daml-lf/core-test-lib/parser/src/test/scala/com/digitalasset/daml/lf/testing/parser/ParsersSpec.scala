// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.testing.parser

import com.digitalasset.daml.lf.data.Ref.*
import com.digitalasset.daml.lf.data.{ImmArray, Numeric, Struct, Time, Uint256}
import com.digitalasset.daml.lf.language.Ast.*
import com.digitalasset.daml.lf.language.Util.*
import com.digitalasset.daml.lf.testing.parser.Implicits.SyntaxHelper
import org.scalatest.Inside.inside
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.math.BigDecimal
import scala.annotation.nowarn
import scala.collection.immutable.VectorMap
import scala.language.implicitConversions

@nowarn("msg=match may not be exhaustive")
class ParsersSpec extends AnyWordSpec with ScalaCheckPropertyChecks with Matchers {

  implicit val parserParameters: ParserParameters[this.type] = ParserParameters.default
  val defaultPackageId = parserParameters.defaultPackageId

  private implicit def toScale(i: Int): Numeric.Scale = Numeric.Scale.assertFromInt(i)

  "kind parser" should {

    "parses properly kinds" in {
      val testCases = Table[String, Kind](
        "string to parse" -> "expected kind",
        "*" -> KStar,
        "nat" -> KNat,
        "* -> *" -> KArrow(KStar, KStar),
        "* -> * -> *" -> KArrow(KStar, KArrow(KStar, KStar)),
        "(* -> *) -> *" -> KArrow(KArrow(KStar, KStar), KStar),
        "* -> nat -> *" -> KArrow(KStar, KArrow(KNat, KStar)),
        "(nat -> *) -> *" -> KArrow(KArrow(KNat, KStar), KStar),
      )

      forEvery(testCases)((stringToParse, expectedKind) =>
        parseKind(stringToParse) shouldBe Right(expectedKind)
      )
    }

    "does not parse keywords alone" in {
      forEvery(keywords)(
        parseKind(_) shouldBe an[Left[String, Type]]
      )
    }
  }

  "type parser" should {
    "parses properly BuiltinType" in {

      val testCases = Table[String, BuiltinType](
        "string to parse" -> "expected builtin type",
        "Int64" -> BTInt64,
        "Numeric" -> BTNumeric,
        "Text" -> BTText,
        "Timestamp" -> BTTimestamp,
        "Party" -> BTParty,
        "Unit" -> BTUnit,
        "Bool" -> BTBool,
        "List" -> BTList,
        "Update" -> BTUpdate,
        "Date" -> BTDate,
        "ContractId" -> BTContractId,
        "Arrow" -> BTArrow,
        "Option" -> BTOptional,
        "TextMap" -> BTTextMap,
        "BigNumeric" -> BTBigNumeric,
        "RoundingMode" -> BTRoundingMode,
        "AnyException" -> BTAnyException,
        "TypeRep" -> BTTypeRep,
        "FailureCategory" -> BTFailureCategory,
        "Uint256" -> BTUint256,
      )

      forEvery(testCases)((stringToParse, expectedBuiltinType) =>
        parseType(stringToParse) shouldBe Right(TBuiltin(expectedBuiltinType))
      )
    }

    "parses properly type constructor" in {
      val testCases = Table[String, TypeConId](
        "string to parse" -> "expected type constructor",
        "Mod:T" -> T.tycon,
        "'-pkgId-':Mod:T" -> T.tycon,
        "A.B:C.D" -> Identifier(
          defaultPackageId,
          QualifiedName(
            DottedName.assertFromSegments(ImmArray("A", "B").toSeq),
            DottedName.assertFromSegments(ImmArray("C", "D").toSeq),
          ),
        ),
      )

      forEvery(testCases)((stringToParse, expectedTypeConstructor) =>
        parseType(stringToParse) shouldBe Right(TTyCon(expectedTypeConstructor))
      )
    }

    "parses properly types" in {
      val testCases = Table[String, Type](
        "string to parse" -> "expected type",
        "a" -> α,
        "$alpha$" -> TVar(n"$$alpha$$"),
        "a b" -> TApp(α, β),
        "3" -> TNat(3),
        "a 3" -> TApp(α, TNat(3)),
        "Mod:T a b" -> TApp(TApp(T, α), β),
        "a -> b" -> TApp(TApp(TBuiltin(BTArrow), α), β),
        "a -> b -> a" -> TApp(TApp(TBuiltin(BTArrow), α), TApp(TApp(TBuiltin(BTArrow), β), α)),
        "forall (a: *). Mod:T a" -> TForall((α.name, KStar), TApp(T, α)),
        "<f1: a, f2: Bool, f3:Mod:T>" ->
          TStruct(Struct.assertFromSeq(List(n"f1" -> α, n"f2" -> TBuiltin(BTBool), n"f3" -> T))),
        "||Mod:T a||" -> TSynApp(T.tycon, ImmArray(α)),
      )

      forEvery(testCases)((stringToParse, expectedType) =>
        parseType(stringToParse) shouldBe Right(expectedType)
      )
    }

    "does not parse keywords alone" in {
      forEvery(keywords)(stringToParse => parseType(stringToParse) shouldBe an[Left[String, Type]])
    }
  }

  "expression parser" should {

    "parses properly primitiveCons" in {
      val testCases = Table[String, BuiltinCon](
        "string to parse" -> "expected primitive constructor",
        "()" -> BCUnit,
        "False" -> BCFalse,
        "True" -> BCTrue,
      )

      forEvery(testCases)((stringToParse, expectedCons) =>
        parseExpr(stringToParse) shouldBe Right(EBuiltinCon(expectedCons))
      )
    }

    "parses properly literal" in {

      val testCases = Table[String, BuiltinLit](
        "string to parse" -> "expected literal",
        "1" -> BLInt64(1),
        "-2" -> BLInt64(-2),
        "1.0000000000" -> BLNumeric(Numeric.assertFromBigDecimal(10, BigDecimal.ONE)),
        "1.0" -> BLNumeric(Numeric.assertFromBigDecimal(1, BigDecimal.ONE)),
        "-10.00" -> BLNumeric(Numeric.assertFromBigDecimal(2, BigDecimal.TEN.negate)),
        """"some text"""" -> BLText("some text"),
        """ " \n\r\"\\ " """ -> BLText(" \n\r\"\\ "),
        """ "français" """ -> BLText("français"),
        "1970-01-02" -> BLDate(Time.Date.assertFromDaysSinceEpoch(1)),
        "1970-01-01T00:00:00.000001Z" -> BLTimestamp(Time.Timestamp.assertFromLong(1)),
        "1970-01-01T00:00:01Z" -> BLTimestamp(Time.Timestamp.assertFromLong(1000000)),
        "ROUNDING_UP" -> BLRoundingMode(java.math.RoundingMode.UP),
        "0x0" -> BLUint256(Uint256.ZERO),
        "0x1" -> BLUint256(Uint256.ONE),
        "0xFF" -> BLUint256(Uint256.assertFromBigInteger(java.math.BigInteger.valueOf(255))),
      )

      forEvery(testCases)((stringToParse, expectedCons) =>
        parseExpr(stringToParse) shouldBe Right(EBuiltinLit(expectedCons))
      )
    }

    "reject literal that do not map a valid value" in {
      val testCases = Table[String](
        "string to parsed",
        "9223372036854775808",
        "-9223372036854775809",
        "10000000000000000000000000000.0000000000",
        "-100000000000000000000000000000000000000.",
        "0000-01-01",
        "2100-02-29",
        "2019-13-28",
        "2019-13-28T00:00:00.000000Z",
        "1970-01-01T25:00:00.000000Z",
        "1970-01-01T00:61:00.000000Z",
        """ "\a" """,
        """ '\a' """,
        """ 'français' """,
      )

      forEvery(testCases)(
        parseExpr(_) shouldBe an[Left[String, Expr]]
      )
    }

    "parses properly builtin functions" in {
      val testCases = Table[String, BuiltinFunction](
        "string to parse" -> "builtin",
        "TRACE" -> BTrace,
        "ADD_NUMERIC" -> BAddNumeric,
        "SUB_NUMERIC" -> BSubNumeric,
        "MUL_NUMERIC" -> BMulNumeric,
        "DIV_NUMERIC" -> BDivNumeric,
        "ROUND_NUMERIC" -> BRoundNumeric,
        "CAST_NUMERIC" -> BCastNumeric,
        "SHIFT_NUMERIC" -> BShiftNumeric,
        "ADD_INT64" -> BAddInt64,
        "SUB_INT64" -> BSubInt64,
        "MUL_INT64" -> BMulInt64,
        "DIV_INT64" -> BDivInt64,
        "MOD_INT64" -> BModInt64,
        "EXP_INT64" -> BExpInt64,
        "INT64_TO_NUMERIC" -> BInt64ToNumeric,
        "NUMERIC_TO_INT64" -> BNumericToInt64,
        "DATE_TO_UNIX_DAYS" -> BDateToUnixDays,
        "UNIX_DAYS_TO_DATE" -> BUnixDaysToDate,
        "TIMESTAMP_TO_UNIX_MICROSECONDS" -> BTimestampToUnixMicroseconds,
        "UNIX_MICROSECONDS_TO_TIMESTAMP" -> BUnixMicrosecondsToTimestamp,
        "FOLDL" -> BFoldl,
        "FOLDR" -> BFoldr,
        "EXPLODE_TEXT" -> BExplodeText,
        "IMPLODE_TEXT" -> BImplodeText,
        "APPEND_TEXT" -> BAppendText,
        "INT64_TO_TEXT" -> BInt64ToText,
        "NUMERIC_TO_TEXT" -> BNumericToText,
        "TIMESTAMP_TO_TEXT" -> BTimestampToText,
        "PARTY_TO_TEXT" -> BPartyToText,
        "DATE_TO_TEXT" -> BDateToText,
        "ERROR" -> BError,
        "LESS_NUMERIC" -> BLessNumeric,
        "LESS_EQ_NUMERIC" -> BLessEqNumeric,
        "GREATER_NUMERIC" -> BGreaterNumeric,
        "GREATER_EQ_NUMERIC" -> BGreaterEqNumeric,
        "EQUAL_NUMERIC" -> BEqualNumeric,
        "EQUAL_LIST" -> BEqualList,
        "EQUAL_CONTRACT_ID" -> BEqualContractId,
        "EQUAL" -> BEqual,
        "LESS" -> BLess,
        "LESS_EQ" -> BLessEq,
        "GREATER" -> BGreater,
        "GREATER_EQ" -> BGreaterEq,
        "COERCE_CONTRACT_ID" -> BCoerceContractId,
        "ANY_EXCEPTION_MESSAGE" -> BAnyExceptionMessage,
        "TYPE_REP_TYCON_NAME" -> BTypeRepTyConName,
        "FAIL_WITH_STATUS" -> BFailWithStatus,
        "EXTERNAL_CALL" -> BExternalCall,
        "ADD_UINT256" -> BAddUint256,
        "SUB_UINT256" -> BSubUint256,
        "MUL_UINT256" -> BMulUint256,
        "DIV_UINT256" -> BDivUint256,
        "MOD_UINT256" -> BModUint256,
        "EXP_UINT256" -> BExpUint256,
        "AND_UINT256" -> BAndUint256,
        "OR_UINT256" -> BOrUint256,
        "XOR_UINT256" -> BXorUint256,
        "NOT_UINT256" -> BNotUint256,
        "SHL_UINT256" -> BShlUint256,
        "SHR_UINT256" -> BShrUint256,
        "UINT256_TO_TEXT" -> BUint256ToText,
        "TEXT_TO_UINT256" -> BTextToUint256,
        "INT64_TO_UINT256" -> BInt64ToUint256,
        "UINT256_TO_INT64" -> BUint256ToInt64,
        "ADDMOD_UINT256" -> BAddModUint256,
        "MULMOD_UINT256" -> BMulModUint256,
        "SDIV_UINT256" -> BSDivUint256,
        "SMOD_UINT256" -> BSModUint256,
        "SLT_UINT256" -> BSltUint256,
        "SGT_UINT256" -> BSgtUint256,
        "SAR_UINT256" -> BSarUint256,
        "BYTE_UINT256" -> BByteUint256,
        "SIGNEXTEND_UINT256" -> BSignExtendUint256,
      )

      forEvery(testCases)((stringToParse, expectedBuiltin) =>
        parseExpr(stringToParse) shouldBe Right(EBuiltinFun(expectedBuiltin))
      )
    }

    "parses properly expressions " in {
      val testCases = Table[String, Expr](
        "string to parse" ->
          "expected expression",
        "x" ->
          x,
        "Mod:v" ->
          v,
        "'-pkgId-':Mod:v" ->
          v,
        "Mod:R {}" ->
          ERecCon(TypeConApp(R.tycon, ImmArray.Empty), ImmArray.Empty),
        "Mod:R @Int64 @Bool {f1 = 1, f2 = False}" ->
          ERecCon(RIntBool, ImmArray(n"f1" -> e"1", n"f2" -> e"False")),
        "'-pkgId-':Mod:R @Int64 @Bool {f1 = 1, f2 = False}" ->
          ERecCon(RIntBool, ImmArray(n"f1" -> e"1", n"f2" -> e"False")),
        "Mod:R @Int64 @Bool {f1} x" ->
          ERecProj(RIntBool, n"f1", e"x"),
        "'-pkgId-':Mod:R @Int64 @Bool {f1} x" ->
          ERecProj(RIntBool, n"f1", e"x"),
        "Mod:R @Int64 @Bool {x with f1 = 1}" ->
          ERecUpd(RIntBool, n"f1", e"x", e"1"),
        "'-pkgId-':Mod:R @Int64 @Bool {x with f1 = 1}" ->
          ERecUpd(RIntBool, n"f1", e"x", e"1"),
        "Mod:R:V @Int64 @Bool 1" ->
          EVariantCon(RIntBool, n"V", e"1"),
        "'-pkgId-':Mod:R:V @Int64 @Bool 1" ->
          EVariantCon(RIntBool, n"V", e"1"),
        "Mod:R:C" ->
          EEnumCon(R.tycon, n"C"),
        "'-pkgId-':Mod:R:C" ->
          EEnumCon(R.tycon, n"C"),
        "< f1 =2, f2=False >" ->
          EStructCon(ImmArray(n"f1" -> e"2", n"f2" -> e"False")),
        "(x).f1" ->
          EStructProj(n"f1", e"x"),
        "x y" ->
          EApp(e"x", e"y"),
        "x y z" ->
          EApp(EApp(e"x", e"y"), e"z"),
        "x (y z)" ->
          EApp(e"x", EApp(e"y", e"z")),
        "x @Int64" ->
          ETyApp(e"x", t"Int64"),
        "x @Int64 @Bool" ->
          ETyApp(ETyApp(e"x", t"Int64"), t"Bool"),
        """\ (x:Int64) -> x""" ->
          EAbs((x.value, t"Int64"), e"x"),
        """\ (x:Int64) (y:Bool) -> <f1=x, f2=y>""" ->
          EAbs((x.value, t"Int64"), e"""\ (y:Bool) -> <f1=x, f2=y>"""),
        """/\ (a:*). x @a""" ->
          ETyAbs(n"a" -> KStar, e"x @a"),
        "Nil @a" ->
          ENil(TVar(n"a")),
        "Cons @a [e1, e2] tail" ->
          ECons(TVar(n"a"), ImmArray(EVar(n"e1"), EVar(n"e2")), EVar(n"tail")),
        "None @a" ->
          ENone(TVar(n"a")),
        "Some @a e" ->
          ESome(TVar(n"a"), EVar(n"e")),
        "let x:Int64 = 2 in x" ->
          ELet(Binding(Some(x.value), t"Int64", e"2"), e"x"),
        "let _:Int64 = 2 in 3" ->
          ELet(Binding(None, t"Int64", e"2"), e"3"),
        "case e of () -> ()" ->
          ECase(e"e", ImmArray(CaseAlt(CPBuiltinCon(BCUnit), e"()"))),
        "case e of True -> False" ->
          ECase(e"e", ImmArray(CaseAlt(CPBuiltinCon(BCTrue), e"False"))),
        "case e of False -> True" ->
          ECase(e"e", ImmArray(CaseAlt(CPBuiltinCon(BCFalse), e"True"))),
        "case e of Nil -> True" ->
          ECase(e"e", ImmArray(CaseAlt(CPNil, e"True"))),
        "case e of Cons h t -> Mod:f h t" ->
          ECase(e"e", ImmArray(CaseAlt(CPCons(n"h", n"t"), e"Mod:f h t"))),
        "case e of None -> ()" ->
          ECase(e"e", ImmArray(CaseAlt(CPNone, e"()"))),
        "case e of Some x -> x" ->
          ECase(e"e", ImmArray(CaseAlt(CPSome(n"x"), e"x"))),
        "case e of Mod:T:V x -> x " ->
          ECase(e"e", ImmArray(CaseAlt(CPVariant(T.tycon, n"V", n"x"), e"x"))),
        "case e of True -> False | False -> True" ->
          ECase(
            e"e",
            ImmArray(
              CaseAlt(CPBuiltinCon(BCTrue), e"False"),
              CaseAlt(CPBuiltinCon(BCFalse), e"True"),
            ),
          ),
        "to_any_exception @Mod:E exception" ->
          EToAnyException(E, e"exception"),
        "from_any_exception @Mod:E anyException" ->
          EFromAnyException(E, e"anyException"),
        "throw @Unit @Mod:E exception" ->
          EThrow(TUnit, E, e"exception"),
        "call_method @Mod:I method body" ->
          ECallInterface(I.tycon, n"method", e"body"),
        "call_method @'-pkgId-':Mod:I method body" ->
          ECallInterface(I.tycon, n"method", e"body"),
        "to_interface @Mod:T @Mod:I body" ->
          EToInterface(T.tycon, I.tycon, e"body"),
        "to_interface @'-pkgId-':Mod:T @'-pkgId-':Mod:I body" ->
          EToInterface(T.tycon, I.tycon, e"body"),
        "from_interface @Mod:T @Mod:I body" ->
          EFromInterface(T.tycon, I.tycon, e"body"),
        "from_interface @'-pkgId-':Mod:T @'-pkgId-':Mod:I body" ->
          EFromInterface(T.tycon, I.tycon, e"body"),
        "unsafe_from_interface @Mod:T @Mod:I cid body" ->
          EUnsafeFromInterface(T.tycon, I.tycon, e"cid", e"body"),
        "unsafe_from_interface @'-pkgId-':Mod:T @'-pkgId-':Mod:I cid body" ->
          EUnsafeFromInterface(T.tycon, I.tycon, e"cid", e"body"),
        "to_required_interface @Mod:T @Mod:I body" ->
          EToRequiredInterface(T.tycon, I.tycon, e"body"),
        "to_required_interface @'-pkgId-':Mod:T @'-pkgId-':Mod:I body" ->
          EToRequiredInterface(T.tycon, I.tycon, e"body"),
        "from_required_interface @Mod:T @Mod:I body" ->
          EFromRequiredInterface(T.tycon, I.tycon, e"body"),
        "from_required_interface @'-pkgId-':Mod:T @'-pkgId-':Mod:I body" ->
          EFromRequiredInterface(T.tycon, I.tycon, e"body"),
        "unsafe_from_required_interface @Mod:T @Mod:I cid body" ->
          EUnsafeFromRequiredInterface(T.tycon, I.tycon, e"cid", e"body"),
        "unsafe_from_required_interface @'-pkgId-':Mod:T @'-pkgId-':Mod:I cid body" ->
          EUnsafeFromRequiredInterface(T.tycon, I.tycon, e"cid", e"body"),
        "interface_template_type_rep @Mod:I body" ->
          EInterfaceTemplateTypeRep(I.tycon, e"body"),
        "interface_template_type_rep @'-pkgId-':Mod:I body" ->
          EInterfaceTemplateTypeRep(I.tycon, e"body"),
        "signatory_interface @Mod:I body" ->
          ESignatoryInterface(I.tycon, e"body"),
        "signatory_interface @'-pkgId-':Mod:I body" ->
          ESignatoryInterface(I.tycon, e"body"),
        "observer_interface @Mod:I body" ->
          EObserverInterface(I.tycon, e"body"),
        "observer_interface @'-pkgId-':Mod:I body" ->
          EObserverInterface(I.tycon, e"body"),
        "view_interface @Mod:I body" ->
          EViewInterface(I.tycon, e"body"),
        "view_interface @'-pkgId-':Mod:I body" ->
          EViewInterface(I.tycon, e"body"),
        "choice_controller @Mod:T ChoiceName contract choiceArg" ->
          EChoiceController(T.tycon, n"ChoiceName", e"contract", e"choiceArg"),
        "choice_controller @'-pkgId-':Mod:T ChoiceName contract choiceArg" ->
          EChoiceController(T.tycon, n"ChoiceName", e"contract", e"choiceArg"),
        "choice_observer @Mod:T ChoiceName contract choiceArg" ->
          EChoiceObserver(T.tycon, n"ChoiceName", e"contract", e"choiceArg"),
        "choice_observer @'-pkgId-':Mod:T ChoiceName contract choiceArg" ->
          EChoiceObserver(T.tycon, n"ChoiceName", e"contract", e"choiceArg"),
      )

      forEvery(testCases)((stringToParse, expectedExp) =>
        parseExpr(stringToParse) shouldBe Right(expectedExp)
      )
    }

    "parse properly valid enum expressions" in {
      val successfulTestCases = Table[String, Expr](
        "string to parse" ->
          "expected expression",
        "Mod:R:V @Int64 @Bool 1" ->
          EVariantCon(RIntBool, n"V", e"1"),
        "'-pkgId-':Mod:R:V @Int64 @Bool 1" ->
          EVariantCon(RIntBool, n"V", e"1"),
        "Mod:R:V 1" ->
          EVariantCon(TypeConApp(R.tycon, ImmArray.empty), n"V", e"1"),
        "Mod:R:C" ->
          EEnumCon(R.tycon, n"C"),
        "'-pkgId-':Mod:R:C" ->
          EEnumCon(R.tycon, n"C"),
      )

      forEvery(successfulTestCases) { (stringToParse, expectedExp) =>
        parseExpr(stringToParse) shouldBe Right(expectedExp)
      }
    }

    "fail to parse invalid enum expressions" in {
      val failingTestCases = Table[String](
        "string to parse",
        "Mod:R:C @Bool",
        "Mod:R:C @Bool @Int64",
        "'-pkgId-':Mod:R:C @Bool",
        "'-pkgId-':Mod:R:C @Bool @Int64",
      )

      forEvery(failingTestCases) { stringToParse =>
        inside(parseExpr(stringToParse)) { case Left(message) =>
          message should startWith("enum type does not take type parameters at line 1, column 1")
        }
      }
    }

    "parse properly rounding Mode" in {
      import java.math.RoundingMode.*

      val testCases = Table(
        "string" -> "rounding mode",
        "ROUNDING_UP" -> UP,
        "ROUNDING_DOWN" -> DOWN,
        "ROUNDING_CEILING" -> CEILING,
        "ROUNDING_FLOOR" -> FLOOR,
        "ROUNDING_HALF_UP" -> HALF_UP,
        "ROUNDING_HALF_DOWN" -> HALF_DOWN,
        "ROUNDING_HALF_EVEN" -> HALF_EVEN,
        "ROUNDING_UNNECESSARY" -> UNNECESSARY,
      )

      forEvery(testCases)((stringToParse, expectedMode) =>
        parseExpr(stringToParse) shouldBe Right(EBuiltinLit(BLRoundingMode(expectedMode)))
      )

    }

    "parses properly experiment" in {
      parseExpr("experimental ANSWER (Unit -> Int64)") shouldBe Right(
        EExperimental("ANSWER", t"Unit -> Int64")
      )
    }

    "parses update properly" in {
      val testCases = Table[String, Update](
        "string to parse" ->
          "expected update statement",
        "upure @tau e" ->
          UpdatePure(t"tau", e"e"),
        "ubind x: tau <- e in f x" ->
          UpdateBlock(ImmArray(Binding(Some(n"x"), t"tau", e"e")), e"f x"),
        "ubind x: tau <- e1; y: sigma <- e2 in f x y" ->
          UpdateBlock(
            ImmArray(Binding(Some(n"x"), t"tau", e"e1"), Binding(Some(n"y"), t"sigma", e"e2")),
            e"f x y",
          ),
        "create @Mod:T e" ->
          UpdateCreate(T.tycon, e"e"),
        "create_by_interface @Mod:I e" ->
          UpdateCreateInterface(I.tycon, e"e"),
        "fetch_template @Mod:T e" ->
          UpdateFetchTemplate(T.tycon, e"e"),
        "fetch_interface @Mod:I e" ->
          UpdateFetchInterface(I.tycon, e"e"),
        "unpack_template @Mod:T e" ->
          UpdateUnpackTemplate(T.tycon, e"e"),
        "unpack_interface @Mod:I e" ->
          UpdateUnpackInterface(I.tycon, e"e"),
        "exercise @Mod:T Choice cid arg" ->
          UpdateExercise(T.tycon, n"Choice", e"cid", e"arg"),
        "exercise_interface @Mod:I Choice cid arg" ->
          UpdateExerciseInterface(I.tycon, n"Choice", e"cid", e"arg", None),
        "exercise_interface_with_guard @Mod:I Choice cid arg guard" ->
          UpdateExerciseInterface(I.tycon, n"Choice", e"cid", e"arg", Some(e"guard")),
        "exercise_by_key @Mod:T Choice key arg" ->
          UpdateExerciseByKey(T.tycon, n"Choice", e"key", e"arg"),
        "fetch_by_key @Mod:T" ->
          UpdateFetchByKey(T.tycon),
        "query_n_by_key @Mod:T" ->
          UpdateQueryNByKey(T.tycon),
        "uget_time" ->
          UpdateGetTime,
        "ledger_time_lt e" ->
          UpdateLedgerTimeLT(e"e"),
        "uembed_expr @tau e" ->
          UpdateEmbedExpr(t"tau", e"e"),
        "try @tau body catch err -> handler err" ->
          UpdateTryCatchV1(t"tau", e"body", n"err", e"handler err"),
      )

      forEvery(testCases)((stringToParse, expectedUpdate) =>
        parseExpr(stringToParse) shouldBe Right(EUpdate(expectedUpdate))
      )
    }

    "does not parse keywords alone" in {
      forEvery(keywords)(
        parseExpr(_) shouldBe an[Left[String, Type]]
      )
    }
  }

  "program parser" should {

    "parses variant/record/enum definitions" in {

      val p =
        """
          module Mod {

            variant Tree (a : * ) = Node : Mod:Tree.Node a | Leaf : Unit | Undefined : Unit ;
            record Tree.Node (a: *) = { value: a, left : Mod:Tree a, right : Mod:Tree a };
            enum Color = Red | Green | Blue;

          }
        """.stripMargin

      val varDef = DDataType(
        false,
        ImmArray(n"a" -> KStar),
        DataVariant(
          ImmArray(n"Node" -> t"Mod:Tree.Node a", n"Leaf" -> t"Unit", n"Undefined" -> t"Unit")
        ),
      )
      val recDef = DDataType(
        false,
        ImmArray(n"a" -> KStar),
        DataRecord(ImmArray(n"value" -> t"a", n"left" -> t"Mod:Tree a", n"right" -> t"Mod:Tree a")),
      )
      val enumDef = DDataType(
        false,
        ImmArray.Empty,
        DataEnum(ImmArray(n"Red", n"Green", n"Blue")),
      )

      parseModules(p) shouldBe Right(
        List(
          Module.build(
            name = modName,
            definitions = List(
              DottedName.assertFromSegments(ImmArray("Tree", "Node").toSeq) -> recDef,
              DottedName.assertFromSegments(ImmArray("Tree").toSeq) -> varDef,
              DottedName.assertFromSegments(ImmArray("Color").toSeq) -> enumDef,
            ),
            templates = List.empty,
            exceptions = List.empty,
            interfaces = List.empty,
            featureFlags = FeatureFlags.default,
          )
        )
      )

    }

    "parse value definitions" in {

      val p =
        """
         module Mod {

           val fact : Int64 -> Int64 = \(x: Int64) -> ERROR @INT64 "not implemented";

         }
        """

      val valDef =
        DValue(t"Int64 -> Int64", e"""\(x: Int64) -> ERROR @INT64 "not implemented"""")

      parseModules(p) shouldBe Right(
        List(
          Module(
            name = modName,
            definitions = Map(DottedName.assertFromString("fact") -> valDef),
            templates = Map.empty,
            exceptions = Map.empty,
            interfaces = Map.empty,
            featureFlags = FeatureFlags.default,
          )
        )
      )

    }

    "parse template definitions" in {

      val p =
        """
        module Mod {

          record @serializable Person = { person: Party, name: Text } ;

          template (this : Person) =  {
            precondition True;
            signatories Cons @Party [person] (Nil @Party);
            observers Cons @Party [Mod:Person {person} this] (Nil @Party);
            choice Sleep (self) (u:Unit) : ContractId Mod:Person
              , controllers Cons @Party [person] (Nil @Party)
              to upure @(ContractId Mod:Person) self;
            choice @nonConsuming Nap (self) (i : Int64): Int64
              , controllers Cons @Party [person] (Nil @Party)
              , observers Nil @Party
              to upure @Int64 i;
            choice @nonConsuming PowerNap (self) (i : Int64): Int64
              , controllers Cons @Party [person] (Nil @Party)
              , observers Cons @Party [person] (Nil @Party)
              , authorizers Cons @Party [person] (Nil @Party)
              to upure @Int64 i;
            implements Mod1:Human {
              view = Mod1:HumanView { name = "Foo B. Baz" };
              method age = 42;
              method alive = True;
            };
            implements '-pkgId-':Mod2:Referenceable {
              view = Mod1:ReferenceableView { indirect = False };
              method uuid = "123e4567-e89b-12d3-a456-426614174000";
            };
            key @Party (Mod:Person {name} this) (\ (p: Party) -> Cons @Party [p] (Nil @Party));
          } ;
        }
      """

      val TTyCon(human) = t"Mod1:Human"
      val TTyCon(referenceable) = t"Mod2:Referenceable"

      val template =
        Template(
          param = n"this",
          precond = e"True",
          signatories = e"Cons @Party [person] (Nil @Party)",
          choices = Map(
            n"Sleep" ->
              TemplateChoice(
                name = n"Sleep",
                consuming = true,
                controllers = e"Cons @Party [person] (Nil @Party)",
                choiceObservers = None,
                choiceAuthorizers = None,
                selfBinder = n"self",
                argBinder = n"u" -> TUnit,
                returnType = t"ContractId Mod:Person",
                update = e"upure @(ContractId Mod:Person) self",
              ),
            n"Nap" ->
              TemplateChoice(
                name = n"Nap",
                consuming = false,
                controllers = e"Cons @Party [person] (Nil @Party)",
                choiceObservers = Some(e"Nil @Party"),
                choiceAuthorizers = None,
                selfBinder = n"self",
                argBinder = n"i" -> TInt64,
                returnType = t"Int64",
                update = e"upure @Int64 i",
              ),
            n"PowerNap" ->
              TemplateChoice(
                name = n"PowerNap",
                consuming = false,
                controllers = e"Cons @Party [person] (Nil @Party)",
                choiceObservers = Some(e"Cons @Party [person] (Nil @Party)"),
                choiceAuthorizers = Some(e"Cons @Party [person] (Nil @Party)"),
                selfBinder = n"self",
                argBinder = n"i" -> TInt64,
                returnType = t"Int64",
                update = e"upure @Int64 i",
              ),
          ),
          observers = e"Cons @Party [Mod:Person {person} this] (Nil @Party)",
          key = Some(
            TemplateKey(
              t"Party",
              e"(Mod:Person {name} this)",
              e"""\ (p: Party) -> Cons @Party [p] (Nil @Party)""",
            )
          ),
          implements = VectorMap(
            human ->
              TemplateImplements(
                human,
                InterfaceInstanceBody(
                  Map(
                    n"age" -> InterfaceInstanceMethod(n"age", e"42"),
                    n"alive" -> InterfaceInstanceMethod(n"alive", e"True"),
                  ),
                  e"""Mod1:HumanView { name = "Foo B. Baz" }""",
                ),
              ),
            referenceable -> TemplateImplements(
              referenceable,
              InterfaceInstanceBody(
                Map(
                  n"uuid" -> InterfaceInstanceMethod(
                    n"uuid",
                    e""""123e4567-e89b-12d3-a456-426614174000"""",
                  )
                ),
                e"Mod1:ReferenceableView { indirect = False }",
              ),
            ),
          ),
        )

      val recDef = DDataType(
        true,
        ImmArray.Empty,
        DataRecord(ImmArray(n"person" -> t"Party", n"name" -> t"Text")),
      )
      val name = DottedName.assertFromString("Person")
      parseModules(p) shouldBe Right(
        List(
          Module(
            name = modName,
            definitions = Map(name -> recDef),
            templates = Map(name -> template),
            exceptions = Map.empty,
            interfaces = Map.empty,
            featureFlags = FeatureFlags.default,
          )
        )
      )

    }

    "parses template without key" in {

      val p =
        """
          module Mod {

            record @serializable R = { } ;

            template (this : R) =  {
              precondition True;
              signatories Nil @Unit;
              observers Nil @Unit;
            } ;
          }
        """

      val template =
        Template.build(
          param = n"this",
          precond = e"True",
          signatories = e"Nil @Unit",
          choices = List.empty,
          observers = e"Nil @Unit",
          key = None,
          implements = List.empty,
        )

      val recDef = DDataType(
        true,
        ImmArray.Empty,
        DataRecord(ImmArray.Empty),
      )
      val name = DottedName.assertFromString("R")
      parseModules(p) shouldBe Right(
        List(
          Module(
            name = modName,
            definitions = Map(name -> recDef),
            templates = Map(name -> template),
            exceptions = Map.empty,
            interfaces = Map.empty,
            featureFlags = FeatureFlags.default,
          )
        )
      )

    }

    "parses exception definition" in {

      val p =
        """
          module Mod {

            record @serializable Exception = { message: Text } ;

            exception Exception = {
              message \(e: Mod:Exception) -> Mod:Exception {message} e
            } ;
          }
      """

      val recDef = DDataType(
        true,
        ImmArray.Empty,
        DataRecord(ImmArray(n"message" -> TText)),
      )
      val name = DottedName.assertFromString("Exception")
      val exception = DefException(e"""\(e: Mod:Exception) -> Mod:Exception {message} e""")
      parseModules(p) shouldBe Right(
        List(
          Module(
            name = modName,
            definitions = Map(name -> recDef),
            templates = Map.empty,
            exceptions = Map(name -> exception),
            interfaces = Map.empty,
            featureFlags = FeatureFlags.default,
          )
        )
      )
    }

    "parses interface definition" in {

      val p = """
       module Mod {
          interface (this: Person) = {
            viewtype Mod1:PersonView;
            method asParty: Party;
            method getName: Text;
            choice Sleep (self) (u:Unit) : ContractId Mod:Person
              , controllers Cons @Party [call_method @Mod:Person asParty this] (Nil @Party)
              to upure @(ContractId Mod:Person) self;
            choice @nonConsuming Nap (self) (i : Int64): Int64
              , controllers Cons @Party [call_method @Mod:Person asParty this] (Nil @Party)
              , observers Nil @Party
              to upure @Int64 i;
            coimplements Mod1:Company {
              view = Mod1:PersonView { name = callMethod @Mod:Person getName this };
              method asParty = Mod1:Company {party} this;
              method getName = Mod1:Company {legalName} this;
            };
          } ;
       }

      """
      val TTyCon(company) = t"Mod1:Company"

      val interface =
        DefInterface(
          requires = Set.empty,
          param = n"this",
          methods = Map(
            n"asParty" -> InterfaceMethod(n"asParty", t"Party"),
            n"getName" -> InterfaceMethod(n"getName", t"Text"),
          ),
          choices = Map(
            n"Sleep" -> TemplateChoice(
              name = n"Sleep",
              consuming = true,
              controllers = e"Cons @Party [call_method @Mod:Person asParty this] (Nil @Party)",
              choiceObservers = None,
              choiceAuthorizers = None,
              selfBinder = n"self",
              argBinder = n"u" -> TUnit,
              returnType = t"ContractId Mod:Person",
              update = e"upure @(ContractId Mod:Person) self",
            ),
            n"Nap" -> TemplateChoice(
              name = n"Nap",
              consuming = false,
              controllers = e"Cons @Party [call_method @Mod:Person asParty this] (Nil @Party)",
              choiceObservers = Some(e"Nil @Party"),
              choiceAuthorizers = None,
              selfBinder = n"self",
              argBinder = n"i" -> TInt64,
              returnType = t"Int64",
              update = e"upure @Int64 i",
            ),
          ),
          coImplements = Map(
            company ->
              InterfaceCoImplements(
                company,
                InterfaceInstanceBody(
                  Map(
                    n"asParty" -> InterfaceInstanceMethod(
                      n"asParty",
                      e"Mod1:Company {party} this",
                    ),
                    n"getName" -> InterfaceInstanceMethod(
                      n"getName",
                      e"Mod1:Company {legalName} this",
                    ),
                  ),
                  e"Mod1:PersonView { name = callMethod @Mod:Person getName this }",
                ),
              )
          ),
          view = t"Mod1:PersonView",
        )

      val person = DottedName.assertFromString("Person")
      parseModules(p) shouldBe Right(
        List(
          Module(
            name = modName,
            definitions = Map(person -> DDataType.Interface),
            templates = Map.empty,
            exceptions = Map.empty,
            interfaces = Map(person -> interface),
            featureFlags = FeatureFlags.default,
          )
        )
      )
    }

    "parses location annotations" in {
      e"loc(Mod, def, 0, 1, 2, 3) f" shouldEqual
        ELocation(
          Location(
            defaultPackageId,
            ModuleName.assertFromString("Mod"),
            "def",
            (0, 1),
            (2, 3),
          ),
          EVar(n"f"),
        )
    }

    "rejects bad location annotations" in {
      val error = the[InterpolationError] thrownBy e"loc(Mod, def, 0, 1, 2, 3) f g"
      error.cause shouldBe a[ParsingError]
    }
  }

  "error reporting" should {

    "point to the offending token, on the right line, with the source line and a caret" in {
      val error = the[InterpolationError] thrownBy e"""foo
        bar )"""
      val cause = error.cause
      cause shouldBe a[ParsingError]
      cause.position.line shouldBe 2
      cause.position.column shouldBe 13
      cause.description should include("bar )")
      cause.description should include("^")
    }

    "report the line of the error in the Scala file for a single line string" in {
      val line = currentLine + 1
      val error = the[InterpolationError] thrownBy e"foo )"
      error.callSite shouldBe Some(CallSite("ParsersSpec.scala", line))
      error.getMessage should include(s"(error at ParsersSpec.scala:$line)")
    }

    "report the line of the error in the Scala file for a multi-line string" in {
      val start = currentLine + 1
      val error = the[InterpolationError] thrownBy e"""foo
        bar )"""
      error.cause.position.line shouldBe 2
      error.getMessage should include(s"(error at ParsersSpec.scala:${start + 1})")
    }

    "report the line of the error in the Scala file for a package" in {
      val start = currentLine + 1
      val error = the[InterpolationError] thrownBy p"""metadata ( 'pkg' : '1.0.0' )
        module Mod {
          val x : Int64 = ;
        }"""
      val errorLine = error.cause.position.line
      errorLine should be > 1
      error.getMessage should include(s"(error at ParsersSpec.scala:${start + errorLine - 1})")
    }
  }

  // Line of the caller of this method
  private def currentLine: Int = new Throwable().getStackTrace()(1).getLineNumber

  private val keywords = Table(
    "Cons",
    "Nil",
    "Some",
    "None",
    "forall",
    "let",
    "in",
    "with",
    "case",
    "of",
    "to",
    "to_any",
    "from_any",
    "type_rep",
    "loc",
    "to_any_exception",
    "from_any_exception",
    "throw",
    "catch",
    "to_interface",
    "from_interface",
    "unsafe_from_interface",
    "to_required_interface",
    "from_required_interface",
    "unsafe_from_required_interface",
    "interface_template_type_rep",
    "signatory_interface",
    "observer_interface",
    "view_interface",
  )

  private val modName = DottedName.assertFromString("Mod")

  private def qualify(s: String) =
    Identifier(defaultPackageId, QualifiedName(modName, DottedName.assertFromString(s)))

  private val E: TTyCon = TTyCon(qualify("E"))
  private val I: TTyCon = TTyCon(qualify("I"))
  private val R: TTyCon = TTyCon(qualify("R"))
  private val RIntBool = TypeConApp(R.tycon, ImmArray(t"Int64", t"Bool"))
  private val T: TTyCon = TTyCon(qualify("T"))
  private val α: TVar = TVar(n"a")
  private val β: TVar = TVar(n"b")

  private val x = EVar(n"x")
  private val v = EVal(qualify("v"))
}
