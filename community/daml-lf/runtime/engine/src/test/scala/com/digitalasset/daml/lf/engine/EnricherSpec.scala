// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.engine

import cats.Order
import cats.data.NonEmptySet
import com.digitalasset.canton.logging.SuppressingLogging
import com.digitalasset.daml.lf.crypto.{Hash, SValueHash}
import com.digitalasset.daml.lf.data.*
import com.digitalasset.daml.lf.data.Ref.{PackageId, PackageName}
import com.digitalasset.daml.lf.engine.Result.lookupHandler
import com.digitalasset.daml.lf.language.Ast
import com.digitalasset.daml.lf.language.Ast.{TNat, TTyCon, Type}
import com.digitalasset.daml.lf.language.Util.*
import com.digitalasset.daml.lf.speedy.SValue
import com.digitalasset.daml.lf.testing.parser.Implicits.SyntaxHelper
import com.digitalasset.daml.lf.testing.parser.ParserParameters
import com.digitalasset.daml.lf.transaction.test.TestNodeBuilder.{
  CreateKey,
  CreateSerializationVersion,
}
import com.digitalasset.daml.lf.transaction.test.{
  TestNodeBuilder,
  TransactionBuilder,
  TreeTransactionBuilder,
}
import com.digitalasset.daml.lf.transaction.{
  CommittedTransaction,
  FatContractInstance,
  GlobalKeyWithMaintainers,
  Node,
  NodeId,
  SerializationVersion,
}
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.*
import com.digitalasset.daml.lf.{crypto, data}
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{Inside, LoneElement}

import scala.collection.immutable.ArraySeq

class EnricherSpec
    extends AnyWordSpec
    with Matchers
    with Inside
    with TableDrivenPropertyChecks
    with SuppressingLogging
    with LoneElement {

  import TransactionBuilder.Implicits.{defaultPackageId as _, *}

  private val enrichKeyWithCreatingPackage = false

  implicit val defaultParserParameters: ParserParameters[this.type] =
    ParserParameters.default[this.type]

  implicit val defaultPackageId: Ref.PackageId =
    defaultParserParameters.defaultPackageId

  private val nonEmptySuffix = Bytes.assertFromString("00")

  private def cid(key: String): ContractId =
    ContractId.V1.assertBuild(Hash.hashPrivateKey(key), nonEmptySuffix)

  val pkg =
    p"""metadata ( 'pkg' : '1.0.0' )

        module Mod {

          variant @serializable Nat = Z : Unit | S: Mod:Nat;

          record @serializable MyUnit = {};
          record @serializable Record = { field : Int64, optField: Option Int64 };
          variant @serializable Variant = variant1 : Text | variant2 : Int64 ;
          enum @serializable Enum = value1 | value2;

          record @serializable Key = {
             party: Party,
             idx: Int64
          };

          record @serializable Contract = {
            key: Mod:Key,
            cids: List (ContractId Mod:Contract)
          };

          val keyParties: (Mod:Key -> List Party) =
            \(key: Mod:Key) ->
              Cons @Party [Mod:Key {party} key] (Nil @Party);

          val contractParties : (Mod:Contract -> List Party) =
            \(contract: Mod:Contract) ->
              Mod:keyParties (Mod:Contract {key} contract);

          record @serializable View = {
            signatory: List Party,
            cids: List (ContractId Mod:Contract)
          };

          interface (this: I) = {
            viewtype Mod:View;
          };

          template (this : Contract) =  {
             precondition True;
             signatories Mod:contractParties this;
             observers Mod:contractParties this;
             choice @nonConsuming Noop (self) (r: Mod:Record) : Mod:Record,
               controllers
                 Mod:contractParties this
               to
                 upure @Mod:Record r;
             implements Mod:I {
               view = Mod:View { signatory = Mod:contractParties this, cids = Mod:Contract {cids} this } ;
             };
             key @Mod:Key (Mod:Contract {key} this) Mod:keyParties;
          };
        }

    """

  private val pkgId1 = Ref.PackageId.assertFromString("-pkg-id-1-")
  private val pkg1 =
    p""" metadata ( 'test-pkg' : '1.0.0' )
        module M {
          record @serializable T = { p: Party };
          template (this : T) = {
            precondition True;
            signatories Cons @Party [M:T {p} this] (Nil @Party);
            observers Nil @Party;
          };
        }
    """ (defaultParserParameters.copy(defaultPackageId = pkgId1))

  // A valid upgrade of pkg1
  private val pkgId2 = Ref.PackageId.assertFromString("-pkg-id-2-")
  private val pkg2 =
    p""" metadata ( 'test-pkg' : '2.0.0' )
        module M {
          record @serializable T = { p: Party, extra: Option Int64 };
          template (this : T) = {
            precondition True;
            signatories Cons @Party [M:T {p} this] (Nil @Party);
            observers Nil @Party;
          };
        }
    """ (defaultParserParameters.copy(defaultPackageId = pkgId2))

  // An invalid upgrade of pkg1: field p has been renamed to renamed_p
  private val pkgId3 = Ref.PackageId.assertFromString("-pkg-id-3-")
  private val pkg3 =
    p""" metadata ( 'test-pkg' : '3.0.0' )
        module M {
          record @serializable T = { renamed_p: Party };
          template (this : T) = {
            precondition True;
            signatories Cons @Party [M:T {renamed_p} this] (Nil @Party);
            observers Nil @Party;
          };
        }
    """ (defaultParserParameters.copy(defaultPackageId = pkgId3))

  private[this] val engine = Engine.DevEngine(loggerFactory)

  def preloadPackage(pkgId: Ref.PackageId, pkg: Ast.Package): Unit =
    engine
      .preloadPackage(pkgId, pkg)
      .consume(lookupHandler())
      .left
      .foreach(err => sys.error(err.message))

  preloadPackage(defaultPackageId, pkg)
  preloadPackage(pkgId1, pkg1)
  preloadPackage(pkgId2, pkg2)
  preloadPackage(pkgId3, pkg3)

  "Enricher.enrichValue" should {

    val testCases = Table[Type, Value, Value](
      ("type", "input", "expected output"),
      (TUnit, ValueUnit, ValueUnit),
      (TBool, ValueTrue, ValueTrue),
      (TInt64, ValueInt64(42), ValueInt64(42)),
      (
        TTimestamp,
        ValueTimestamp("1969-07-20T20:17:00Z"),
        ValueTimestamp("1969-07-20T20:17:00Z"),
      ),
      (TDate, ValueDate("1879-03-14"), ValueDate("1879-03-14")),
      (TText, ValueText("daml"), ValueText("daml")),
      (
        TNumeric(TNat(Numeric.Scale.assertFromInt(10))),
        ValueNumeric("10."),
        ValueNumeric("10.0000000000"),
      ),
      (TParty, ValueParty("Alice"), ValueParty("Alice")),
      (
        TContractId(TTyCon("Mod:Record")),
        ValueContractId(cid("#contractId").coid),
        ValueContractId(cid("#contractId").coid),
      ),
      (
        TList(TText),
        ValueList(FrontStack(ValueText("a"), ValueText("b"))),
        ValueList(FrontStack(ValueText("a"), ValueText("b"))),
      ),
      (
        TTextMap(TBool),
        ValueTextMap(SortedLookupList.from(Map("0" -> ValueTrue, "1" -> ValueFalse))),
        ValueTextMap(SortedLookupList.from(Map("0" -> ValueTrue, "1" -> ValueFalse))),
      ),
      (
        TOptional(TText),
        ValueOptional(Some(ValueText("text"))),
        ValueOptional(Some(ValueText("text"))),
      ),
      (
        TTyCon("Mod:Record"),
        ValueRecord(None, ImmArray(None -> ValueInt64(33), None -> ValueNone)),
        ValueRecord(
          Some("Mod:Record"),
          ImmArray(
            Some[Ref.Name]("field") -> ValueInt64(33),
            Some[Ref.Name]("optField") -> ValueNone,
          ),
        ),
      ),
      (
        TTyCon("Mod:Record"),
        ValueRecord(None, ImmArray(None -> ValueInt64(33))),
        ValueRecord(
          Some("Mod:Record"),
          ImmArray(
            Some[Ref.Name]("field") -> ValueInt64(33),
            Some[Ref.Name]("optField") -> ValueNone,
          ),
        ),
      ),
      (
        TTyCon("Mod:Variant"),
        ValueVariant(None, "variant1", ValueText("some test")),
        ValueVariant(Some("Mod:Variant"), "variant1", ValueText("some test")),
      ),
      (TTyCon("Mod:Enum"), ValueEnum(None, "value1"), ValueEnum(Some("Mod:Enum"), "value1")),
    )

    "enriches values as expected" in {
      val enricher = Enricher(engine)
      forEvery(testCases) { (typ, input, output) =>
        enricher.enrichValue(typ, input) shouldBe Result.done(output)
      }
    }

    "does not add trailing None fields when instructed" in {
      val enricher = Enricher(engine, addTrailingNoneFields = false)

      val testCases = Table[Type, Value, Value](
        ("type", "input", "expected output"),
        (
          TTyCon("Mod:Record"),
          ValueRecord(None, ImmArray(None -> ValueInt64(33), None -> ValueNone)),
          ValueRecord(
            Some("Mod:Record"),
            ImmArray(Some[Ref.Name]("field") -> ValueInt64(33)),
          ),
        ),
        (
          TTyCon("Mod:Record"),
          ValueRecord(None, ImmArray(None -> ValueInt64(33))),
          ValueRecord(
            Some("Mod:Record"),
            ImmArray(Some[Ref.Name]("field") -> ValueInt64(33)),
          ),
        ),
      )
      forEvery(testCases) { (typ, input, output) =>
        enricher.enrichValue(typ, input) shouldBe Result.done(output)
      }
    }

    "blows up if it encounters texts with null characters" in {
      val enricher = Enricher(engine, addTrailingNoneFields = false)

      val testCases = Table(
        "type" -> "LF value with null character",
        TText -> ValueText("->\u0000<-"),
        TOptional(TText) -> ValueOptional(Some(ValueText("\u0000"))),
        TTextMap(TInt64) -> ValueTextMap(
          SortedLookupList.from(Map("key\u0000" -> ValueInt64(0)))
        ),
        TTextMap(TInt64) -> ValueTextMap(
          SortedLookupList.from(
            Map("key\u0001" -> ValueInt64(1), "key\u0001\u0000" -> ValueInt64(2))
          )
        ),
      )

      forEvery(testCases) { (typ, input) =>
        inside(enricher.enrichValue(typ, input).start) { case Result.Step.Error(err) =>
          err.message.toLowerCase() should include("null character")
        }
      }
    }

    "blows up if it encounters too deeply nested values" in {
      val enricher = Enricher(engine, addTrailingNoneFields = false)

      def toNat(i: Int): ValueVariant =
        if (i <= 0) ValueVariant(None, "Z", ValueUnit)
        else ValueVariant(None, "S", toNat(i - 1))

      val TNat = TTyCon("Mod:Nat")

      inside(
        enricher
          .enrichValue(
            TList(TNat),
            ValueList(List.range(0, 99).map(toNat).to(FrontStack)),
          )
          .start
      ) { case data.Freer.Step.Pure(_) => succeed }
      inside(enricher.enrichValue(TNat, toNat(100)).start) { case data.Freer.Step.Error(_) =>
        succeed
      }
      inside(
        enricher
          .enrichValue(
            TList(TNat),
            ValueList(List.range(0, 101).map(toNat).to(FrontStack)),
          )
          .start
      ) { case data.Freer.Step.Error(_) => succeed }
    }
  }

  "Enricher.enrichTransaction" should {

    import TreeTransactionBuilder.*

    def buildTransaction(
        contract: Value,
        key: Value,
        keyHash: crypto.Hash,
        record: Value,
    ): CommittedTransaction = {

      val ids: Iterator[NodeId] = Iterator.from(0).map(NodeId.apply)

      // We want the same node ids used each time for this test to create a new tree builder
      val txBuilder = new TreeTransactionBuilder {
        override def nextNodeId(): NodeId = ids.next()
      }

      val nodeBuilder = TestNodeBuilder
      val create = nodeBuilder.create(
        id = cid("#01"),
        templateId = "Mod:Contract",
        argument = contract,
        signatories = Set("Alice"),
        observers = Set("Alice"),
        key = CreateKey.SignatoryMaintainerKey(key, keyHash),
        version = CreateSerializationVersion.Version(SerializationVersion.minVersion),
      )
      txBuilder.toCommittedTransaction(
        create,
        nodeBuilder.fetch(create, byKey = false),
        nodeBuilder.lookupByKey(create),
        nodeBuilder.exercise(
          contract = create,
          choice = "Noop",
          consuming = false,
          actingParties = Set("Alice"),
          argument = record,
          result = Some(record),
          byKey = false,
        ),
      )
    }

    "enriches transaction as expected" in {
      val enricher = Enricher(engine)
      val inputKeySValue: SValue.SRecord = SValue.SRecord(
        "Mod:Key",
        ImmArray("party", "idx"),
        ArraySeq(SValue.SParty("Alice"), SValue.SInt64(0)),
      )

      val inputKey: Value = inputKeySValue.toNormalizedValue

      val inputKeyHash: Hash = SValueHash.assertHashContractKey(
        TestNodeBuilder.defaultPackageName,
        "Mod:Key",
        inputKeySValue,
      )

      val inputContract: ValueRecord =
        ValueRecord(
          "",
          ImmArray(
            "" -> inputKey,
            "" -> Value.ValueNil,
          ),
        )

      val inputRecord =
        ValueRecord(None, ImmArray(None -> ValueInt64(33)))

      val inputTransaction = buildTransaction(
        inputContract,
        inputKey,
        inputKeyHash,
        inputRecord,
      )

      val outputKey: ValueRecord = ValueRecord(
        "Mod:Key",
        ImmArray(
          "party" -> ValueParty("Alice"),
          "idx" -> Value.ValueInt64(0),
        ),
      )

      val outputContract: ValueRecord =
        ValueRecord(
          "Mod:Contract",
          ImmArray(
            "key" -> outputKey,
            "cids" -> Value.ValueNil,
          ),
        )

      val outputRecord: ValueRecord =
        ValueRecord("Mod:Record", ImmArray("field" -> ValueInt64(33), "optField" -> ValueNone))

      val outputTransaction = buildTransaction(
        outputContract,
        outputKey,
        inputKeyHash,
        outputRecord,
      )

      enricher.enrichVersionedTransaction(inputTransaction) shouldNot
        be(Result.done(inputTransaction))
      enricher.enrichVersionedTransaction(inputTransaction) shouldBe Result.done(outputTransaction)

    }

    "keeps field name without type annotation" in {
      val enrich = Enricher(
        engine,
        addTypeInfo = false,
        addFieldNames = true,
        addTrailingNoneFields = false,
      )
      import enrich.enrichValue

      val tRecord = TTyCon("Mod:Record")
      val normalizedRecord = ValueRecord(None, ImmArray(None -> ValueInt64(33)))
      val enrichedRecord = ValueRecord(None, ImmArray(Some[Ref.Name]("field") -> ValueInt64(33)))
      val tVariant = TTyCon("Mod:Variant")
      val normalizedVariant = ValueVariant(None, "variant1", ValueText("some test"))
      val tEnum = TTyCon("Mod:Enum")
      val normalizedEnum = ValueEnum(None, "value1")

      enrichValue(tRecord, normalizedRecord) shouldBe Result.done(enrichedRecord)
      enrichValue(tVariant, normalizedVariant) shouldBe Result.done(normalizedVariant)
      enrichValue(tEnum, normalizedEnum) shouldBe Result.done(normalizedEnum)
    }

    // enrichContractWithPackages test cases
    {
      val enrich = Enricher(
        engine,
        addTypeInfo = true,
        addFieldNames = true,
        addTrailingNoneFields = false,
      )
      val alice = Ref.Party.assertFromString("alice")
      val fcoinst = TransactionBuilder.fatContractInstanceWithDummyDefaults(
        version = SerializationVersion.minVersion,
        packageName = Ref.PackageName.assertFromString("test-pkg"),
        template = Ref.TypeConId(pkgId1, "M:T"),
        arg = ValueRecord(None, ImmArray(None -> ValueParty(alice))),
        signatories = Set(alice),
      )

      implicit val packageIdOrder: Order[PackageId] = Order.fromOrdering(PackageId.ordering)

      "enriches a fat contract instance with packages that agree on the enrichment" in {
        // pkgId1 and pkgId2 agree on the enrichment
        val expectedPkgId = Order[PackageId].min(pkgId1, pkgId2)
        inside(
          enrich
            .enrichContractWithPackages(
              fcoinst,
              NonEmptySet.of(pkgId1, pkgId2),
              enrichKeyWithCreatingPackage,
            )
            .start
        ) { case Result.Step.Pure(Right(enriched)) =>
          enriched.createArg shouldBe ValueRecord[Nothing](
            Some(Ref.TypeConId(expectedPkgId, "M:T")),
            ImmArray("p" -> ValueParty(alice)),
          )
        }
      }

      "fails to enrich a fat contract instance with packages that disagree on the enrichment" in {
        // pkgId1 and pkgId3 disagree on the enrichment
        inside(
          enrich
            .enrichContractWithPackages(
              fcoinst,
              NonEmptySet.of(pkgId1, pkgId3),
              enrichKeyWithCreatingPackage,
            )
            .start
        ) { case Result.Step.Pure(result) =>
          result shouldBe a[Left[?, ?]]
        }
      }

      s"does not stack overflow " in {
        val largeTx = {

          val inputKeySValue: SValue.SRecord = SValue.SRecord(
            "Mod:Key",
            ImmArray("party", "idx"),
            ArraySeq(SValue.SParty("Alice"), SValue.SInt64(0)),
          )

          val inputKey: Value = inputKeySValue.toNormalizedValue

          val inputKeyHash: Hash = SValueHash.assertHashContractKey(
            TestNodeBuilder.defaultPackageName,
            "Mod:Key",
            inputKeySValue,
          )

          val inputContract: ValueRecord =
            ValueRecord(
              "",
              ImmArray(
                "" -> inputKey,
                "" -> Value.ValueNil,
              ),
            )

          val inputRecord =
            ValueRecord(None, ImmArray(None -> ValueInt64(33)))

          val ids: Iterator[NodeId] = Iterator.from(0).map(NodeId.apply)

          // We want the same node ids used each time for this test to create a new tree builder
          val txBuilder = new TreeTransactionBuilder {
            override def nextNodeId(): NodeId = ids.next()
          }

          val nodeBuilder = TestNodeBuilder
          val create = nodeBuilder.create(
            id = cid("#01"),
            templateId = "Mod:Contract",
            argument = inputContract,
            signatories = Set("Alice"),
            observers = Set("Alice"),
            key = CreateKey.SignatoryMaintainerKey(inputKey, inputKeyHash),
            version = CreateSerializationVersion.Version(SerializationVersion.minVersion),
          )
          val exe: NodeWrapper = nodeBuilder.exercise(
            contract = create,
            choice = "Noop",
            consuming = false,
            actingParties = Set("Alice"),
            argument = inputRecord,
            result = Some(inputRecord),
            byKey = false,
          )
          txBuilder.toCommittedTransaction(
            (create: NodeWrapper) :: List.fill(50000)(exe): _*
          )
        }
        val enricher = Enricher(Engine.DevEngine(loggerFactory))

        val result = enricher.enrichVersionedTransaction(largeTx).void
        result.consume(lookupHandler(pkgs = Map(defaultPackageId -> pkg)))
        succeed
      }
    }
  }

  "contract key enrichment" should {

    implicit val `Package ID Order`: Order[PackageId] = Order.fromOrdering(PackageId.ordering)

    val packageName = PackageName.assertFromString("-test-keyed-pkg-")

    def keyedPkg(version: String, pkgId: Ref.PackageId): Ast.Package =
      p""" metadata ( '$packageName' : '$version' )
            module M {
              record @serializable K = { owner: Party };
              record @serializable T = { owner: Party };
              template (this : T) = {
                precondition True;
                signatories Cons @Party [M:T {owner} this] (Nil @Party);
                observers Nil @Party;
                choice @nonConsuming Noop (self) (ctl: Party) : Unit,
                  controllers (Cons @Party [ctl] Nil @Party)
                  to upure @Unit ();
                key @M:K (M:K { owner = M:T {owner} this })
                  (\(k: M:K) -> Cons @Party [M:K {owner} k] (Nil @Party));
               };
            }
          """ (defaultParserParameters.copy(defaultPackageId = pkgId))

    val alice = Ref.Party.assertFromString("alice")

    val srcPkgId = Ref.PackageId.assertFromString("-keyed-pkg-id-1-")
    val srcPkg = keyedPkg("1.0.0", srcPkgId)
    val srcTemplateId = Ref.TypeConId(srcPkgId, "M:T")
    val srcKeySValue = SValue.SRecord(
      Ref.TypeConId(srcPkgId, "M:K"),
      ImmArray("owner"),
      ArraySeq(SValue.SParty(alice)),
    )
    val srcContract: FatContractInstance =
      TransactionBuilder.fatContractInstanceWithDummyDefaults(
        version = SerializationVersion.minVersion,
        packageName = packageName,
        template = srcTemplateId,
        arg = ValueRecord(None, ImmArray(None -> ValueParty(alice))),
        signatories = Set(alice),
        contractKeyWithMaintainers = Some(
          GlobalKeyWithMaintainers(
            srcTemplateId,
            srcKeySValue.toNormalizedValue,
            SValueHash
              .assertHashContractKey(packageName, srcTemplateId.qualifiedName, srcKeySValue),
            Set(alice),
            srcPkg.pkgName,
          )
        ),
      )
    val srcEnrichedKey = ValueRecord(
      Some(Ref.TypeConId(srcPkgId, "M:K")),
      ImmArray(Some[Ref.Name]("owner") -> ValueParty(alice)),
    )
    val srcPkgResolution = Map(srcPkgId -> srcPkg)

    val tgtPkgId = Ref.PackageId.assertFromString("-keyed-pkg-id-2-")
    val tgtPkg = keyedPkg("2.0.0", tgtPkgId)
    val tgtTemplateId = Ref.TypeConId(tgtPkgId, "M:T")
    val tgtPkgResolution = Map(tgtPkgId -> tgtPkg)
    val tgtEnrichedArg = ValueRecord(
      Some(tgtTemplateId),
      ImmArray(Some[Ref.Name]("owner") -> ValueParty(alice)),
    )
    val tgtEnrichedKey = ValueRecord(
      Some(Ref.TypeConId(tgtPkgId, "M:K")),
      ImmArray(Some[Ref.Name]("owner") -> ValueParty(alice)),
    )

    // Create fresh enricher so packages are not cached
    def freshEnricher() = Enricher(Engine.DevEngine(loggerFactory))

    "use the target package to enrich contracts" in {
      val result = freshEnricher()
        .enrichContractWithPackages(
          srcContract,
          NonEmptySet.of(tgtPkgId),
          enrichKeyWithCreatingPackage = false,
        )
        .consume(lookupHandler(pkgs = tgtPkgResolution))
      inside(result) { case Right(Right(enriched)) =>
        enriched.createArg shouldBe tgtEnrichedArg
        enriched.contractKeyWithMaintainers.map(_.value) shouldBe Some(tgtEnrichedKey)
      }
    }

    "enriching with creating package: use the creating package to enrich contract key" in {
      val result = freshEnricher()
        .enrichContractWithPackages(
          srcContract,
          NonEmptySet.of(tgtPkgId),
          enrichKeyWithCreatingPackage = true,
        )
        .consume(lookupHandler(pkgs = srcPkgResolution ++ tgtPkgResolution))
      inside(result) { case Right(Right(enriched)) =>
        enriched.createArg shouldBe tgtEnrichedArg
        enriched.contractKeyWithMaintainers.map(_.value) shouldBe Some(srcEnrichedKey)
      }
    }

    "enriching with creating package: fail if the creating package is not available in the store" in {
      val result = freshEnricher()
        .enrichContractWithPackages(
          srcContract,
          NonEmptySet.of(tgtPkgId),
          enrichKeyWithCreatingPackage = true,
        )
        .consume(lookupHandler(pkgs = tgtPkgResolution))
      inside(result) { case Left(error) =>
        error.toString should include regex (s"MissingPackage.*$srcPkgId")
      }
    }

    // For external signing this is done after the transaction has been created
    // so all creating packages will be vetted/available
    "use the create package to enrich create nodes" in {
      val result = freshEnricher()
        .enrichVersionedTransaction(
          TreeTransactionBuilder.toVersionedTransaction(srcContract.toCreateNode)
        )
        .consume(lookupHandler(pkgs = srcPkgResolution))
      inside(result) { case Right(tx) =>
        inside(tx.nodes.values.loneElement) { case node: Node.Create =>
          node.keyOpt.map(_.value) shouldBe Some(srcEnrichedKey)
        }
      }
    }

    "use the target package to enrich fetch nodes" in {
      val fetch = TestNodeBuilder
        .fetch(srcContract.toCreateNode, byKey = false, upgradePackageId = Some(tgtPkgId))
      val result = freshEnricher()
        .enrichVersionedTransaction(
          TreeTransactionBuilder.toVersionedTransaction(fetch)
        )
        .consume(lookupHandler(pkgs = tgtPkgResolution))
      inside(result) { case Right(tx) =>
        inside(tx.nodes.values.loneElement) { case node: Node.Fetch =>
          node.keyOpt.map(_.value) shouldBe Some(tgtEnrichedKey)
        }
      }
    }

    "use the target package to enrich exercise nodes" in {
      val exercise = TestNodeBuilder
        .exercise(
          srcContract.toCreateNode,
          choice = Ref.ChoiceName.assertFromString("Noop"),
          consuming = false,
          actingParties = Set(alice),
          argument = ValueParty(alice),
          byKey = false,
          upgradePackageId = Some(tgtPkgId),
        )
      val result = freshEnricher()
        .enrichVersionedTransaction(
          TreeTransactionBuilder.toVersionedTransaction(exercise)
        )
        .consume(lookupHandler(pkgs = tgtPkgResolution))
      inside(result) { case Right(tx) =>
        inside(tx.nodes.values.loneElement) { case node: Node.Exercise =>
          node.keyOpt.map(_.value) shouldBe Some(tgtEnrichedKey)
        }
      }
    }

    "use the target package to enrich QueryByKey" in {
      val queryByKey = TestNodeBuilder
        .queryByKey(
          srcContract.contractKeyWithMaintainers.toList.loneElement,
          Vector.empty,
          exhaustive = true,
          upgradePackageId = Some(tgtPkgId),
        )
      val result = freshEnricher()
        .enrichVersionedTransaction(
          TreeTransactionBuilder.toVersionedTransaction(queryByKey)
        )
        .consume(lookupHandler(pkgs = tgtPkgResolution))

      inside(result) { case Right(tx) =>
        inside(tx.nodes.values.loneElement) { case node: Node.QueryByKey =>
          node.keyOpt.map(_.value) shouldBe Some(tgtEnrichedKey)
        }
      }
    }

  }
}
