// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package engine

import com.daml.nameof.NameOf.qualifiedNameOfMember
import com.digitalasset.canton.logging.SuppressingLogging
import com.digitalasset.daml.lf.command.{ApiCommand, ApiContractKey}
import com.digitalasset.daml.lf.crypto.SValueHash
import com.digitalasset.daml.lf.data.Ref.{PackageId, PackageName, PackageRef, PackageVersion, Party}
import com.digitalasset.daml.lf.data.{Bytes, FrontStack, ImmArray, Ref}
import com.digitalasset.daml.lf.engine.Result.lookupHandler
import com.digitalasset.daml.lf.language.{Ast, LanguageVersion, LookupError}
import com.digitalasset.daml.lf.speedy.{Command, Compiler, SValue}
import com.digitalasset.daml.lf.testing.parser.Implicits.SyntaxHelper
import com.digitalasset.daml.lf.testing.parser.ParserParameters
import com.digitalasset.daml.lf.transaction.*
import com.digitalasset.daml.lf.transaction.test.TransactionBuilder.Implicits.{
  defaultPackageId as _,
  *,
}
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.*
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{Assertion, Inside, Inspectors}

import scala.annotation.nowarn
import scala.collection.immutable

@nowarn("msg=match may not be exhaustive")
class PreprocessorSpec
    extends AnyWordSpec
    with Inside
    with Matchers
    with Inspectors
    with TableDrivenPropertyChecks
    with SuppressingLogging {

  val helpers = new PreprocessorSpecHelpers
  import helpers.*

  val compilerConfig = Compiler.Config.Dev

  private def asPrefetch[A](
      result: Result[A]
  ): (Seq[ContractId], Map[GlobalKey, Int]) =
    result.start match {
      case im: Result.Step.Impure[x, ?] =>
        im.fx match {
          case Result.Need.Prefetch(contractIds, keys) =>
            im.resume(()) shouldBe Result.Step.Pure(())
            (contractIds, keys)
          case other => fail(s"expected a Prefetch, got $other")
        }
      case other => fail(s"expected a Prefetch suspension, got $other")
    }

  "preprocessor" should {
    "returns correct result when resuming" in {
      val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)
      val intermediaryResult = preprocessor
        .translateValue(
          Ast.TTyCon("Mod:WithoutKey"),
          ValueRecord("", ImmArray("owners" -> parties, "data" -> ValueInt64(42))),
        )
      inside(intermediaryResult.start) { case im: Result.Step.Impure[?, ?] =>
        im.fx shouldBe a[Result.Need.Package]
      }
      val finalResult = intermediaryResult.consume(lookupHandler(pkgs = pkgs))
      finalResult shouldBe a[Right[?, ?]]
    }

    "returns correct error when resuming" in {
      val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)
      val intermediaryResult = preprocessor
        .translateValue(
          Ast.TTyCon("Mod:WithoutKey"),
          ValueRecord(
            "",
            ImmArray("owners" -> parties, "wrong_field" -> ValueInt64(42)),
          ),
        )
      inside(intermediaryResult.start) { case im: Result.Step.Impure[?, ?] =>
        im.fx shouldBe a[Result.Need.Package]
      }
      val finalResult = intermediaryResult.consume(lookupHandler(pkgs = pkgs))
      inside(finalResult) { case Left(Error.Preprocessing(error)) =>
        error shouldBe a[Error.Preprocessing.TypeMismatch]
      }
    }

    val cmdsByPackageName = {
      val recordFields = Value.ValueRecord(
        None,
        ImmArray(
          None -> parties,
          None -> Value.ValueInt64(42L),
        ),
      )
      Table(
        "commands",
        ApiCommand.Create(
          templateRef = withoutKeyTmplRef,
          argument = recordFields,
        ),
        ApiCommand.Exercise(
          typeRef = withoutKeyTmplRef,
          contractId = contractId,
          choiceId = choiceId,
          argument = Value.ValueUnit,
        ),
        ApiCommand.ExerciseByKey(
          templateRef = withKeyTmplRef,
          contractKey = parties,
          choiceId = choiceId,
          argument = Value.ValueUnit,
        ),
        ApiCommand.CreateAndExercise(
          templateRef = withoutKeyTmplRef,
          createArgument = recordFields,
          choiceId = choiceId,
          choiceArgument = Value.ValueUnit,
        ),
      )
    }

    "resolve package name" in {

      val compiledPkgs = ConcurrentCompiledPackages(compilerConfig)
      compiledPkgs.addPackage(defaultPackageId, pkg)
      val preprocessor = refinement.Preprocessor.forTesting(compiledPkgs, loggerFactory)

      val priority = Map(pkgName -> defaultPackageId)

      forEvery(cmdsByPackageName)(cmd =>
        inside(
          preprocessor.commandPreprocessor.unsafePreprocessApiCommands(
            priority,
            ImmArray(cmd),
          )
        ) { case ImmArray(speedyCmd) =>
          val pkgId = speedyCmd match {
            case Command.Create(templateId, _) => templateId.packageId
            case Command.ExerciseTemplate(templateId, _, _, _) => templateId.packageId
            case Command.ExerciseByKey(templateId, _, _, _) => templateId.packageId
            case Command.CreateAndExercise(templateId, _, _, _) => templateId.packageId
            case _ => fail("unexpected speedy command")
          }
          pkgId shouldBe defaultPackageId
        }
      )
    }

    "reject command with unknown package name" in {

      val compiledPkgs = ConcurrentCompiledPackages(compilerConfig)
      compiledPkgs.addPackage(defaultPackageId, pkg)

      val preprocessor = refinement.Preprocessor.forTesting(compiledPkgs, loggerFactory)

      forEvery(cmdsByPackageName)(cmd =>
        a[Error.Preprocessing.UnresolvedPackageName] shouldBe thrownBy(
          preprocessor.commandPreprocessor.unsafePreprocessApiCommands(
            Map.empty,
            ImmArray(cmd),
          )
        )
      )
    }

    def testBuildPackageResolution(
        packageMap: Seq[(String, String, String)],
        packagePreferenceSet: Seq[String],
        expected: Result[Map[String, String]],
    ): Assertion = {
      val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)

      val result: Result[Map[PackageName, PackageId]] = preprocessor.buildPackageResolution(
        packageMap = packageMap.map { case (pkgId, pkgName, pkgVersion) =>
          PackageId.assertFromString(pkgId) -> (PackageName.assertFromString(
            pkgName
          ) -> PackageVersion.assertFromString(pkgVersion))
        }.toMap,
        packagePreference = packagePreferenceSet.map(Ref.PackageId.assertFromString).toSet,
      )

      result.start shouldBe expected.start
    }

    "build package resolution map" when {
      "provided with consistent package-map and preference set inputs" in {
        testBuildPackageResolution(
          packageMap = Seq(
            ("pkgId1", "pkgName1", "1.0.0"),
            ("pkgId2", "pkgName1", "1.1.0"),
            ("pkgId3", "pkgName2", "1.0.0"),
          ),
          packagePreferenceSet = Seq("pkgId2", "pkgId3"),
          expected = Result.done(Map("pkgName1" -> "pkgId2", "pkgName2" -> "pkgId3")),
        )
      }
    }

    "return correct error message" when {
      "provided with a package-id that does not have a package-name counterpart in the package map" in {
        testBuildPackageResolution(
          packageMap = Seq(),
          packagePreferenceSet = Seq("pkgId"),
          expected = Result.error(
            Error.Preprocessing.Lookup(
              LookupError.MissingPackage(Ref.PackageId.assertFromString("pkgId"))
            )
          ),
        )

        testBuildPackageResolution(
          packageMap = Seq(("otherPkgId", "pkgName1", "1.0.0")),
          packagePreferenceSet = Seq("pkgId"),
          expected = Result.error(
            Error.Preprocessing.Lookup(
              LookupError.MissingPackage(Ref.PackageId.assertFromString("pkgId"))
            )
          ),
        )
      }

      "provided with multiple package-ids referencing the same package-name" in {
        val errorMessage = "package pkgId1 and pkgId2 have the same name pkgName1"
        loggerFactory.assertLogs(
          testBuildPackageResolution(
            packageMap = Seq(
              ("pkgId1", "pkgName1", "1.0.0"),
              ("pkgId2", "pkgName1", "1.1.0"),
              ("pkgId3", "pkgName2", "1.0.0"),
            ),
            packagePreferenceSet = Seq("pkgId1", "pkgId2", "pkgId3"),
            expected = Result.error(
              Error.Preprocessing.Internal(
                qualifiedNameOfMember[refinement.Preprocessor](_.buildPackageResolution()),
                errorMessage,
                None,
              )
            ),
          ),
          logEntry => logEntry.message should include(errorMessage),
          logEntry => logEntry.message should include(errorMessage),
        )
      }
    }

    "prefetchContractIdsAndKeys" should {
      val priority = Map(pkgName -> defaultPackageId)
      val bob: Party = Ref.Party.assertFromString("Bob")
      val bobKeySValue = SValue.SList(FrontStack(SValue.SParty(bob)))
      val bobKey = bobKeySValue.toNormalizedValue

      val globalKey1 = GlobalKey(
        withKeyTmplId,
        pkgName,
        parties,
        SValueHash.assertHashContractKey(pkgName, withKeyTmplId.qualifiedName, partiesSValue),
      )
      val globalKey2 = GlobalKey(
        withKeyTmplId,
        pkgName,
        bobKey,
        SValueHash.assertHashContractKey(pkgName, withKeyTmplId.qualifiedName, bobKeySValue),
      )

      "extract the keys from ExerciseByKey commands" in {
        val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)

        val commands = {
          val recordFields = Value.ValueRecord(
            None,
            ImmArray(
              None -> parties,
              None -> Value.ValueInt64(42L),
            ),
          )
          ImmArray(
            ApiCommand.Create(
              templateRef = withKeyTmplRef,
              argument = recordFields,
            ),
            ApiCommand.Exercise(
              typeRef = withKeyTmplRef,
              contractId = contractId,
              choiceId = choiceId,
              argument = Value.ValueUnit,
            ),
            ApiCommand.ExerciseByKey(
              templateRef = withKeyTmplRef,
              contractKey = parties,
              choiceId = choiceId,
              argument = Value.ValueUnit,
            ),
            ApiCommand.ExerciseByKey(
              templateRef = withKeyTmplId.toRef,
              contractKey = bobKey,
              choiceId = choiceId,
              argument = Value.ValueUnit,
            ),
          )
        }

        val Right(preprocessedCommands) = preprocessor
          .preprocessApiCommands(priority, commands)
          .consume(lookupHandler(pkgs = pkgs))

        val resultAllPrefetch =
          preprocessor.prefetchContractIdsAndKeys(
            preprocessedCommands,
            Seq.empty,
          )
        val (contractIds, keys) = asPrefetch(resultAllPrefetch)
        contractIds shouldBe Seq(contractId)
        keys shouldBe Map(globalKey1 -> 1, globalKey2 -> 1)
      }

      "include explicitly specified keys" in {
        val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)

        val prefetch = Seq(
          ApiContractKey(withKeyTmplRef, parties, 1),
          ApiContractKey(withKeyTmplRef, bobKey, 1),
        )

        val Right(globalKeys) =
          preprocessor
            .preprocessApiContractKeys(priority, prefetch)
            .consume(lookupHandler(pkgs = pkgs))
        globalKeys shouldBe Seq((globalKey1, 1), (globalKey2, 1))

        val resultAllUndisclosed =
          preprocessor.prefetchContractIdsAndKeys(ImmArray.empty, globalKeys)
        val (contractIds, keys) = asPrefetch(resultAllUndisclosed)
        contractIds shouldBe Seq.empty
        keys shouldBe Map(globalKey1 -> 1, globalKey2 -> 1)
      }

      "extract contract IDs from commands" in {
        val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)

        val moreContractIds: Seq[ContractId] = (1 to 5).map(i =>
          Value.ContractId.V1.assertBuild(
            crypto.Hash.hashPrivateKey(s"test-contract-id$i"),
            Bytes.assertFromString("deadbeef"),
          )
        )

        val commands = {
          def createArg(ids: Seq[ContractId]) = Value.ValueRecord(
            None,
            ImmArray(
              None -> parties,
              None -> Value.ValueList(FrontStack.from(ids.map(Value.ValueContractId.apply))),
            ),
          )
          def choiceArg(ids: Seq[ContractId]) =
            Value.ValueList(FrontStack.from(ids.map(Value.ValueContractId.apply)))
          ImmArray(
            ApiCommand.Create(
              templateRef = withContractIdTmplRef,
              argument = createArg(Seq(contractId)),
            ),
            ApiCommand.Exercise(
              typeRef = withContractIdTmplRef,
              contractId = contractId,
              choiceId = choiceId,
              argument = choiceArg(moreContractIds.slice(0, 1)),
            ),
            ApiCommand.ExerciseByKey(
              templateRef = withContractIdTmplRef,
              contractKey = parties,
              choiceId = choiceId,
              argument = choiceArg(moreContractIds.slice(1, 3)),
            ),
            ApiCommand.CreateAndExercise(
              templateRef = withContractIdTmplRef,
              createArgument = createArg(moreContractIds.slice(3, 4)),
              choiceId = choiceId,
              choiceArgument = choiceArg(moreContractIds.slice(4, 5)),
            ),
          )
        }

        val Right(preprocessedCommands) = preprocessor
          .preprocessApiCommands(priority, commands)
          .consume(lookupHandler(pkgs = pkgs))

        val resultAllPrefetch =
          preprocessor.prefetchContractIdsAndKeys(
            preprocessedCommands,
            Seq.empty,
          )
        val (contractIds, keys) = asPrefetch(resultAllPrefetch)
        contractIds.toSet shouldBe ((contractId +: moreContractIds).toSet)
        keys shouldBe Map(
          GlobalKey(
            withContractIdTmplId,
            pkgName,
            parties,
            SValueHash.assertHashContractKey(
              pkgName,
              withContractIdTmplId.qualifiedName,
              partiesSValue,
            ),
          ) -> 1
        )

      }

      "fail on contract IDs in keys" in {
        val preprocessor = refinement.Preprocessor.forTesting(compilerConfig, loggerFactory)

        val commands = ImmArray(
          ApiCommand.ExerciseByKey(
            templateRef = withKeyTmplRef,
            contractKey = parties,
            choiceId = choiceId,
            argument = Value.ValueUnit,
          )
        )

        val Right(preprocessedCommands) = preprocessor
          .preprocessApiCommands(
            priority,
            commands,
          )
          .consume(lookupHandler(pkgs = pkgs))

        val commandsWithContractIdAsKey = preprocessedCommands.map {
          case ex: speedy.Command.ExerciseByKey =>
            ex.copy(contractKey = speedy.SValue.SContractId(contractId))
          case other => other
        }

        val result = preprocessor.prefetchContractIdsAndKeys(
          commandsWithContractIdAsKey,
          Seq.empty,
        )
        inside(result.start) {
          case Result.Step.Error(
                Error.Preprocessing(Error.Preprocessing.ContractIdInContractKey(value))
              ) =>
            value shouldBe Value.ValueContractId(contractId)
        }
      }
    }
  }
}

final class PreprocessorSpecHelpers {

  implicit val parserParameters: ParserParameters[this.type] =
    ParserParameters(
      defaultPackageId = Ref.PackageId.assertFromString("-pkgId-"),
      LanguageVersion.latestStableLfVersion,
    )

  implicit val defaultPackageId: Ref.PackageId = parserParameters.defaultPackageId

  lazy val pkg =
    p""" metadata ( 'my-nice-package' : '1.0.0' )

        module Mod {

          record @serializable WithoutKey = { owners: List Party, data : Int64 };

          template (this : WithoutKey) = {
            precondition True;
            signatories Mod:WithoutKey {owners} this;
            observers Mod:WithoutKey {owners} this;
            choice Noop (self) (u: Unit) : Unit,
              controllers (Mod:WithoutKey {owners} this),
              observers Nil @Party
              to upure @Unit ();
          };

          record @serializable WithKey = { owners: List Party, data : Int64 };

          template (this : WithKey) = {
            precondition True;
            signatories Mod:WithKey {owners} this;
            observers Mod:WithKey {owners} this;
            choice Noop (self) (u: Unit) : Unit,
              controllers (Mod:WithKey {owners} this),
              observers Nil @Party
              to upure @Unit ();
            key @(List Party) (Mod:WithKey {owners} this) (\ (parties: List Party) -> parties);
          };

          record @serializable WithContractId = { owners: List Party, data : List (ContractId Unit) };

          template (this: WithContractId) = {
            precondition True;
            signatories Mod:WithContractId {owners} this;
            observers Mod:WithContractId {owners} this;
            choice Noop (self) (arg: List (ContractId Unit)) : Unit,
              controllers (Mod:WithContractId {owners} this),
              observers Nil @Party
              to upure @Unit ();
            key @(List Party) (Mod:WithContractId {owners} this) (\ (parties: List Party) -> parties);
          };
        }
    """
  val pkgName = pkg.pkgName
  val pkgs = Map(defaultPackageId -> pkg)
  val alice: Party = Ref.Party.assertFromString("Alice")
  val bob: Party = Ref.Party.assertFromString("Bob")
  val signatories = immutable.TreeSet(alice)
  val partiesSValue = SValue.SList(FrontStack(SValue.SParty(alice)))
  val parties = partiesSValue.toNormalizedValue
  val testKeyName: String = "test-key"
  val contractId: ContractId =
    Value.ContractId.V1.assertBuild(
      crypto.Hash.hashPrivateKey("test-contract-id"),
      Bytes.assertFromString("deadbeef"),
    )
  val pkgRef: PackageRef.Name = Ref.PackageRef.Name(pkgName)
  val withoutKeyTmplId: Ref.TypeConId = Ref.Identifier.assertFromString("-pkgId-:Mod:WithoutKey")
  val withoutKeyTmplRef: Ref.TypeConRef = Ref.TypeConRef(pkgRef, withoutKeyTmplId.qualifiedName)
  val withKeyTmplId: Ref.TypeConId = Ref.Identifier.assertFromString("-pkgId-:Mod:WithKey")
  val withKeyTmplRef: Ref.TypeConRef = Ref.TypeConRef(pkgRef, withKeyTmplId.qualifiedName)
  val key: Value.ValueRecord = Value.ValueRecord(
    None,
    ImmArray(
      None -> Value.ValueText(testKeyName),
      None -> Value.ValueList(FrontStack.from(ImmArray(ValueParty(alice)))),
    ),
  )
  val withContractIdTmplId: Ref.TypeConId =
    Ref.Identifier.assertFromString("-pkgId-:Mod:WithContractId")
  val withContractIdTmplRef: Ref.TypeConRef =
    Ref.TypeConRef(pkgRef, withContractIdTmplId.qualifiedName)

  val keyBob: Value.ValueRecord = Value.ValueRecord(
    None,
    ImmArray(
      None -> Value.ValueText(testKeyName),
      None -> Value.ValueList(FrontStack.from(ImmArray(ValueParty(bob)))),
    ),
  )
  val choiceId: Ref.Name = Ref.Name.assertFromString("Noop")

  def buildDisclosedContract(
      contractId: ContractId = contractId,
      templateId: Ref.TypeConId = withoutKeyTmplId,
      withNormalization: Boolean = true,
      withFieldsReversed: Boolean = false,
      key: Option[Value] = None,
  ): FatContractInstanceImpl[CreationTime.CreatedAt] = {
    val recordFields = ImmArray(
      (if (withNormalization) None else Some(Ref.Name.assertFromString("owners"))) -> parties,
      (if (withNormalization) None else Some(Ref.Name.assertFromString("data"))) -> Value
        .ValueInt64(42L),
    )
    FatContractInstanceImpl(
      version = SerializationVersion.StableVersions.max,
      contractId = contractId,
      packageName = pkgName,
      templateId = templateId,
      createArg = Value.ValueRecord(
        if (withNormalization) None else Some(templateId),
        if (withFieldsReversed) recordFields.reverse else recordFields,
      ),
      signatories = signatories,
      stakeholders = signatories,
      contractKeyWithMaintainers = key.map(k =>
        GlobalKeyWithMaintainers(
          templateId,
          k,
          crypto.Hash.hashPrivateKey(k.toString),
          signatories,
          pkgName,
        )
      ),
      createdAt = CreationTime.CreatedAt(data.Time.Timestamp.Epoch),
      authenticationData = Bytes.Empty,
    )
  }
}
