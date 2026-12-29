// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package typesig
package reader

import alleycats.std.map.*
import cats.*
import cats.syntax.foldable.*
import cats.syntax.monoid.*
import cats.syntax.traverse.*
import com.digitalasset.daml.lf.archive.DamlLf
import com.digitalasset.daml.lf.data.ImmArray.ImmArraySeq
import com.digitalasset.daml.lf.data.Ref.{PackageId, QualifiedName}
import com.digitalasset.daml.lf.data.{FrontStack, ImmArray, Ref}
import com.digitalasset.daml.lf.language.{Ast, Util as AstUtil}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

object SignatureReader {
  type ErrOr[A] = Either[Error, A]

  import Errors.*
  import PackageSignature.TypeDecl

  sealed abstract class Error extends Product with Serializable
  final case class UnserializableDataType(error: String) extends Error
  final case class InvalidDataTypeDefinition(error: String) extends Error

  private def errorMessage(ctx: QualifiedName, reason: String): String =
    s"Invalid data definition: $ctx, reason: $reason"

  private def invalidDataTypeDefinition[Bot](
      ctx: QualifiedName,
      reason: String,
  ): Error Either Bot = Left(InvalidDataTypeDefinition(errorMessage(ctx, reason)))

  private def unserializableDataType[Bot](
      ctx: QualifiedName,
      reason: String,
  ): Error Either Bot = Left(UnserializableDataType(errorMessage(ctx, reason)))

  object Error {
    type Tree = Errors[ErrorLoc, Error]

    implicit def `IRE semigroup`: Semigroup[Error] =
      Semigroup.first

    def treeReport(errors: Errors[ErrorLoc, SignatureReader.InvalidDataTypeDefinition]): String =
      stringReport(errors)(
        _.fold(prop => s".${prop.name}", ixName => s"'$ixName'"),
        e => e.error,
      )
  }

  private[reader] final case class State(
      typeDecls: Map[QualifiedName, TypeDecl] = Map.empty,
      interfaces: Map[QualifiedName, typesig.DefInterface.FWT] = Map.empty,
      errors: Error.Tree = Errors.`Errors monoid`.empty,
  ) {
    def asOut(packageId: PackageId, metadata: PackageMetadata): typesig.PackageSignature =
      typesig.PackageSignature(packageId, metadata, typeDecls, interfaces)
  }

  private[reader] object State {
    implicit val stateMonoid: Monoid[State] =
      Monoid.instance(
        State(),
        (l, r) =>
          State(
            l.typeDecls ++ r.typeDecls,
            l.interfaces ++ r.interfaces,
            l.errors |+| r.errors,
          ),
      )
  }

  def readPackageSignature(
      lf: DamlLf.Archive
  ): (Errors[ErrorLoc, InvalidDataTypeDefinition], typesig.PackageSignature) =
    readPackageSignature(() => DamlLfArchiveReader.readPackage(lf))

  def readPackageSignature(
      packageId: Ref.PackageId,
      damlLf: ByteString,
  ): (Errors[ErrorLoc, InvalidDataTypeDefinition], typesig.PackageSignature) =
    readPackageSignature(() => DamlLfArchiveReader.readPackage(packageId, damlLf))

  private val dummyPkgId = PackageId.assertFromString("-dummyPkg-")
  private val dummyPkgMetadata = PackageMetadata(
    Ref.PackageName.assertFromString("dummyPkg"),
    Ref.PackageVersion.assertFromString("0.0.0"),
  )
  private val dummyInterface =
    typesig.PackageSignature(dummyPkgId, dummyPkgMetadata, Map.empty, Map.empty)

  def readPackageSignature(
      f: () => String Either (PackageId, Ast.PackageSignature)
  ): (Errors[ErrorLoc, InvalidDataTypeDefinition], typesig.PackageSignature) =
    f() match {
      case Left(e) =>
        (point(InvalidDataTypeDefinition(e)), dummyInterface)
      case Right((templateGroupId, lfPackage)) =>
        lfprintln(s"templateGroupId: $templateGroupId")
        lfprintln(s"package: $lfPackage")
        val s: State =
          lfPackage.modules.foldMap(foldModule)
        val r = (
          filterOutUnserializableErrors(s.errors),
          s.asOut(templateGroupId, toIfaceMetadata(lfPackage.metadata)),
        )
        lfprintln(s"result: $r")
        r
    }

  private def toIfaceMetadata(metadata: Ast.PackageMetadata): PackageMetadata =
    PackageMetadata(metadata.name, metadata.version)

  private def filterOutUnserializableErrors(
      es: Error.Tree
  ): Errors[ErrorLoc, InvalidDataTypeDefinition] =
    es.collectAndPrune { case x: InvalidDataTypeDefinition => x }

  private[reader] def foldModule(module: Ast.ModuleSignature): State = {
    val (derrors, dataTypes) =
      (module.definitions: Iterable[(Ref.DottedName, Ast.DefinitionSignature)])
        .collect { case (name, Ast.DDataType(true, params, dataType)) =>
          val fullName = QualifiedName(module.name, name)
          val tyVars: ImmArraySeq[Ast.TypeVarName] = params.map(_._1).toSeq

          val result: Error Either Option[(QualifiedName, TypeDecl)] =
            dataType match {
              case dfn: Ast.DataRecord =>
                val it = module.templates.get(name) match {
                  case Some(tmpl) => template(fullName, dfn, tmpl)
                  case None => record(fullName, tyVars, dfn)
                }
                it map Some.apply
              case dfn: Ast.DataVariant =>
                variant(fullName, tyVars, dfn) map Some.apply
              case dfn: Ast.DataEnum =>
                enumeration(fullName, tyVars, dfn) map Some.apply
              case Ast.DataInterface =>
                // ^ never actually used, as far as I can tell -SC
                Right(None)
            }
          locate(Symbol("name"), rootErrOf[ErrorLoc](result))
        }
        .partitionMap(identity)
    val ddts = dataTypes.view.collect { case Some(x) => x }.toMap

    val (ierrors, astIfs) = module.interfaces.partitionMap { case (name, astIf) =>
      val fullName = QualifiedName(module.name, name)
      val result = interface(fullName, astIf)
      locate(Symbol("name"), rootErrOf[ErrorLoc](result))
    }

    State(
      typeDecls = ddts,
      interfaces = astIfs.toMap,
      errors = Monoid.combineAll(derrors ++ ierrors),
    )
  }

  private[reader] def record[T >: TypeDecl.Normal](
      name: QualifiedName,
      tyVars: ImmArraySeq[Ast.TypeVarName],
      record: Ast.DataRecord,
  ) =
    for {
      fields <- fieldsOrCons(name, record.fields)
    } yield name -> (TypeDecl.Normal(DefDataType(tyVars, Record(fields))): T)

  private[reader] def template[T >: TypeDecl.Template](
      name: QualifiedName,
      record: Ast.DataRecord,
      dfn: Ast.TemplateSignature,
  ) =
    for {
      fields <- fieldsOrCons(name, record.fields)
      choices <- dfn.choices.traverse(visitChoice(name, _))
      key <- dfn.key traverse (k => toIfaceType(name, k.typ))
    } yield name -> (TypeDecl.Template(
      Record(fields),
      DefTemplate(visitChoices(choices, dfn.implements), key, dfn.implements.keys),
    ): T)

  private[this] def visitChoices[Ty](
      choices: Map[Ref.ChoiceName, TemplateChoice[Ty]],
      astInterfaces: Map[Ref.TypeConId, Ast.TemplateImplementsSignature],
  ): TemplateChoices[Ty] =
    astInterfaces.keySet match {
      case NonEmpty(unresolvedInherited) =>
        TemplateChoices.Unresolved(choices, unresolvedInherited)
      case _ => TemplateChoices.Resolved fromDirect choices
    }

  private def visitChoice(
      ctx: QualifiedName,
      choice: Ast.TemplateChoiceSignature,
  ): Error Either TemplateChoice[Type] =
    for {
      tParam <- toIfaceType(ctx, choice.argBinder._2)
      tReturn <- toIfaceType(ctx, choice.returnType)
    } yield TemplateChoice(
      param = tParam,
      consuming = choice.consuming,
      returnType = tReturn,
    )

  private[reader] def variant[T >: TypeDecl.Normal](
      name: QualifiedName,
      tyVars: ImmArraySeq[Ast.TypeVarName],
      variant: Ast.DataVariant,
  ) =
    for {
      cons <- fieldsOrCons(name, variant.variants)
    } yield name -> (TypeDecl.Normal(DefDataType(tyVars, Variant(cons))): T)

  private[reader] def enumeration[T >: TypeDecl.Normal](
      name: QualifiedName,
      tyVars: ImmArraySeq[Ast.TypeVarName],
      enumeration: Ast.DataEnum,
  ): Error Either (QualifiedName, T) =
    if (tyVars.isEmpty)
      Right(
        name -> TypeDecl.Normal(
          DefDataType(ImmArraySeq.empty, Enum(enumeration.constructors.toSeq))
        )
      )
    else
      invalidDataTypeDefinition(name, s"non-empty type parameters for enum type $name")

  private[reader] def fieldsOrCons(
      ctx: QualifiedName,
      fields: ImmArray[(Ref.Name, Ast.Type)],
  ): Error Either ImmArraySeq[(Ref.Name, Type)] = {
    import ImmArray.traverseInstance
    fields
      .traverse { case (fieldName, typ) =>
        toIfaceType(ctx, typ).map(x => fieldName -> x)
      }
      .map(_.toSeq)
  }

  private[this] def interface(
      name: QualifiedName,
      astIf: Ast.DefInterfaceSignature,
  ): Error Either (QualifiedName, DefInterface.FWT) =
    for {
      choices <- astIf.choices.traverse(visitChoice(name, _))
      rawViewType <- toIfaceType(name, astIf.view)
      viewType <- rawViewType match {
        case TypeCon(TypeConId(tcn), Seq()) => Right(Some(tcn))
        case TypePrim(PrimType.Unit, _) => Right(None)
        case _ =>
          invalidDataTypeDefinition(
            name,
            s"interface view type ${astIf.view.pretty} must be either a no-argument type reference or unit",
          )
      }
      retroImplements = astIf.coImplements.keySet
    } yield name -> typesig.DefInterface(choices, viewType, retroImplements)

  private[lf] def toIfaceType(
      ctx: QualifiedName,
      a: Ast.Type,
      args: FrontStack[Type] = FrontStack.empty,
  ): Error Either Type =
    a match {
      case Ast.TVar(x) =>
        if (args.isEmpty)
          Right(TypeVar(x))
        else
          unserializableDataType(ctx, "arguments passed to a type parameter")
      case Ast.TTyCon(c) =>
        Right(TypeCon(TypeConId(c), args.toImmArray.toSeq))
      case AstUtil.TNumeric(Ast.TNat(n)) if args.isEmpty =>
        Right(TypeNumeric(n))
      case Ast.TBuiltin(bt) =>
        primitiveType(ctx, bt, args.toImmArray.toSeq)
      case Ast.TApp(tyfun, arg) =>
        toIfaceType(ctx, arg, FrontStack.empty) flatMap (tArg =>
          toIfaceType(ctx, tyfun, tArg +: args)
        )
      case Ast.TForall(_, _) | Ast.TStruct(_) | Ast.TNat(_) | Ast.TSynApp(_, _) =>
        unserializableDataType(ctx, s"unserializable data type: ${a.pretty}")
    }

  private def primitiveType[T >: TypePrim](
      ctx: QualifiedName,
      a: Ast.BuiltinType,
      args: ImmArraySeq[Type],
  ): Error Either T = {
    type Eo[A] = Error Either A
    for {
      ab <- (a match {
        case Ast.BTUnit => Right((0, PrimType.Unit))
        case Ast.BTBool => Right((0, PrimType.Bool))
        case Ast.BTInt64 => Right((0, PrimType.Int64))
        case Ast.BTText => Right((0, PrimType.Text))
        case Ast.BTDate => Right((0, PrimType.Date))
        case Ast.BTTimestamp => Right((0, PrimType.Timestamp))
        case Ast.BTParty => Right((0, PrimType.Party))
        case Ast.BTContractId => Right((1, PrimType.ContractId))
        case Ast.BTList => Right((1, PrimType.List))
        case Ast.BTOptional => Right((1, PrimType.Optional))
        case Ast.BTTextMap => Right((1, PrimType.TextMap))
        case Ast.BTGenMap => Right((2, PrimType.GenMap))
        case Ast.BTUint256 =>
          throw new UnsupportedOperationException("Uint256 is not supported by api-type-signature")
        case Ast.BTNumeric =>
          unserializableDataType(
            ctx,
            s"Unserializable primitive type: $a must be applied to one and only one TNat",
          )
        // TODO[dylant-da]: BTScenario should never end up generated in LF2, it
        // is only there for the LF1 decoder. If/when we remove LF1 from the 3.x
        // repo, BTScenario can be removed from Ast, and we can get rid of the
        // BTScenario in this pattern match.
        case Ast.BTUpdate | Ast.BTScenario | Ast.BTArrow | Ast.BTAny | Ast.BTTypeRep |
            Ast.BTAnyException | Ast.BTBigNumeric | Ast.BTRoundingMode | Ast.BTFailureCategory =>
          unserializableDataType(ctx, s"Unserializable primitive type: $a")
      }): Eo[(Int, PrimType)]
      (arity, primType) = ab
      typ <- {
        if (args.length != arity)
          invalidDataTypeDefinition(ctx, s"$a requires $arity arguments, but got ${args.length}")
        else
          Right(TypePrim(primType, args))
      }: Eo[T]
    } yield typ
  }

}
