// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json.v2.damldefinitionsservice

import cats.Eval
import cats.syntax.traverse.*
import com.digitalasset.canton.http.json.v2.damldefinitionsservice.Schema.*
import com.digitalasset.daml.lf.data
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.language.Ast.PackageSignature
import com.digitalasset.daml.lf.language.TypeSig.*
import com.digitalasset.daml.lf.language.{Ast, LookupError, PackageInterface}

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap
import scala.collection.mutable

object DamlDefinitionsBuilders {

  // circe's derived encoder and printer recurse once per nesting level and overflow the stack
  // between 1000 and 3000 levels, so deeper definitions are rejected instead of encoded
  val MaxSerializableTypeNesting: Int = 500

  /** Whether no [[com.digitalasset.daml.lf.language.TypeSig.SerializableType SerializableType]]
    * anywhere in a definition is nested more than `max` levels deep. Stops at the first that is,
    * and uses a worklist so that deep definitions do not overflow the stack.
    */
  def validateSerializableTypeNesting(definition: Product, max: Int): Boolean = {
    @tailrec
    def loop(todo: List[(Any, Int)]): Boolean =
      todo match {
        case Nil => true
        case (x, depth) :: rest =>
          val nesting = x match {
            case _: SerializableType => depth + 1
            case _ => depth
          }
          if (nesting > max) false
          else {
            val children = x match {
              case i: Iterable[?] => i.iterator
              case p: Product => p.productIterator
              case _ => Iterator.empty
            }
            loop(children.map(_ -> nesting).toList ::: rest)
          }
      }
    loop(List((definition: Any) -> 0))
  }

  /** Rejects definitions too deeply nested to be encoded as JSON. */
  def checkEncodable[A <: Product](definition: A): Either[String, A] =
    Either.cond(
      validateSerializableTypeNesting(definition, MaxSerializableTypeNesting),
      definition,
      s"the requested definition contains a type nested more than $MaxSerializableTypeNesting " +
        "levels deep, which the Daml definitions service cannot describe",
    )

  def buildTypeSig(
      pkgId: Ref.PackageId,
      pkg: Ast.PackageSignature,
      allPackages: Map[Ref.PackageId, Ast.PackageSignature],
  ): TypeSig =
    toTypeSig(pkgId, pkg, new PackageInterface(allPackages))

  def buildTemplateDefinition(
      templateId: Ref.Identifier,
      allPackages: Map[Ref.PackageId, Ast.PackageSignature],
  ): Option[TemplateDefinition] = {
    val packageInterface = new PackageInterface(allPackages)

    // TODO(#21695): Do not rebuild globalTypeSig on each query
    val globalTypeSig = allPackages.foldLeft(Schema.Empty) { case (acc, (pkgId, pkg)) =>
      acc.merge(toTypeSig(pkgId, pkg, packageInterface))
    }

    globalTypeSig.templateDefs.get(templateId).map { templateSig =>
      val (choices, dependencyDefs) = choicesDefinitions(templateSig.choices, globalTypeSig)

      val definitionsBuilder = Map.newBuilder[Ref.TypeConId, DataTypeSig]
      definitionsBuilder ++= dependencyDefs
      TemplateDefinition(
        arguments = {
          // TODO(#21695): Use internal error
          val argRecordDef = globalTypeSig.recordDefs(templateId)
          argRecordDef.fields.view
            .flatMap { case (_fieldName, serializableType) =>
              extractFirstLevelTypeCons(serializableType).toList
            }
            .foreach { typeCons =>
              definitionsBuilder ++= gatherTypeDefs(
                mutable.Queue(typeCons),
                Map.empty,
                globalTypeSig,
              )
            }
          argRecordDef
        },
        key = templateSig.key,
        choices = choices,
        implements = templateSig.implements.view.map { interfaceId =>
          // TODO(#21695): Use internal error
          val interfaceSig = globalTypeSig.interfaceDefs(interfaceId)
          interfaceId -> InterfaceDefinition(
            choices = {
              val (choices, dependencyDefs) =
                choicesDefinitions(interfaceSig.choices, globalTypeSig)
              definitionsBuilder ++= dependencyDefs
              choices
            },
            viewType = {
              // Interface views types are always of a records
              val tyCon = interfaceSig.viewType.asInstanceOf[SerializableType.Record].tyCon
              definitionsBuilder ++= gatherTypeDefs(
                mutable.Queue(tyCon),
                Map.empty,
                globalTypeSig,
              )
              globalTypeSig.recordDefs(tyCon)
            },
          )
        }.toMap,
        definitions = definitionsBuilder.result(),
      )
    }
  }

  private def toTypeSig(
      pkgId: Ref.PackageId,
      pkg: PackageSignature,
      packageInterface: PackageInterface,
  ) = {
    def toSerializableType(typ: Ast.Type, args: List[Ast.Type]): SerializableType =
      serializableType(typ, args).value

    // In Eval so that deeply nested types do not overflow the stack
    def serializableType(typ: Ast.Type, args: List[Ast.Type]): Eval[SerializableType] = {
      def nonSerializable = nonSerializableType(args.foldLeft(typ)(Ast.TApp.apply))

      def child(t: Ast.Type): Eval[SerializableType] = Eval.defer(serializableType(t, List.empty))

      typ match {
        case Ast.TVar(name) => Eval.now(SerializableType.Var(name))
        case Ast.TTyCon(tycon) =>
          val dataType = handleLookup(packageInterface.lookupDataType(tycon))
          dataType.cons match {
            case Ast.DataRecord(_) =>
              args.traverse(child).map(SerializableType.Record(tycon, _))
            case Ast.DataVariant(_) =>
              args.traverse(child).map(SerializableType.Variant(tycon, _))
            case Ast.DataEnum(_) =>
              Eval.now(SerializableType.Enum(tycon))
            case Ast.DataInterface =>
              nonSerializable
          }
        case Ast.TBuiltin(bt) =>
          args match {
            case Nil =>
              bt match {
                case Ast.BTInt64 => Eval.now(SerializableType.Int64)
                case Ast.BTText => Eval.now(SerializableType.Text)
                case Ast.BTTimestamp => Eval.now(SerializableType.Timestamp)
                case Ast.BTParty => Eval.now(SerializableType.Party)
                case Ast.BTUnit => Eval.now(SerializableType.Unit)
                case Ast.BTBool => Eval.now(SerializableType.Bool)
                case Ast.BTDate => Eval.now(SerializableType.Date)
                case _ => nonSerializable
              }
            case arg :: Nil =>
              bt match {
                case Ast.BTNumeric =>
                  arg match {
                    case Ast.TNat(n) => Eval.now(SerializableType.Numeric(n))
                    case _ => nonSerializable
                  }
                case Ast.BTList =>
                  child(arg).map(SerializableType.List(_))
                case Ast.BTOptional =>
                  child(arg).map(SerializableType.Optional(_))
                case Ast.BTContractId =>
                  val typeId = arg match {
                    case Ast.TTyCon(tycon) =>
                      packageInterface.lookupTemplateOrInterface(tycon) match {
                        case Right(data.TemplateOrInterface.Template(_)) =>
                          Some(TemplateOrInterface.Template(tycon))
                        case Right(data.TemplateOrInterface.Interface(_)) =>
                          Some(TemplateOrInterface.Interface(tycon))
                        case Left(_) =>
                          None
                      }
                    case _x =>
                      None
                  }
                  Eval.now(SerializableType.ContractId(typeId))
                case Ast.BTTextMap =>
                  child(arg).map(SerializableType.GenMap(SerializableType.Text, _))
                case _ =>
                  nonSerializable
              }
            case k :: v :: Nil =>
              bt match {
                case Ast.BTGenMap =>
                  child(k).flatMap(kt => child(v).map(SerializableType.GenMap(kt, _)))
                case _ => nonSerializable
              }
            case _ => nonSerializable
          }
        case Ast.TApp(tyfun, arg) =>
          Eval.defer(serializableType(tyfun, arg :: args))
        case _ => nonSerializable
      }
    }

    def toChoiceSig(choiceDef: Ast.GenTemplateChoice[?]): ChoiceSig =
      ChoiceSig(
        consuming = choiceDef.consuming,
        argType = toSerializableType(choiceDef.argBinder._2, List.empty),
        returnType = toSerializableType(choiceDef.returnType, List.empty),
      )

    pkg.modules.iterator.foldLeft(Schema.Empty) { case (acc0, (modName, mod)) =>
      val acc1 = mod.definitions.foldLeft(acc0) { case (acc, (name, defn)) =>
        defn match {
          case Ast.DDataType(true, params, cons) =>
            cons match {
              case Ast.DataRecord(fields) =>
                acc.addRecordDefs(
                  Ref.Identifier(pkgId, Ref.QualifiedName(modName, name)),
                  RecordSig(
                    params.iterator.map(_._1).toSeq,
                    VectorMap.from(fields.iterator.map { case (name, typ) =>
                      name -> toSerializableType(typ, List.empty)
                    }),
                  ),
                )
              case Ast.DataVariant(variants) =>
                acc.addVariantDefs(
                  Ref.Identifier(pkgId, Ref.QualifiedName(modName, name)),
                  VariantSig(
                    params.iterator.map(_._1).toSeq,
                    VectorMap.from(variants.iterator.map { case (name, typ) =>
                      name -> toSerializableType(typ, List.empty)
                    }),
                  ),
                )
              case Ast.DataEnum(constructors) =>
                acc.addEnumDefs(
                  Ref.Identifier(pkgId, Ref.QualifiedName(modName, name)),
                  EnumSig(constructors.toSeq),
                )
              case Ast.DataInterface =>
                acc
            }
          case _ =>
            acc
        }
      }
      val acc2 = mod.templates.foldLeft(acc1) {
        case (acc, (name, Ast.GenTemplate(_, _, _, choices, _, key, implements))) =>
          acc.addTemplateDefs(
            Ref.Identifier(pkgId, Ref.QualifiedName(modName, name)),
            TemplateSig(
              key.map(defn => toSerializableType(defn.typ, List.empty)),
              choices.view.mapValues(toChoiceSig).toMap,
              implements.keySet,
            ),
          )
      }
      mod.interfaces.foldLeft(acc2) {
        case (acc, (name, Ast.GenDefInterface(_, _, choices, _, _, viewType))) =>
          acc.addInterfaceDefs(
            Ref.Identifier(pkgId, Ref.QualifiedName(modName, name)),
            InterfaceSig(
              choices.view.mapValues(toChoiceSig).toMap,
              toSerializableType(viewType, List.empty),
            ),
          )
      }
    }

  }

  private def handleLookup[X](errorOrX: Either[LookupError, X]) =
    errorOrX match {
      case Right(value) => value
      case Left(err) => throw new Error(err.pretty)
    }

  private def nonSerializableType(typ: Ast.Type): Nothing =
    throw new Error(s"unexpected non serializable type ${typ.pretty}")

  private def choicesDefinitions(
      choiceSigs: Map[Ref.Name, ChoiceSig],
      globalTypeSig: TypeSig,
  ): (Map[Ref.Name, ChoiceDefinition], Map[Ref.TypeConId, DataTypeSig]) = {
    val definitionsMapBuilder = Map.newBuilder[Ref.TypeConId, DataTypeSig]
    val choices = choiceSigs.map { case (choiceName, choiceSig) =>
      choiceName -> ChoiceDefinition(
        consuming = choiceSig.consuming,
        arguments = {
          val choiceRecordTyCon =
            // Choice arguments are always records
            choiceSig.argType.asInstanceOf[SerializableType.Record].tyCon
          val choiceRecordSig = globalTypeSig.recordDefs(choiceRecordTyCon)
          definitionsMapBuilder ++= gatherTypeDefs(
            mutable.Queue(choiceRecordTyCon),
            Map.empty,
            globalTypeSig,
          )
          choiceRecordSig
        },
        returnType = {
          extractFirstLevelTypeCons(choiceSig.returnType).foreach(typeCons =>
            definitionsMapBuilder ++= gatherTypeDefs(
              mutable.Queue(typeCons),
              Map.empty,
              globalTypeSig,
            )
          )
          choiceSig.returnType
        },
      )
    }
    choices -> definitionsMapBuilder.result()
  }

  // The first user-defined type constructor, looking through List, Optional and GenMap, found
  // with a worklist so that deep types do not overflow the stack
  // TODO(#38777): Check whether returning at most one type constructor drops definitions
  private def extractFirstLevelTypeCons(
      serializableType: SerializableType
  ): Option[Ref.TypeConId] = {
    @tailrec
    def loop(todo: List[SerializableType]): Option[Ref.TypeConId] =
      todo match {
        case Nil => None
        case typ :: rest =>
          typ match {
            case SerializableType.Enum(tycon) => Some(tycon)
            case SerializableType.Record(tyCon, _) => Some(tyCon)
            case SerializableType.Variant(tyCon, _) => Some(tyCon)
            case SerializableType.ContractId(Some(TemplateOrInterface.Template(tycon))) =>
              Some(tycon)
            case SerializableType.ContractId(Some(TemplateOrInterface.Interface(tycon))) =>
              Some(tycon)
            case SerializableType.List(typeParam) => loop(typeParam :: rest)
            case SerializableType.Optional(typeParam) => loop(typeParam :: rest)
            case SerializableType.GenMap(k, v) => loop(k :: v :: rest)
            case _ => loop(rest)
          }
      }
    loop(List(serializableType))
  }

  @tailrec
  private def gatherTypeDefs(
      typeCons: mutable.Queue[Ref.TypeConId],
      acc: Map[Ref.TypeConId, DataTypeSig],
      globalTypeSig: TypeSig,
  ): Map[Ref.TypeConId, DataTypeSig] =
    if (typeCons.isEmpty) acc
    else {
      val typeCon = typeCons.dequeue()
      if (acc.contains(typeCon)) gatherTypeDefs(typeCons, acc, globalTypeSig)
      else {
        val dataTypeO = globalTypeSig.recordDefs
          .get(typeCon)
          .orElse(globalTypeSig.enumDefs.get(typeCon))
          .orElse(globalTypeSig.variantDefs.get(typeCon))

        val updatedMap = dataTypeO.map(acc.updated(typeCon, _)).getOrElse(acc)

        // Avoid Option#map to allow tailrec
        dataTypeO match {
          case Some(RecordSig(_, fields)) =>
            gatherTypeDefs(
              typeCons.enqueueAll(fields.values.flatMap(extractFirstLevelTypeCons(_).toList)),
              updatedMap,
              globalTypeSig,
            )
          case Some(VariantSig(_, constructor)) =>
            gatherTypeDefs(
              typeCons.enqueueAll(
                constructor.values.flatMap(extractFirstLevelTypeCons(_).toList)
              ),
              updatedMap,
              globalTypeSig,
            )
          case Some(EnumSig(_)) |
              // We assume that the type does not have an associated definition (i.e. it is an interface)
              None =>
            // Recurse to consume the entire queue
            gatherTypeDefs(typeCons, updatedMap, globalTypeSig)
        }
      }
    }
}
