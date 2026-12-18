// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.data

import cats.Eq
import com.digitalasset.canton.ProtoDeserializationError.{FieldNotSet, UnrecognizedEnum}
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult

/** Represents the contract processing mode that should be applied on contracts found in an ACS
  * import.
  */
sealed trait ContractImportMode extends Product with Serializable with PrettyPrintingFromCompanion {
  def toProtoV30: v30.ContractImportMode
}

object ContractImportMode {

  implicit val eqContractImportMode: Eq[ContractImportMode] = Eq.fromUniversalEquals

  case object Accept extends ContractImportMode {
    override def toProtoV30: v30.ContractImportMode =
      v30.ContractImportMode.CONTRACT_IMPORT_MODE_ACCEPT

    override def prettyCompanion: PrettyPrintingCompanion[Accept.this.type] =
      AcceptPrettyPrintingCompanion
  }

  private object AcceptPrettyPrintingCompanion extends PrettyPrintingCompanion[Accept.type] {
    override protected val pretty: Pretty[Accept.type] = prettyOfObject[Accept.type]
  }

  case object Validation extends ContractImportMode {
    override def toProtoV30: v30.ContractImportMode =
      v30.ContractImportMode.CONTRACT_IMPORT_MODE_VALIDATION

    override def prettyCompanion: PrettyPrintingCompanion[Validation.this.type] =
      ValidationPrettyPrintingCompanion
  }

  private object ValidationPrettyPrintingCompanion
      extends PrettyPrintingCompanion[Validation.type] {
    override protected val pretty: Pretty[Validation.type] = prettyOfObject[Validation.type]
  }

  def fromProtoV30(
      contractIdReComputationModeP: v30.ContractImportMode
  ): ParsingResult[ContractImportMode] =
    contractIdReComputationModeP match {
      case v30.ContractImportMode.CONTRACT_IMPORT_MODE_UNSPECIFIED =>
        Left(FieldNotSet(contractIdReComputationModeP.name))
      case v30.ContractImportMode.CONTRACT_IMPORT_MODE_ACCEPT =>
        Right(Accept)
      case v30.ContractImportMode.CONTRACT_IMPORT_MODE_VALIDATION =>
        Right(Validation)
      case v30.ContractImportMode.Unrecognized(value) =>
        Left(UnrecognizedEnum(contractIdReComputationModeP.name, value))
    }
}
