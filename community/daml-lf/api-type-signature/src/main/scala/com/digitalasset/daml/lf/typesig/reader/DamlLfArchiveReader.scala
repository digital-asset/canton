// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package typesig
package reader

import com.digitalasset.daml.lf.archive.DamlLf
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.language.Ast
import com.google.protobuf.ByteString

object DamlLfArchiveReader {

  private[this] def fromEither[X](either: Either[archive.Error, X]): Either[String, X] =
    either match {
      case Left(err) => Left(s"Cannot parse archive: $err")
      case Right(r) => Right(r)
    }

  def readPackage(lf: DamlLf.Archive): String Either (Ref.PackageId, Ast.PackageSignature) =
    fromEither(archive.Decode.decodeArchiveSchema(lf))

  def readPackage(
      packageId: Ref.PackageId,
      lf: ByteString,
  ): String Either (Ref.PackageId, Ast.PackageSignature) =
    fromEither(archive.Decode.decodeArchivePayloadBytesSchema(packageId, lf))

}
