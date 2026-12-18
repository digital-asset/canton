// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.Eq
import com.daml.jwt.StandardJWTTokenFormat
import com.digitalasset.base.error.ErrorCategory
import com.digitalasset.canton.protocol.{
  LfContractId,
  LfFatContractInst,
  LfGlobalKey,
  LfHash,
  LfSerializationVersion,
}
import com.digitalasset.canton.{
  LedgerParticipantId,
  LfLedgerString,
  LfPackageId,
  LfPackageName,
  LfPackageVersion,
  LfPartyId,
  LfTimestamp,
}
import com.digitalasset.daml.lf.data.Bytes
import com.digitalasset.daml.lf.transaction.{CreationTime, FatContractInstance, NodeId}
import com.github.benmanes.caffeine.cache.RemovalCause
import com.google.protobuf.ByteString
import com.typesafe.config.ConfigValueType
import io.grpc.Status
import io.grpc.health.v1.HealthCheckResponse.ServingStatus
import org.bouncycastle.asn1.{ASN1ObjectIdentifier, ASN1Primitive}
import org.bouncycastle.jcajce.spec.MLDSAParameterSpec
import org.bouncycastle.math.ec.{ECCurve, ECPoint}

import java.math.BigInteger
import java.time.Duration

object EqInstances {

  implicit val eqLfPackageId: Eq[LfPackageId] = Eq.fromUniversalEquals

  implicit val eqLfPartyId: Eq[LfPartyId] = Eq.fromUniversalEquals

  implicit val eqLedgerParticipantId: Eq[LedgerParticipantId] = Eq.fromUniversalEquals

  implicit val eqLfContractId: Eq[LfContractId] = Eq.fromUniversalEquals

  implicit val eqLfGlobalKey: Eq[LfGlobalKey] = Eq.fromUniversalEquals

  implicit val eqByteString: Eq[ByteString] = Eq.fromUniversalEquals

  implicit val eqLfBytes: Eq[Bytes] = Eq.fromUniversalEquals

  implicit val eqLfCreationTime: Eq[CreationTime] = Eq.fromUniversalEquals

  implicit val eqLfNodeId: Eq[NodeId] = Eq.fromUniversalEquals

  implicit val eqLfFatContractInst: Eq[LfFatContractInst] = Eq.fromUniversalEquals

  implicit val eqFatContractInstance: Eq[FatContractInstance] = Eq.fromUniversalEquals

  implicit val eqLfHashingMethod: Eq[LfHash.HashingMethod] = Eq.fromUniversalEquals

  implicit val eqServingStatus: Eq[ServingStatus] = Eq.fromUniversalEquals

  implicit val eqConfigValueType: Eq[ConfigValueType] = Eq.fromUniversalEquals

  implicit val eqGrpcStatusCode: Eq[Status.Code] = Eq.fromUniversalEquals

  implicit val eqErrorCategory: Eq[ErrorCategory] = Eq.fromUniversalEquals

  implicit val eqLfSerializationVersion: Eq[LfSerializationVersion] = Eq.fromUniversalEquals

  implicit val eqLfTimestamp: Eq[LfTimestamp] = Eq.fromUniversalEquals

  implicit val eqLfLedgerString: Eq[LfLedgerString] = Eq.fromUniversalEquals

  implicit val eqLfPackageName: Eq[LfPackageName] = Eq.fromUniversalEquals

  implicit val eqLfPackageVersion: Eq[LfPackageVersion] = Eq.fromUniversalEquals

  implicit val eqBigInteger: Eq[BigInteger] = Eq.fromUniversalEquals

  implicit val eqJavaDuration: Eq[Duration] = Eq.fromUniversalEquals

  implicit val eqStandardJWTTokenFormat: Eq[StandardJWTTokenFormat] = Eq.fromUniversalEquals

  implicit val eqCaffeineRemovalCause: Eq[RemovalCause] = Eq.fromUniversalEquals

  implicit val eqMLDSAParameterSpec: Eq[MLDSAParameterSpec] = Eq.fromUniversalEquals

  implicit val eqASN1ObjectIdentifier: Eq[ASN1ObjectIdentifier] = Eq.fromUniversalEquals

  implicit val eqASN1Primitive: Eq[ASN1Primitive] = Eq.fromUniversalEquals

  implicit val eqECCurve: Eq[ECCurve] = Eq.fromUniversalEquals

  implicit val eqECPoint: Eq[ECPoint] = Eq.fromUniversalEquals
}
