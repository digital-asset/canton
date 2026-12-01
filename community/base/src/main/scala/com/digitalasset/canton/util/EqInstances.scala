// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.Eq
import com.digitalasset.canton.LfPackageId
import com.digitalasset.canton.protocol.LfFatContractInst
import com.digitalasset.daml.lf.data.Bytes
import com.digitalasset.daml.lf.transaction.{CreationTime, NodeId}
import com.typesafe.config.ConfigValueType
import io.grpc.health.v1.HealthCheckResponse.ServingStatus

object EqInstances {

  implicit val eqLfPackageId: Eq[LfPackageId] = Eq.fromUniversalEquals

  implicit val eqLfBytes: Eq[Bytes] = Eq.fromUniversalEquals

  implicit val eqLfCreationTime: Eq[CreationTime] = Eq.fromUniversalEquals

  implicit val eqLfNodeId: Eq[NodeId] = Eq.fromUniversalEquals

  implicit val eqLfFatContractInst: Eq[LfFatContractInst] = Eq.fromUniversalEquals

  implicit val eqServingStatus: Eq[ServingStatus] = Eq.fromUniversalEquals

  implicit val eqConfigValueType: Eq[ConfigValueType] = Eq.fromUniversalEquals
}
