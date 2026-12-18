// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.codec.json

class JsonTypeMismatchException(
    val expected: String,
    val actual: String,
) extends IllegalArgumentException(s"Expected a JSON $expected, but got a JSON $actual")
