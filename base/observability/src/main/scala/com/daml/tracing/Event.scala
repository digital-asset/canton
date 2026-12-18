// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.tracing

import io.opentelemetry.api.common.Attributes

/** Event object for com.daml.metrics.Spans.
  */
final case class Event(name: String, attributeMap: Map[SpanAttribute, String]) {

  lazy val getAttributes: Attributes =
    attributeMap
      .foldLeft(Attributes.builder()) { case (attributes, (k, v)) =>
        if (v.isEmpty) attributes else attributes.put(k.key, v)
      }
      .build
}
