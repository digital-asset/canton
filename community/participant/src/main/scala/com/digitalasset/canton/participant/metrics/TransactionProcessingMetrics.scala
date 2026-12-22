// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.metrics

import com.daml.metrics.api.HistogramInventory.Item
import com.daml.metrics.api.MetricHandle.{Histogram, LabeledMetricsFactory, Timer}
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricQualification, MetricsContext}
import com.digitalasset.canton.metrics.{TransactionViewHistograms, TransactionViewMetrics}

class TransactionProcessingHistograms(val prefix: MetricName)(implicit
    inventory: HistogramInventory
) {

  private val protocolPrefix = prefix :+ "protocol-messages"

  private[metrics] val confirmationRequestCreation: Item =
    Item(
      protocolPrefix :+ "confirmation-request-creation",
      summary = "Time to create a transaction confirmation request",
      description =
        """The time that the transaction protocol processor needs to create a transaction confirmation request.""",
      qualification = MetricQualification.Latency,
    )

  private[metrics] val transactionMessageReceipt: Item =
    Item(
      protocolPrefix :+ "transaction-message-receipt",
      summary = "Time to parse and decrypt a transaction message",
      description =
        """The time that the transaction protocol processor needs to parse and decrypt an incoming confirmation request.""",
      qualification = MetricQualification.Debug,
    )

  private[metrics] val confirmationRequestSize: Item =
    Item(
      protocolPrefix :+ "confirmation-request-size",
      summary = "Confirmation request size",
      description =
        """Records the histogram of the sizes of (transaction) confirmation requests.""",
      qualification = MetricQualification.Debug,
    )

  private[metrics] val confirmationRequestDecompressedSize: Item =
    Item(
      protocolPrefix :+ "confirmation-request-decompressed-size",
      summary = "Decompressed size of the view messages of a confirmation request",
      description =
        """Records the histogram of the sums of the sizes of the serialized view trees of the (transaction) confirmation requests that the participant submits.""",
      qualification = MetricQualification.Traffic,
    )

  private[metrics] val transactionViewHistograms = new TransactionViewHistograms(protocolPrefix)
}

class TransactionProcessingMetrics private[metrics] (
    histograms: TransactionProcessingHistograms,
    factory: LabeledMetricsFactory,
)(implicit metricsContext: MetricsContext) {

  // Private constructor to avoid being instantiated multiple times by accident
  final class ProtocolMessagesMetrics private[TransactionProcessingMetrics] {

    val confirmationRequestCreation: Timer =
      factory.timer(histograms.confirmationRequestCreation.info)

    val transactionMessageReceipt: Timer = factory.timer(histograms.transactionMessageReceipt.info)

    val confirmationRequestSize: Histogram =
      factory.histogram(histograms.confirmationRequestSize.info)

    val confirmationRequestDecompressedSize: Histogram =
      factory.histogram(histograms.confirmationRequestDecompressedSize.info)
  }

  val protocolMessages = new ProtocolMessagesMetrics

  val transactionViewMetrics =
    new TransactionViewMetrics(histograms.transactionViewHistograms, factory)
}
