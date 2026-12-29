// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.nightly.kms

import cats.data.EitherT
import com.daml.metrics.ExecutorServiceMetrics
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.concurrent.{ExecutionContextIdlenessExecutorService, Threading}
import com.digitalasset.canton.config.DefaultProcessingTimeouts.shutdownProcessing
import com.digitalasset.canton.config.KmsConfig
import com.digitalasset.canton.crypto.kms.{Kms, KmsError}
import com.digitalasset.canton.crypto.store.{CryptoPrivateStore, KmsCryptoPrivateStore}
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseKms}
import com.digitalasset.canton.integration.tests.security.kms.KmsCryptoIntegrationTestBase
import com.digitalasset.canton.integration.{
  CantonEnvironmentSetup,
  CommunityIntegrationTest,
  EnvironmentSetupPlugin,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.util.FutureInstances.*
import com.digitalasset.canton.util.MonadUtil

import scala.concurrent.Future

/** Runs a crypto integration test with one participant running a KMS provider without pre-generated
  * keys (i.e. keys are generated on-the-fly using a KMS and nodes are automatically initialized).
  */
trait KmsCryptoNoPreDefinedKeysIntegrationTest extends KmsCryptoIntegrationTestBase {
  self: CommunityIntegrationTest with CantonEnvironmentSetup =>

  protected def kmsConfig: KmsConfig

  private lazy implicit val kmsInitKeysDeletionExecutionContext
      : ExecutionContextIdlenessExecutorService =
    Threading.newExecutionContext(
      loggerFactory.threadName + "-kms-init-keys-deletion-execution-context",
      noTracingLogger,
      new ExecutorServiceMetrics(NoOpMetricsFactory),
    )

  private def deleteKeys(
      store: CryptoPrivateStore,
      kmsClient: Kms,
  ): EitherT[FutureUnlessShutdown, KmsError, Unit] =
    store match {
      case kmsStore: KmsCryptoPrivateStore =>
        for {
          listKeys <- EitherT.right(kmsStore.listAllKmsKeys)
          _ <- MonadUtil.parTraverseUnbounded(listKeys.toList)(kmsKeyId =>
            kmsClient.deleteKey(kmsKeyId)
          )
        } yield ()
      case _ => EitherT.rightT[FutureUnlessShutdown, KmsError](())
    }

  // all generated keys must be deleted after the test is ran
  protected def deleteAllGenerateKeys(): Unit =
    shutdownProcessing.await_("delete all canton-created keys") {
      val deleteResult = UseKms.withKmsClient(kmsConfig, timeouts, loggerFactory) { kmsClient =>
        MonadUtil.parTraverseUnbounded_(provideEnvironment.nodes.local) { node =>
          if (protectedNodes.contains(node.name))
            deleteKeys(node.crypto.cryptoPrivateStore, kmsClient).failOnShutdown
          else EitherT.rightT[Future, KmsError](())
        }
      }
      deleteResult.valueOr(err => logger.error("error deleting keys: " + err.show))

    }

  setupPlugins(
    withAutoInit = true,
    storagePlugin = Option.empty[EnvironmentSetupPlugin],
    sequencerPlugin = new UseBftSequencer(loggerFactory),
  )
}
