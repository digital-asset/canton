// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.runner.common

import com.daml.jwt.JwtTimestampLeeway
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeInt,
  NonNegativeLong,
  Port,
  PositiveInt,
}
import com.digitalasset.canton.config.{NonNegativeFiniteDuration, PositiveFiniteDuration}
import com.digitalasset.canton.platform.apiserver.configuration.RateLimitingConfig
import com.digitalasset.canton.platform.config.*
import com.digitalasset.canton.platform.indexer.IndexerConfig
import com.digitalasset.canton.platform.indexer.IndexerConfig.AchsConfig
import com.digitalasset.canton.platform.store.DbSupport
import com.digitalasset.canton.platform.store.DbSupport.DataSourceProperties
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresDataSourceConfig
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresDataSourceConfig.SynchronousCommitValue
import com.digitalasset.daml.lf.VersionRange
import com.digitalasset.daml.lf.interpretation.Limits
import com.digitalasset.daml.lf.language.LanguageVersion
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth
import org.scalacheck.Gen

import java.net.InetSocketAddress
import java.time.Duration
import java.time.temporal.ChronoUnit

object ArbitraryConfig {

  val nonNegativeIntGen: Gen[NonNegativeInt] =
    Gen.chooseNum(0, Int.MaxValue).map(NonNegativeInt.tryCreate)

  val positiveIntGen: Gen[PositiveInt] =
    Gen.chooseNum(1, Int.MaxValue).map(PositiveInt.tryCreate)

  val nonNegativeLongGen: Gen[NonNegativeLong] =
    Gen.chooseNum(0, Long.MaxValue).map(NonNegativeLong.tryCreate)

  val duration: Gen[Duration] = for {
    value <- Gen.chooseNum(0, Int.MaxValue)
    unit <- Gen.oneOf(
      List(
        ChronoUnit.NANOS,
        ChronoUnit.MICROS,
        ChronoUnit.MILLIS,
        ChronoUnit.SECONDS,
      )
    )
  } yield Duration.of(value.toLong, unit)

  val nonNegativeFiniteDurationGen: Gen[NonNegativeFiniteDuration] =
    duration.map(NonNegativeFiniteDuration.tryFromJavaDuration)

  val versionRange: Gen[VersionRange[LanguageVersion]] = for {
    min <- Gen.oneOf(LanguageVersion.allLfVersions)
    max <- Gen.oneOf(LanguageVersion.allLfVersions)
    if max >= min
  } yield VersionRange[LanguageVersion](min, max)

  val limits: Gen[Limits] = for {
    contractSignatories <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    contractStakeholders <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    keyMaintainers <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    valueSize <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    actingParties <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    choiceObservers <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    choiceAuthorizers <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    externalCallResults <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    externalCallResultSize <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    nodeChildren <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    queryResult <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    transactionInputContracts <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    transactionRoots <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    transactionNodes <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    totalInformees <- Gen.chooseNum(Long.MinValue, Long.MaxValue)
  } yield Limits(
    contractSignatories,
    contractStakeholders,
    keyMaintainers,
    valueSize,
    actingParties,
    choiceObservers,
    choiceAuthorizers,
    externalCallResults,
    externalCallResultSize,
    nodeChildren,
    queryResult,
    transactionInputContracts,
    transactionRoots,
    transactionNodes,
    totalInformees,
  )

  val inetSocketAddress = for {
    host <- Gen.alphaStr
    port <- Gen.chooseNum(1, 65535)
  } yield new InetSocketAddress(host, port)

  val clientAuth = Gen.oneOf(ClientAuth.values().toList)

  val port = Gen.choose(0, 65535).map(p => Port.tryCreate(p))

  val userManagementServiceConfig = for {
    enabled <- Gen.oneOf(true, false)
    maxCacheSize <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    cacheExpiryAfterWriteInSeconds <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    maxUsersPageSize <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
  } yield UserManagementServiceConfig(
    enabled = enabled,
    maxCacheSize = maxCacheSize,
    cacheExpiryAfterWriteInSeconds = cacheExpiryAfterWriteInSeconds,
    maxUsersPageSize = maxUsersPageSize,
  )

  val identityProviderManagementConfig = for {
    cacheExpiryAfterWrite <- nonNegativeFiniteDurationGen
  } yield IdentityProviderManagementConfig(
    cacheExpiryAfterWrite = cacheExpiryAfterWrite
  )

  def jwtTimestampLeewayGen: Gen[JwtTimestampLeeway] =
    for {
      default <- Gen.option(Gen.posNum[Long])
      expiresAt <- Gen.option(Gen.posNum[Long])
      issuedAt <- Gen.option(Gen.posNum[Long])
      notBefore <- Gen.option(Gen.posNum[Long])
    } yield JwtTimestampLeeway(
      default = default,
      expiresAt = expiresAt,
      issuedAt = issuedAt,
      notBefore = notBefore,
    )

  val commandServiceConfig = for {
    maxCommandsInFlight <- Gen.chooseNum(Int.MinValue, Int.MaxValue)
    defaultTrackingTimeout <- duration
    maxTrackingTimeout <- duration.suchThat(!_.isZero)
  } yield CommandServiceConfig(
    defaultTrackingTimeout = NonNegativeFiniteDuration(defaultTrackingTimeout),
    maxTrackingTimeout = PositiveFiniteDuration.tryFromJavaDuration(maxTrackingTimeout),
    maxCommandsInFlight = maxCommandsInFlight,
  )

  val connectionPoolConfig = for {
    connectionPoolSize <- Gen.chooseNum(0, Int.MaxValue)
    connectionTimeout <- Gen.finiteDuration
  } yield DbSupport.ConnectionPoolConfig(
    connectionPoolSize,
    connectionTimeout,
  )

  val postgresDataSourceConfig = for {
    synchronousCommit <- Gen.option(Gen.oneOf(SynchronousCommitValue.All))
    nonNegativeInt = Gen.chooseNum(0, Int.MaxValue)
    tcpKeepalivesIdle <- nonNegativeInt
    tcpKeepalivesInterval <- nonNegativeInt
    tcpKeepalivesCount <- nonNegativeInt
    clientConnectionCheckInterval <- nonNegativeFiniteDurationGen
    networkTimeout <- nonNegativeFiniteDurationGen
  } yield PostgresDataSourceConfig(
    synchronousCommit = synchronousCommit,
    tcpKeepalivesIdle = Some(tcpKeepalivesIdle),
    tcpKeepalivesInterval = Some(tcpKeepalivesInterval),
    tcpKeepalivesCount = Some(tcpKeepalivesCount),
    clientConnectionCheckInterval = Some(clientConnectionCheckInterval),
    networkTimeout = Some(networkTimeout),
  )

  val achsConfig: Gen[AchsConfig] = for {
    validAtDistanceTarget <- nonNegativeLongGen
    lastPopulatedDistanceTarget <- nonNegativeLongGen
  } yield AchsConfig(
    validAtDistanceTarget = validAtDistanceTarget,
    lastPopulatedDistanceTarget = lastPopulatedDistanceTarget,
  )

  val dataSourceProperties = for {
    connectionPool <- connectionPoolConfig
    postgres <- postgresDataSourceConfig
  } yield DataSourceProperties(connectionPool = connectionPool, postgres = postgres)

  val rateLimitingConfig = for {
    maxApiServicesQueueSize <- Gen.chooseNum(0, Int.MaxValue)
    maxApiServicesIndexDbQueueSize <- Gen.chooseNum(0, Int.MaxValue)
    maxUsedHeapSpacePercentage <- Gen.chooseNum(0, Int.MaxValue)
    minFreeHeapSpaceBytes <- Gen.long
    element = RateLimitingConfig(
      maxApiServicesQueueSize,
      maxApiServicesIndexDbQueueSize,
      maxUsedHeapSpacePercentage,
      minFreeHeapSpaceBytes,
    )
    optElement <- Gen.option(element)
  } yield optElement

  val indexerConfig = for {
    batchingParallelism <- nonNegativeIntGen
    enableCompression <- Gen.oneOf(true, false)
    ingestionParallelism <- nonNegativeIntGen
    inputMappingParallelism <- nonNegativeIntGen
    maxInputBufferSize <- nonNegativeIntGen
    restartDelay <- nonNegativeFiniteDurationGen
    submissionBatchSize <- nonNegativeIntGen
    achsConfig <- Gen.option(achsConfig)
  } yield IndexerConfig(
    batchingParallelism = batchingParallelism,
    enableCompression = enableCompression,
    ingestionParallelism = ingestionParallelism,
    inputMappingParallelism = inputMappingParallelism,
    maxInputBufferSize = maxInputBufferSize,
    restartDelay = restartDelay,
    submissionBatchSize = submissionBatchSize.value,
    achsConfig = achsConfig,
  )

  def genActiveContractsServiceStreamConfig: Gen[ActiveContractsServiceStreamsConfig] =
    for {
      eventsPageSize <- Gen.chooseNum(0, Int.MaxValue)
      acsIdPageSize <- Gen.chooseNum(0, Int.MaxValue)
      acsIdPageBufferSize <- Gen.chooseNum(0, Int.MaxValue)
      acsIdPageWorkingMemoryBytes <- Gen.chooseNum(0, Int.MaxValue)
      acsIdFetchingParallelism <- Gen.chooseNum(0, Int.MaxValue)
      acsContractFetchingParallelism <- Gen.chooseNum(0, Int.MaxValue)
    } yield ActiveContractsServiceStreamsConfig(
      maxIdsPerIdPage = acsIdPageSize,
      maxPayloadsPerPayloadsPage = eventsPageSize,
      maxPagesPerIdPagesBuffer = acsIdPageBufferSize,
      maxWorkingMemoryInBytesForIdPages = acsIdPageWorkingMemoryBytes,
      maxParallelActiveIdQueries = acsIdFetchingParallelism,
      maxParallelPayloadCreateQueries = acsContractFetchingParallelism,
    )

  def genTransactionFlatStreams: Gen[UpdatesStreamsConfig] =
    for {
      maxIdsPerIdPage <- Gen.chooseNum(0, Int.MaxValue)
      maxPayloadsPerPayloadsPage <- Gen.chooseNum(0, Int.MaxValue)
      maxPagesPerIdPagesBuffer <- Gen.chooseNum(0, Int.MaxValue)
      maxWorkingMemoryInBytesForIdPages <- Gen.chooseNum(0, Int.MaxValue)
      maxParallelIdCreateQueries <- Gen.chooseNum(0, Int.MaxValue)
      maxParallelPayloadCreateQueries <- Gen.chooseNum(0, Int.MaxValue)
      maxParallelIdConsumingQueries <- Gen.chooseNum(0, Int.MaxValue)
      maxParallelPayloadConsumingQueries <- Gen.chooseNum(0, Int.MaxValue)
      maxParallelPayloadQueries <- Gen.chooseNum(0, Int.MaxValue)
      transactionsProcessingParallelism <- Gen.chooseNum(0, Int.MaxValue)
    } yield UpdatesStreamsConfig(
      maxIdsPerIdPage = maxIdsPerIdPage,
      maxPagesPerIdPagesBuffer = maxPayloadsPerPayloadsPage,
      maxWorkingMemoryInBytesForIdPages = maxPagesPerIdPagesBuffer,
      maxPayloadsPerPayloadsPage = maxWorkingMemoryInBytesForIdPages,
      maxParallelIdActivateQueries = maxParallelIdCreateQueries,
      maxParallelIdDeactivateQueries = maxParallelPayloadCreateQueries,
      maxParallelPayloadActivateQueries = maxParallelIdConsumingQueries,
      maxParallelPayloadDeactivateQueries = maxParallelPayloadConsumingQueries,
      maxParallelPayloadQueries = maxParallelPayloadQueries,
      transactionsProcessingParallelism = transactionsProcessingParallelism,
    )

  def genHostedPartiesStreams: Gen[HostedPartiesStreamsConfig] =
    for {
      maxIdsPerIdPage <- positiveIntGen
      maxPagesPerIdPagesBuffer <- positiveIntGen
      maxPayloadsPerPayloadsPage <- positiveIntGen
      maxParallelPayloadQueries <- positiveIntGen
      idFilterQueryParallelism <- positiveIntGen
      hostedPartiesProcessingParallelism <- positiveIntGen
    } yield HostedPartiesStreamsConfig(
      maxIdsPerIdPage = maxIdsPerIdPage,
      maxPagesPerIdPagesBuffer = maxPagesPerIdPagesBuffer,
      maxPayloadsPerPayloadsPage = maxPayloadsPerPayloadsPage,
      maxParallelPayloadQueries = maxParallelPayloadQueries,
      idFilterQueryParallelism = idFilterQueryParallelism,
      hostedPartiesProcessingParallelism = hostedPartiesProcessingParallelism,
    )

  val indexServiceConfig: Gen[IndexServiceConfig] = for {
    activeContractsServiceStreamsConfig <- genActiveContractsServiceStreamConfig
    transactionFlatStreams <- genTransactionFlatStreams
    hostedPartiesStreams <- genHostedPartiesStreams
    eventsProcessingParallelism <- Gen.chooseNum(0, Int.MaxValue)
    bufferedStreamsPageSize <- Gen.chooseNum(0, Int.MaxValue)
    maxContractStateCacheSize <- Gen.long
    maxContractKeyStateCacheSize <- Gen.long
    maxTransactionsInMemoryFanOutBufferSize <- Gen.chooseNum(0, Int.MaxValue)
    apiStreamShutdownTimeout <- Gen.finiteDuration
    invalidateContractStateCacheOnArchivalWriteBack <- Gen.oneOf(true, false)
  } yield IndexServiceConfig(
    eventsProcessingParallelism,
    bufferedStreamsPageSize,
    maxContractStateCacheSize,
    maxContractKeyStateCacheSize,
    maxTransactionsInMemoryFanOutBufferSize,
    apiStreamShutdownTimeout,
    activeContractsServiceStreams = activeContractsServiceStreamsConfig,
    updatesStreams = transactionFlatStreams,
    hostedPartiesStreams = hostedPartiesStreams,
    invalidateContractStateCacheOnArchivalWriteBack =
      invalidateContractStateCacheOnArchivalWriteBack,
  )

}
