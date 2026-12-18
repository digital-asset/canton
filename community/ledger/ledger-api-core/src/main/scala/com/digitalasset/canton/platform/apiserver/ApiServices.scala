// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver

import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.digitalasset.canton.auth.Authorizer
import com.digitalasset.canton.config
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.CryptoPureApi
import com.digitalasset.canton.health.HealthChecks
import com.digitalasset.canton.interactive.InteractiveSubmissionEnricher
import com.digitalasset.canton.ledger.api.auth.TrafficAccountAuthorization
import com.digitalasset.canton.ledger.api.auth.services.*
import com.digitalasset.canton.ledger.api.grpc.GrpcHealthService
import com.digitalasset.canton.ledger.api.util.{TimeProvider, TimeProviderType}
import com.digitalasset.canton.ledger.api.validation.*
import com.digitalasset.canton.ledger.api.{DeprecatedApiGate, SubmissionIdGenerator}
import com.digitalasset.canton.ledger.localstore.api.PartyRecordStore
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.index.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging, TracedLogger}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.PackagePreferenceBackend
import com.digitalasset.canton.platform.apiserver.execution.*
import com.digitalasset.canton.platform.apiserver.services.*
import com.digitalasset.canton.platform.apiserver.services.admin.*
import com.digitalasset.canton.platform.apiserver.services.command.interactive.InteractiveSubmissionServiceImpl
import com.digitalasset.canton.platform.apiserver.services.command.{
  CommandInspectionServiceImpl,
  CommandServiceImpl,
  CommandSubmissionServiceImpl,
  TrafficEnforcementBackend,
}
import com.digitalasset.canton.platform.apiserver.services.tracking.SubmissionTracker
import com.digitalasset.canton.platform.apiserver.services.traffic.ApiTrafficService
import com.digitalasset.canton.platform.config.*
import com.digitalasset.canton.platform.execution.ExternalCallHandler
import com.digitalasset.canton.platform.packages.DeduplicatingPackageLoader
import com.digitalasset.canton.scheduler.SafeToPruneCommitmentState
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.topology.client.SynchronizerTopologyClient
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.user.store.{IdentityProviderConfigStore, UserManagementStore}
import com.digitalasset.canton.util.ContractValidator.ContractAuthenticatorFn
import com.digitalasset.canton.util.PackageConsumer.PackageResolver
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.PackageId
import com.digitalasset.daml.lf.engine.*
import com.digitalasset.daml.lf.language.Ast
import io.grpc.BindableService
import io.grpc.protobuf.services.ProtoReflectionServiceV1
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer

import java.time.Instant
import scala.collection.immutable
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.FiniteDuration

trait ApiServices extends AutoCloseable {
  val services: Iterable[BindableService]

  def withServices(otherServices: immutable.Seq[BindableService]): ApiServices
}

private final case class ApiServicesBundle(
    services: immutable.Seq[BindableService],
    loggerFactory: NamedLoggerFactory,
) extends ApiServices
    with NamedLogging {

  override def withServices(otherServices: immutable.Seq[BindableService]): ApiServices =
    copy(services = services ++ otherServices)

  override def close(): Unit = {
    services.foreach {
      case closeable: AutoCloseable =>
        noTracingLogger.debug(s"Closing $closeable")
        closeable.close()
        noTracingLogger.debug(s"Successfully closed $closeable")
      case nonCloseable =>
        noTracingLogger.debug(s"Omit closing $nonCloseable, as it is not closeable")
    }
    noTracingLogger.info(s"Successfully closed all API services")
  }

}

object ApiServices {
  def apply(
      participantId: Ref.ParticipantId,
      syncService: state.SyncService,
      indexService: IndexService,
      userManagementStore: UserManagementStore,
      identityProviderConfigStore: IdentityProviderConfigStore,
      partyRecordStore: PartyRecordStore,
      authorizer: Authorizer,
      engine: Engine,
      timeProvider: TimeProvider,
      timeProviderType: TimeProviderType,
      transactionSubmissionTracker: SubmissionTracker,
      reassignmentSubmissionTracker: SubmissionTracker,
      partyAllocationTracker: PartyAllocation.Tracker,
      commandProgressTracker: CommandProgressTracker,
      commandConfig: CommandServiceConfig,
      optTimeServiceBackend: Option[TimeServiceBackend],
      partyReplicationEndpointsO: Option[PartyReplicationEndpoints],
      queryExecutionContext: ExecutionContext,
      commandExecutionContext: ExecutionContext,
      metrics: LedgerApiServerMetrics,
      healthChecks: HealthChecks,
      managementServiceTimeout: FiniteDuration,
      checkOverloaded: TraceContext => Option[state.SubmissionResult],
      ledgerFeatures: LedgerFeatures,
      maxDeduplicationDuration: config.NonNegativeFiniteDuration,
      userManagementServiceConfig: UserManagementServiceConfig,
      partyManagementServiceConfig: PartyManagementServiceConfig,
      packageServiceConfig: PackageServiceConfig,
      updateServiceConfig: UpdateServiceConfig,
      stateServiceConfig: StateServiceConfig,
      contractAuthenticator: ContractAuthenticatorFn,
      loggerFactory: NamedLoggerFactory,
      dynParamGetter: DynamicSynchronizerParameterGetter,
      interactiveSubmissionServiceConfig: InteractiveSubmissionServiceConfig,
      interactiveSubmissionEnricher: InteractiveSubmissionEnricher,
      logger: TracedLogger,
      packagePreferenceBackend: PackagePreferenceBackend,
      apiContractService: ApiContractService,
      safeToPruneCommitmentState: Option[SafeToPruneCommitmentState],
      trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
      deprecatedApiGate: DeprecatedApiGate,
      externalCallHandler: ExternalCallHandler,
      lookupTopologyClient: SynchronizerId => Option[SynchronizerTopologyClient],
      pureCryptoApi: CryptoPureApi,
      maxPruningBatchOffsetSize: PositiveInt,
  )(implicit
      materializer: Materializer,
      esf: ExecutionSequencerFactory,
      tracer: Tracer,
      sizeLimitsConfig: LedgerApiSizeLimitsConfig,
  ): ApiServices = {
    implicit val traceContext: TraceContext = TraceContext.empty
    val activeContractsService: IndexActiveContractsService = indexService
    val updateService: IndexUpdateService = indexService
    val eventQueryService: IndexEventQueryService = indexService
    val contractStore: ContractStore = indexService
    val maximumLedgerTimeService: MaximumLedgerTimeService = indexService
    val completionsService: IndexCompletionsService = indexService
    val partyManagementService: IndexPartyManagementService = indexService
    val stateService: IndexStateService = indexService

    val (readServices, ledgerApiUpdateService) = {
      implicit val ec: ExecutionContext = queryExecutionContext

      val apiInspectionServiceOpt =
        Option
          .when(ledgerFeatures.commandInspectionService.supported)(
            new CommandInspectionServiceAuthorization(
              CommandInspectionServiceImpl.createApiService(
                commandProgressTracker,
                loggerFactory,
              ),
              authorizer,
            )
          )

      val (ledgerApiServices, ledgerApiUpdateService) = {
        val apiTimeServiceOpt =
          optTimeServiceBackend.map(tsb =>
            new TimeServiceAuthorization(
              new ApiTimeService(tsb, loggerFactory),
              authorizer,
            )
          )
        val apiCommandCompletionService = new ApiCommandCompletionService(
          completionsService,
          metrics,
          loggerFactory,
        )
        val apiEventQueryService =
          new ApiEventQueryService(eventQueryService, loggerFactory)
        val apiPackageService = new ApiPackageService(
          syncService,
          packageServiceConfig,
          loggerFactory,
        )
        val apiUpdateService =
          new ApiUpdateService(
            updateService = updateService,
            metrics = metrics,
            loggerFactory = loggerFactory,
            participantId = participantId,
            updateServiceConfig = updateServiceConfig,
          )
        val apiStateService =
          new ApiStateService(
            acsService = activeContractsService,
            syncService = syncService,
            stateService = stateService,
            participantId = participantId,
            config = stateServiceConfig,
            metrics = metrics,
            loggerFactory = loggerFactory,
          )
        val apiVersionService =
          new ApiVersionService(
            ledgerFeatures,
            userManagementServiceConfig,
            partyManagementServiceConfig,
            packageServiceConfig,
            loggerFactory,
          )
        val apiJoseService =
          new ApiJoseService(
            pureCrypto = pureCryptoApi,
            lookupTopologyClient = lookupTopologyClient,
            loggerFactory = loggerFactory,
          )

        val services = apiTimeServiceOpt.toList :::
          List(
            new CommandCompletionServiceAuthorization(apiCommandCompletionService, authorizer),
            new EventQueryServiceAuthorization(apiEventQueryService, authorizer),
            new PackageServiceAuthorization(apiPackageService, authorizer),
            new UpdateServiceAuthorization(apiUpdateService, authorizer),
            new StateServiceAuthorization(apiStateService, authorizer),
            new ContractServiceAuthorization(apiContractService, authorizer),
            new JoseServiceAuthorization(apiJoseService, authorizer),
            apiVersionService,
          )

        services -> apiUpdateService
      }

      val apiReflectionService = ProtoReflectionServiceV1.newInstance()

      val apiHealthService = new GrpcHealthService(healthChecks, loggerFactory)

      val userManagementServices: List[BindableService] =
        if (userManagementServiceConfig.enabled) {
          val apiUserManagementService =
            new ApiUserManagementService(
              userManagementStore = userManagementStore,
              maxUsersPageSize = userManagementServiceConfig.maxUsersPageSize,
              submissionIdGenerator = SubmissionIdGenerator.Random,
              identityProviderExists = new IdentityProviderExists(identityProviderConfigStore),
              partyRecordExist = new PartyRecordsExist(partyRecordStore),
              loggerFactory = loggerFactory,
            )
          val identityProvider =
            new ApiIdentityProviderConfigService(
              identityProviderConfigStore,
              loggerFactory,
            )
          List(
            new UserManagementServiceAuthorization(
              apiUserManagementService,
              authorizer,
              loggerFactory,
            ),
            new IdentityProviderConfigServiceAuthorization(identityProvider, authorizer),
          )
        } else {
          List.empty
        }

      val readServices = ledgerApiServices :::
        apiInspectionServiceOpt.toList :::
        List(
          apiReflectionService,
          apiHealthService,
        ) ::: userManagementServices
      readServices -> ledgerApiUpdateService
    }

    val writeServices = {
      implicit val ec: ExecutionContext = commandExecutionContext

      val packageLoader = new DeduplicatingPackageLoader()

      val packageResolver: PackageResolver = new PackageResolver {
        override protected def resolveInternal(
            packageId: PackageId
        )(implicit traceContext: TraceContext): FutureUnlessShutdown[Option[Ast.Package]] =
          FutureUnlessShutdown.outcomeF(
            packageLoader.loadPackage(
              packageId,
              syncService.getLfArchive(_),
              metrics.execution.getLfPackage,
            )
          )
      }

      val commandInterpreter =
        new StoreBackedCommandInterpreter(
          engine = engine,
          participant = participantId,
          packageResolver = packageResolver,
          contractStore = contractStore,
          contractAuthenticator = contractAuthenticator,
          metrics = metrics,
          prefetchingRecursionLevel = commandConfig.contractPrefetchingDepth,
          loggerFactory = loggerFactory,
          dynParamGetter = dynParamGetter,
          timeProvider = timeProvider,
          externalCallHandler = externalCallHandler,
        )

      val commandExecutor =
        new TimedCommandExecutor(
          new LedgerTimeAwareCommandExecutor(
            delegate = CommandExecutor(
              syncService = syncService,
              commandInterpreter = commandInterpreter,
              topologyAwarePackageSelectionEnabled = ledgerFeatures.topologyAwarePackageSelection,
              tapsMaxPassesDefault = ledgerFeatures.tapsMaxPassesDefault,
              tapsMaxPassesLimit = ledgerFeatures.tapsMaxPassesLimit,
              metrics = metrics,
              loggerFactory = loggerFactory,
            ),
            new ResolveMaximumLedgerTime(maximumLedgerTimeService, loggerFactory),
            maxRetries = 3,
            metrics,
            loggerFactory,
          ),
          metrics,
        )

      val validateUpgradingPackageResolutions =
        new ValidateUpgradingPackageResolutionsImpl(
          getPackageMetadataSnapshot = syncService.getPackageMetadataSnapshot(_)
        )
      val commandsValidator = new CommandsValidator(
        validateUpgradingPackageResolutions = validateUpgradingPackageResolutions,
        topologyAwarePackageSelectionEnabled = ledgerFeatures.topologyAwarePackageSelection,
        minLedgerTimeMaxDelay = commandConfig.minLedgerTimeMaxDelay,
      )
      val commandSubmissionService =
        CommandSubmissionServiceImpl.createApiService(
          syncService,
          timeProvider,
          timeProviderType,
          commandExecutor,
          checkOverloaded,
          metrics,
          loggerFactory,
        )
      val pendingPartyAllocations = new PendingPartyAllocations()
      val apiPartyManagementService = ApiPartyManagementService.createApiService(
        partyManagementService,
        userManagementStore,
        new IdentityProviderExists(identityProviderConfigStore),
        partyManagementServiceConfig.maxPartiesPageSize,
        partyManagementServiceConfig.maxSelfAllocatedParties,
        partyRecordStore,
        syncService,
        managementServiceTimeout,
        submissionIdGenerator =
          ApiPartyManagementService.CreateSubmissionId.forParticipant(participantId),
        partyAllocationTracker = partyAllocationTracker,
        pendingPartyAllocations,
        loggerFactory = loggerFactory,
      )
      val apiPartyManagementAlphaServiceO =
        partyReplicationEndpointsO.map(partyReplicationEndpoints =>
          ApiPartyManagementAlphaService.createApiService(
            partyReplicationEndpoints,
            userManagementStore,
            new IdentityProviderExists(identityProviderConfigStore),
            partyManagementServiceConfig.maxSelfAllocatedParties,
            pendingPartyAllocations,
            loggerFactory,
          )
        )

      val apiPackageManagementService =
        ApiPackageManagementService.createApiService(
          packageSyncService = syncService,
          loggerFactory = loggerFactory,
        )

      val participantPruningService = ApiParticipantPruningService.createApiService(
        readBackend = indexService,
        syncService = syncService,
        maxPruningBatchOffsetSize = maxPruningBatchOffsetSize,
        metrics = metrics,
        safeToPruneCommitmentState = safeToPruneCommitmentState,
        loggerFactory = loggerFactory,
      )

      val apiSubmissionService = new ApiCommandSubmissionService(
        commandsValidator = commandsValidator,
        commandSubmissionService = commandSubmissionService,
        submissionSyncService = syncService,
        currentLedgerTime = () => timeProvider.getCurrentTime,
        currentUtcTime = () => Instant.now,
        maxDeduplicationDuration = maxDeduplicationDuration.asJava,
        submissionIdGenerator = SubmissionIdGenerator.Random,
        tracker = commandProgressTracker,
        metrics = metrics,
        loggerFactory = loggerFactory,
      )
      val updateServices = new CommandServiceImpl.UpdateServices(
        getUpdateById = ledgerApiUpdateService.getUpdateById
      )
      val apiCommandService = CommandServiceImpl.createApiService(
        commandsValidator = commandsValidator,
        transactionSubmissionTracker = transactionSubmissionTracker,
        reassignmentSubmissionTracker = reassignmentSubmissionTracker,
        // Using local services skips the gRPC layer, improving performance.
        submit = apiSubmissionService.submitWithTraceContext,
        submitReassignment = apiSubmissionService.submitReassignmentWithTraceContext,
        defaultTrackingTimeout = commandConfig.defaultTrackingTimeout,
        maxTrackingTimeout = commandConfig.maxTrackingTimeout,
        updateServices = updateServices,
        timeProvider = timeProvider,
        maxDeduplicationDuration = maxDeduplicationDuration,
        loggerFactory = loggerFactory,
      )

      val trafficServiceO = trafficEnforcementBackendO
        .map(trafficClient =>
          new TrafficServiceAuthorization(
            new ApiTrafficService(
              trafficClient.trafficServiceClient,
              deprecatedApiGate,
              loggerFactory,
            ),
            authorizer,
          )
        )

      val apiInteractiveSubmissionService = {
        val interactiveSubmissionService =
          InteractiveSubmissionServiceImpl.createApiService(
            updateServices,
            syncService,
            commandExecutor,
            metrics,
            checkOverloaded,
            interactiveSubmissionEnricher,
            interactiveSubmissionServiceConfig,
            contractStore,
            packagePreferenceBackend,
            transactionSubmissionTracker,
            defaultTrackingTimeout = commandConfig.defaultTrackingTimeout,
            maxTrackingTimeout = commandConfig.maxTrackingTimeout,
            trafficEnforcementBackendO = trafficEnforcementBackendO,
            loggerFactory = loggerFactory,
          )

        new ApiInteractiveSubmissionService(
          commandsValidator = commandsValidator,
          interactiveSubmissionService = interactiveSubmissionService,
          currentLedgerTime = () => timeProvider.getCurrentTime,
          currentUtcTime = () => Instant.now,
          maxDeduplicationDuration = maxDeduplicationDuration.asJava,
          submissionIdGenerator = SubmissionIdGenerator.Random,
          tracker = commandProgressTracker,
          metrics = metrics,
          loggerFactory = loggerFactory,
        )
      }

      // TODO(#33681): Read implicitDebitFromExecuteRights from TrafficAccountingConfig.
      val trafficAccountAuthorizationO = trafficEnforcementBackendO.map(backend =>
        new TrafficAccountAuthorization(backend.adminParty, implicitDebitFromExecuteRights = true)
      )

      List(
        new CommandSubmissionServiceAuthorization(
          apiSubmissionService,
          authorizer,
          trafficAccountAuthorizationO,
        ),
        new CommandServiceAuthorization(
          apiCommandService,
          authorizer,
          trafficAccountAuthorizationO,
        ),
        new PartyManagementServiceAuthorization(apiPartyManagementService, authorizer),
        new PackageManagementServiceAuthorization(apiPackageManagementService, authorizer),
        new ParticipantPruningServiceAuthorization(participantPruningService, authorizer),
        new InteractiveSubmissionServiceAuthorization(
          apiInteractiveSubmissionService,
          authorizer,
          trafficAccountAuthorizationO,
        ),
      ) ++ apiPartyManagementAlphaServiceO
        .map(new PartyManagementAlphaServiceAuthorization(_, authorizer))
        .toList ++ trafficServiceO.toList
    }

    logger.info(engine.info.toString)
    ApiServicesBundle(readServices ::: writeServices, loggerFactory)
  }
}
