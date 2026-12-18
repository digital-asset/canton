// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.console.commands

import cats.syntax.either.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.admin.api.client.commands.TopologyAdminCommands.Write.{
  GenerateAndSignTransactions,
  GenerateTransactions,
}
import com.digitalasset.canton.admin.api.client.commands.{GrpcAdminCommand, TopologyAdminCommands}
import com.digitalasset.canton.admin.api.client.data.topology.*
import com.digitalasset.canton.admin.api.client.data.{
  SequencingParameters,
  TopologyQueueStatus,
  DynamicSynchronizerParameters as ConsoleDynamicSynchronizerParameters,
}
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{ConsoleCommandTimeout, NonNegativeDuration}
import com.digitalasset.canton.console.CommandErrors.{CommandError, GenericCommandError}
import com.digitalasset.canton.console.ConsoleEnvironment.Implicits.*
import com.digitalasset.canton.console.{
  AdminCommandRunner,
  CommandErrors,
  CommandSuccessful,
  ConsoleCommandResult,
  ConsoleEnvironment,
  ConsoleMacros,
  FeatureFlag,
  FeatureFlagFilter,
  Help,
  Helpful,
  InstanceReference,
  MediatorReference,
  ParticipantReference,
  SequencerReference,
}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.crypto.provider.jce.JcePasswordBasedEncryption
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.CantonError
import com.digitalasset.canton.grpc.{ByteStringStreamObserver, OutputFileStreamObserver}
import com.digitalasset.canton.lifecycle.{CloseContext, FlagCloseable, RunOnClosing}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.protocol.TopologyLimitsView
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.{BaseQuery, BaseWriteRequest, TopologyStoreId}
import com.digitalasset.canton.topology.admin.v30.{
  ExportTopologySnapshotResponse,
  ExportTopologySnapshotV2Response,
  GenesisStateResponse,
  GenesisStateV2Response,
  SequencerLsuStateResponse,
}
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
import com.digitalasset.canton.topology.store.{
  StoredTopologyTransaction,
  StoredTopologyTransactions,
  TimeQuery,
}
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyChangeOp.Replace
import com.digitalasset.canton.topology.transaction.TopologyMapping.MappingHash
import com.digitalasset.canton.topology.transaction.TopologyTransaction.TxHash
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{BinaryFileUtil, ResourceUtil}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation, ReleaseVersion}
import com.digitalasset.canton.{config, networking}
import com.digitalasset.daml.lf.data.Ref.PackageId
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import io.grpc.Context

import java.io.{BufferedInputStream, ByteArrayOutputStream, FileInputStream, IOException}
import java.net.URI
import java.time.Duration
import java.util.concurrent.atomic.AtomicReference
import scala.annotation.nowarn
import scala.collection.immutable.SeqMap
import scala.concurrent.{ExecutionContext, Future}
import scala.math.Ordering.Implicits.infixOrderingOps
import scala.reflect.ClassTag

class TopologyAdministrationGroup(
    protected val instance: InstanceReference,
    topologyQueueStatus: => Option[TopologyQueueStatus],
    val consoleEnvironment: ConsoleEnvironment,
    val loggerFactory: NamedLoggerFactory,
) extends ConsoleCommandGroup
    with Helpful
    with FeatureFlagFilter
    with AutoDetectSynchronizerHelper {

  protected val runner: AdminCommandRunner = instance
  import runner.*
  private def timeouts: ConsoleCommandTimeout = consoleEnvironment.commandTimeouts
  implicit protected[canton] lazy val executionContext: ExecutionContext =
    consoleEnvironment.environment.executionContext

  /** run a topology change command */
  private[console] def runAdminCommand[T](grpcCommand: => GrpcAdminCommand[?, ?, T]): T =
    consoleEnvironment.run(adminCommand(grpcCommand))

  private def resolveTargetProtocolVersion(synchronizerId: SynchronizerId): ProtocolVersion =
    instance match {
      case sequencer: SequencerReference => resolveSequencerProtocolVersion(sequencer)
      case mediator: MediatorReference => resolveMediatorProtocolVersion(mediator)
      case participant: ParticipantReference =>
        resolveParticipantProtocolVersion(participant, synchronizerId)
      case other =>
        consoleEnvironment.raiseError(
          s"Cannot determine protocol version for unsupported node type `${other.getClass.getSimpleName}`."
        )
    }

  private def resolveSequencerProtocolVersion(sequencer: SequencerReference): ProtocolVersion =
    sequencer.physical_synchronizer_id.protocolVersion

  private def resolveMediatorProtocolVersion(mediator: MediatorReference): ProtocolVersion =
    mediator.health.status.successOption
      .map(_.protocolVersion)
      .getOrElse(
        consoleEnvironment.raiseError(
          s"Cannot determine protocol version from mediator `${mediator.name}` health status."
        )
      )

  /** Resolves the protocol version for a participant by taking the physical synchronizer id of the
    * active connection for the given logical synchronizer id.
    *
    * Fails if the participant has no active connection for the logical synchronizer id, or if
    * multiple active connections match.
    */
  private def resolveParticipantProtocolVersion(
      participant: ParticipantReference,
      synchronizerId: SynchronizerId,
  ): ProtocolVersion = {
    val matchingPhysicalSynchronizerIds = participant.synchronizers
      .list_registered()
      .flatMap { case (_, knownPsid, _) => knownPsid.toOption }
      .filter(_.logical == synchronizerId)

    matchingPhysicalSynchronizerIds match {
      case Seq(physicalSynchronizerId) => physicalSynchronizerId.protocolVersion
      case Seq() =>
        consoleEnvironment.raiseError(
          s"Synchronizer `$synchronizerId` is not registered on participant `${participant.name}`, cannot determine protocol version."
        )
      case many =>
        consoleEnvironment.raiseError(
          s"Found multiple registered physical synchronizers for `$synchronizerId` on participant `${participant.name}`: ${many
              .mkString(", ")}."
        )
    }
  }

  @Help.Summary("Initialize the node with a unique identifier")
  @Help.Description(
    """Every node in Canton is identified using a unique identifier, which is composed of a
      |user-chosen string and the fingerprint of a signing key. The signing key is the root key
      |defining a so-called namespace, where the signing key has the ultimate control over
      |issuing new identifiers.
      |During initialisation, we have to pick such a unique identifier.
      |By default, initialisation happens automatically, but it can be changed to either
      |initialize manually or to read a set of identities and certificates from a file.
      |
      |Automatic node initialisation is usually turned off to preserve the identity of a
      |participant or synchronizer node (during major version upgrades) or if the root namespace
      |key of the node is kept offline.
      |
      |If known, the namespace can be set to verify that it matches the root certificate.
      |Otherwise it will be read from the delegation.
      |
      |Optionally, a set of delegations can be provided if the root namespace key is not
      |available.
      |These delegations can be either in files or passed as objects. Their version needs to
      |match the necessary protocol version of the synchronizers we are going to connect to.
      """
  )
  def init_id(
      identifier: String,
      namespace: String = "",
      delegations: Seq[GenericSignedTopologyTransaction] = Seq.empty,
      delegationFiles: Seq[String] = Seq.empty,
      waitForReady: Boolean = true,
  ): Unit = {
    if (waitForReady) instance.health.wait_for_ready_for_id()
    val certs = delegationFiles.traverse(
      BinaryFileUtil
        .readByteStringFromFile(_)
        .flatMap(bytes =>
          SignedTopologyTransaction
            .fromByteString(
              ProtocolVersionValidation.AlwaysValidation,
              TopologyTransactionDeserializationContext(TopologyLimitsView.default),
              bytes,
            )
            .leftMap(_.message)
        )
    )

    consoleEnvironment.run {
      ConsoleCommandResult.fromEither(certs).flatMap { fileBasedDelegations =>
        adminCommand(
          TopologyAdminCommands.Init.InitId(
            identifier = identifier,
            namespace = namespace,
            delegations = delegations ++ fileBasedDelegations,
          )
        )
      }
    }
  }

  @Help.Summary("Initialize the node with a unique identifier")
  @Help.Description(
    """Every node in Canton is identified using a unique identifier, which is composed of a
      |user-chosen string and the fingerprint of a signing key. The signing key is the root key
      |defining a so-called namespace, where the signing key has the ultimate control over
      |issuing new identifiers.
      |During initialisation, we have to pick such a unique identifier.
      |By default, initialisation happens automatically, but it can be changed to either
      |initialize manually or to read a set of identities and delegations from a file.
      |
      |Automatic node initialisation is usually turned off to preserve the identity of a
      |participant or synchronizer node (during major version upgrades) or if the root namespace
      |key of the node is kept offline.
      |
      |Optionally, a set of delegations can be provided if the root namespace key is not
      |available.
      |These delegations can be either in files or passed as objects. Their version needs to
      |match the necessary protocol version of the synchronizers we are going to connect to.
      """
  )
  def init_id_from_uid(
      identifier: UniqueIdentifier,
      delegations: Seq[GenericSignedTopologyTransaction] = Seq.empty,
      delegationFiles: Seq[String] = Seq.empty,
      waitForReady: Boolean = true,
  ): Unit =
    init_id(
      identifier.identifier.toProtoPrimitive,
      identifier.namespace.toProtoPrimitive,
      delegations,
      delegationFiles,
      waitForReady,
    )

  private def getIdCommand(): ConsoleCommandResult[UniqueIdentifier] =
    adminCommand(TopologyAdminCommands.Init.GetId())

  // small cache to avoid repetitive calls to fetchId (as the id is immutable once set)
  private val idCache =
    new AtomicReference[Option[UniqueIdentifier]](None)

  private[console] def clearCache(): Unit =
    idCache.set(None)

  private[console] def idHelper[T](
      apply: UniqueIdentifier => T
  ): T =
    apply(idCache.get() match {
      case Some(v) => v
      case None =>
        val r = consoleEnvironment.run {
          getIdCommand()
        }
        idCache.set(Some(r))
        r
    })

  private[console] def maybeIdHelper[T](
      apply: UniqueIdentifier => T
  ): Option[T] =
    (idCache.get() match {
      case Some(v) => Some(v)
      case None =>
        consoleEnvironment.run {
          CommandSuccessful(getIdCommand() match {
            case CommandSuccessful(v) =>
              idCache.set(Some(v))
              Some(v)
            case _: CommandError => None
          })
        }
    }).map(apply)

  @Help.Summary("Topology synchronisation helpers", FeatureFlag.Preview)
  @Help.Group("Synchronisation Helpers")
  object synchronisation {

    @Help.Summary("Check if the topology processing of a node is idle")
    @Help.Description(
      """Topology transactions pass through a set of queues before becoming effective on a
        |synchronizer.
        |This function allows to check if all the queues are empty.
        |While both synchronizer and participant nodes support similar queues, there is some
        |ambiguity around the participant queues. While the synchronizer does really know about
        |all in-flight transactions at any point in time, a participant won't know about the state
        |of any transaction that is currently being processed by the synchronizer topology
        |dispatcher.
        """
    )
    def is_idle(): Boolean =
      topologyQueueStatus
        .forall(_.isIdle) // report un-initialised as idle to not break manual init process

    @Help.Summary("Wait until the topology processing of a node is idle")
    @Help.Description("""This function waits until the `is_idle()` function returns true.""")
    def await_idle(
        timeout: NonNegativeDuration = consoleEnvironment.commandTimeouts.bounded
    ): Unit =
      ConsoleMacros.utils.retry_until_true(timeout)(
        is_idle(),
        s"topology queue status never became idle $topologyQueueStatus after $timeout",
      )
  }

  @Help.Summary("Inspect all topology transactions at once")
  @Help.Group("All Transactions")
  object transactions {

    @Help.Summary("Downloads the node's topology identity transactions")
    @Help.Description(
      """The node's identity is defined by topology transactions of type NamespaceDelegation and
        |OwnerToKeyMapping.
        """
    )
    def identity_transactions(): Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
      instance.topology.transactions
        .list(
          filterMappings = Seq(NamespaceDelegation.code, OwnerToKeyMapping.code),
          filterNamespace = instance.namespace.filterString,
        )
        .result
        .map(_.transaction)

    @Help.Summary("Generate identity topology transactions")
    @Help.Description(
      """Generate the identity topology transactions used to onboard a member to
        |a synchronizer.  Note that the private key of the node's namespace must
        |be accessible by the node for this to work.
        |
        |For backwards compatibility, if no temporary store is given, the node will
        |first look in the authorized store for these transactions with the requested
        |protocol version.  This is only relevant for participant nodes: sequencer and
        |mediator nodes no longer use the authorized store.
        |
        |Parameters:
        |- protocolVersion: Desired protocol version for the topology transactions. Must
        |  match the protocol version of the synchronizer the node wants to join.
        |- temporaryStore: By default, a new temporary topology store will be created to
        |  generate the topology transactions.  However, this is problematic if the root
        |  key is not present on the node.  Therefore, one can pass in a temporary store
        |  to use that is already seeded with both a signed root certificate, as well as
        |  a namespace delegation to an intermediate key that is present on the node.
        """
    )
    def generate_onboarding_transactions(
        protocolVersion: ProtocolVersion,
        temporaryStore: Option[TopologyStoreId.Temporary] = None,
    ): Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.GenerateOnboardingTopologyTransactions(
            protocolVersion = protocolVersion,
            temporaryStore = temporaryStore,
          )
        )
      }.transactions

    @Help.Summary("Serializes node's topology identity transactions to a file")
    @Help.Description(
      "Transactions serialized this way should be loaded into another node with load_from_file"
    )
    @deprecated(
      "Use export_identity_transactionsV2 instead.",
      since = "3.5",
    )
    def export_identity_transactions(file: String): Unit = {
      val bytes = instance.topology.transactions
        .export_topology_snapshot(
          filterMappings = Seq(NamespaceDelegation.code, OwnerToKeyMapping.code),
          filterNamespace = instance.namespace.filterString,
        )
      writeToFile(file, bytes)
    }

    @Help.Summary("Serializes node's topology identity transactions to a file")
    @Help.Description(
      "Transactions serialized this way should be loaded into another node with load_from_file"
    )
    def export_identity_transactionsV2(
        file: String,
        protocolVersion: ProtocolVersion,
    ): Unit = {
      val out = new ByteArrayOutputStream()
      instance.topology.transactions.generate_onboarding_transactions(protocolVersion).foreach {
        tx =>
          val stx = StoredTopologyTransaction(
            sequenced = SequencedTime(SignedTopologyTransaction.InitialTopologySequencingTime),
            validFrom = EffectiveTime(SignedTopologyTransaction.InitialTopologySequencingTime),
            validUntil = None,
            transaction = tx,
            rejectionReason = None,
          )
          stx.writeDelimitedTo(protocolVersion, out).valueOr { err =>
            consoleEnvironment.raiseError(err)
          }
      }
      writeToFile(file, ByteString.copyFrom(out.toByteArray))
    }

    @Help.Summary("Loads topology transactions from a file into the specified topology store")
    @Help.Description("The file must contain data serialized by TopologyTransactions.")
    @deprecated(
      "Use import_topology_snapshot_fromV2 instead.",
      since = "3.5",
    )
    def import_topology_snapshot_from(file: String, store: TopologyStoreId): Unit =
      BinaryFileUtil.readByteStringFromFile(file).map(import_topology_snapshot(_, store)).valueOr {
        err =>
          throw new IllegalArgumentException(s"import_topology_snapshot failed: $err")
      }
    @deprecated(
      "Use import_topology_snapshotV2 instead.",
      since = "3.5",
    )
    def import_topology_snapshot(
        topologyTransactions: ByteString,
        store: TopologyStoreId,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
    ): Unit =
      TraceContext.withNewTraceContext("import_topology_snapshot") { implicit traceContext =>
        consoleEnvironment.run {
          adminCommand(
            TopologyAdminCommands.Write
              .ImportTopologySnapshot(
                topologyTransactions,
                store,
                synchronize,
              )
          )
        }
      }

    @Help.Summary("Loads topology transactions from a file into the specified topology store")
    @Help.Description("The file must contain data serialized by TopologyTransactions.")
    def import_topology_snapshot_fromV2(file: String, store: TopologyStoreId): Unit = {
      val topologyTransactions = Either
        .catchOnly[IOException](new BufferedInputStream(new FileInputStream(file)))
        .valueOr { err =>
          throw new IllegalArgumentException(s"import_topology_snapshot failed: ${err.getMessage}")
        }
      ResourceUtil.withResource(topologyTransactions) { inputStream =>
        TraceContext.withNewTraceContext("import_topology_snapshot_fromV2") {
          implicit traceContext =>
            consoleEnvironment.run {
              adminCommand(
                TopologyAdminCommands.Write
                  .ImportTopologySnapshotV2(
                    inputStream,
                    store,
                    Some(consoleEnvironment.commandTimeouts.unbounded),
                  )
              )
            }
        }
      }
    }

    @Help.Summary("Loads topology transactions into the specified topology store")
    @Help.Description(
      """The byte string must contain data serialized by TopologyTransactions.
        |
        |A byte string cannot exceed 2 GB. For larger topology snapshots, use
        |import_topology_snapshot_fromV2, which streams the snapshot from a file.
        """
    )
    def import_topology_snapshotV2(
        topologyTransactions: ByteString,
        store: TopologyStoreId,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
    ): Unit =
      TraceContext.withNewTraceContext("import_topology_snapshotV2") { implicit traceContext =>
        consoleEnvironment.run {
          adminCommand(
            TopologyAdminCommands.Write
              .ImportTopologySnapshotV2(
                topologyTransactions.newInput(),
                store,
                synchronize,
              )
          )
        }
      }

    def load(
        transactions: Seq[GenericSignedTopologyTransaction],
        store: TopologyStoreId,
        forceFlags: ForceFlags = ForceFlags.none,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
    ): Unit =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write
            .AddTransactions(transactions, store, forceFlags, synchronize)
        )
      }

    @Help.Summary("Reads a signed topology transaction from a file without loading it anywhere")
    @Help.Description(
      """The file must contain data serialized by SignedTopologyTransaction. If `password` is
        |set, the file must contain it encrypted with the password, as written by
        |`export_single_to_file`. The console decrypts it. The signatures are not verified."""
    )
    def read_single_from_file(
        file: String,
        password: Option[String] = None,
    ): GenericSignedTopologyTransaction = {
      val context = TopologyTransactionDeserializationContext(TopologyLimitsView.default)
      val transactionE = password match {
        case Some(password) =>
          for {
            bytes <- BinaryFileUtil.readByteStringFromFile(file)
            encrypted <- PasswordBasedEncrypted.fromTrustedByteString(bytes).leftMap(_.toString)
            serialized <- JcePasswordBasedEncryption
              .decryptWithPassword(encrypted, password)(Right(_))
              .leftMap(err => s"Failed to decrypt with password: $err")
            transaction <- SignedTopologyTransaction
              .fromTrustedByteString(context)(serialized)
              .leftMap(_.toString)
          } yield transaction
        case None =>
          SignedTopologyTransaction
            .readFromTrustedFile(context, file)
            .leftMap(err => s"$err. If the file is password-encrypted, pass `password`.")
      }
      transactionE.valueOr { err =>
        consoleEnvironment.run(
          CommandErrors.GenericCommandError(s"Unable to read from `$file`: $err")
        )
      }
    }

    @Help.Summary("Loads topology transactions from a file into the specified topology store")
    @Help.Description(
      """The file must contain data serialized by SignedTopologyTransaction. If `password` is
        |set, the file must contain it encrypted with the password, as written by
        |`export_single_to_file`. The console decrypts it."""
    )
    def load_single_from_file(
        file: String,
        store: TopologyStoreId,
        forceFlags: ForceFlags = ForceFlags.none,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
        password: Option[String] = None,
    ): Unit = {
      val transaction = read_single_from_file(file, password)
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write
            .AddTransactions(Seq(transaction), store, forceFlags, synchronize)
        )
      }
    }

    @Help.Summary("Exports a signed topology transaction to a file")
    @Help.Description(
      """Writes the signed topology transaction to a file, encrypted with the password if one
        |is set. To load the file, use `load_single_from_file` with the same password.
        |
        |Parameters:
        |- transaction: The signed topology transaction to export.
        |- file: The file to write the signed transaction to.
        |- password: Optional password. If set, the console encrypts the transaction with it.
        |  We recommend that the name of an encrypted file ends with `.enc`.
        """
    )
    def export_single_to_file(
        transaction: GenericSignedTopologyTransaction,
        file: String,
        password: Option[String] = None,
    ): Unit = {
      val serialized = transaction.toByteString
      val bytes = password.fold(serialized) { password =>
        JcePasswordBasedEncryption
          .encryptWithPassword(serialized, password)
          .map(_.toByteString(ProtocolVersion.latest))
          .valueOr(err =>
            consoleEnvironment.run(
              CommandErrors.GenericCommandError(s"Failed to encrypt with password: $err")
            )
          )
      }
      writeToFile(file, bytes)
    }

    @Help.Summary(
      "Loads topology transactions from a list of files into the specified topology store"
    )
    @Help.Description("The files must contain data serialized by SignedTopologyTransaction.")
    def load_single_from_files(
        files: Seq[String],
        store: TopologyStoreId,
        forceFlags: ForceFlags = ForceFlags.none,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
    ): Unit = {
      val transactions = files.map { file =>
        SignedTopologyTransaction
          .readFromTrustedFile(
            TopologyTransactionDeserializationContext(TopologyLimitsView.default),
            file,
          )
          .valueOr { err =>
            consoleEnvironment.run(
              CommandErrors.GenericCommandError(s"Unable to read from `$file`: $err")
            )
          }
      }

      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write
            .AddTransactions(transactions, store, forceFlags, synchronize)
        )
      }
    }

    @Help.Summary("Loads topology transactions from a file into the specified topology store")
    @Help.Description("The file must contain data serialized by SignedTopologyTransactions.")
    def load_multiple_from_file(
        file: String,
        store: TopologyStoreId,
        forceFlags: ForceFlags = ForceFlags.none,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
    ): Unit = {
      val transactions = SignedTopologyTransactions
        .readFromTrustedFile(
          TopologyTransactionDeserializationContext(TopologyLimitsView.default),
          file,
        )
        .valueOr { err =>
          consoleEnvironment.run(
            CommandErrors.GenericCommandError(s"Unable to read from `$file`: $err")
          )
        }

      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write
            .AddTransactions(transactions.transactions, store, forceFlags, synchronize)
        )
      }
    }

    @Help.Summary("Generate transactions")
    @Help.Description(
      """This commands generates topology transactions without signing
        | and submitting them to the synchronizer.
        |
        |For participants, the command also works offline
        | (when the participant is not connected to the synchronizer),
        | but only if the `store` parameter is specified (per request, not per proposal)
        |
        |Parameters:
        |- proposals: transaction proposals for which to generate topology transactions.
        |- store: topology store, for which the topology manager will be used. When
        |  specified, the stores of each proposal have to be the same value as this store.
        |"""
    )
    def generate(
        proposals: Seq[GenerateTransactions.Proposal],
        store: Option[TopologyStoreId] = None,
    ): Seq[TopologyTransaction[TopologyChangeOp, TopologyMapping]] = {
      val nodeStatus = instance.health.status

      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write
            .GenerateTransactions(
              proposals = proposals,
              baseRequest = BaseWriteRequest(
                clientVersion = Some(ReleaseVersion.current)
              ),
              serverVersion = nodeStatus.releaseVersion,
              store = store,
            )
        )
      }
    }

    @Help.Summary("Sign transactions")
    @Help.Description(
      """This commands signs previously generated topology transactions
        |  without submitting them to the synchronizer.
        |
        |For participants, the command also works offline
        | (when the participant is not connected to the synchronizer).
        |
        |Parameters:
        |- transactions: previously signed transactions.
        |- store: topology store, for which the topology manager will be used.
        |- signedBy: fingerprints of the keys signing the authorization.
        |- forceFlags: force specific changes even if dangerous.
        |- unsignedTransactions: unsigned transactions. After signing, they will be
        |  combined with `transactions` and returned together in the response.
        |"""
    )
    def sign(
        transactions: Seq[GenericSignedTopologyTransaction],
        store: TopologyStoreId,
        signedBy: Seq[Fingerprint] = Seq.empty,
        forceFlags: ForceFlags = ForceFlags.none,
        unsignedTransactions: Seq[TopologyTransaction[TopologyChangeOp, TopologyMapping]] =
          Seq.empty,
    ): Seq[GenericSignedTopologyTransaction] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write.SignTransactions(
            signedTransactions = transactions,
            unsignedTransactions = unsignedTransactions,
            store = store,
            signedBy = signedBy,
            forceFlags = forceFlags,
          )
        )
      }

    @Help.Summary("Generate and sign transactions")
    @Help.Description(
      """This commands generates and signs topology transactions
        | without submitting them to the synchronizer.
        |
        |For participants, the command also works offline
        | (when the participant is not connected to the synchronizer).
        |
        |Parameters:
        |- proposals: transaction proposals for which to generate topology transactions.
        |- store: topology store, for which the topology manager will be used.
        |- signedBy: fingerprints of the keys signing the authorization.
        |- forceFlags: Force specific changes even if dangerous
        |"""
    )
    def generate_and_sign(
        proposals: Seq[GenerateAndSignTransactions.Proposal],
        store: TopologyStoreId,
        signedBy: Seq[Fingerprint] = Seq.empty,
        forceFlags: ForceFlags = ForceFlags.none,
    ): Seq[GenericSignedTopologyTransaction] = {
      val nodeStatus = instance.health.status

      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write
            .GenerateAndSignTransactions(
              proposals = proposals,
              baseRequest = BaseWriteRequest(
                clientVersion = Some(ReleaseVersion.current)
              ),
              serverVersion = nodeStatus.releaseVersion,
              store = store,
              signedBy = signedBy,
              forceFlags = forceFlags,
            )
        )
      }
    }

    @Help.Summary("Authorize a transaction by its hash")
    def authorize(
        synchronizerId: SynchronizerId,
        txHash: TxHash,
    ): SignedTopologyTransaction[TopologyChangeOp, TopologyMapping] =
      authorize[TopologyMapping](
        txHash,
        mustBeFullyAuthorized = false,
        TopologyStoreId.Synchronizer(synchronizerId),
      )

    @Help.Summary("Propose a transaction")
    @Help.Description("Raw access to admin API command")
    def propose[M <: TopologyMapping: ClassTag](
        mapping: M,
        store: TopologyStoreId,
        signedBy: Seq[Fingerprint] = Seq.empty,
        serial: Option[PositiveInt] = None,
        change: TopologyChangeOp = TopologyChangeOp.Replace,
        mustFullyAuthorize: Boolean = true,
        forceChanges: ForceFlags = ForceFlags.none,
        waitToBecomeEffective: Option[NonNegativeDuration] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, M] = {
      val nodeStatus = instance.health.status

      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write.Propose(
            BaseWriteRequest(
              clientVersion = Some(ReleaseVersion.current)
            ),
            mapping = mapping,
            signedBy = signedBy,
            store = store,
            serial = serial,
            change = change,
            mustFullyAuthorize = mustFullyAuthorize,
            forceChanges = forceChanges,
            waitToBecomeEffective = waitToBecomeEffective,
            serverVersion = nodeStatus.releaseVersion,
          )
        )
      }
    }

    @Help.Summary("Authorize a transaction by its hash")
    def authorize[M <: TopologyMapping: ClassTag](
        txHash: TxHash,
        mustBeFullyAuthorized: Boolean,
        store: TopologyStoreId,
        signedBy: Seq[Fingerprint] = Seq.empty,
    ): SignedTopologyTransaction[TopologyChangeOp, M] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Write.Authorize(
            txHash.hash.toHexString,
            mustFullyAuthorize = mustBeFullyAuthorized,
            signedBy = signedBy,
            store = store,
          )
        )
      }

    @Help.Summary("List all transaction")
    @nowarn("cat=deprecation")
    def list(
        store: TopologyStoreId = TopologyStoreId.Authorized,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterMappings: Seq[TopologyMapping.Code] = Nil,
        @deprecated("use filterMappings instead.", since = "3.5") excludeMappings: Seq[
          TopologyMapping.Code
        ] = Nil,
        filterAuthorizedKey: Option[Fingerprint] = None,
        @deprecated("Has no effect anymore.", since = "3.5") protocolVersion: Option[String] = None,
        filterNamespace: String = "",
    ): StoredTopologyTransactions[TopologyChangeOp, TopologyMapping] = {
      val baseQuery = BaseQuery(
        store,
        proposals,
        timeQuery,
        operation,
        filterSigningKey = filterAuthorizedKey.map(_.toProtoPrimitive).getOrElse(""),
        protocolVersion = None,
        clientVersion = Some(ReleaseVersion.current),
      )

      // Use V1 only if the target node is on 3.4 (ListAllV2 doesn't exist there).
      // As the version is not set in status.notInitialized in 3.4, we treat it as 3.4 and use ListAllV1.
      val nodeVersion = instance.health.status.releaseVersion
      val useV1 = nodeVersion.forall(v => (v.major, v.minor) == (3, 4))
      if (!useV1 && excludeMappings.nonEmpty) {
        consoleEnvironment.run(
          CommandErrors.GenericCommandError(
            "Should not use excludeMappings anymore, please use filterMappings instead."
          )
        )
      }

      consoleEnvironment
        .run {
          if (useV1) {
            // LsuAnnouncement was renamed between 3.4 and 3.5: wire code "sua" -> "lsu".
            // Translate back to the 3.4 code so the server understands it.
            def toV34Code(c: TopologyMapping.Code): String =
              if (c == TopologyMapping.Code.LsuAnnouncement) "sua" else c.code
            val excludeMappingsCodes =
              if (filterMappings.nonEmpty)
                TopologyMapping.Code.all.diff(filterMappings).map(toV34Code)
              else excludeMappings.map(toV34Code)
            adminCommand(
              TopologyAdminCommands.Read.ListAll(baseQuery, excludeMappingsCodes, filterNamespace)
            )
          } else {
            adminCommand(
              TopologyAdminCommands.Read.ListAllV2(
                baseQuery,
                includeMappings = filterMappings.map(_.code),
                filterNamespace = filterNamespace,
              )
            )
          }
        }
    }

    @Help.Summary("Export topology snapshot")
    @Help.Description(
      """This command export the node's topology transactions as byte string.
        |
        |Parameters:
        |- excludeMappings: A list of topology mapping codes to exclude from the export. If not
        |  provided, all mappings are included.
        |- filterNamespace: The namespace to filter the transactions by.
        |- protocolVersion: The protocol version used to serialize the topology transactions. If
        |  not provided, the latest protocol version is used.
        """
    )
    @deprecated(
      "Use export_topology_snapshotV2 instead.",
      since = "3.5",
    )
    def export_topology_snapshot(
        store: TopologyStoreId = TopologyStoreId.Authorized,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = None,
        filterMappings: Seq[TopologyMapping.Code] = Nil,
        excludeMappings: Seq[TopologyMapping.Code] = Nil,
        filterAuthorizedKey: Option[Fingerprint] = None,
        protocolVersion: Option[String] = None,
        filterNamespace: String = "",
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): ByteString = {
      if (filterMappings.nonEmpty && excludeMappings.nonEmpty) {
        consoleEnvironment.run(
          CommandErrors
            .GenericCommandError("Cannot specify both filterMappings and excludeMappings")
        )
      }
      val excludeMappingsCodes = if (filterMappings.nonEmpty) {
        TopologyMapping.Code.all.diff(filterMappings).map(_.code)
      } else excludeMappings.map(_.code)

      consoleEnvironment
        .run {
          val responseObserver =
            new ByteStringStreamObserver[ExportTopologySnapshotResponse](_.chunk)

          def call: ConsoleCommandResult[Context.CancellableContext] =
            adminCommand(
              TopologyAdminCommands.Read.ExportTopologySnapshot(
                responseObserver,
                BaseQuery(
                  store,
                  proposals,
                  timeQuery,
                  operation,
                  filterSigningKey = filterAuthorizedKey.map(_.toProtoPrimitive).getOrElse(""),
                  protocolVersion.map(ProtocolVersion.tryCreate),
                ),
                excludeMappings = excludeMappingsCodes,
                filterNamespace = filterNamespace,
              )
            )
          processResult(
            call,
            responseObserver.resultBytes,
            timeout,
            s"Exporting the topology state from store $store",
          )
        }
    }

    private def excludedMappingCodes(
        filterMappings: Seq[TopologyMapping.Code],
        excludeMappings: Seq[TopologyMapping.Code],
    ): Seq[String] = {
      if (filterMappings.nonEmpty && excludeMappings.nonEmpty) {
        consoleEnvironment.run(
          CommandErrors
            .GenericCommandError("Cannot specify both filterMappings and excludeMappings")
        )
      }
      if (filterMappings.nonEmpty) {
        TopologyMapping.Code.all.diff(filterMappings).map(_.code)
      } else excludeMappings.map(_.code)
    }

    @Help.Summary("Export topology snapshot")
    @Help.Description(
      """This command export the node's topology transactions as byte string.
        |
        |A byte string cannot exceed 2 GB. For larger topology snapshots, use
        |export_topology_snapshot_to_file, which streams the snapshot to a file.
        |
        |Parameters:
        |- excludeMappings: A list of topology mapping codes to exclude from the export. If not
        |  provided, all mappings are included.
        |- filterNamespace: The namespace to filter the transactions by.
        |- protocolVersion: The protocol version used to serialize the topology transactions. If
        |  not provided, the latest protocol version is used.
        """
    )
    def export_topology_snapshotV2(
        store: TopologyStoreId = TopologyStoreId.Authorized,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = None,
        filterMappings: Seq[TopologyMapping.Code] = Nil,
        excludeMappings: Seq[TopologyMapping.Code] = Nil,
        filterAuthorizedKey: Option[Fingerprint] = None,
        protocolVersion: Option[String] = None,
        filterNamespace: String = "",
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): ByteString = {
      val excludeMappingsCodes = excludedMappingCodes(filterMappings, excludeMappings)

      consoleEnvironment
        .run {
          val responseObserver =
            new ByteStringStreamObserver[ExportTopologySnapshotV2Response](_.chunk)

          def call: ConsoleCommandResult[Context.CancellableContext] =
            adminCommand(
              TopologyAdminCommands.Read.ExportTopologySnapshotV2(
                responseObserver,
                BaseQuery(
                  store,
                  proposals,
                  timeQuery,
                  operation,
                  filterSigningKey = filterAuthorizedKey.map(_.toProtoPrimitive).getOrElse(""),
                  protocolVersion.map(ProtocolVersion.tryCreate),
                ),
                excludeMappings = excludeMappingsCodes,
                filterNamespace = filterNamespace,
              )
            )
          processResult(
            call,
            responseObserver.resultBytes,
            timeout,
            s"Exporting the topology state from store $store",
          )
        }
    }

    @Help.Summary("Export topology snapshot to a file")
    @Help.Description(
      """This command streams the node's topology transactions to a file.
        |
        |Parameters:
        |- outputFile: The file to write the topology transactions to.
        |- excludeMappings: A list of topology mapping codes to exclude from the export. If not
        |  provided, all mappings are included.
        |- filterNamespace: The namespace to filter the transactions by.
        |- protocolVersion: The protocol version used to serialize the topology transactions. If
        |  not provided, the latest protocol version is used.
        """
    )
    def export_topology_snapshot_to_file(
        outputFile: String,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = None,
        filterMappings: Seq[TopologyMapping.Code] = Nil,
        excludeMappings: Seq[TopologyMapping.Code] = Nil,
        filterAuthorizedKey: Option[Fingerprint] = None,
        protocolVersion: Option[String] = None,
        filterNamespace: String = "",
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): Unit = {
      val excludeMappingsCodes = excludedMappingCodes(filterMappings, excludeMappings)

      consoleEnvironment
        .run {
          val file = better.files.File(outputFile)
          val fileStreamObserver = new OutputFileStreamObserver[ExportTopologySnapshotV2Response](
            file,
            _.chunk,
          )

          def call: ConsoleCommandResult[Context.CancellableContext] =
            adminCommand(
              TopologyAdminCommands.Read.ExportTopologySnapshotV2(
                fileStreamObserver,
                BaseQuery(
                  store,
                  proposals,
                  timeQuery,
                  operation,
                  filterSigningKey = filterAuthorizedKey.map(_.toProtoPrimitive).getOrElse(""),
                  protocolVersion.map(ProtocolVersion.tryCreate),
                ),
                excludeMappings = excludeMappingsCodes,
                filterNamespace = filterNamespace,
              )
            )
          processResult(
            call,
            fileStreamObserver.result,
            timeout,
            s"Exporting the topology state from store $store to a file",
            cleanupOnError = () => file.delete(),
          )
        }
    }

    @Help.Summary(
      "Download the genesis state for a sequencer (intended for performing a major synchronizer upgrade)"
    )
    @Help.Description(
      """Download the topology snapshot which includes the entire history of topology transactions
        |to initialize a sequencer for a major synchronizer upgrade. The `validFrom` and
        |`validUntil` are set to `SignedTopologyTransaction.InitialTopologySequencingTime`.
        |
        |Parameters:
        |- filterSynchronizerStore: Must be specified if the genesis state is requested
        |  from a participant node.
        |- timestamp: If not specified, the max effective time of the latest topology transaction
        |  is used. Otherwise, the given timestamp is used.
        """
    )
    @deprecated(
      "Use genesis_stateV2 instead.",
      since = "3.5",
    )
    def genesis_state(
        filterSynchronizerStore: Option[TopologyStoreId.Synchronizer] = None,
        timestamp: Option[CantonTimestamp] = None,
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): ByteString =
      consoleEnvironment.run {
        val responseObserver = new ByteStringStreamObserver[GenesisStateResponse](_.chunk)

        def call: ConsoleCommandResult[Context.CancellableContext] =
          adminCommand(
            TopologyAdminCommands.Read.GenesisState(
              responseObserver,
              synchronizerStore = filterSynchronizerStore,
              timestamp = timestamp,
            )
          )

        processResult(call, responseObserver.resultBytes, timeout, "Downloading the genesis state")
      }

    @Help.Summary(
      "Download the genesis state for a sequencer (intended for performing a major synchronizer upgrade)"
    )
    @Help.Description(
      """Download the topology snapshot which includes the entire history of topology transactions
        |to initialize a sequencer for a major synchronizer upgrades. The `validFrom` and
        |`validUntil` are set to `SignedTopologyTransaction.InitialTopologySequencingTime`.
        |
        |A byte string cannot exceed 2 GB. For larger genesis states, use export_genesis_state,
        |which streams the genesis state to a file.
        |
        |Parameters:
        |- filterSynchronizerStore: Must be specified if the genesis state is requested from a
        |  participant node.
        |- timestamp: If not specified, the max effective time of the latest topology transaction
        |  is used. Otherwise, the given timestamp is used.
        """
    )
    def genesis_stateV2(
        filterSynchronizerStore: Option[TopologyStoreId.Synchronizer] = None,
        timestamp: Option[CantonTimestamp] = None,
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): ByteString =
      consoleEnvironment.run {
        val responseObserver = new ByteStringStreamObserver[GenesisStateV2Response](_.chunk)

        def call: ConsoleCommandResult[Context.CancellableContext] =
          adminCommand(
            TopologyAdminCommands.Read.GenesisStateV2(
              responseObserver,
              synchronizerStore = filterSynchronizerStore,
              timestamp = timestamp,
            )
          )

        processResult(call, responseObserver.resultBytes, timeout, "Downloading the genesis state")
      }

    @Help.Summary(
      "Stream the genesis state for a sequencer (intended for performing a major synchronizer upgrade) to a file"
    )
    @Help.Description(
      """Download the topology snapshot which includes the entire history of topology transactions
        |to initialize a sequencer for a major synchronizer upgrades. The `validFrom` and
        |`validUntil` are set to `SignedTopologyTransaction.InitialTopologySequencingTime`.
        |
        |Parameters:
        |- outputFile: The file to write the genesis state to.
        |- filterSynchronizerStore: Must be specified if the genesis state is requested from a
        |  participant node.
        |- timestamp: If not specified, the max effective time of the latest topology transaction
        |  is used. Otherwise, the given timestamp is used.
        """
    )
    def export_genesis_state(
        outputFile: String,
        filterSynchronizerStore: Option[TopologyStoreId.Synchronizer] = None,
        timestamp: Option[CantonTimestamp] = None,
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): Unit =
      consoleEnvironment.run {
        val file = better.files.File(outputFile)
        val fileStreamObserver = new OutputFileStreamObserver[GenesisStateV2Response](
          file,
          _.chunk,
        )

        def call: ConsoleCommandResult[Context.CancellableContext] =
          adminCommand(
            TopologyAdminCommands.Read.GenesisStateV2(
              fileStreamObserver,
              synchronizerStore = filterSynchronizerStore,
              timestamp = timestamp,
            )
          )

        processResult(
          call,
          fileStreamObserver.result,
          timeout,
          "Downloading the genesis state to a file",
          cleanupOnError = () => file.delete(),
        )
      }

    @Help.Summary(
      "Stream the topology upgrade state for a sequencer (intended for logical synchronizer upgrade) to a file"
    )
    @Help.Description(
      """Download the topology snapshot which includes the entire history of topology transactions
        |to initialize a sequencer for a logical synchronizer upgrade.
        |
        |A logical synchronizer upgrade must be ongoing for this call to succeed.
        |Parameters:
        |- topologyStore: Optional, if the node only has one active synchronizer store, it will
        | be detected automatically. If the node has more than one active
        | synchronizer store, as can be the case for participants, the desired
        | topology store must be set explicitly.
        |- timestamp: The effective time used to fetch the topology transactions
        | MUST be empty for regular LSUs.
        | SHOULD be defined in a disaster recovery scenario when requesting the topology
        | from a synchronizer without an announced LSU.
        """
    )
    def sequencer_lsu_state(
        outputFile: String,
        topologyStore: Option[TopologyStoreId.Synchronizer] = None,
        timestamp: Option[CantonTimestamp] = None,
        timeout: NonNegativeDuration = timeouts.unbounded,
    ): Unit =
      consoleEnvironment.run {
        val file = better.files.File(outputFile)
        val fileStreamObserver = new OutputFileStreamObserver[SequencerLsuStateResponse](
          file,
          _.chunk,
        )

        def call: ConsoleCommandResult[Context.CancellableContext] =
          adminCommand(
            TopologyAdminCommands.Read
              .SequencerLsuState(topologyStore, timestamp, fileStreamObserver)
          )

        processResult(
          call,
          fileStreamObserver.result,
          timeout,
          "Downloading the genesis state for logical upgrade to a file",
          cleanupOnError = () => file.delete(),
        )
      }

    @Help.Summary("Find the latest transaction for a given mapping hash")
    @Help.Description(
      """Parameters:
        |- mappingHash: The unique key of the topology mapping to find.
        |- store:
        |  - "Authorized": The topology transaction will be looked up in the node's authorized
        |  store.
        |  - "<synchronizer id>": The topology transaction will be looked up in the specified
        |  synchronizer store.
        |- includeProposals: When true, the result could be the latest proposal, otherwise will
        |  only return the latest fully authorized transaction.
        """
    )
    def find_latest_by_mapping_hash[M <: TopologyMapping: ClassTag](
        mappingHash: MappingHash,
        store: TopologyStoreId,
        includeProposals: Boolean = false,
    ): Option[StoredTopologyTransaction[TopologyChangeOp, M]] = {
      val latestAuthorized = list(store = store)
        .collectOfMapping[M]
        .filter(_.mapping.uniqueKey == mappingHash)
        .result
      val latestProposal =
        if (includeProposals)
          list(store = store, proposals = true)
            .collectOfMapping[M]
            .filter(_.mapping.uniqueKey == mappingHash)
            .result
        else Seq.empty
      (latestAuthorized ++ latestProposal).maxByOption(_.serial)
    }

    @Help.Summary("Find the latest transaction for a given mapping hash")
    @Help.Description(
      """Parameters:
        |- store:
        |  - "Authorized": The topology transaction will be looked up in the node's authorized
        |  store.
        |  - "<synchronizer id>": The topology transaction will be looked up in the specified
        |  synchronizer store.
        |- includeProposals: When true, the result could be the latest proposal, otherwise will
        |  only return the latest fully authorized transaction.
        """
    )
    def find_latest_by_mapping[M <: TopologyMapping: ClassTag](
        store: TopologyStoreId,
        includeProposals: Boolean = false,
    ): Option[StoredTopologyTransaction[TopologyChangeOp, M]] = {
      val latestAuthorized = list(store = store)
        .collectOfMapping[M]
        .result
      val latestProposal =
        if (includeProposals)
          list(store = store, proposals = true)
            .collectOfMapping[M]
            .result
        else Seq.empty
      (latestAuthorized ++ latestProposal).maxByOption(_.serial)
    }
  }

  object synchronizer_bootstrap {

    @Help.Summary(
      """Creates and returns proposals of topology transactions to bootstrap a synchronizer, specifically
        |SynchronizerParametersState, SequencerSynchronizerState, and MediatorSynchronizerState."""
    )
    def generate_genesis_topology(
        synchronizerId: PhysicalSynchronizerId,
        synchronizerOwners: Seq[Member],
        sequencers: Seq[SequencerId],
        mediators: Seq[MediatorId],
        store: TopologyStoreId,
        mediatorThreshold: PositiveInt,
    ): Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]] = {
      val isSynchronizerOwner = synchronizerOwners.contains(instance.id)
      require(isSynchronizerOwner, s"Only synchronizer owners should call $functionFullName.")

      def latest[M <: TopologyMapping: ClassTag](
          hash: MappingHash
      ): Option[SignedTopologyTransaction[TopologyChangeOp, M]] =
        instance.topology.transactions
          .find_latest_by_mapping_hash[M](
            hash,
            store = store,
            includeProposals = true,
          )
          .map(_.transaction)

      val isSynchronizerCollectivelyOwned = synchronizerOwners.sizeIs > 1

      // create and sign the initial synchronizer parameters
      val maybeExistingSynchronizerParameterState =
        latest[SynchronizerParametersState](
          SynchronizerParametersState.uniqueKey(synchronizerId.logical)
        )
      val maybeProposedSynchronizerParameterState =
        Option
          .when(isSynchronizerCollectivelyOwned || maybeExistingSynchronizerParameterState.isEmpty)(
            instance.topology.synchronizer_parameters.propose(
              synchronizerId.logical,
              ConsoleDynamicSynchronizerParameters
                .initialValues(
                  synchronizerId.protocolVersion
                ),
              protocolVersion = Some(synchronizerId.protocolVersion),
              signedBy = None,
              store = Some(store),
              synchronize = None,
            )
          )

      val maybeExistingMediatorState =
        latest[MediatorSynchronizerState](
          MediatorSynchronizerState.uniqueKey(synchronizerId.logical, NonNegativeInt.zero)
        )
      val maybeProposedMediatorState =
        Option
          .when(isSynchronizerCollectivelyOwned || maybeExistingMediatorState.isEmpty)(
            instance.topology.mediators.propose(
              synchronizerId.logical,
              threshold = mediatorThreshold,
              group = NonNegativeInt.zero,
              active = mediators,
              signedBy = None,
              store = Some(store),
            )
          )

      val maybeExistingSequencerState =
        latest[SequencerSynchronizerState](
          SequencerSynchronizerState.uniqueKey(synchronizerId.logical)
        )
      val maybeProposedSequencerState =
        Option
          .when(isSynchronizerCollectivelyOwned || maybeExistingSequencerState.isEmpty)(
            instance.topology.sequencers.propose(
              synchronizerId.logical,
              threshold = PositiveInt.one,
              active = sequencers,
              signedBy = None,
              store = Some(store),
            )
          )

      val genesisTopology =
        Seq(
          maybeExistingSynchronizerParameterState,
          maybeProposedSynchronizerParameterState,
          maybeExistingMediatorState,
          maybeProposedMediatorState,
          maybeExistingSequencerState,
          maybeProposedSequencerState,
        ).flatten

      SignedTopologyTransactions.compact(genesisTopology)
    }

    @Help.Summary(
      """Creates and returns proposals of topology transactions to bootstrap a synchronizer, specifically
        |SynchronizerParametersState, SequencerSynchronizerState, and MediatorSynchronizerState,
        |and stores the result in a file which can be loaded using `node.topology.transactions.load_multiple_from_file`
        |
        |protocolVersion: protocol version of the synchronizer
        |""".stripMargin
    )
    def download_genesis_topology(
        synchronizerId: PhysicalSynchronizerId,
        synchronizerOwners: Seq[Member],
        sequencers: Seq[SequencerId],
        mediators: Seq[MediatorId],
        outputFile: String,
        store: TopologyStoreId,
        mediatorThreshold: PositiveInt = PositiveInt.one,
    ): Unit = {

      val transactions =
        generate_genesis_topology(
          synchronizerId,
          synchronizerOwners,
          sequencers,
          mediators,
          store,
          mediatorThreshold,
        )

      SignedTopologyTransactions(transactions, synchronizerId.protocolVersion).writeToFile(
        outputFile
      )
    }
  }

  @Help.Summary("Manage decentralized namespaces")
  @Help.Group("Decentralized namespaces")
  object decentralized_namespaces extends Helpful {
    def list(
        store: TopologyStoreId,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterNamespace: String = "",
        filterSigningKey: String = "",
    ): Seq[ListDecentralizedNamespaceDefinitionResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListDecentralizedNamespaceDefinition(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
          ),
          filterNamespace,
        )
      )
    }

    @Help.Summary("Propose the creation of a new decentralized namespace")
    @Help.Description(
      """Parameters:
      |- owners: The namespaces of the founding members of the decentralized namespace, which
      |  are used to compute the name of the decentralized namespace.
      |- threshold: This threshold specifies the minimum number of signatures of decentralized
      |  namespace members that are required to satisfy authorization requirements on topology
      |  transactions for the namespace of the decentralized namespace.
      |- store:
      |  - "Authorized": The topology transaction will be stored in the node's authorized store
      |  and automatically propagated to connected synchronizers, if applicable.
      |  - "<synchronizer id>": the topology transaction will be directly submitted to the
      |  specified synchronizer without storing it locally first. This also means it will _not_
      |  be synchronized to other synchronizers automatically.
      |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
      |  the signature of this node must be sufficient to fully authorize the topology
      |  transaction. If this is not the case, the request fails.
      |  When set to false, the proposal retains the proposal status until enough signatures are
      |  accumulated to satisfy the mapping's authorization requirements.
      |- signedBy: The fingerprint of the key to be used to sign this proposal.
      |- serial: The expected serial this topology transaction should have. Serials must be
      |  contiguous and start at 1.
      |  This transaction will be rejected if another fully authorized transaction with the same
      |  serial already exists, or if there is a gap between this serial and the most recently
      |  used serial.
      |  If None, the serial will be automatically selected by the node.
      """
    )
    def propose_new(
        owners: Set[Namespace],
        threshold: PositiveInt,
        store: TopologyStoreId,
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        serial: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
    ): SignedTopologyTransaction[TopologyChangeOp, DecentralizedNamespaceDefinition] = {
      val ownersNE = NonEmpty
        .from(owners)
        .getOrElse(
          consoleEnvironment.run(
            CommandErrors
              .GenericCommandError("Proposed decentralized namespace needs at least one owner")
          )
        )
      val decentralizedNamespace = DecentralizedNamespaceDefinition
        .create(
          DecentralizedNamespaceDefinition.computeNamespace(owners),
          threshold,
          ownersNE,
        )
        .valueOr(error => consoleEnvironment.run(GenericCommandError(error)))
      propose(
        decentralizedNamespace,
        store,
        mustFullyAuthorize,
        signedBy.toList,
        serial,
        synchronize,
      )
    }

    @Help.Summary("Propose changes to a decentralized namespace")
    @Help.Description(
      """Parameters:
        |- decentralizedNamespace: The DecentralizedNamespaceDefinition to propose.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        """
    )
    def propose(
        decentralizedNamespace: DecentralizedNamespaceDefinition,
        store: TopologyStoreId,
        mustFullyAuthorize: Boolean = false,
        signedBy: Seq[Fingerprint] = Seq.empty,
        serial: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
    ): SignedTopologyTransaction[TopologyChangeOp, DecentralizedNamespaceDefinition] = {

      val nodeStatus = instance.health.status
      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          baseRequest = BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = decentralizedNamespace,
          signedBy = signedBy.toList,
          serial = serial,
          change = TopologyChangeOp.Replace,
          mustFullyAuthorize = mustFullyAuthorize,
          forceChanges = ForceFlags.none,
          store = store,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
        )
      )
    }
  }

  @Help.Summary("Manage namespace delegations")
  @Help.Group("Namespace delegations")
  object namespace_delegations extends Helpful {

    @Help.Summary(
      "Propose a new namespace delegation that is restricted to certain topology mapping types"
    )
    @Help.Description(
      """A namespace delegation allows the owner of a namespace to delegate signing privileges for
        |topology transactions on behalf of said namespace to additional signing keys.
        |
        |Parameters:
        |- namespace: The namespace for which the target key can be used to sign topology
        |  transactions.
        |- targetKey: The target key to be used for signing topology transactions on behalf of the
        |  namespace.
        |- delegationRestriction: The types of topology mappings for which targetKey can sign.
        |  Can be one of the following values:
        |  - CanSignAllMappings: The target key can sign all topology mappings that are currently
        |  known or will be added in future releases.
        |  - CanSignAllButNamespaceDelegations: The target key can sign all topology mappings that
        |  are currently known or will be added in future releases, except for namespace
        |  delegations.
        |  - CanSignSpecificMappings(TopologyMapping.Code*): the target key can only sign the
        |  specified topology mappings.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures
        |  and the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        |"""
    )
    def propose_delegation(
        namespace: Namespace,
        targetKey: SigningPublicKey,
        delegationRestriction: DelegationRestriction,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        mustFullyAuthorize: Boolean = true,
        serial: Option[PositiveInt] = None,
        signedBy: Seq[Fingerprint] = Seq.empty,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        forceFlags: ForceFlags = ForceFlags.none,
    ): SignedTopologyTransaction[TopologyChangeOp, NamespaceDelegation] = {
      val nodeStatus = instance.health.status
      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          NamespaceDelegation.create(namespace, targetKey, delegationRestriction),
          signedBy = signedBy,
          store = store,
          serial = serial,
          change = TopologyChangeOp.Replace,
          mustFullyAuthorize = mustFullyAuthorize,
          forceChanges = forceFlags,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
          protocolVersion = None,
        )
      )
    }

    @Help.Summary("Revoke an existing namespace delegation")
    @Help.Description(
      """A namespace delegation allows the owner of a namespace to delegate signing privileges for
        |topology transactions on behalf of said namespace to additional signing keys.
        |
        |Parameters:
        |- namespace: The namespace for which the target key should be revoked.
        |- targetKey: The target key to be revoked.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures
        |  and the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the
        |  same serial already exists, or if there is a gap between this serial and the most
        |  recently used serial.
        |  If None, the serial will be automatically selected by the node.
        |- force: Must be set to true when performing a dangerous operation, such as revoking a
        |  root certificate.
        """
    )
    def propose_revocation(
        namespace: Namespace,
        targetKey: SigningPublicKey,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        mustFullyAuthorize: Boolean = true,
        serial: Option[PositiveInt] = None,
        signedBy: Seq[Fingerprint] = Seq.empty,
        forceChanges: ForceFlags = ForceFlags.none,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
    ): SignedTopologyTransaction[TopologyChangeOp, NamespaceDelegation] = {
      val nodeStatus = instance.health.status
      list(
        store,
        filterNamespace = namespace.toProtoPrimitive,
        filterTargetKey = Some(targetKey.id),
      ) match {
        case Seq(nsd) =>
          runAdminCommand(
            TopologyAdminCommands.Write.Propose(
              BaseWriteRequest(
                clientVersion = Some(ReleaseVersion.current)
              ),
              nsd.item,
              signedBy = signedBy,
              store = store,
              serial = serial,
              change = TopologyChangeOp.Remove,
              mustFullyAuthorize = mustFullyAuthorize,
              forceChanges = forceChanges,
              waitToBecomeEffective = synchronize,
              serverVersion = nodeStatus.releaseVersion,
            )
          )

        case Nil =>
          throw new IllegalArgumentException(
            s"Namespace delegation from namespace $namespace to key ${targetKey.id} not found."
          )
        case multiple =>
          throw new IllegalStateException(
            s"The query for namespace $namespace and target key ${targetKey.id} unexpectedly yielded multiple results: ${multiple
                .map(_.item)}"
          )
      }
    }

    def list(
        store: TopologyStoreId,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterNamespace: String = "",
        filterSigningKey: String = "",
        filterTargetKey: Option[Fingerprint] = None,
    ): Seq[ListNamespaceDelegationResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListNamespaceDelegation(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
          ),
          filterNamespace,
          filterTargetKey,
        )
      )
    }
  }

  // TODO(#14057) complete @Help.Description's (by adapting TopologyAdministrationGroup descriptions from main-2.x)
  @Help.Summary("Manage owner to key mappings")
  @Help.Group("Owner to key mappings")
  object owner_to_key_mappings extends Helpful {

    @Help.Summary("List owner to key mapping transactions")
    def list(
        store: Option[TopologyStoreId] = None,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterKeyOwnerType: Option[MemberCode] = None,
        filterKeyOwnerUid: String = "",
        filterSigningKey: String = "",
    ): Seq[ListOwnerToKeyMappingResult] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.ListOwnerToKeyMapping(
            BaseQuery(
              store,
              proposals,
              timeQuery,
              operation,
              filterSigningKey,
              protocolVersion = None,
              clientVersion = Some(ReleaseVersion.current),
            ),
            filterKeyOwnerType,
            filterKeyOwnerUid,
          )
        )
      }

    @Help.Summary("Add a key to an owner to key mapping")
    @Help.Description(
      """Add a key to an owner to key mapping. A key owner is anyone in the system that needs a
        |key-pair known to all members (participants, mediators, sequencers) of a synchronizer.
        |If no owner to key mapping exists for the specified key owner, create a new mapping with
        |the specified key. The specified key needs to have been created previously via the
        |`keys.secret` API.
        |
        |Parameters:
        |- key: Fingerprint of the key.
        |- purpose: The key purpose, i.e. whether the key is for signing or encryption.
        |- keyOwner: The member that owns the key.
        |- signedBy: Optional fingerprint of the authorizing key which in turn refers to a
        |  specific, locally existing certificate.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
        |- mustFullyAuthorize: Whether to only add the key if the member is in the position to
        |  authorize the change.
        |- synchronizerId: Synchronizer to add the key to.  If omitted, this will
        |  attempt to auto-detect a single configured and connected synchronizer.
        """
    )
    def add_key(
        key: Fingerprint,
        purpose: KeyPurpose,
        keyOwner: Member = instance.id.member,
        signedBy: Seq[Fingerprint] = Seq.empty,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        // configurable in case of a key under a decentralized namespace
        mustFullyAuthorize: Boolean = true,
        synchronizerId: Option[SynchronizerId] = None,
    ): Unit =
      update(
        NonEmpty.mk(Seq, (key, purpose)),
        keyOwner,
        signedBy,
        synchronize,
        add = true,
        synchronizerId = synchronizerId.getOrElse(
          autodetectSynchronizer("add_key")
        ),
        mustFullyAuthorize = mustFullyAuthorize,
        force = ForceFlags.none,
      )

    @Help.Summary("Add a set of keys to an owner to key mapping")
    @Help.Description(
      """Add a set of keys to an owner to key mapping. A key owner is anyone in the system that
        |needs a key-pair known to all members (participants, mediators, sequencers) of a
        |synchronizer. If no owner to key mapping exists for the specified key owner, create a
        |new mapping with the specified keys. The specified keys needs to have been created
        |previously via the `keys.secret` API.
        |
        |Parameters:
        |- keys: Fingerprint and key purpose of the keys.
        |- keyOwner: The member that owns the key.
        |- signedBy: Optional fingerprint of the authorizing key which in turn refers to a
        |  specific, locally existing certificate.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
        |- mustFullyAuthorize: Whether to only add the key if the member is in the position to
        |  authorize the change.
        |- synchronizerId: Synchronizer to add the keys to.  If omitted, this will
        |  attempt to auto-detect a single configured and connected synchronizer.
        """
    )
    def add_keys(
        keys: Seq[(Fingerprint, KeyPurpose)],
        keyOwner: Member = instance.id.member,
        signedBy: Seq[Fingerprint] = Seq.empty,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        // configurable in case of a key under a decentralized namespace
        mustFullyAuthorize: Boolean = true,
        synchronizerId: Option[SynchronizerId] = None,
    ): Unit =
      update(
        NonEmpty
          .from(keys)
          .getOrElse(throw new IllegalArgumentException("At least one key is required")),
        keyOwner,
        signedBy,
        synchronize,
        add = true,
        synchronizerId = synchronizerId.getOrElse(
          autodetectSynchronizer("add_keys")
        ),
        mustFullyAuthorize = mustFullyAuthorize,
        force = ForceFlags.none,
      )

    @Help.Summary("Remove a key from an owner to key mapping")
    @Help.Description(
      """Remove a key from an owner to key mapping. A key owner is anyone in the system that needs
        |a key-pair known to all members (participants, mediators, sequencers) of a synchronizer.
        |If the specified key is the last key in the owner to key mapping (which requires the
        |force to be true), the owner to key mapping will be removed.
        |The specified key needs to have been created previously via the `keys.secret` API.
        |
        |Paramters:
        |- key: Fingerprint of the key.
        |- purpose: The key purpose, i.e. whether the key is for signing or encryption.
        |- keyOwner: The member that owns the key.
        |- signedBy: Optional fingerprint of the authorizing key which in turn refers to a
        |  specific, locally existing certificate.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
        |- mustFullyAuthorize: Whether to only add the key if the member is in the position to
        |  authorize the change.
        |- force: Removing the last key is dangerous and must therefore be manually forced.
        |- synchronizerId: The synchronizer from which to remove the key.  If omitted,
        |  this will attempt to auto-detect a single configured and connected synchronizer.
        """
    )
    def remove_key(
        key: Fingerprint,
        purpose: KeyPurpose,
        keyOwner: Member = instance.id.member,
        signedBy: Seq[Fingerprint] = Seq.empty,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        // configurable in case of a key under a decentralized namespace
        mustFullyAuthorize: Boolean = true,
        force: ForceFlags = ForceFlags.none,
        synchronizerId: Option[SynchronizerId] = None,
    ): Unit = update(
      NonEmpty.mk(Seq, (key, purpose)),
      keyOwner,
      signedBy,
      synchronize,
      add = false,
      synchronizerId = synchronizerId.getOrElse(
        autodetectSynchronizer("remove_key")
      ),
      mustFullyAuthorize = mustFullyAuthorize,
      force = force,
    )

    @Help.Summary("Rotate the key for an owner to key mapping")
    @Help.Description(
      """Rotates an existing key of the owner's owner to key mapping by adding the new key and
        |removing the previous key.
        |
        |Parameters:
        |- nodeInstance: The node instance that is used to verify that both the current and new
        |  key pertain to this node. This avoids conflicts when there are different nodes with the
        |  same uuid (i.e., multiple sequencers).
        |- owner: The member that owns the owner to key mapping.
        |- currentKey: The current public key that will be rotated.
        |- newKey: The new public key that has been generated.
        |- synchronizerId: The synchronizer on which to add and remove the keys.
        |  If omitted, this will attempt to auto-detect a single configured and
        |  connected synchronizer.
        """
    )
    def rotate_key(
        member: Member,
        currentKey: PublicKey,
        newKey: PublicKey,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        synchronizerId: Option[SynchronizerId] = None,
    ): Unit = {
      val keysInStore = instance.keys.secret.list().map(_.publicKey)
      require(
        keysInStore.contains(currentKey),
        "The current key must exist and pertain to this node",
      )
      require(keysInStore.contains(newKey), "The new key must exist and pertain to this node")
      require(currentKey.purpose == newKey.purpose, "The rotated keys must have the same purpose")

      val finalSynchronizerId = synchronizerId.getOrElse(
        autodetectSynchronizer("rotate_key")
      )

      def verifyKeyPresence(key: PublicKey, contains: Boolean): Unit =
        // retry until we observe the change in the respective store
        ConsoleMacros.utils.retry_until_true(
          instance.topology.owner_to_key_mappings
            .list(
              filterKeyOwnerUid = instance.uid.toProtoPrimitive,
              store = finalSynchronizerId,
            )
            .forall(_.item.keys.contains(key) == contains)
        )(consoleEnvironment)

      // Authorize the new key
      // The owner will now have two keys, but by convention the first one added is always
      // used by everybody.
      update(
        NonEmpty.mk(Seq, (newKey.fingerprint, newKey.purpose)),
        member,
        signedBy = Seq.empty,
        add = true,
        synchronizerId = finalSynchronizerId,
        synchronize = synchronize,
      )

      verifyKeyPresence(newKey, contains = true)

      // Remove the old key by sending the matching `Remove` transaction
      update(
        NonEmpty.mk(Seq, (currentKey.fingerprint, currentKey.purpose)),
        member,
        signedBy = Seq.empty,
        add = false,
        synchronizerId = finalSynchronizerId,
        synchronize = synchronize,
      )

      verifyKeyPresence(currentKey, contains = false)
    }

    private def ensurePrivateKeyExists(fingerprint: Fingerprint, purpose: KeyPurpose): PublicKey =
      instance.keys.secret.list(
        filterFingerprint = fingerprint.toProtoPrimitive,
        filterPurpose = Set(purpose),
      ) match {
        case privateKeyMetadata +: Nil => privateKeyMetadata.publicKey
        case Nil =>
          throw new IllegalArgumentException("The specified key is unknown to the key owner")
        case multipleKeys =>
          throw new IllegalArgumentException(
            s"Found ${multipleKeys.size} keys where only one key was expected. Specify a full key instead of a prefix"
          )
      }

    private def update(
        keys: NonEmpty[Seq[(Fingerprint, KeyPurpose)]],
        keyOwner: Member,
        signedBy: Seq[Fingerprint],
        synchronize: Option[config.NonNegativeDuration],
        add: Boolean,
        synchronizerId: SynchronizerId,
        mustFullyAuthorize: Boolean = true,
        force: ForceFlags = ForceFlags.none,
    ): Unit = {

      val nodeStatus = instance.health.status

      val publicKeys = keys.map { case (fingerprint, purpose) =>
        // Ensure the specified key has a private key in the vault and get the public key
        ensurePrivateKeyExists(fingerprint, purpose)
      }

      // Look for an existing authorized OKM mapping.
      val maybePreviousState = expectAtMostOneResult(
        list(
          store = synchronizerId,
          filterKeyOwnerUid = keyOwner.filterString,
          filterKeyOwnerType = Some(keyOwner.code),
        )
      ).map(res => (res.item, res.context.operation, res.context.serial))

      val (proposedMapping, serialE, ops) = if (add) {
        // Add key to mapping with serial + 1 or create new mapping.
        maybePreviousState match {
          case None =>
            (
              OwnerToKeyMapping.create(keyOwner, publicKeys),
              Right(PositiveInt.one),
              TopologyChangeOp.Replace,
            )
          case Some((_, TopologyChangeOp.Remove, previousSerial)) =>
            (
              OwnerToKeyMapping.create(keyOwner, publicKeys),
              previousSerial.increment,
              TopologyChangeOp.Replace,
            )
          case Some((okm, TopologyChangeOp.Replace, previousSerial)) =>
            require(
              okm.keys.intersect(publicKeys).isEmpty,
              "The owner-to-key mapping already contains the specified keys to add",
            )
            (
              OwnerToKeyMapping.create(okm.member, okm.keys ++ publicKeys),
              previousSerial.increment,
              TopologyChangeOp.Replace,
            )
        }
      } else {
        // Remove key from mapping with serial + 1 or error.
        maybePreviousState match {
          case None | Some((_, TopologyChangeOp.Remove, _)) =>
            throw new IllegalArgumentException(
              "No authorized owner-to-key mapping exists for specified key owner"
            )
          case Some((okm, TopologyChangeOp.Replace, previousSerial)) =>
            require(
              // All publicKeys to be removed must be in okm.keys
              publicKeys.forall(okm.keys.contains),
              "The owner-to-key mapping does not contain the specified keys to remove",
            )
            // Remove publicKeys from okm.keys
            NonEmpty.from(okm.keys.filterNot(publicKeys.contains)) match {
              case Some(fewerKeys) =>
                (
                  OwnerToKeyMapping.create(okm.member, keys = fewerKeys),
                  previousSerial.increment,
                  TopologyChangeOp.Replace,
                )
              case None =>
                (Right(okm), previousSerial.increment, TopologyChangeOp.Remove)
            }
        }
      }

      val serial = serialE.getOrElse(
        consoleEnvironment.raiseError("OwnerToKeyMapping max serial reached")
      )

      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = proposedMapping,
          signedBy = signedBy,
          store = synchronizerId,
          change = ops,
          serial = Some(serial),
          mustFullyAuthorize = mustFullyAuthorize,
          forceChanges = force,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
          protocolVersion = None,
        )
      ).discard
    }

    def propose(
        member: Member,
        keys: NonEmpty[Seq[PublicKey]],
        serial: Option[PositiveInt] = None,
        ops: TopologyChangeOp = TopologyChangeOp.Replace,
        signedBy: Seq[Fingerprint] = Seq.empty,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        // configurable in case of a key under a decentralized namespace
        mustFullyAuthorize: Boolean = true,
        force: ForceFlags = ForceFlags.none,
    ): SignedTopologyTransaction[TopologyChangeOp, OwnerToKeyMapping] = {
      val nodeStatus = instance.health.status
      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = OwnerToKeyMapping.create(member, keys),
          signedBy = signedBy,
          store = store,
          change = ops,
          serial = serial,
          mustFullyAuthorize = mustFullyAuthorize,
          forceChanges = force,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
          protocolVersion = None,
        )
      )
    }
  }

  @Help.Summary("Manage party to key mappings")
  @Help.Group("Party to key mappings")
  @deprecated(
    "PartyToKeyMapping has been deprecated. Use partySigningKeysWithThreshold in PartyToParticipant instead",
    since = "3.4",
  )
  object party_to_key_mappings extends Helpful {

    @Help.Summary("List party to key mapping transactions")
    def list(
        store: TopologyStoreId,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterParty: String = "",
        filterSigningKey: String = "",
    ): Seq[ListPartyToKeyMappingResult] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.ListPartyToKeyMapping(
            BaseQuery(
              store,
              proposals,
              timeQuery,
              operation,
              filterSigningKey,
              protocolVersion = None,
            ),
            filterParty,
          )
        )
      }

    @Help.Summary("Propose a party to key mapping")
    def propose(
        partyId: PartyId,
        threshold: PositiveInt,
        signingKeys: NonEmpty[Seq[SigningPublicKey]],
        serial: Option[PositiveInt] = None,
        ops: TopologyChangeOp = TopologyChangeOp.Replace,
        signedBy: Option[Fingerprint] = None,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        // configurable in case of a key under a decentralized namespace
        mustFullyAuthorize: Boolean = true,
        force: ForceFlags = ForceFlags.none,
    ): SignedTopologyTransaction[TopologyChangeOp, PartyToKeyMapping] = {
      val nodeStatus = instance.health.status
      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = PartyToKeyMapping.create(partyId, threshold, signingKeys),
          signedBy = signedBy.toList,
          store = store,
          change = ops,
          serial = serial,
          mustFullyAuthorize = mustFullyAuthorize,
          forceChanges = force,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
          protocolVersion = None,
        )
      )
    }
  }

  @Help.Summary("Manage party to participant mappings")
  @Help.Group("Party to participant mappings")
  object party_to_participant_mappings extends Helpful {

    private[canton] def findCurrent(party: PartyId, store: TopologyStoreId) =
      store match {
        case synchronizerStore @ TopologyStoreId.Synchronizer(_) =>
          expectAtMostOneResult(
            list(
              synchronizerId = synchronizerStore,
              filterParty = party.filterString,
              // fetch both REPLACE and REMOVE to correctly determine the next serial
              operation = None,
            )
          )
        case TopologyStoreId.Temporary(temp) =>
          // TODO(#20978) make it work with temporary stores
          ???

        case TopologyStoreId.Authorized =>
          expectAtMostOneResult(
            list_from_authorized(
              filterParty = party.filterString,
              // fetch both REPLACE and REMOVE to correctly determine the next serial
              operation = None,
            )
          )
      }

    private[canton] def computeDelta(
        party: PartyId,
        adds: Seq[(ParticipantId, ParticipantPermission)] = Nil,
        removes: Seq[ParticipantId] = Nil,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        serial: Option[PositiveInt] = None,
        specifiedParticipantStates: Map[ParticipantId, HostingState],
        requiresPartyToBeOnboarded: Boolean,
    ) = {
      val currentO = findCurrent(party, store)
      val (
        existingPermissions,
        nextSerial,
        threshold,
        partySigningKeys,
        existingParticipantStates,
      ) =
        currentO match {
          case Some(current) if current.context.operation == TopologyChangeOp.Remove =>
            (
              // if the existing mapping was REMOVEd, we start from scratch
              SeqMap.empty[ParticipantId, ParticipantPermission],
              Some(current.context.serial.increment),
              current.item.threshold,
              None,
              SeqMap.empty[ParticipantId, HostingState],
            )
          case Some(current) =>
            (
              SeqMap.from(current.item.participants.map(p => p.participantId -> p.permission)),
              Some(current.context.serial.increment),
              current.item.threshold,
              current.item.partySigningKeysWithThreshold,
              SeqMap.from(current.item.participants.map(p => p.participantId -> p.state)),
            )
          case None =>
            (
              SeqMap.empty[ParticipantId, ParticipantPermission],
              Some(Right(PositiveInt.one)),
              PositiveInt.one,
              None,
              SeqMap.empty[ParticipantId, HostingState],
            )
        }
      val newSerial =
        if (serial.nonEmpty) serial
        else
          nextSerial.map(
            _.getOrElse(
              consoleEnvironment.raiseError("PartyToParticipant max serial reached")
            )
          )

      val computations = new PartyToParticipantComputations(loggerFactory)
      val newPermissions = computations
        .computeNewPermissions(
          existingPermissions = existingPermissions,
          adds = adds,
          removes = removes,
        )
        .valueOr(err => consoleEnvironment.raiseError(s"Unable to compute new permissions: $err"))

      // On released protocol versions, a participant without a specified state becomes Active, or
      // Onboarding if added with requiresPartyToBeOnboarded, as released. So it does on stores
      // without a synchronizer, such as the authorized store, as their protocol version is unknown.
      val keepsHostingStates =
        store match {
          case TopologyStoreId.Synchronizer(Right(psid)) =>
            psid.protocolVersion >= ProtocolVersion.v37
          case TopologyStoreId.Synchronizer(Left(sid)) =>
            resolveTargetProtocolVersion(sid) >= ProtocolVersion.v37
          case _ => false
        }

      val newParticipantStates =
        if (keepsHostingStates)
          computations
            .computeNewParticipantStates(
              existingStates = existingParticipantStates,
              adds = adds.map { case (pid, _) => pid },
              removes = removes,
              specifiedStates = specifiedParticipantStates,
              requiresPartyToBeOnboarded = requiresPartyToBeOnboarded,
            )
            .valueOr(err =>
              consoleEnvironment.raiseError(s"Unable to compute new participant states: $err")
            )
        else specifiedParticipantStates

      (
        existingPermissions,
        newPermissions,
        newSerial,
        threshold,
        partySigningKeys,
        existingParticipantStates,
        newParticipantStates,
      )
    }

    private[canton] def hostingParticipants(
        newParticipants: Seq[(ParticipantId, ParticipantPermission)],
        participantsRequiringPartyToBeOnboarded: Seq[ParticipantId],
        participantStates: Map[ParticipantId, HostingState],
    ): Seq[HostingParticipant] = {
      val unknownParticipants = participantStates.keySet -- newParticipants.map(_._1)
      if (unknownParticipants.nonEmpty)
        consoleEnvironment.raiseError(
          s"Hosting states specified for participants that do not host the party: ${unknownParticipants
              .mkString(", ")}"
        )
      val conflictingParticipants = participantsRequiringPartyToBeOnboarded.filter(pid =>
        participantStates.get(pid).exists(_ != HostingState.Onboarding)
      )
      if (conflictingParticipants.nonEmpty)
        consoleEnvironment.raiseError(
          s"Participants required to onboard the party have a hosting state other than Onboarding: ${conflictingParticipants
              .mkString(", ")}"
        )
      newParticipants.map { case (pid, permission) =>
        participantStates.get(pid) match {
          case Some(state) => HostingParticipant(pid, permission, state)
          case None =>
            HostingParticipant(
              pid,
              permission,
              onboarding = participantsRequiringPartyToBeOnboarded.contains(pid),
            )
        }
      }
    }

    @Help.Summary("Change party to participant mapping")
    @Help.Description(
      """Change the association of a party to hosting participants.
        |
        |Parameters:
        |- party: The unique identifier of the party whose set of participants or permission to
        |  modify.
        |- adds: The unique identifiers of the participants to host the party each specifying the
        |  participant's permissions (submission, confirmation, observation). If the participant
        |  already hosts the specified party, update the participant's permissions.
        |- removes: The unique identifiers of the participants that should no longer host the
        |  party.
        |- signedBy: Refers to the optional fingerprint of the authorizing key which in turn
        |  refers to a specific, locally existing certificate.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- force: Must be set when disabling a party with active contracts.
        |- requiresPartyToBeOnboarded: When set to true, indicate that the added participants need
        |  to first onboard the party independently from this call before the added participants
        |  fully host the party.
        |- participantStates: The hosting state (Nominated, Freezing, Onboarding, Active) of each
        |  participant that hosts the party after this change. A participant without an entry
        |  keeps its current state if it is not in adds. A participant in adds without an entry
        |  becomes Onboarding if requiresPartyToBeOnboarded is true and Active otherwise, which
        |  clears an existing onboarding flag; a Nominated or Freezing participant keeps its state
        |  instead, as moving it forward must be explicit. On protocol versions without Nominated
        |  and Freezing, and for the authorized store, a participant without an entry is
        |  Onboarding if it is in adds and requiresPartyToBeOnboarded is true, and Active
        |  otherwise, even if it currently has another state. Nominated and Freezing participants
        |  do not host the party, and while any participant is Freezing, the Canton protocol
        |  treats the party as if it were not hosted on any participant on the synchronizer.
        |  Nominated and Freezing are supported only in protocol version 37 and higher.
        |- protocolVersion: The protocol version to create the topology transaction for, so that
        |  clients that only read topology transactions of an older protocol version can read it,
        |  e.g. 36 on a synchronizer with protocol version 37. Defaults to the store's protocol
        |  version. A topology transaction of protocol version 36 cannot express the Nominated and
        |  Freezing hosting states: the command fails if the new mapping has a participant in one
        |  of these states, and, unless forced, if the current mapping has one.
        """
    )
    def propose_delta(
        party: PartyId,
        adds: Seq[(ParticipantId, ParticipantPermission)] = Nil,
        removes: Seq[ParticipantId] = Nil,
        signedBy: Option[Fingerprint] = None,
        serial: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        forceFlags: ForceFlags = ForceFlags.none,
        requiresPartyToBeOnboarded: Boolean = false,
        participantStates: Map[ParticipantId, HostingState] = Map.empty,
        protocolVersion: Option[ProtocolVersion] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, PartyToParticipant] = {

      val (
        existingPermissions,
        newPermissions,
        newSerial,
        threshold,
        partySigningKeys,
        existingParticipantStates,
        newParticipantStates,
      ) =
        computeDelta(
          party,
          adds,
          removes,
          store,
          serial,
          participantStates,
          requiresPartyToBeOnboarded,
        )

      if (newPermissions.nonEmpty) {
        // issue a REPLACE
        propose(
          party = party,
          newParticipants = newPermissions.toSeq,
          threshold = threshold,
          signedBy = signedBy.toList,
          operation = TopologyChangeOp.Replace,
          serial = newSerial,
          synchronize = synchronize,
          mustFullyAuthorize = mustFullyAuthorize,
          store = store,
          forceFlags = forceFlags,
          participantsRequiringPartyToBeOnboarded =
            if (requiresPartyToBeOnboarded) adds.map(_._1) else Nil,
          partySigningKeys = partySigningKeys,
          participantStates = newParticipantStates,
          protocolVersion = protocolVersion,
        )
      } else {
        // we would remove the last participant, therefore we issue a REMOVE
        // with the same mapping values as the existing serial
        propose(
          party = party,
          newParticipants = existingPermissions.toSeq,
          threshold = threshold,
          signedBy = signedBy.toList,
          operation = TopologyChangeOp.Remove,
          serial = newSerial,
          synchronize = synchronize,
          mustFullyAuthorize = mustFullyAuthorize,
          store = store,
          forceFlags = forceFlags,
          partySigningKeys = partySigningKeys,
          participantStates = existingParticipantStates,
          protocolVersion = protocolVersion,
        )

      }
    }

    @Help.Summary("Replace party to participant mapping")
    @Help.Description(
      """Replace the association of a party to hosting participants.
      |
      |Parameters:
      |- party: The unique identifier of the party whose set of participant permissions to
      |  modify.
      |- newParticipants: The unique identifier of the participants to host the party. Each
      |  participant entry specifies the participant's permissions (submission, confirmation,
      |  observation).
      |- participantsRequiringPartyToBeOnboarded: The participants that need to onboard the
      |  party independently from this call before the participants fully host the party.
      |- threshold: The threshold is `1` for regular parties and larger than `1` for
      |  "consortium parties". The threshold indicates how many participant confirmations are
      |  needed in order to confirm a Daml transaction on behalf the party.
      |- partySigningKeys: Party signing keys with threshold. If specified, the keys will be
      |  taken from this field. Otherwise, they have to be specified earlier in PartyToKey
      |  mappings.
      |- signedBy: Refers to the optional fingerprint of the authorizing key which in turn
      |  refers to a specific, locally existing certificate.
      |- serial: The expected serial this topology transaction should have. Serials must be
      |  contiguous and start at 1.
      |  This transaction will be rejected if another fully authorized transaction with the
      |  same serial already exists, or if there is a gap between this serial and the most
      |  recently used serial.
      |  If None, the serial will be automatically selected by the node.
      |- operation: The operation to use. When adding a mapping or making changes, use
      |  TopologyChangeOp.Replace.
      |  When removing a mapping, use TopologyChangeOp.Remove and pass the same values as the
      |  currently effective mapping.
      |  The default value is TopologyChangeOp.Replace.
      |- synchronize: Synchronize timeout can be used to ensure that the state has been
      |  propagated into the node
      |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
      |  the signature of this node must be sufficient to fully authorize the topology
      |  transaction. If this is not the case, the request fails.
      |  When set to false, the proposal retains the proposal status until enough signatures are
      |  accumulated to satisfy the mapping's authorization requirements.
      |- store:
      |  - "Authorized": The topology transaction will be stored in the node's authorized store
      |  and automatically propagated to connected synchronizers, if applicable.
      |  - "<synchronizer id>": The topology transaction will be directly submitted to the
      |  specified synchronizer without storing it locally first. This also means it will _not_
      |  be synchronized to other synchronizers automatically.
      |- participantStates: The hosting state (Nominated, Freezing, Onboarding, Active) of each
      |  participant in newParticipants. A participant without an entry is Onboarding if it is
      |  in participantsRequiringPartyToBeOnboarded, and Active otherwise. Nominated and
      |  Freezing participants do not host the party, and while any participant is Freezing,
      |  the Canton protocol treats the party as if it were not hosted on any participant on
      |  the synchronizer. Nominated and Freezing are supported only in
      |  protocol version 37 and higher.
      |- protocolVersion: The protocol version to create the topology transaction for, so that
      |  clients that only read topology transactions of an older protocol version can read it,
      |  e.g. 36 on a synchronizer with protocol version 37. Defaults to the store's protocol
      |  version. A topology transaction of protocol version 36 cannot express the Nominated and
      |  Freezing hosting states: the command fails if the new mapping has a participant in one
      |  of these states, and, unless forced, if the current mapping has one.
      """
    )
    def propose(
        party: PartyId,
        newParticipants: Seq[(ParticipantId, ParticipantPermission)],
        threshold: PositiveInt = PositiveInt.one,
        partySigningKeys: Option[SigningKeysWithThreshold] = None,
        serial: Option[PositiveInt] = None,
        signedBy: Seq[Fingerprint] = Seq.empty,
        operation: TopologyChangeOp = TopologyChangeOp.Replace,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        forceFlags: ForceFlags = ForceFlags.none,
        participantsRequiringPartyToBeOnboarded: Seq[ParticipantId] = Nil,
        participantStates: Map[ParticipantId, HostingState] = Map.empty,
        protocolVersion: Option[ProtocolVersion] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, PartyToParticipant] = {
      val nodeStatus = instance.health.status
      val command = TopologyAdminCommands.Write.Propose(
        baseRequest = BaseWriteRequest(
          clientVersion = Some(ReleaseVersion.current)
        ),
        mapping = PartyToParticipant.create(
          partyId = party,
          threshold = threshold,
          participants = hostingParticipants(
            newParticipants,
            participantsRequiringPartyToBeOnboarded,
            participantStates,
          ),
          partySigningKeysWithThreshold = partySigningKeys,
        ),
        signedBy = signedBy,
        serial = serial,
        change = operation,
        mustFullyAuthorize = mustFullyAuthorize,
        store = store,
        forceChanges = forceFlags,
        waitToBecomeEffective = synchronize,
        serverVersion = nodeStatus.releaseVersion,
        protocolVersion = protocolVersion,
      )

      runAdminCommand(command)
    }

    @Help.Summary("List party to participant mapping transactions from synchronizer store")
    @Help.Description(
      """List the party to participant mapping transactions present in the stores. Party to
        |participant mappings are topology transactions used to allocate a party to certain
        |participants. The same party can be allocated on several participants with different
        |privileges.
        |
        |Parameters:
        |- synchronizerId: Synchronizer to be considered.
        |- proposals: Whether to query proposals instead of authorized transactions.
        |- timeQuery: The time query allows to customize the query by time.
        |  The following options are supported:
        |  - TimeQuery.HeadState (default): The most recent known state.
        |  - TimeQuery.Snapshot(ts): The state at a certain point in time.
        |  - TimeQuery.Range(fromO, toO): Time-range of when the transaction was added to the
        |    store.
        |- operation: Optionally, what type of operation the transaction should have.
        |- filterParty: Filter for parties starting with the given filter string.
        |- filterParticipant: If non-empty, returns only parties that are hosted on this
        |  participant.
        |- filterSigningKey: Filter for transactions that are authorized with a key that starts
        |  with the given filter string.
        """
    )
    def list(
        synchronizerId: TopologyStoreId.Synchronizer,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterParty: String = "",
        filterParticipant: String = "",
        filterSigningKey: String = "",
    ): Seq[ListPartyToParticipantResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListPartyToParticipant(
          BaseQuery(
            store = synchronizerId,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
          ),
          filterParty,
          filterParticipant,
        )
      )
    }

    @Help.Summary("List multi-hosted party proposals")
    @Help.Description(
      """Multi-hosted parties require all involved actors to sign the topology transaction.
        |Topology transactions without sufficient signatures are called proposals. They are
        |distributed the same way as fully authorized topology transactions, and signatures
        |are aggregated until the transaction is fully authorized.
        |This method here allows to inspect the pending queue of open hosting proposals.
        |The proposals are returned as seen on the specified synchronizer. They can be approved
        |by the individual participants by invoking
        |node.topology.transactions.authorize(<synchronizer-id>, <tx-hash>).
        """
    )
    def list_hosting_proposals(
        synchronizerId: SynchronizerId,
        participantId: ParticipantId,
    ): Seq[ListMultiHostingProposal] = list(
      synchronizerId,
      proposals = true,
      filterParticipant = participantId.filterString,
    ).mapFilter(ListMultiHostingProposal.mapFilter(participantId))

    /** Check whether the node knows about `party` being hosted on `hostingParticipants` and
      * synchronizer `synchronizerId`, optionally the specified expected permission and threshold.
      * @param synchronizerId
      *   Synchronizer on which the party should be hosted
      * @param party
      *   The party which needs to be hosted
      * @param hostingParticipants
      *   Expected hosting participants
      * @param permission
      *   If specified, the expected permission
      * @param threshold
      *   If specified, the expected threshold
      */
    def is_known(
        synchronizerId: SynchronizerId,
        party: Party,
        hostingParticipants: Seq[ParticipantId],
        permission: Option[ParticipantPermission] = None,
        threshold: Option[PositiveInt] = None,
    ): Boolean = {

      val permissions: Map[ParticipantId, (PositiveInt, ParticipantPermission)] = list(
        synchronizerId,
        filterParty = party.toProtoPrimitive,
      )
        .map(_.item)
        .flatMap(mapping =>
          mapping.participants.map(p => p.participantId -> (mapping.threshold, p.permission))
        )
        .toMap

      val participantsError = hostingParticipants.mapFilter { hostingParticipant =>
        (permissions.get(hostingParticipant), threshold, permission) match {
          case (None, _, _) => Some(s"for $hostingParticipant: not hosted")
          case (Some((foundThreshold, _)), Some(threshold), _) if threshold != foundThreshold =>
            Some(
              s"for $hostingParticipant: expected threshold $threshold but found $foundThreshold"
            )
          case (Some((_, foundPermission)), _, Some(permission)) if permission != foundPermission =>
            Some(
              s"for $hostingParticipant: expected permission $permission but found $foundPermission"
            )
          case _ => None // All good
        }
      }

      val result = if (participantsError.isEmpty) "yes" else participantsError.mkString(", ")

      logger.debug(
        s"Checking whether node knows $party being hosted on $hostingParticipants with threshold=$threshold and permission=$permission: $result"
      )(TraceContext.empty)

      participantsError.isEmpty
    }

    /** Check whether the node knows about `parties` being hosted on `hostingParticipants` and
      * synchronizer `synchronizerId`.
      * @param synchronizerId
      *   Synchronizer on which the party should be hosted
      * @param hostingRelationship
      *   Hosting relationship that must be known. The parties which needs to be hosted
      */
    def are_known(
        synchronizerId: SynchronizerId,
        hostingRelationship: Set[(PartyId, ParticipantId)],
    ): Boolean = {
      val foundPTP: Map[PartyId, Set[ParticipantId]] = list(synchronizerId)
        .map(_.item)
        .map(mapping => mapping.partyId -> mapping.participants.map(p => p.participantId).toSet)
        .toMap

      val expectedPTP: Map[PartyId, Set[ParticipantId]] = hostingRelationship.groupMap {
        case (party, _) => party
      } { case (_, participant) =>
        participant
      }

      expectedPTP.forall { case (party, participants) =>
        val missingParticipants =
          participants.diff(foundPTP.getOrElse(party, Set.empty))

        if (missingParticipants.isEmpty)
          logger.debug(
            s"Node knows about $party being hosted on $participants"
          )(TraceContext.empty)
        else
          logger.debug(
            s"Node knows that $party is hosted on ${participants.diff(missingParticipants)} but not on $missingParticipants"
          )(TraceContext.empty)

        missingParticipants.isEmpty
      }
    }

    @Help.Summary("List party to participant mapping transactions from the authorized store")
    @Help.Description(
      """List the party to participant mapping transactions present in the stores. Party to
        |participant mappings are topology transactions used to allocate a party to certain
        |participants. The same party can be allocated on several participants with different
        |privileges.
        |
        |Parameters:
        |- proposals: Whether to query proposals instead of authorized transactions.
        |- timeQuery: The time query allows to customize the query by time.
        |  The following options are supported:
        |  - TimeQuery.HeadState (default): The most recent known state.
        |  - TimeQuery.Snapshot(ts): The state at a certain point in time.
        |  - TimeQuery.Range(fromO, toO): Time-range of when the transaction was added to the
        |    store.
        |- operation: Optionally, what type of operation the transaction should have.
        |- filterParty: Filter for parties starting with the given filter string.
        |- filterParticipant: Filter for participants starting with the given filter string.
        |- filterSigningKey: Filter for transactions that are authorized with a key that starts
        |  with the given filter string.
        """
    )
    def list_from_authorized(
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterParty: String = "",
        filterParticipant: String = "",
        filterSigningKey: String = "",
    ): Seq[ListPartyToParticipantResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListPartyToParticipant(
          BaseQuery(
            store = TopologyStoreId.Authorized,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
          ),
          filterParty,
          filterParticipant,
        )
      )
    }

    @Help.Summary("List party to participant mapping transactions from all stores")
    @Help.Description(
      """List the party to participant mapping transactions present in the stores. Party to
        |participant mappings are topology transactions used to allocate a party to certain
        |participants. The same party can be allocated on several participants with different
        |privileges.
        |
        |Parameters:
        |- proposals: Whether to query proposals instead of authorized transactions.
        |- timeQuery: The time query allows to customize the query by time.
        |  The following options are supported:
        |  - TimeQuery.HeadState (default): The most recent known state.
        |  - TimeQuery.Snapshot(ts): The state at a certain point in time.
        |  - TimeQuery.Range(fromO, toO): Time-range of when the transaction was added to the
        |    store.
        |- operation: Optionally, what type of operation the transaction should have.
        |- filterParty: Filter for parties starting with the given filter string.
        |- filterParticipant: Filter for participants starting with the given filter string.
        |- filterSigningKey: Filter for transactions that are authorized with a key that starts
        |  with the given filter string.
        """
    )
    def list_from_all(
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterParty: String = "",
        filterParticipant: String = "",
        filterSigningKey: String = "",
    ): Seq[ListPartyToParticipantResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListPartyToParticipant(
          BaseQuery(
            store = None,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
            clientVersion = Some(ReleaseVersion.current),
          ),
          filterParty,
          filterParticipant,
        )
      )
    }
  }

  @Help.Summary("Manage synchronizer trust certificates")
  @Help.Group("Synchronizer trust certificates")
  object synchronizer_trust_certificates extends Helpful {
    def list(
        store: Option[TopologyStoreId] = None,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterUid: String = "",
        filterSigningKey: String = "",
    ): Seq[ListSynchronizerTrustCertificateResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListSynchronizerTrustCertificate(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
            clientVersion = Some(ReleaseVersion.current),
          ),
          filterUid,
        )
      )
    }

    // TODO(#14057) document console command
    def active(synchronizerId: SynchronizerId, participantId: ParticipantId): Boolean =
      list(
        store = Some(synchronizerId),
        filterUid = participantId.filterString,
        operation = Some(TopologyChangeOp.Replace),
      ).exists { x =>
        x.item.synchronizerId == synchronizerId && x.item.participantId == participantId
      }

    @Help.Summary("Propose a change to a participant's synchronizer trust certificate")
    @Help.Description(
      """A participant's synchronizer trust certificate signals to the synchronizer that the
        |participant would like to act on the synchronizer.
        |
        |Parameters:
        |- participantId: The identifier of the trust certificate's target participant.
        |- synchronizerId: the identifier of the synchronizer on which the participant would like
        |  to act.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        """
    )
    def propose(
        participantId: ParticipantId,
        synchronizerId: SynchronizerId,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        // Using the authorized store by default, because the trust cert upon connecting to a synchronizer is also stored in the authorized store
        store: Option[TopologyStoreId] = Some(TopologyStoreId.Authorized),
        mustFullyAuthorize: Boolean = true,
        serial: Option[PositiveInt] = None,
        change: TopologyChangeOp = TopologyChangeOp.Replace,
        featureFlags: Seq[SynchronizerTrustCertificate.ParticipantTopologyFeatureFlag] = Seq.empty,
    ): SignedTopologyTransaction[TopologyChangeOp, SynchronizerTrustCertificate] = {
      val nodeStatus = instance.health.status
      val cmd = TopologyAdminCommands.Write.Propose(
        baseRequest = BaseWriteRequest(
          clientVersion = Some(ReleaseVersion.current)
        ),
        mapping = SynchronizerTrustCertificate(
          participantId,
          synchronizerId,
          featureFlags.toSet,
        ),
        signedBy = Seq.empty,
        store = store.getOrElse(synchronizerId),
        serial = serial,
        mustFullyAuthorize = mustFullyAuthorize,
        change = change,
        waitToBecomeEffective = synchronize,
        serverVersion = nodeStatus.releaseVersion,
      )
      runAdminCommand(cmd)
    }

    @Help.Summary("Revokes the synchronizer trust certificate of a participant")
    @Help.Description(
      """Synchronizer operators and the participant operator may use this command to revoke a
        |participant's permissions on a synchronizer.
        |
        |Parameters:
        |- synchronizerId: The target synchronizer.
        |- participantId: The participant whose synchronizer trust certificate should be revoked.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        """
    )
    def revoke(
        synchronizerId: SynchronizerId,
        participantId: ParticipantId,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
        store: Option[TopologyStoreId] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, SynchronizerTrustCertificate] =
      list(
        store = store,
        filterUid = participantId.filterString,
      ) match {
        case Seq() =>
          consoleEnvironment.raiseError(
            s"No SynchronizerTrustCertificate found for participant $participantId."
          )
        case Seq(result) =>
          val item = result.item
          propose(
            item.participantId,
            item.synchronizerId,
            synchronize,
            store = store,
            serial = Some(
              result.context.serial.increment.getOrElse(
                consoleEnvironment.raiseError("SynchronizerTrustCertificate max serial reached")
              )
            ),
            mustFullyAuthorize = mustFullyAuthorize,
            change = TopologyChangeOp.Remove,
          )
        case _ =>
          consoleEnvironment.raiseError(
            s"Found more than one SynchronizerTrustCertificate for participant $participantId on synchronizer $synchronizerId"
          )
      }
  }

  @Help.Summary("Inspect participant synchronizer permissions")
  @Help.Group("Participant Synchronizer Permissions")
  object participant_synchronizer_permissions extends Helpful {
    @Help.Summary("Propose changes to the synchronizer permissions of participants")
    @Help.Description(
      """Synchronizer operators may use this command to change a participant's permissions on a
        |synchronizer.
        |
        |Parameters:
        |- synchronizerId: The target synchronizer.
        |- participantId: The participant whose permissions should be changed.
        |- permission: The participant's permission.
        |- loginAfter: The earliest time a participant may connect to the synchronizer.
        |- limits: Synchronizer limits for this participant.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        """
    )
    def propose(
        synchronizerId: SynchronizerId,
        participantId: ParticipantId,
        permission: ParticipantPermission,
        loginAfter: Option[CantonTimestamp] = None,
        limits: Option[ParticipantSynchronizerLimits] = None,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        store: Option[TopologyStoreId] = None,
        mustFullyAuthorize: Boolean = false,
        serial: Option[PositiveInt] = None,
        change: TopologyChangeOp = TopologyChangeOp.Replace,
    ): SignedTopologyTransaction[TopologyChangeOp, ParticipantSynchronizerPermission] = {
      val nodeStatus = instance.health.status
      val cmd = TopologyAdminCommands.Write.Propose(
        baseRequest = BaseWriteRequest(
          clientVersion = Some(ReleaseVersion.current)
        ),
        mapping = ParticipantSynchronizerPermission(
          synchronizerId = synchronizerId,
          participantId = participantId,
          permission = permission,
          limits = limits,
          loginAfter = loginAfter,
        ),
        signedBy = Seq.empty,
        serial = serial,
        store = store.getOrElse(synchronizerId),
        mustFullyAuthorize = mustFullyAuthorize,
        change = change,
        waitToBecomeEffective = synchronize,
        serverVersion = nodeStatus.releaseVersion,
      )

      runAdminCommand(cmd)
    }

    @Help.Summary("Revokes the synchronizer permissions of a participant")
    @Help.Description(
      """Synchronizer operators may use this command to revoke a participant's permissions on a
        |synchronizer.
        |
        |Parameters:
        |- synchronizerId: The target synchronizer.
        |- participantId: The participant whose permissions should be revoked.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        """
    )
    def revoke(
        synchronizerId: SynchronizerId,
        participantId: ParticipantId,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
        store: Option[TopologyStoreId] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, ParticipantSynchronizerPermission] =
      list(
        store = store.getOrElse(synchronizerId),
        filterUid = participantId.filterString,
      ) match {
        case Seq() =>
          consoleEnvironment.raiseError(
            s"No ParticipantSynchronizerPermission found for participant $participantId."
          )
        case Seq(result) =>
          val item = result.item
          propose(
            item.synchronizerId,
            item.participantId,
            item.permission,
            item.loginAfter,
            item.limits,
            synchronize,
            store = store,
            serial = Some(
              result.context.serial.increment.getOrElse(
                consoleEnvironment.raiseError(
                  "ParticipantSynchronizerPermissions max serial reached"
                )
              )
            ),
            mustFullyAuthorize = mustFullyAuthorize,
            change = TopologyChangeOp.Remove,
          )
        case _ =>
          consoleEnvironment.raiseError(
            s"Found more than one ParticipantSynchronizerPermission for participant $participantId on synchronizer $synchronizerId"
          )
      }

    def list(
        store: TopologyStoreId,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterUid: String = "",
        filterSigningKey: String = "",
    ): Seq[ListParticipantSynchronizerPermissionResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListParticipantSynchronizerPermission(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
          ),
          filterUid,
        )
      )
    }

    @Help.Summary("Looks up the participant permission for a participant on a synchronizer")
    @Help.Description("""Returns the optional participant synchronizer permission.""")
    def find(
        synchronizerId: SynchronizerId,
        participantId: ParticipantId,
    ): Option[ListParticipantSynchronizerPermissionResult] =
      expectAtMostOneResult(
        list(
          store = synchronizerId,
          filterUid = participantId.filterString,
        )
      ).filter(p =>
        p.item.participantId == participantId && p.item.synchronizerId == synchronizerId
      )
  }

  @Help.Summary("Inspect participant synchronizer states")
  @Help.Group("Participant Synchronizer States")
  object participant_synchronizer_states extends Helpful {
    @Help.Summary(
      "Returns true if the given participant is currently active on the given synchronizer"
    )
    @Help.Description(
      """Active means that the participant has been granted at least observation rights on the
        |synchronizer and that the participant has registered a synchronizer trust certificate.
        """
    )
    def active(synchronizerId: SynchronizerId, participantId: ParticipantId): Boolean = {
      lazy val participantHasPermission = participant_synchronizer_permissions
        .find(synchronizerId, participantId)
        .exists(res => res.context.operation == Replace)
      val dynParams = synchronizer_parameters.get_dynamic_synchronizer_parameters(synchronizerId)
      synchronizer_trust_certificates.active(
        synchronizerId,
        participantId,
      ) && (dynParams.onboardingRestriction.isOpen || participantHasPermission)
    }
  }

  @Help.Summary("Manage party hosting limits")
  @Help.Group("Party hosting limits")
  object party_hosting_limits extends Helpful {
    def list(
        store: Option[TopologyStoreId] = None,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterUid: String = "",
        filterSigningKey: String = "",
    ): Seq[ListPartyHostingLimitsResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListPartyHostingLimits(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
            clientVersion = Some(ReleaseVersion.current),
          ),
          filterUid,
        )
      )
    }

    // When we removed the field maxNumHostingParticipants from the PartyHostingLimits, this method did not make sense anymore.
    // We keep it here for now, because it's already implemented and might be useful in the future.
    // Look at the history if you need the summary and description of this method.
    def propose(
        synchronizerId: SynchronizerId,
        partyId: PartyId,
        store: Option[TopologyStoreId] = None,
        mustFullyAuthorize: Boolean = false,
        signedBy: Seq[Fingerprint] = Seq.empty,
        serial: Option[PositiveInt] = None,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
    ): SignedTopologyTransaction[TopologyChangeOp, PartyHostingLimits] = {
      val nodeStatus = instance.health.status
      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          baseRequest = BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = PartyHostingLimits(synchronizerId, partyId),
          signedBy = signedBy,
          store = store.getOrElse(synchronizerId),
          serial = serial,
          change = TopologyChangeOp.Replace,
          mustFullyAuthorize = mustFullyAuthorize,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
        )
      )
    }
  }

  @Help.Summary("Manage package vettings")
  @Help.Group("Vetted Packages")
  object vetted_packages extends Helpful {

    @Help.Summary("Change package vettings")
    @Help.Description(
      """A participant will only process transactions that reference packages that all involved
        |participants have vetted previously. Vetting is done by registering a respective topology
        |transaction with the synchronizer, which can then be used by other participants to verify
        |that a transaction is only using vetted packages.
        |Note that all referenced and dependent packages must exist in the package store.
        |
        |Parameters:
        |- participantId: The identifier of the participant vetting the packages.
        |- adds: The lf-package ids to be vetted.
        |- removes: The lf-package ids to be unvetted.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- filterParticipant: Filter for participants starting with the given filter string.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- force: Must be set when revoking the vetting of packagesIds.
        """
    )
    def propose_delta(
        participant: ParticipantId,
        adds: Seq[VettedPackage] = Nil,
        removes: Seq[PackageId] = Nil,
        store: TopologyStoreId = TopologyStoreId.Authorized,
        mustFullyAuthorize: Boolean = false,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        signedBy: Option[Fingerprint] = None,
        force: ForceFlags = ForceFlags.none,
    ): Unit = {

      val duplicatePackageIds = adds.map(_.packageId).intersect(removes)
      if (duplicatePackageIds.nonEmpty) {
        consoleEnvironment.raiseError(
          s"Cannot both add and remove a packageId: $duplicatePackageIds"
        )
      }
      // compute the diff and then call the propose method
      val current0 = expectAtMostOneResult(
        list(
          store = Some(store),
          filterParticipant = participant.filterString,
          operation = None,
        )
      )

      (adds, removes) match {
        case (Nil, Nil) =>
          consoleEnvironment.raiseError(
            "Ensure that at least one of the two parameters (adds or removes) is not empty."
          )
        case (_, _) =>
          val allChangedPackageIds = (adds.map(_.packageId) ++ removes).toSet

          val (newSerial, newDiffPackageIds) = current0 match {
            case Some(
                  ListVettedPackagesResult(
                    BaseResult(_, _, _, _, TopologyChangeOp.Replace, _, serial, _),
                    item,
                  )
                ) =>
              (
                serial.increment,
                // first filter out all existing packages that either get re-added (i.e. modified) or removed
                item.packages.filter(vp => !allChangedPackageIds.contains(vp.packageId))
                // now we can add all the adds the also haven't been in the remove set
                  ++ adds,
              )
            case Some(
                  ListVettedPackagesResult(
                    BaseResult(_, _, _, _, TopologyChangeOp.Remove, _, serial, _),
                    _,
                  )
                ) =>
              (serial.increment, adds)
            case None =>
              (Right(PositiveInt.one), adds)
          }

          if (current0.exists(_.item.packages.toSet == newDiffPackageIds.toSet))
            () // means no change
          else
            propose(
              participant = participant,
              packages = newDiffPackageIds,
              store,
              mustFullyAuthorize,
              synchronize,
              Some(
                newSerial.getOrElse(
                  consoleEnvironment.raiseError("VettedPackages max serial reached")
                )
              ),
              signedBy,
              force,
            )
      }
    }
    @Help.Summary("Replace package vettings")
    @Help.Description(
      """A participant will only process transactions that reference packages that all involved
        |participants have vetted previously. Vetting is done by registering a respective topology
        |transaction with the synchronizer, which can then be used by other participants to verify
        |that a transaction is only using vetted packages.
        |Note that all referenced and dependent packages must exist in the package store.
        |
        |Parameters:
        |- participantId: The identifier of the participant vetting the packages.
        |- packages: The lf-package ids with validity boundaries to be vetted that will replace
        |  the previous vetted packages.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- force: Must be set when revoking the vetting of packagesIds.
        """
    )
    def propose(
        participant: ParticipantId,
        packages: Seq[VettedPackage],
        store: TopologyStoreId = TopologyStoreId.Authorized,
        mustFullyAuthorize: Boolean = false,
        synchronize: Option[NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        serial: Option[PositiveInt] = None,
        signedBy: Option[Fingerprint] = None,
        force: ForceFlags = ForceFlags.none,
        operation: TopologyChangeOp = TopologyChangeOp.Replace,
    ): Unit = {
      val nodeStatus = instance.health.status

      val command = TopologyAdminCommands.Write.Propose(
        baseRequest = BaseWriteRequest(
          clientVersion = Some(ReleaseVersion.current)
        ),
        mapping = VettedPackages.create(
          participantId = participant,
          packages = packages,
        ),
        signedBy = signedBy.toList,
        serial = serial,
        change = operation,
        mustFullyAuthorize = mustFullyAuthorize,
        store = store,
        forceChanges = force,
        waitToBecomeEffective = synchronize,
        serverVersion = nodeStatus.releaseVersion,
        protocolVersion = None,
      )

      runAdminCommand(command).discard
    }

    @Help.Summary("List vetted packages")
    @Help.Description(
      """Parameters:
        |- store: The optional topology store to query from.
        |- proposals: If true then proposals are shown, otherwise actual validated state.
        """
    )
    def list(
        store: Option[TopologyStoreId] = None,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterParticipant: String = "",
        filterSigningKey: String = "",
    ): Seq[ListVettedPackagesResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListVettedPackages(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
            clientVersion = Some(ReleaseVersion.current),
          ),
          filterParticipant,
        )
      )
    }
  }

  @Help.Summary("Inspect mediator synchronizer state")
  @Help.Group("Mediator Synchronizer State")
  object mediators extends Helpful {

    @Help.Summary("List mediator synchronizer topology state")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The optional target synchronizer.
        |- proposals: If true then proposals are shown, otherwise actual validated state.
        """
    )
    def list(
        synchronizerId: Option[SynchronizerId] = None,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterSynchronizer: String = "",
        filterSigningKey: String = "",
        group: Option[NonNegativeInt] = None,
    ): Seq[ListMediatorSynchronizerStateResult] = {
      def predicate(res: ListMediatorSynchronizerStateResult): Boolean =
        group.forall(_ == res.item.group)

      consoleEnvironment
        .run {
          adminCommand(
            TopologyAdminCommands.Read.ListMediatorSynchronizerState(
              BaseQuery(
                synchronizerId,
                proposals,
                timeQuery,
                operation,
                filterSigningKey,
                protocolVersion = None,
                clientVersion = Some(ReleaseVersion.current),
              ),
              filterSynchronizer,
            )
          )
        }
        .filter(predicate)
    }

    @Help.Summary("Propose changes to the mediator topology")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- group: The mediator group identifier.
        |- adds: The unique identifiers of the active mediators to add.
        |- removes: The unique identifiers of the mediators that should no longer be active
        |  mediators.
        |- observerAdds: The unique identifiers of the observer mediators to add.
        |- observerRemoves: The unique identifiers of the mediators that should no longer be
        |  observer mediators.
        |- updateThreshold: Optionally an updated value for the threshold of the mediator group.
        |- await: Optional timeout to wait for the proposal to be persisted in the specified
        |  topology store.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |"""
    )
    def propose_delta(
        synchronizerId: SynchronizerId,
        group: NonNegativeInt,
        adds: List[MediatorId] = Nil,
        removes: List[MediatorId] = Nil,
        observerAdds: List[MediatorId] = Nil,
        observerRemoves: List[MediatorId] = Nil,
        updateThreshold: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
    ): Unit = {

      MediatorGroupDeltaComputations
        .verifyProposalConsistency(adds, removes, observerAdds, observerRemoves, updateThreshold)
        .valueOr(err => throw new IllegalArgumentException(err))

      def queryStore(proposals: Boolean): Option[(PositiveInt, MediatorSynchronizerState)] =
        expectAtMostOneResult(
          list(
            Some(synchronizerId),
            group = Some(group),
            operation = Some(TopologyChangeOp.Replace),
            proposals = proposals,
          )
        ).map(result => (result.context.serial, result.item))

      val maybeSerialAndMediatorSynchronizerState = queryStore(proposals = false)

      MediatorGroupDeltaComputations
        .verifyProposalAgainstCurrentState(
          maybeSerialAndMediatorSynchronizerState.map(_._2),
          adds,
          removes,
          observerAdds,
          observerRemoves,
          updateThreshold,
        )
        .valueOr(err => consoleEnvironment.raiseError(err))

      val (serial, threshold, active, observers) = maybeSerialAndMediatorSynchronizerState match {
        case Some((currentSerial, mds)) =>
          (
            currentSerial.increment,
            mds.threshold,
            mds.active.forgetNE.concat(adds).diff(removes),
            mds.observers.concat(observerAdds).diff(observerRemoves),
          )
        case None =>
          (Right(PositiveInt.one), PositiveInt.one, adds, observerAdds)
      }

      propose(
        synchronizerId,
        updateThreshold.getOrElse(threshold),
        active,
        observers,
        group,
        store = None,
        synchronize = synchronize,
        mustFullyAuthorize = mustFullyAuthorize,
        signedBy = signedBy,
        serial = Some(
          serial.getOrElse(
            consoleEnvironment.raiseError("Mediator synchronizer state max serial reached")
          )
        ),
      ).discard
    }

    @Help.Summary("Replace the mediator topology")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- threshold: The minimum number of mediators that need to come to a consensus for a
        |  message to be sent to other members.
        |- active: The list of mediators that will take part in the mediator consensus in this
        |  mediator group.
        |- passive: The mediators that will receive all messages but will not participate in
        |  mediator consensus.
        |- group: The mediator group identifier.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        """
    )
    def propose(
        synchronizerId: SynchronizerId,
        threshold: PositiveInt,
        active: Seq[MediatorId],
        observers: Seq[MediatorId] = Seq.empty,
        group: NonNegativeInt,
        store: Option[TopologyStoreId] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        serial: Option[PositiveInt] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, MediatorSynchronizerState] = {
      val nodeStatus = instance.health.status
      val command = TopologyAdminCommands.Write.Propose(
        baseRequest = BaseWriteRequest(
          clientVersion = Some(ReleaseVersion.current)
        ),
        mapping = MediatorSynchronizerState
          .create(synchronizerId, group, threshold, active, observers),
        signedBy = signedBy.toList,
        serial = serial,
        change = TopologyChangeOp.Replace,
        mustFullyAuthorize = mustFullyAuthorize,
        forceChanges = ForceFlags.none,
        store = store.getOrElse(synchronizerId),
        waitToBecomeEffective = synchronize,
        serverVersion = nodeStatus.releaseVersion,
        protocolVersion = None,
      )

      runAdminCommand(command)
    }

    @Help.Summary("Propose to remove a mediator group")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- group: The mediator group identifier.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        """
    )
    def remove_group(
        synchronizerId: SynchronizerId,
        group: NonNegativeInt,
        store: Option[TopologyStoreId] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        mustFullyAuthorize: Boolean = false,
    ): SignedTopologyTransaction[TopologyChangeOp, MediatorSynchronizerState] = {

      val nodeStatus = instance.health.status

      val mediatorStateResult = list(synchronizerId = synchronizerId, group = Some(group))
        .maxByOption(_.context.serial)
        .getOrElse(throw new IllegalArgumentException(s"Unknown mediator group $group"))

      val command = TopologyAdminCommands.Write.Propose(
        baseRequest = BaseWriteRequest(
          clientVersion = Some(ReleaseVersion.current)
        ),
        mapping = mediatorStateResult.item,
        signedBy = Seq.empty,
        serial = Some(
          mediatorStateResult.context.serial.increment.getOrElse(
            consoleEnvironment.raiseError("Mediator synchronizer state max serial reached")
          )
        ),
        change = TopologyChangeOp.Remove,
        mustFullyAuthorize = mustFullyAuthorize,
        forceChanges = ForceFlags.none,
        store = store.getOrElse(synchronizerId),
        waitToBecomeEffective = synchronize,
        serverVersion = nodeStatus.releaseVersion,
      )

      runAdminCommand(command)
    }
  }

  @Help.Summary("Inspect sequencer synchronizer state")
  @Help.Group("Sequencer Synchronizer State")
  object sequencers extends Helpful {
    def list(
        store: Option[TopologyStoreId] = None,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterSynchronizer: String = "",
        filterSigningKey: String = "",
    ): Seq[ListSequencerSynchronizerStateResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListSequencerSynchronizerState(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
            clientVersion = Some(ReleaseVersion.current),
          ),
          filterSynchronizer,
        )
      )
    }

    @Help.Summary("Propose changes to the sequencer topology")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- active: The list of active sequencers.
        |- passive: Sequencers that receive messages but are not available for members to connect
        |  to.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        |- synchronize: Synchronization timeout to wait until the proposal has been observed on
        |  the synchronizer.
        """
    )
    def propose(
        synchronizerId: SynchronizerId,
        threshold: PositiveInt,
        active: Seq[SequencerId],
        passive: Seq[SequencerId] = Seq.empty,
        store: Option[TopologyStoreId] = None,
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        serial: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.unbounded
        ),
    ): SignedTopologyTransaction[TopologyChangeOp, SequencerSynchronizerState] = {
      val nodeStatus = instance.health.status

      consoleEnvironment.run {
        for {
          result <- adminCommand(
            TopologyAdminCommands.Write.Propose(
              baseRequest = BaseWriteRequest(
                clientVersion = Some(ReleaseVersion.current)
              ),
              mapping =
                SequencerSynchronizerState.create(synchronizerId, threshold, active, passive),
              signedBy = signedBy.toList,
              serial = serial,
              change = TopologyChangeOp.Replace,
              mustFullyAuthorize = mustFullyAuthorize,
              forceChanges = ForceFlags.none,
              store = store.getOrElse(synchronizerId),
              waitToBecomeEffective = synchronize,
              serverVersion = nodeStatus.releaseVersion,
              protocolVersion = None,
            )
          )
        } yield result
      }
    }
  }

  @Help.Summary("Manage synchronizer parameters state")
  @Help.Group("Synchronizer Parameters State")
  object synchronizer_parameters extends Helpful {
    @Help.Summary("List dynamic synchronizer parameters")
    def list(
        store: TopologyStoreId,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterSynchronizer: String = "",
        filterSigningKey: String = "",
    ): Seq[ListSynchronizerParametersStateResult] = consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Read.ListSynchronizerParametersState(
          BaseQuery(
            store,
            proposals,
            timeQuery,
            operation,
            filterSigningKey,
            protocolVersion = None,
          ),
          filterSynchronizer,
        )
      )
    }

    @Help.Summary("Latest dynamic synchronizer parameters")
    def latest(
        store: TopologyStoreId,
        filterSynchronizer: String = "",
        filterSigningKey: String = "",
    ): ConsoleDynamicSynchronizerParameters = consoleEnvironment.run {
      val commandResult = adminCommand(
        TopologyAdminCommands.Read.ListSynchronizerParametersState(
          BaseQuery(
            store,
            proposals = false,
            TimeQuery.HeadState,
            Some(TopologyChangeOp.Replace),
            filterSigningKey,
            protocolVersion = None,
          ),
          filterSynchronizer,
        )
      )
      commandResult
        .map(
          _.headOption
            .getOrElse(
              consoleEnvironment.raiseError("No latest dynamic synchronizer parameters found.")
            )
            .item
        )
        .map(ConsoleDynamicSynchronizerParameters(_))
    }

    @Help.Summary("Get the configured dynamic synchronizer parameters")
    def get_dynamic_synchronizer_parameters(
        synchronizerId: SynchronizerId
    ): ConsoleDynamicSynchronizerParameters =
      ConsoleDynamicSynchronizerParameters(
        expectExactlyOneResult(
          list(
            store = synchronizerId,
            proposals = false,
            timeQuery = TimeQuery.HeadState,
            operation = Some(TopologyChangeOp.Replace),
            filterSynchronizer = synchronizerId.filterString,
          )
        ).item
      )

    @Help.Summary("Propose changes to dynamic synchronizer parameters")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- parameters: The new dynamic synchronizer parameters to be used on the synchronizer.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
         |- protocolVersion: Optional protocol version override for parameter conversion.
         |  Leave as None for regular proposals. Set it during synchronizer bootstrap when
         |  protocol version resolution from node state is not yet available.
        |- force: Must be set to true when performing a dangerous operation, such as increasing
        |  the preparationTimeRecordTimeTolerance.
        """
    )
    def propose(
        synchronizerId: SynchronizerId,
        parameters: ConsoleDynamicSynchronizerParameters,
        store: Option[TopologyStoreId] = None,
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        serial: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        force: ForceFlags = ForceFlags.none,
        protocolVersion: Option[ProtocolVersion] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, SynchronizerParametersState] = { // TODO(#15815): Don't expose internal TopologyMapping and TopologyChangeOp classes

      val nodeStatus = instance.health.status

      val targetProtocolVersion =
        protocolVersion.getOrElse(resolveTargetProtocolVersion(synchronizerId))

      val parametersInternal =
        parameters
          .toInternal(targetProtocolVersion)
          .valueOr(err =>
            consoleEnvironment.raiseError(s"Cannot convert parameters to internal format: $err")
          )

      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          baseRequest = BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = SynchronizerParametersState(
            synchronizerId,
            parametersInternal,
          ),
          signedBy = signedBy.toList,
          serial = serial,
          mustFullyAuthorize = mustFullyAuthorize,
          store = store.getOrElse(synchronizerId),
          forceChanges = force,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
        )
      )
    }

    @Help.Summary("Propose an update to dynamic synchronizer parameters")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- update: Transforms the current dynamic synchronizer parameters into new ones
        |  to be used on the synchronizer.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
         |- protocolVersion: Optional protocol version override for parameter conversion.
         |  Leave as None for regular proposals. Set it during synchronizer bootstrap when
         |  protocol version resolution from node state is not yet available.
        |- force: Must be set to true when performing a dangerous operation, such as increasing
        |  the preparationTimeRecordTimeTolerance.
        """
    )
    def propose_update(
        synchronizerId: SynchronizerId,
        update: ConsoleDynamicSynchronizerParameters => ConsoleDynamicSynchronizerParameters,
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        force: ForceFlags = ForceFlags.none,
    ): Unit = {
      val synchronizerStore = synchronizerId
      val previousParameters = expectExactlyOneResult(
        list(
          filterSynchronizer = synchronizerId.filterString,
          store = synchronizerStore,
          operation = Some(TopologyChangeOp.Replace),
        )
      )
      val newParameters = update(ConsoleDynamicSynchronizerParameters(previousParameters.item))

      // Avoid topology manager ALREADY_EXISTS error by not submitting a no-op proposal.
      if (ConsoleDynamicSynchronizerParameters(previousParameters.item) != newParameters) {
        propose(
          synchronizerId,
          newParameters,
          Some(synchronizerStore),
          mustFullyAuthorize,
          signedBy,
          Some(
            previousParameters.context.serial.increment.getOrElse(
              consoleEnvironment.raiseError("SynchronizerParameters max serial reached")
            )
          ),
          synchronize,
          force,
        ).discard
      }
    }

    @Help.Summary(
      "Update the ledger time record time tolerance in the dynamic synchronizer parameters"
    )
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- newLedgerTimeRecordTimeTolerance: The new ledgerTimeRecordTimeTolerance value to apply
        |  to the synchronizer.
        """
    )
    def set_ledger_time_record_time_tolerance(
        synchronizerId: SynchronizerId,
        newLedgerTimeRecordTimeTolerance: config.NonNegativeFiniteDuration,
    ): Unit = setLedgerTimeRecordTimeTolerance(synchronizerId, newLedgerTimeRecordTimeTolerance)

    private def setLedgerTimeRecordTimeTolerance(
        synchronizerId: SynchronizerId,
        newLedgerTimeRecordTimeTolerance: config.NonNegativeFiniteDuration,
    ): Unit =
      TraceContext.withNewTraceContext("set_ledger_time_tolerence") { implicit tc =>
        logger.info(
          s"Immediately updating ledgerTimeRecordTimeTolerance to $newLedgerTimeRecordTimeTolerance..."
        )
        propose_update(
          synchronizerId,
          _.update(ledgerTimeRecordTimeTolerance = newLedgerTimeRecordTimeTolerance),
        )
      }

    @Help.Summary(
      "Update the preparation time record time tolerance in the dynamic synchronizer parameters"
    )
    @Help.Description(
      """If it would be insecure to perform the change immediately, the command will block and
        |wait until it is secure to perform the change.
        |The command will block for at most twice of ``newPreparationTimeRecordTimeTolerance``.
        |
        |The method will fail if ``mediatorDeduplicationTimeout`` is less than twice of
        |``newPreparationTimeRecordTimeTolerance``.
        |
        |Do not modify synchronizer parameters concurrently while running this command,
        |because the command may override concurrent changes.
        |
        |force: update ``newPreparationTimeRecordTimeTolerance`` immediately without blocking.
        |This is safe to do during synchronizer bootstrapping and in test environments, but should
        |not be done in operational production systems.
        """
    )
    def set_preparation_time_record_time_tolerance(
        synchronizerId: SynchronizerId,
        newPreparationTimeRecordTimeTolerance: config.NonNegativeFiniteDuration,
        force: Boolean = false,
    ): Unit =
      TraceContext.withNewTraceContext("set_prep_time_tolerance") { implicit tc =>
        if (!force) {
          securely_set_preparation_time_record_time_tolerance(
            synchronizerId,
            newPreparationTimeRecordTimeTolerance,
          )
        } else {
          logger.info(
            s"Immediately updating preparationTimeRecordTimeTolerance to $newPreparationTimeRecordTimeTolerance..."
          )
          propose_update(
            synchronizerId,
            _.update(preparationTimeRecordTimeTolerance = newPreparationTimeRecordTimeTolerance),
            force = ForceFlags(ForceFlag.PreparationTimeRecordTimeToleranceIncrease),
          )
        }
      }

    private def securely_set_preparation_time_record_time_tolerance(
        synchronizerId: SynchronizerId,
        newPreparationTimeRecordTimeTolerance: config.NonNegativeFiniteDuration,
    )(implicit traceContext: TraceContext): Unit = {

      // See i9028 for a detailed design.
      // https://docs.google.com/document/d/1tpPbzv2s6bjbekVGBn6X5VZuw0oOTHek5c30CBo4UkI/edit#bookmark=id.1dzc6dxxlpca
      // We wait until the antecedent of Lemma 2 Item 2 is falsified for all changes that violate the conclusion.
      // Note: This validation was originally designed for ledgerTimeRecordTimeTolerance. With the introduction of
      // preparationTimeRecordTimeTolerance, the validation was moved to it instead of ledgerTimeRecordTimeTolerance

      // Compute new parameters
      val oldSynchronizerParameters = get_dynamic_synchronizer_parameters(synchronizerId)
      val oldPreparationTimeRecordTimeTolerance =
        oldSynchronizerParameters.preparationTimeRecordTimeTolerance

      val minMediatorDeduplicationTimeout = newPreparationTimeRecordTimeTolerance * 2

      if (
        oldSynchronizerParameters.mediatorDeduplicationTimeout < minMediatorDeduplicationTimeout
      ) {
        val err: RpcError =
          TopologyManagerError.IncreaseOfPreparationTimeRecordTimeTolerance.PermanentlyInsecure(
            newPreparationTimeRecordTimeTolerance.toInternal,
            oldSynchronizerParameters.mediatorDeduplicationTimeout.toInternal,
          )
        val msg = CantonError.stringFromContext(err)
        consoleEnvironment.run(GenericCommandError(msg))
      }

      logger.info(
        s"Securely updating preparationTimeRecordTimeTolerance to $newPreparationTimeRecordTimeTolerance..."
      )

      // Poll until it is safe to increase preparationTimeRecordTimeTolerance
      def checkPreconditions()(implicit closeContext: CloseContext): Future[Unit] = {
        val startTs = consoleEnvironment.environment.clock.now

        // Doing a no-op update so that the resulting topology transaction gives us a meaningful lower bound on the sequencer clock
        logger.info(
          s"Do a no-op update of preparationTimeRecordTimeTolerance to $oldPreparationTimeRecordTimeTolerance..."
        )
        propose_update(
          synchronizerId,
          _.copy(preparationTimeRecordTimeTolerance = oldPreparationTimeRecordTimeTolerance),
        )

        logger.debug("Check for incompatible past synchronizer parameters...")

        val allTransactions = list(
          synchronizerId,
          // We can't specify a lower bound in range because that would be compared against validFrom.
          // (But we need to compare to validUntil).
          timeQuery = TimeQuery.Range(None, None),
        )

        // This serves as a lower bound of validFrom for the next topology transaction.
        val lastSequencerTs =
          allTransactions
            .map(_.context.validFrom)
            .maxOption
            .getOrElse(throw new NoSuchElementException("Missing synchronizer parameters!"))

        logger.debug(s"Last sequencer timestamp is $lastSequencerTs.")

        // Determine how long we need to wait until all incompatible synchronizerParameters have become
        // invalid for at least minMediatorDeduplicationTimeout.
        val waitDuration = allTransactions
          .filterNot(tx =>
            ConsoleDynamicSynchronizerParameters(tx.item)
              .compatibleWithNewPreparationTimeRecordTimeTolerance(
                newPreparationTimeRecordTimeTolerance
              )
          )
          .map { tx =>
            val elapsedForAtLeast = tx.context.validUntil match {
              case Some(validUntil) => Duration.between(validUntil, lastSequencerTs)
              case None => Duration.ZERO
            }
            minMediatorDeduplicationTimeout.asJava minus elapsedForAtLeast
          }
          .maxOption
          .getOrElse(Duration.ZERO)

        if (waitDuration > Duration.ZERO) {
          logger.info(
            show"Found incompatible past synchronizer parameters. Waiting for $waitDuration..."
          )

          val waitUntil = startTs
            .safeAdd(waitDuration)
            .valueOr(err => consoleEnvironment.raiseError(s"Cannot wait $waitDuration: $err"))

          // Use the clock instead of Threading.sleep to support sim clock based tests.
          val delayF = consoleEnvironment.environment.clock
            .scheduleAt(
              action = _ => (),
              taskName = s"${getClass.getName}: delay",
              timestamp = waitUntil,
            ) // avoid scheduleAfter, because that causes a race condition in integration tests
            .onShutdown(
              throw new IllegalStateException(
                "Update of preparationTimeRecordTimeTolerance interrupted (command aborted or console closed)."
              )
            )
          // Do not submit checkPreconditions() to the clock because it is blocking and would therefore block the clock.
          delayF.flatMap(_ => checkPreconditions())
        } else {
          Future.unit
        }
      }

      val commandScopeCloseable =
        FlagCloseable.withCloseContext(logger, consoleEnvironment.environmentTimeouts)
      val consoleEnvCloseHandle = consoleEnvironment.runOnOrAfterClose(new RunOnClosing {
        override def name: String = "cancel-scheduled-checks-for-set-prep-time-tolerance"
        override def done: Boolean = commandScopeCloseable.isClosing
        override def run()(implicit tc: TraceContext): Unit = commandScopeCloseable.close()
      })
      try {
        consoleEnvironment.commandTimeouts.unbounded.await(
          "Wait until preparationTimeRecordTimeTolerance can be increased."
        )(
          checkPreconditions()(commandScopeCloseable.closeContext)
        )
      } finally {
        consoleEnvCloseHandle.cancel().discard
        commandScopeCloseable.close()
      }

      // Now that past values of mediatorDeduplicationTimeout have been large enough,
      // we can change preparationTimeRecordTimeTolerance.
      logger.info(
        s"Now changing preparationTimeRecordTimeTolerance to $newPreparationTimeRecordTimeTolerance..."
      )
      propose_update(
        synchronizerId,
        _.copy(preparationTimeRecordTimeTolerance = newPreparationTimeRecordTimeTolerance),
        force = ForceFlags(ForceFlag.PreparationTimeRecordTimeToleranceIncrease),
      )
    }
  }

  @Help.Summary("Manage sequencing parameters state")
  @Help.Group("Sequencing Parameters State")
  object sequencing_parameters extends Helpful {
    @Help.Summary("List dynamic parameters")
    def list(
        store: TopologyStoreId,
        proposals: Boolean = false,
        timeQuery: TimeQuery = TimeQuery.HeadState,
        operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
        filterSynchronizer: String = "",
        filterSigningKey: String = "",
    ): Seq[ListSequencingParametersStateResult] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.ListSequencingParametersState(
            BaseQuery(
              store,
              proposals,
              timeQuery,
              operation,
              filterSigningKey,
              protocolVersion = None,
            ),
            filterSynchronizer,
          )
        )
      }

    @Help.Summary("Latest sequencing parameters")
    def latest(
        store: TopologyStoreId,
        filterSynchronizer: String = "",
        filterSigningKey: String = "",
    ): Option[SequencingParameters] =
      consoleEnvironment.run {
        val commandResult = adminCommand(
          TopologyAdminCommands.Read.ListSequencingParametersState(
            BaseQuery(
              store,
              proposals = false,
              TimeQuery.HeadState,
              Some(TopologyChangeOp.Replace),
              filterSigningKey,
              protocolVersion = None,
            ),
            filterSynchronizer,
          )
        )
        commandResult
          .map(
            _.headOption
              .map(_.item.payload)
              .map(SequencingParameters(_))
          )
      }

    @Help.Summary("Get the configured sequencing parameters")
    def get_sequencing_parameters(
        synchronizerId: SynchronizerId
    ): Option[SequencingParameters] =
      expectAtMostOneResult(
        list(
          store = synchronizerId,
          proposals = false,
          timeQuery = TimeQuery.HeadState,
          operation = Some(TopologyChangeOp.Replace),
          filterSynchronizer = synchronizerId.filterString,
        ).map(result => SequencingParameters(result.item.payload))
      )

    @Help.Summary("Propose changes to sequencing parameters")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- parameters: The new sequencing parameters to be used on the synchronizer.
        |- store:
        |  - "Authorized": The topology transaction will be stored in the node's authorized store
        |  and automatically propagated to connected synchronizers, if applicable.
        |  - "<synchronizer id>": The topology transaction will be directly submitted to the
        |  specified synchronizer without storing it locally first. This also means it will _not_
        |  be synchronized to other synchronizers automatically.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- serial: The expected serial this topology transaction should have. Serials must be
        |  contiguous and start at 1.
        |  This transaction will be rejected if another fully authorized transaction with the same
        |  serial already exists, or if there is a gap between this serial and the most recently
        |  used serial.
        |  If None, the serial will be automatically selected by the node.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
        |- force: Must be set to true when performing a dangerous operation, such as increasing
        |  the preparationTimeRecordTimeTolerance.
        """
    )
    def propose(
        synchronizerId: SynchronizerId,
        parameters: SequencingParameters,
        store: Option[TopologyStoreId] = None,
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        serial: Option[PositiveInt] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        force: ForceFlags = ForceFlags.none,
        protocolVersion: Option[ProtocolVersion] = None,
    ): SignedTopologyTransaction[TopologyChangeOp, SequencingParametersState] = { // TODO(#15815): Don't expose internal TopologyMapping and TopologyChangeOp classes

      val nodeStatus = instance.health.status

      val targetProtocolVersion =
        protocolVersion.getOrElse(resolveTargetProtocolVersion(synchronizerId))

      val parametersInternal =
        parameters
          .toInternal(targetProtocolVersion)
      runAdminCommand(
        TopologyAdminCommands.Write.Propose(
          baseRequest = BaseWriteRequest(
            clientVersion = Some(ReleaseVersion.current)
          ),
          mapping = SequencingParametersState(
            synchronizerId,
            parametersInternal,
          ),
          signedBy = signedBy.toList,
          serial = serial,
          mustFullyAuthorize = mustFullyAuthorize,
          store = store.getOrElse(synchronizerId),
          forceChanges = force,
          waitToBecomeEffective = synchronize,
          serverVersion = nodeStatus.releaseVersion,
        )
      )
    }

    @Help.Summary("Propose an update to sequencing parameters")
    @Help.Description(
      """Parameters:
        |- synchronizerId: The target synchronizer.
        |- update: Transforms the current sequencing parameters into new ones
        |  to be used on the synchronizer.
        |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
        |  the signature of this node must be sufficient to fully authorize the topology
        |  transaction. If this is not the case, the request fails.
        |  When set to false, the proposal retains the proposal status until enough signatures are
        |  accumulated to satisfy the mapping's authorization requirements.
        |- signedBy: The fingerprint of the key to be used to sign this proposal.
        |- synchronize: Synchronize timeout can be used to ensure that the state has been
        |  propagated into the node.
        |- force: Must be set to true when performing a dangerous operation, such as increasing
        |  the preparationTimeRecordTimeTolerance.
        """
    )
    def propose_update(
        synchronizerId: SynchronizerId,
        update: SequencingParameters => SequencingParameters,
        mustFullyAuthorize: Boolean = false,
        signedBy: Option[Fingerprint] = None,
        synchronize: Option[config.NonNegativeDuration] = Some(
          consoleEnvironment.commandTimeouts.bounded
        ),
        force: ForceFlags = ForceFlags.none,
    ): Unit = {
      val previousParameters =
        expectExactlyOneResult(
          list(
            store = synchronizerId,
            filterSynchronizer = synchronizerId.filterString,
            operation = Some(TopologyChangeOp.Replace),
          )
        )

      val newParameters =
        update(previousParameters.item)

      // Avoid topology manager ALREADY_EXISTS error by not submitting a no-op proposal.
      if (previousParameters.item != newParameters)
        propose(
          synchronizerId,
          newParameters,
          mustFullyAuthorize = mustFullyAuthorize,
          signedBy = signedBy,
          synchronize = synchronize,
          force = force,
        ).discard
    }
  }

  object lsu extends Helpful {

    @Help.Summary("Inspect synchronizer upgrade announcements")
    @Help.Group("Synchronizer Upgrade Announcement")
    object announcement extends Helpful {
      def list(
          store: Option[TopologyStoreId] = None,
          proposals: Boolean = false,
          timeQuery: TimeQuery = TimeQuery.HeadState,
          operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
          filterSynchronizer: String = "",
          filterSigningKey: String = "",
      ): Seq[ListLsuAnnouncementResult] = consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.ListLsuAnnouncement(
            BaseQuery(
              store,
              proposals,
              timeQuery,
              operation,
              filterSigningKey,
              protocolVersion = None,
              clientVersion = Some(ReleaseVersion.current),
            ),
            filterSynchronizer,
          )
        )
      }

      @Help.Summary("Propose the announcement of a synchronizer upgrade")
      @Help.Description(
        """Parameters:
          |- physicalSynchronizerId: The physical synchronizer id of the synchronizer on which the
          |  synchronizer migration will be announced.
          |- successorPhysicalSynchronizerId: The id of the physical synchronizer that succeeds the
          |  current physical synchronizer.
          |- upgradeTime: The time of the migration from the current synchronizer to its successor.
          |- store:
          |  - "Authorized": The topology transaction will be stored in the node's authorized store
          |  and automatically propagated to connected synchronizers, if applicable.
          |  - "<synchronizer id>": The topology transaction will be directly submitted to the
          |  specified synchronizer without storing it locally first. This also means it will _not_
          |  be synchronized to other synchronizers automatically.
          |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
          |  the signature of this node must be sufficient to fully authorize the topology
          |  transaction. If this is not the case, the request fails.
          |  When set to false, the proposal retains the proposal status until enough signatures are
          |  accumulated to satisfy the mapping's authorization requirements.
          |- signedBy: The fingerprint of the key to be used to sign this proposal.
          |- serial: The expected serial this topology transaction should have. Serials must be
          |  contiguous and start at 1.
          |  This transaction will be rejected if another fully authorized transaction with the same
          |  serial already exists, or if there is a gap between this serial and the most recently
          |  used serial.
          |  If None, the serial will be automatically selected by the node.
          |- synchronize: Synchronization timeout to wait until the proposal has been observed on
          |  the synchronizer.
          """
      )
      def propose(
          successorPhysicalSynchronizerId: PhysicalSynchronizerId,
          upgradeTime: CantonTimestamp,
          store: Option[TopologyStoreId] = None,
          mustFullyAuthorize: Boolean = false,
          signedBy: Option[Fingerprint] = None,
          serial: Option[PositiveInt] = None,
          synchronize: Option[config.NonNegativeDuration] = Some(
            consoleEnvironment.commandTimeouts.unbounded
          ),
      ): SignedTopologyTransaction[TopologyChangeOp, LsuAnnouncement] = {
        val mapping = LsuAnnouncement(
          successorPhysicalSynchronizerId.opaque,
          upgradeTime,
        )

        val nodeStatus = instance.health.status

        consoleEnvironment.run {
          for {
            result <- adminCommand(
              TopologyAdminCommands.Write.Propose(
                baseRequest = BaseWriteRequest(
                  clientVersion = Some(ReleaseVersion.current)
                ),
                mapping = mapping,
                signedBy = signedBy.toList,
                serial = serial,
                change = TopologyChangeOp.Replace,
                mustFullyAuthorize = mustFullyAuthorize,
                forceChanges = ForceFlags.none,
                store = store.getOrElse(successorPhysicalSynchronizerId.logical),
                waitToBecomeEffective = synchronize,
                serverVersion = nodeStatus.releaseVersion,
              )
            )
          } yield result
        }
      }

      @Help.Summary("Propose the revocation of a synchronizer upgrade announcement")
      @Help.Description(
        """Parameters:
          |- physicalSynchronizerId: The physical synchronizer id of the synchronizer on which the
          |  synchronizer upgrade announcement will be revoked.
          |- successorPhysicalSynchronizerId: The id of the physical synchronizer that was supposed
          |  to succeed the current physical synchronizer.
          |- upgradeTime: When will the upgrade happen.
          |- store:
          |  - "Authorized": The topology transaction will be stored in the node's authorized store
          |  and automatically propagated to connected synchronizers, if applicable.
          |  - "<synchronizer id>": The topology transaction will be directly submitted to the
          |  specified synchronizer without storing it locally first. This also means it will _not_
          |  be synchronized to other synchronizers automatically.
          |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
          |  the signature of this node must be sufficient to fully authorize the topology
          |  transaction. If this is not the case, the request fails.
          |  When set to false, the proposal retains the proposal status until enough signatures are
          |  accumulated to satisfy the mapping's authorization requirements.
          |- signedBy: The fingerprint of the key to be used to sign this proposal.
          |- serial: The expected serial this topology transaction should have. Serials must be
          |  contiguous and start at 1.
          |  This transaction will be rejected if another fully authorized transaction with the same
          |  serial already exists, or if there is a gap between this serial and the most recently
          |  used serial.
          |  If None, the serial will be automatically selected by the node.
          |- synchronize: Synchronization timeout to wait until the proposal has been observed on
          |  the synchronizer.
          """
      )
      def revoke(
          successorPhysicalSynchronizerId: PhysicalSynchronizerId,
          upgradeTime: CantonTimestamp,
          store: Option[TopologyStoreId] = None,
          mustFullyAuthorize: Boolean = false,
          signedBy: Option[Fingerprint] = None,
          serial: Option[PositiveInt] = None,
          synchronize: Option[config.NonNegativeDuration] = Some(
            consoleEnvironment.commandTimeouts.unbounded
          ),
      ): SignedTopologyTransaction[TopologyChangeOp, LsuAnnouncement] = {
        val mapping = LsuAnnouncement(
          successorPhysicalSynchronizerId.opaque,
          upgradeTime,
        )

        val nodeStatus = instance.health.status

        consoleEnvironment.run {
          adminCommand(
            TopologyAdminCommands.Write.Propose(
              baseRequest = BaseWriteRequest(
                clientVersion = Some(ReleaseVersion.current)
              ),
              mapping = mapping,
              signedBy = signedBy.toList,
              serial = serial,
              change = TopologyChangeOp.Remove,
              mustFullyAuthorize = mustFullyAuthorize,
              forceChanges = ForceFlags.none,
              store = store.getOrElse(successorPhysicalSynchronizerId.logical),
              waitToBecomeEffective = synchronize,
              serverVersion = nodeStatus.releaseVersion,
            )
          )
        }
      }
    }

    object sequencer_successors extends Helpful {
      @Help.Summary(
        "Propose the connection details of a sequencer on the successor synchronizer"
      )
      @Help.Description(
        """Parameters:
          |- sequencerId: The ID of the sequencer that will be reachable by the provided endpoints.
          |- endpoints: A list of URIs of the endpoints with which the sequencer is reachable on the
          |  successor synchronizer.
          |- successorSynchronizerId: The physical synchronizer id the sequencer will belong to.
          |- customTrustCertificates: A trust certificate in case the sequencer's TLS certificate is
          |  not signed via certificates trusted by the OS's default trusted certificates.
          |- store:
          |  - "Authorized": The topology transaction will be stored in the node's authorized store
          |  and automatically propagated to connected synchronizers, if applicable.
          |  - "<synchronizer id>": The topology transaction will be directly submitted to the
          |  specified synchronizer without storing it locally first. This also means it will _not_
          |  be synchronized to other synchronizers automatically.
          |- mustFullyAuthorize: When set to true, the proposal's previously received signatures and
          |  the signature of this node must be sufficient to fully authorize the topology
          |  transaction. If this is not the case, the request fails.
          |  When set to false, the proposal retains the proposal status until enough signatures are
          |  accumulated to satisfy the mapping's authorization requirements.
          |- signedBy: The fingerprint of the key to be used to sign this proposal.
          |- serial: The expected serial this topology transaction should have. Serials must be
          |  contiguous and start at 1.
          |  This transaction will be rejected if another fully authorized transaction with the same
          |  serial already exists, or if there is a gap between this serial and the most recently
          |  used serial.
          |  If None, the serial will be automatically selected by the node.
          |- operation: Whether to replace or remove the currently valid mapping.
          |- synchronize: Synchronization timeout to wait until the proposal has been observed on
          |  the synchronizer.
          """
      )
      def propose_successor(
          sequencerId: SequencerId,
          endpoints: NonEmpty[Set[URI]],
          successorSynchronizerId: PhysicalSynchronizerId,
          customTrustCertificates: Option[ByteString] = None,
          store: Option[TopologyStoreId] = None,
          mustFullyAuthorize: Boolean = false,
          signedBy: Option[Fingerprint] = None,
          serial: Option[PositiveInt] = None,
          operation: TopologyChangeOp = TopologyChangeOp.Replace,
          synchronize: Option[config.NonNegativeDuration] = Some(
            consoleEnvironment.commandTimeouts.unbounded
          ),
      ): SignedTopologyTransaction[TopologyChangeOp, LsuSequencerConnectionSuccessor] = {
        val nodeStatus = instance.health.status

        val validatedCustomTrustCertificates = customTrustCertificates
          .traverse(ValidatedPemCertificate.create)
          .valueOr(err =>
            consoleEnvironment.raiseError(s"Unable to build sequencer connection: $err")
          )

        consoleEnvironment.run {
          adminCommand(
            TopologyAdminCommands.Write.Propose(
              baseRequest = BaseWriteRequest(
                clientVersion = Some(ReleaseVersion.current)
              ),
              mapping = networking.Endpoint
                .fromUris(endpoints.toSeq)
                .map { case (validatedEndpoints, useTls) =>
                  LsuSequencerConnectionSuccessor(
                    sequencerId,
                    successorSynchronizerId.opaque,
                    GrpcConnection(
                      validatedEndpoints,
                      useTls,
                      validatedCustomTrustCertificates,
                    ),
                  )
                },
              signedBy = signedBy.toList,
              serial = serial,
              change = operation,
              mustFullyAuthorize = mustFullyAuthorize,
              forceChanges = ForceFlags.none,
              store = store.getOrElse(successorSynchronizerId.logical),
              waitToBecomeEffective = synchronize,
              serverVersion = nodeStatus.releaseVersion,
              protocolVersion = None,
            )
          )
        }
      }

      def list(
          store: Option[TopologyStoreId] = None,
          proposals: Boolean = false,
          timeQuery: TimeQuery = TimeQuery.HeadState,
          operation: Option[TopologyChangeOp] = Some(TopologyChangeOp.Replace),
          filterSequencerId: String = "",
          filterSigningKey: String = "",
          filterSuccessorPhysicalSynchronizerId: String = "",
      ): Seq[ListLsuSequencerConnectionSuccessorResult] = consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.ListLsuSequencerConnectionSuccessor(
            BaseQuery(
              store,
              proposals,
              timeQuery,
              operation,
              filterSigningKey,
              protocolVersion = None,
              clientVersion = Some(ReleaseVersion.current),
            ),
            filterSequencerId = filterSequencerId,
            filterSuccessorPhysicalSynchronizerId = filterSuccessorPhysicalSynchronizerId,
          )
        )
      }
    }
  }

  @Help.Summary("Inspect topology stores")
  @Help.Group("Topology stores")
  object stores extends Helpful {
    @Help.Summary("List available topology stores")
    def list(): Seq[TopologyStoreId] =
      consoleEnvironment.run {
        adminCommand(
          TopologyAdminCommands.Read.ListStores()
        )
      }

    @Help.Summary("Creates a temporary topology store")
    @Help.Description(
      """A temporary topology store is useful for orchestrating the synchronizer founding ceremony
        |or importing a topology snapshot for later inspection.
        |Temporary topology stores are not persisted and all transactions are kept in memory only,
        |which means restarting the node causes the loss of all transactions in that store.
        |Additionally, temporary topology stores are not connected to any synchronizer, so there
        |is no automatic propagation of topology transactions from the temporary store to
        |connected synchronizers.
        """
    )
    def create_temporary_topology_store(
        name: String,
        protocolVersion: ProtocolVersion,
    ): TopologyStoreId.Temporary =
      consoleEnvironment.run {
        adminCommand(TopologyAdminCommands.Write.CreateTemporaryStore(name, protocolVersion))
      }

    @Help.Summary(
      "This command drops a temporary topology store and all transactions contained in it"
    )
    @Help.Description(
      """Dropping a temporary topology store is not reversible and all topology transactions in
        |the store will be permanently dropped.
        |
        |It is not possible to delete the authorized store or any synchronizer store with this
        |command."""
    )
    def drop_temporary_topology_store(temporaryStoreId: TopologyStoreId.Temporary): Unit =
      consoleEnvironment.run {
        adminCommand(TopologyAdminCommands.Write.DropTemporaryStore(temporaryStoreId))
      }

  }

  private def expectAtMostOneResult[R](seq: Seq[R]): Option[R] = seq match {
    case Nil => None
    case res +: Nil => Some(res)
    case multipleResults =>
      throw new IllegalStateException(
        s"Found ${multipleResults.size} results, but expect at most one."
      )
  }

  private def expectExactlyOneResult[R](seq: Seq[R]): R = expectAtMostOneResult(seq).getOrElse(
    throw new IllegalStateException(s"Expected exactly one result, but found none")
  )
}
