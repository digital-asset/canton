// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.console.commands

import cats.data.EitherT
import cats.syntax.either.*
import com.digitalasset.canton.admin.api.client.commands.{TopologyAdminCommands, VaultAdminCommands}
import com.digitalasset.canton.admin.api.client.data.ListKeyOwnersResult
import com.digitalasset.canton.checked
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.console.{
  AdminCommandRunner,
  ConsoleCommandResult,
  ConsoleEnvironment,
  FeatureFlagFilter,
  Help,
  Helpful,
  InstanceReference,
}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.crypto.admin.grpc.{BaseVaultRequest, PrivateKeyMetadata}
import com.digitalasset.canton.crypto.provider.jce.{JcePasswordBasedEncryption, JcePkcs8Encryption}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.serialization.DefaultDeserializationError
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.transaction.{
  SignedTopologyTransaction,
  TopologyChangeOp,
  TopologyMapping,
  TopologyTransaction,
}
import com.digitalasset.canton.topology.{ExternalParty, Member, MemberCode, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{BinaryFileUtil, MonadUtil}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.protobuf.ByteString

import java.time.Instant
import scala.concurrent.ExecutionContext

class SecretKeyAdministration(
    protected val instance: InstanceReference,
    runner: AdminCommandRunner,
    override protected val consoleEnvironment: ConsoleEnvironment,
    override protected val loggerFactory: NamedLoggerFactory,
) extends Helpful
    with FeatureFlagFilter
    with AutoDetectSynchronizerHelper {

  import runner.*

  private def regenerateKey(currentKey: PublicKey, name: String): PublicKey =
    currentKey match {
      case encKey: EncryptionPublicKey =>
        instance.keys.secret.generate_encryption_key(
          keySpec = Some(encKey.keySpec),
          name = name,
        )
      case signKey: SigningPublicKey =>
        instance.keys.secret.generate_signing_key(
          usage = signKey.usage,
          keySpec = Some(signKey.keySpec),
          name = name,
        )
      case unknown => consoleEnvironment.raiseError(s"Invalid public key type: $unknown")
    }

  @Help.Summary("List keys in private vault")
  @Help.Description(
    """Returns all public keys to the corresponding private keys in the key vault.
      |
      |Optional arguments can be used for filtering.
      """
  )
  def list(
      filterFingerprint: String = "",
      filterName: String = "",
      filterPurpose: Set[KeyPurpose] = Set.empty,
      filterUsage: Set[SigningKeyUsage] = Set.empty,
  ): Seq[PrivateKeyMetadata] =
    consoleEnvironment.run {
      adminCommand(
        VaultAdminCommands.ListMyKeys(
          baseRequest = BaseVaultRequest(
            clientVersion = ReleaseVersion.current
          ),
          filterFingerprint = filterFingerprint,
          filterName = filterName,
          filterPurpose = filterPurpose,
          filterUsage = filterUsage,
        )
      )
    }

  @Help.Summary("Generate new public/private key pair for signing and store it in the vault")
  @Help.Description(
    """Parameters:
      |- name: The optional name argument allows you to store an associated string for your
      |  convenience.
      |- usage: The usage specifies the intended use for the signing key that can be:
      |  - Namespace: for the root namespace key that defines a node's identity and signs
      |    topology requests.
      |  - SequencerAuthentication: for a signing key that authenticates members of the network
      |    towards a sequencer;
      |  - Protocol: for a signing key that deals with all the signing that happens as part of
      |    the protocol.
      |- keySpec: The keySpec can be used to select a key specification, e.g., which elliptic
      |  curve to use, and the default spec is used if left unspecified.
      """
  )
  def generate_signing_key(
      name: String = "",
      usage: Set[SigningKeyUsage],
      keySpec: Option[SigningKeySpec] = None,
  ): SigningPublicKey =
    NonEmpty.from(usage) match {
      case Some(usageNE) =>
        consoleEnvironment.run {
          adminCommand(
            VaultAdminCommands.GenerateSigningKey(
              baseRequest = BaseVaultRequest(
                clientVersion = ReleaseVersion.current
              ),
              name = name,
              usage = usageNE,
              keySpec = keySpec,
            )
          )
        }
      case None => consoleEnvironment.raiseError("no signing key usage specified")
    }

  @Help.Summary("Generate new public/private key pair for encryption and store it in the vault")
  @Help.Description(
    """Parameters:
      |- name: The optional name argument allows you to store an associated string for your
      |  convenience.
      |- keySpec: The keySpec can be used to select a key specification, e.g., which elliptic
      |  curve to use, and the default spec is used if left unspecified.
      """
  )
  def generate_encryption_key(
      name: String = "",
      keySpec: Option[EncryptionKeySpec] = None,
  ): EncryptionPublicKey =
    consoleEnvironment.run {
      adminCommand(VaultAdminCommands.GenerateEncryptionKey(name, keySpec))
    }

  @Help.Summary(
    "Register the specified KMS signing key in canton storing its public information in the vault"
  )
  @Help.Description(
    """Parameters:
      |- kmsKeyId: The id for the KMS signing key.
      |- usage: The usage specifies the intended use for the signing key that can be:
      |  - Namespace: for the root namespace key that defines a node's identity and signs
      |    topology requests.
      |  - SequencerAuthentication: for a signing key that authenticates members of the
      |    network towards a sequencer.
      |  - Protocol: for a signing key that deals with all the signing that happens as part of
      |    the protocol.
      |- name: The optional name argument allows you to store an associated string for your
      |  convenience.
      """
  )
  def register_kms_signing_key(
      kmsKeyId: String,
      usage: Set[SigningKeyUsage],
      name: String = "",
  ): SigningPublicKey =
    NonEmpty.from(usage) match {
      case Some(usageNE) =>
        consoleEnvironment.run {
          adminCommand(
            VaultAdminCommands.RegisterKmsSigningKey(
              baseRequest = BaseVaultRequest(
                clientVersion = ReleaseVersion.current
              ),
              kmsKeyId = kmsKeyId,
              usage = usageNE,
              name = name,
            )
          )
        }
      case None => consoleEnvironment.raiseError("no signing key usage specified")
    }

  @Help.Summary(
    "Register the specified KMS encryption key in canton storing its public information in the vault"
  )
  @Help.Description(
    """Parameters:
      |- kmsKeyId: The id for the KMS encryption key.
      |- name: The optional name argument allows you to store an associated string for your
      |  convenience.
      """
  )
  def register_kms_encryption_key(
      kmsKeyId: String,
      name: String = "",
  ): EncryptionPublicKey =
    consoleEnvironment.run {
      adminCommand(VaultAdminCommands.RegisterKmsEncryptionKey(kmsKeyId, name))
    }

  private def findPublicKey(
      fingerprint: String,
      topologyAdmin: TopologyAdministrationGroup,
      owner: Member,
      synchronizerId: SynchronizerId,
  ): PublicKey =
    findPublicKeys(topologyAdmin, owner, synchronizerId).find(
      _.fingerprint.unwrap == fingerprint
    ) match {
      case Some(key) => key
      case None => consoleEnvironment.raiseError(s"The key $fingerprint does not exist")
    }

  @Help.Summary("Rotate a given node's keypair with a new pre-generated KMS keypair")
  @Help.Description(
    """Rotates an existing encryption or signing key stored externally in a KMS with a
      |pre-generated key.
      |
      |NOTE: A namespace root signing key CANNOT be rotated by this command.
      |
      |Parameters:
      |- fingerprint: The fingerprint of the key we want to rotate.
      |- newKmsKeyId: The id of the new KMS key (e.g. Resource Name).
      |- name: An optional name for the new key.
      |- synchronizerId: Synchronizer on which to perform the rotation.  If omitted,
      |  this will attempt to auto-detect a single configured and connected synchronizer.
      """
  )
  def rotate_kms_node_key(
      fingerprint: String,
      newKmsKeyId: String,
      name: String = "",
      synchronizerId: Option[SynchronizerId] = None,
  ): PublicKey = {

    val owner = instance.id.member

    // We want to run the synchronizer auto-detection first, so we don't create
    // any new keys in the KMS if the auto-detection fails.
    val requiredSynchronizerId = synchronizerId.getOrElse(
      autodetectSynchronizer("rotate_kms_node_key")
    )

    val currentKey = findPublicKey(fingerprint, instance.topology, owner, requiredSynchronizerId)
    val newKey = currentKey match {
      case SigningPublicKey(_, _, _, usage, _) =>
        instance.keys.secret.register_kms_signing_key(newKmsKeyId, usage, name)
      case _: EncryptionPublicKey =>
        instance.keys.secret.register_kms_encryption_key(newKmsKeyId, name)
      case _ =>
        consoleEnvironment.raiseError("Unsupported key type")
    }

    // Rotate the key for the node in the topology management
    instance.topology.owner_to_key_mappings.rotate_key(
      owner,
      currentKey,
      newKey,
      synchronizerId = Some(requiredSynchronizerId),
    )
    newKey
  }

  @Help.Summary("Rotate a node's public/private key pair")
  @Help.Description(
    """Rotates an existing encryption or signing key.
      |
      |NOTE: A namespace root or intermediate signing key CANNOT be rotated by this command.
      |
      |Parameters:
      |- fingerprint: The fingerprint of the key we want to rotate.
      |- name: An optional name for the new key.
      |- synchronizerId: Synchronizer on which to perform the rotation.  If omitted,
      |  this will attempt to auto-detect a single configured and connected synchronizer.
      """
  )
  def rotate_node_key(
      fingerprint: String,
      name: String = "",
      synchronizerId: Option[SynchronizerId] = None,
  ): PublicKey = {
    val owner = instance.id.member

    // We want to run the synchronizer auto-detection first, so we don't create
    // any new keys in the KMS if the auto-detection fails.
    val requiredSynchronizerId = synchronizerId.getOrElse(
      autodetectSynchronizer("rotate_kms_node_key")
    )

    val currentKey = findPublicKey(fingerprint, instance.topology, owner, requiredSynchronizerId)

    val newName =
      if (name.isEmpty)
        generateNewNameForRotatedKey(fingerprint, consoleEnvironment.environment.clock)
      else name

    val newKey = regenerateKey(currentKey, newName)

    // Backup should be performed here if necessary

    // Rotate the key for the node in the topology management
    instance.topology.owner_to_key_mappings.rotate_key(
      owner,
      currentKey,
      newKey,
      synchronizerId = Some(requiredSynchronizerId),
    )
    newKey
  }

  @Help.Summary("Rotate the node's public/private key pairs")
  @Help.Description(
    """For a participant node it rotates the signing and encryption key pair.
      |
      |For a sequencer or mediator node it rotates the signing key pair as those nodes do not
      |have an encryption key pair.
      |
      |NOTE: Namespace root or intermediate signing keys are NOT rotated by this command.
      |
      |Parameters:
      |- synchronizerId: Synchronizer on which to perform the rotation.  If omitted,
      |  this will attempt to auto-detect a single configured and connected synchronizer.
      """
  )
  def rotate_node_keys(
      synchronizerId: Option[SynchronizerId] = None
  ): Unit = {

    val owner = instance.id.member

    // We want to run the synchronizer auto-detection first, so we don't create
    // any new keys in the KMS if the auto-detection fails.
    val requiredSynchronizerId = synchronizerId.getOrElse(
      autodetectSynchronizer("rotate_kms_node_key")
    )

    // Find the current keys
    val currentKeys = findPublicKeys(instance.topology, owner, requiredSynchronizerId)

    val replacements = currentKeys.map { currentKey =>
      val newKey =
        regenerateKey(
          currentKey,
          generateNewNameForRotatedKey(
            currentKey.fingerprint.unwrap,
            consoleEnvironment.environment.clock,
          ),
        )
      (currentKey, newKey)
    }

    // Perform a backup here if necessary

    replacements.foreach { case (currentKey, newKey) =>
      // Rotate the key for the node in the topology management
      instance.topology.owner_to_key_mappings.rotate_key(
        owner,
        currentKey,
        newKey,
        synchronizerId = Some(requiredSynchronizerId),
      )
    }
  }

  /** Helper to find public keys for topology shared between community and enterprise
    */
  private def findPublicKeys(
      topologyAdmin: TopologyAdministrationGroup,
      owner: Member,
      synchronizerId: SynchronizerId,
  ): Set[PublicKey] =
    topologyAdmin.owner_to_key_mappings
      .list(
        store = Some(synchronizerId),
        filterKeyOwnerUid = owner.filterString,
        filterKeyOwnerType = Some(owner.code),
      )
      .flatMap(_.item.keys)
      // Use a set to filter out duplicates across multiple topology stores
      .toSet

  /** Helper to name new keys generated during a rotation with a ...-rotated-<timestamp> tag to
    * better identify the new keys after a rotation
    */
  private def generateNewNameForRotatedKey(
      currentKeyId: String,
      clock: Clock,
  ): String = {
    val keyName = instance.keys.secret
      .list()
      .find(_.publicKey.fingerprint.unwrap == currentKeyId)
      .flatMap(_.name)

    val rotatedKeyRegExp = "(.*-rotated).*".r

    keyName.map(_.unwrap) match {
      case Some(rotatedKeyRegExp(currentName)) =>
        s"$currentName-${clock.now.show}"
      case Some(currentName) =>
        s"$currentName-rotated-${clock.now.show}"
      case None => ""
    }
  }

  @Help.Summary("Change the wrapper key for encrypted private keys store")
  @Help.Description(
    """Change the wrapper key (e.g. AWS KMS key) being used to encrypt the private keys in the
      |store.
      |
      |Parameters:
      |- newWrapperKeyId: The optional new wrapper key id to be used. If the wrapper key id is
      |  empty Canton will generate a new key based on the current configuration.
      """
  )
  def rotate_wrapper_key(
      newWrapperKeyId: String = ""
  ): Unit =
    consoleEnvironment.run {
      adminCommand(VaultAdminCommands.RotateWrapperKey(newWrapperKeyId))
    }

  @Help.Summary("Get the wrapper key id that is used for the encrypted private keys store")
  def get_wrapper_key_id(): String =
    consoleEnvironment.run {
      adminCommand(VaultAdminCommands.GetWrapperKeyId())
    }

  @Help.Summary("Upload (load and import) a key pair from file")
  @Help.Description(
    """Upload the previously downloaded key pair from a file.
      |
      |Parameters:
      |- filename: The name of the file holding the key pair.
      |- name: The (optional) descriptive name of the key pair.
      |- password: Optional password to decrypt an encrypted key pair.
      """
  )
  def upload_from(filename: String, name: Option[String], password: Option[String] = None): Unit = {
    val keyPair = BinaryFileUtil.tryReadByteStringFromFile(filename)
    upload(keyPair, name, password)
  }

  @Help.Summary("Upload a key pair")
  @Help.Description(
    """Upload the previously downloaded key pair.
      |
      |Parameters:
      |- pairBytes: The binary representation of a previously downloaded key pair.
      |- name: The (optional) descriptive name of the key pair.
      |- password: Optional password to decrypt an encrypted key pair.
      """
  )
  def upload(
      pairBytes: ByteString,
      name: Option[String],
      password: Option[String] = None,
  ): Unit =
    consoleEnvironment.run {
      adminCommand(
        VaultAdminCommands.ImportKeyPair(pairBytes, name, password)
      )
    }

  @Help.Summary("Download key pair")
  @Help.Description(
    """Download the key pair with the private and public key in its binary representation.
      |
      |The node must allow key download with
      |`canton.parameters.enable-key-download = yes`.
      |
      |Parameters:
      |- fingerprint: The identifier of the key pair to download.
      |- protocolVersion: The (optional) protocol version that defines the serialization of the
      |  key pair.
      |- password: Optional password to encrypt the exported key pair with.
      """
  )
  def download(
      fingerprint: Fingerprint,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
      password: Option[String] = None,
  ): ByteString =
    consoleEnvironment.run {
      adminCommand(
        VaultAdminCommands.ExportKeyPair(fingerprint, protocolVersion, password)
      )
    }

  @Help.Summary("Download key pair and save it to a file")
  @Help.Description(
    """Download the key pair with the private and public key in its binary representation and
      |store it in a file.
      |
      |The node must allow key download with
      |`canton.parameters.enable-key-download = yes`.
      |
      |Parameters:
      |- fingerprint: The identifier of the key pair to download.
      |- outputFile: The name of the file to store the key pair in.
      |- protocolVersion: The (optional) protocol version that defines the serialization of the
      |  key pair.
      |- password: Optional password to encrypt the exported key pair with.
      """
  )
  def download_to(
      fingerprint: Fingerprint,
      outputFile: String,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
      password: Option[String] = None,
  ): Unit =
    writeToFile(outputFile, download(fingerprint, protocolVersion, password))

  @Help.Summary(
    "Download the private key of a signing key pair as an encrypted PKCS#8 file content"
  )
  @Help.Description(
    """Download the private key of a signing key pair as an encrypted PKCS#8 PEM.
      |
      |The result is a standard file (PBES2 with PBKDF2-HMAC-SHA256 and AES-256-CBC)
      |that tools such as `openssl` read with the password, for example to keep the
      |key on a machine that has no Canton.
      |
      |The key is encrypted with the password when it leaves the node, and again, in
      |the format above, before this command returns it: it is never in clear text
      |on the wire or in the result.
      |
      |The node must allow key download with
      |`canton.parameters.enable-key-download = yes`.
      |
      |Parameters:
      |- fingerprint: The identifier of the signing key pair to download.
      |- password: The password to encrypt the key with, and to read the result.
      """
  )
  def download_signing_private_key_pkcs8_encrypted(
      fingerprint: Fingerprint,
      password: String,
  ): String = {
    val keyPair = for {
      encrypted <- PasswordBasedEncrypted
        .fromTrustedByteString(download(fingerprint, password = Some(password)))
        .leftMap(_.toString)
      keyPair <- JcePasswordBasedEncryption
        .decryptWithPassword(encrypted, password)(bytes =>
          CryptoKeyPair
            .fromTrustedByteString(bytes)
            .leftMap(err => DefaultDeserializationError(err.toString))
        )
        .leftMap(_.toString)
    } yield keyPair
    keyPair
      .leftMap(err => s"Can't read the downloaded key pair $fingerprint: $err")
      .flatMap {
        case signingKeyPair: SigningKeyPair =>
          signingKeyPair.privateKey.toProtoV30
            .leftMap(err => s"Can't serialize the private key $fingerprint: $err")
            .flatMap(proto =>
              JcePkcs8Encryption
                .encryptToPem(proto.privateKey.toByteArray, password)
                .leftMap(err => s"$fingerprint: $err")
            )
        case _ => Left(s"The key $fingerprint is not a signing key")
      }
      .valueOr(consoleEnvironment.raiseError)
  }

  @Help.Summary("Delete private key")
  def delete(fingerprint: Fingerprint, force: Boolean = false): Unit = {
    def deleteKey(): Unit =
      consoleEnvironment.run {
        adminCommand(
          VaultAdminCommands.DeleteKeyPair(fingerprint)
        )
      }

    if (force)
      deleteKey()
    else {
      println(
        s"Are you sure you want to delete the private key with fingerprint $fingerprint? yes/no"
      )
      println(s"This action is irreversible and can have undesired effects if done carelessly.")
      print("> ")
      val answer = Option(scala.io.StdIn.readLine())
      if (answer.exists(_.toLowerCase == "yes")) deleteKey()
    }
  }
}

/** Global keys operations (e.g., for external parties in tests)
  */
class GlobalSecretKeyAdministration(
    override protected val consoleEnvironment: ConsoleEnvironment,
    override protected val loggerFactory: NamedLoggerFactory,
) extends Helpful
    with FeatureFlagFilter {

  private implicit val ec: ExecutionContext = consoleEnvironment.environment.executionContext
  private implicit val tc: TraceContext = TraceContext.empty
  private implicit val ce: ConsoleEnvironment = consoleEnvironment

  @Help.Summary("Get the SigningPublicKey for a fingerprint")
  @Help.Description(
    """Get the SigningPublicKey for a fingerprint.
      |
      |Fails if the corresponding keys are not in the global crypto.
      |
      |Parameters:
      |- fingerprint: Fingerprint of the key to lookup.
      """
  )
  def get_signing_key(fingerprint: Fingerprint): SigningPublicKey =
    consoleEnvironment.run(
      ConsoleCommandResult.fromEitherTUS(
        consoleEnvironment.tryGlobalCrypto.cryptoPublicStore
          .signingKey(fingerprint)
          .toRight(s"Signing key not found for fingerprint $fingerprint")
      )
    )

  @Help.Summary("Sign the given hash on behalf of the external party")
  @Help.Description(
    """Sign the given hash on behalf of the external party with signingThreshold keys.
      |
      |Fails if the corresponding keys are not in the global crypto.
      |
      |Parameters:
      |- hash: Hash to be signed.
      |- party: Party who should sign.
      |- useAllKeys: If true, all signing keys will be used to sign instead of just
      |  signingThreshold many.
      """
  )
  def sign(hash: ByteString, party: ExternalParty, useAllKeys: Boolean = false): Seq[Signature] =
    consoleEnvironment.run(
      ConsoleCommandResult.fromEitherTUS(
        // Unbounded: test-only (the global crypto exists only in tests). One in-memory signature
        // per key, at most the party's signing keys; no IO.
        MonadUtil
          .parTraverseUnbounded(
            party.signingFingerprints
              .take(
                if (useAllKeys) party.signingFingerprints.size else party.signingThreshold.value
              )
          )(
            consoleEnvironment.tryGlobalCrypto.privateCrypto
              .signBytes(hash, _, SigningKeyUsage.ProtocolOnly)
          )
          .leftMap(_.toString)
      )
    )

  @Help.Summary("Sign the given hash on behalf of the external party")
  @Help.Description(
    """Sign the given hash on behalf of the external party.
      |
      |Fails if the corresponding keys are not in the global crypto.
      |
      |Parameters:
      |- hash: Hash to be signed.
      |- key: Fingerprint of the key that should sign.
      |- Usage: Usage of the key (e.g., Protocol or Namespace).
      """
  )
  def sign(
      hash: ByteString,
      key: Fingerprint,
      usage: NonEmpty[Set[SigningKeyUsage]],
  ): Signature = consoleEnvironment.run(
    ConsoleCommandResult.fromEitherTUS(
      consoleEnvironment.tryGlobalCrypto.privateCrypto
        .signBytes(hash, key, usage)
        .leftMap(_.toString)
    )
  )

  @Help.Summary("Sign the given topology transaction on behalf of the external party")
  @Help.Description(
    """Sign the given topology transaction on behalf of the external party.
      |
      |Fails if the corresponding keys are not in the global crypto.
      |
      |Parameters:
      |- tx: Transaction to be signed.
      |- party: Party who should sign.
      |- protocolVersion: Protocol version of the synchronizer.
      """
  )
  def sign[Op <: TopologyChangeOp, M <: TopologyMapping](
      tx: TopologyTransaction[Op, M],
      party: ExternalParty,
      protocolVersion: ProtocolVersion,
  ): SignedTopologyTransaction[Op, M] = {
    val signature: Signature = consoleEnvironment.run(
      ConsoleCommandResult.fromEitherTUS(
        consoleEnvironment.tryGlobalCrypto.privateCrypto
          .sign(tx.hash.hash, party.fingerprint, SigningKeyUsage.NamespaceOnly)
          .leftMap(_.toString)
      )
    )

    SignedTopologyTransaction
      .withSignature(
        tx,
        signature,
        isProposal = true,
        protocolVersion,
      )
  }

  object keys {
    object secret {
      @Help.Summary("Download key pair")
      @Help.Description("Can be deserialized as a CryptoKeyPair")
      def download(
          fingerprint: Fingerprint,
          protocolVersion: ProtocolVersion = ProtocolVersion.latest,
          password: Option[String] = None,
      ): ByteString = {
        val cmd =
          LocalSecretKeyAdministration.download(
            consoleEnvironment.tryGlobalCrypto,
            fingerprint,
            protocolVersion,
            password,
          )

        consoleEnvironment.run(ConsoleCommandResult.fromEitherTUS(cmd))
      }

      @Help.Summary("Store a key into the global store")
      def store(keys: Seq[PrivateKey]): Unit = {
        val extendedCryptoStore =
          consoleEnvironment.tryGlobalCrypto.cryptoPrivateStore.toExtended.getOrElse {
            consoleEnvironment.raiseError("The global crypto does not support importing keys")
          }

        // Unbounded: test-only (the global crypto exists only in tests). One in-memory map insert
        // per key; no IO.
        val cmd = MonadUtil
          .parTraverseUnbounded_(keys)(
            extendedCryptoStore.storePrivateKey(_, None)
          )
          .leftMap(_.toString)

        consoleEnvironment.run(ConsoleCommandResult.fromEitherTUS(cmd))
      }

      @Help.Summary("Generate a key")
      @Help.Description("Generate a key and store it into the global store")
      def generate_key(
          keySpec: SigningKeySpec =
            consoleEnvironment.tryGlobalCrypto.privateCrypto.signingSchemes.keySpecs.default,
          usage: NonEmpty[Set[SigningKeyUsage]],
          name: Option[KeyName] = None,
      ): SigningPublicKey = consoleEnvironment.run(
        ConsoleCommandResult.fromEitherTUS(
          consoleEnvironment.tryGlobalCrypto
            .generateSigningKey(keySpec, usage, name)
            .leftMap(_.toString)
        )
      )

      @Help.Summary("Generate keys")
      @Help.Description("Generate keys and store them into the global store")
      def generate_keys(
          count: PositiveInt,
          keySpec: SigningKeySpec =
            consoleEnvironment.tryGlobalCrypto.privateCrypto.signingSchemes.keySpecs.default,
          usage: NonEmpty[Set[SigningKeyUsage]],
          name: Option[KeyName] = None,
      ): NonEmpty[Seq[SigningPublicKey]] = {
        val keys = Seq.fill(count.value)(
          consoleEnvironment.run(
            ConsoleCommandResult.fromEitherTUS(
              consoleEnvironment.tryGlobalCrypto
                .generateSigningKey(keySpec, usage, name)
                .leftMap(_.toString)
            )
          )
        )

        NonEmptyUtil.fromUnsafe(checked(keys))
      }
    }
  }
}

class PublicKeyAdministration(
    runner: AdminCommandRunner,
    consoleEnvironment: ConsoleEnvironment,
) extends Helpful {

  import runner.*

  private def defaultLimit: PositiveInt =
    consoleEnvironment.environment.config.parameters.console.defaultLimit

  @Help.Summary("Upload public key")
  @Help.Description(
    """Import a public key and store it together with a name used to provide some
      |context to that key.
      """
  )
  def upload(keyBytes: ByteString, name: Option[String]): Fingerprint = consoleEnvironment.run {
    adminCommand(
      VaultAdminCommands.ImportPublicKey(keyBytes, name)
    )
  }

  @Help.Summary("Upload public key")
  @Help.Description(
    """Load a public key from a file and store it together with a name used to provide some
      |context to that key.
      """
  )
  def upload_from(filename: String, name: Option[String]): Fingerprint =
    BinaryFileUtil.readByteStringFromFile(filename).map(upload(_, name)).valueOr { err =>
      consoleEnvironment.raiseError(err)
    }

  @Help.Summary("Download public key")
  def download(
      fingerprint: Fingerprint,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
  ): ByteString = {
    val keys = list(fingerprint.unwrap)
    if (keys.sizeCompare(1) == 0) { // vector doesn't like matching on Nil
      val key = keys.headOption.getOrElse(
        consoleEnvironment.raiseError("should not happen: no head for seq with 1 element")
      )
      key.publicKey.toByteStringE(protocolVersion).valueOr(consoleEnvironment.raiseError)
    } else {
      if (keys.isEmpty) consoleEnvironment.raiseError(s"no key found for [$fingerprint]")
      else
        consoleEnvironment.raiseError(
          s"found multiple results for [$fingerprint]: ${keys.map(_.publicKey.fingerprint)}"
        )
    }
  }

  @Help.Summary("Download public key and save it to a file")
  def download_to(
      fingerprint: Fingerprint,
      outputFile: String,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
  ): Unit =
    BinaryFileUtil.writeByteStringToFile(
      outputFile,
      download(fingerprint, protocolVersion),
    )

  @Help.Summary("List public keys in registry")
  @Help.Description(
    """Returns all public keys that have been added to the key registry.
      |
      |Optional arguments can be used for filtering.
      """
  )
  def list(
      filterFingerprint: String = "",
      filterContext: String = "",
      filterPurpose: Set[KeyPurpose] = Set.empty,
      filterUsage: Set[SigningKeyUsage] = Set.empty,
  ): Seq[PublicKeyWithName] =
    consoleEnvironment.run {
      adminCommand(
        VaultAdminCommands.ListPublicKeys(
          baseRequest = BaseVaultRequest(
            clientVersion = ReleaseVersion.current
          ),
          filterFingerprint = filterFingerprint,
          filterName = filterContext,
          filterPurpose = filterPurpose,
          filterUsage = filterUsage,
        )
      )
    }

  @Help.Summary("List active owners with keys for given search arguments")
  @Help.Description(
    """This command allows deep inspection of the topology state. The response includes the
      |public keys.
      |
      |Optional filterKeyOwnerType type can be `ParticipantId.Code`, `MediatorId.Code`,
      |`SequencerId.Code`.
      """
  )
  def list_owners(
      filterKeyOwnerUid: String = "",
      filterKeyOwnerType: Option[MemberCode] = None,
      synchronizerIds: Set[SynchronizerId] = Set.empty,
      asOf: Option[Instant] = None,
      limit: PositiveInt = defaultLimit,
  ): Seq[ListKeyOwnersResult] = consoleEnvironment.run {
    adminCommand(
      TopologyAdminCommands.Aggregation
        .ListKeyOwners(
          synchronizerIds,
          filterKeyOwnerType,
          filterKeyOwnerUid,
          asOf,
          limit,
          clientVersion = ReleaseVersion.current,
        )
    )
  }

  @Help.Summary("List keys for given keyOwner")
  @Help.Description(
    """This command is a convenience wrapper for `list_key_owners`, taking an explicit keyOwner
      |as search argument. The response includes the public keys.
      """
  )
  def list_by_owner(
      keyOwner: Member,
      synchronizerIds: Set[SynchronizerId] = Set.empty,
      asOf: Option[Instant] = None,
      limit: PositiveInt = defaultLimit,
  ): Seq[ListKeyOwnersResult] =
    consoleEnvironment.run {
      adminCommand(
        TopologyAdminCommands.Aggregation.ListKeyOwners(
          synchronizerIds = synchronizerIds,
          filterKeyOwnerType = Some(keyOwner.code),
          filterKeyOwnerUid = keyOwner.uid.toProtoPrimitive,
          asOf,
          limit,
          clientVersion = ReleaseVersion.current,
        )
      )
    }
}

class KeyAdministrationGroup(
    instance: InstanceReference,
    runner: AdminCommandRunner,
    consoleEnvironment: ConsoleEnvironment,
    loggerFactory: NamedLoggerFactory,
) extends Helpful {

  private lazy val publicAdmin =
    new PublicKeyAdministration(runner, consoleEnvironment)
  private lazy val secretAdmin =
    new SecretKeyAdministration(instance, runner, consoleEnvironment, loggerFactory)

  @Help.Summary("Manage public keys")
  @Help.Group("Public keys")
  def public: PublicKeyAdministration = publicAdmin

  @Help.Summary("Manage secret keys")
  @Help.Group("Secret keys")
  def secret: SecretKeyAdministration = secretAdmin
}

class LocalSecretKeyAdministration(
    instance: InstanceReference,
    runner: AdminCommandRunner,
    consoleEnvironment: ConsoleEnvironment,
    crypto: => Crypto,
    enableKeyDownload: => Boolean,
    loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends SecretKeyAdministration(instance, runner, consoleEnvironment, loggerFactory) {

  @Help.Summary("Download key pair")
  override def download(
      fingerprint: Fingerprint,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
      password: Option[String] = None,
  ): ByteString = {
    if (!enableKeyDownload)
      consoleEnvironment.raiseError(
        "Export of private keys is only allowed when explicitly enabled with canton.parameters.enable-key-download"
      )
    TraceContext.withNewTraceContext("download_key_pair") { implicit traceContext =>
      val cmd =
        LocalSecretKeyAdministration.download(crypto, fingerprint, protocolVersion, password)

      consoleEnvironment.run(ConsoleCommandResult.fromEitherTUS(cmd)(consoleEnvironment))
    }
  }

  @Help.Summary("Download key pair and save it to a file")
  override def download_to(
      fingerprint: Fingerprint,
      outputFile: String,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
      password: Option[String] = None,
  ): Unit = writeToFile(outputFile, download(fingerprint, protocolVersion, password))
}

object LocalSecretKeyAdministration {
  def download(
      crypto: Crypto,
      fingerprint: Fingerprint,
      protocolVersion: ProtocolVersion = ProtocolVersion.latest,
      password: Option[String] = None,
  )(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, String, ByteString] =
    for {
      cryptoPrivateStore <- crypto.cryptoPrivateStore.toExtended
        .toRight(
          "The selected crypto provider does not support exporting of private keys."
        )
        .toEitherT[FutureUnlessShutdown]
      privateKey <- cryptoPrivateStore
        .exportPrivateKey(fingerprint)
        .leftMap(_.toString)
        .subflatMap(_.toRight(s"no private key found for [$fingerprint]"))
        .leftMap(err => s"Error retrieving private key [$fingerprint] $err")
      publicKey <- crypto.cryptoPublicStore
        .publicKey(fingerprint)
        .toRight(s"Error retrieving public key [$fingerprint]: no public key found")
      keyPair: CryptoKeyPair[PublicKey, PrivateKey] = (publicKey, privateKey) match {
        case (pub: SigningPublicKey, pkey: SigningPrivateKey) =>
          SigningKeyPair.create(pub, pkey)
        case (pub: EncryptionPublicKey, pkey: EncryptionPrivateKey) =>
          EncryptionKeyPair.create(pub, pkey)
        case _ => sys.error("public and private keys must have same purpose")
      }
      serializedKeyPair <- EitherT.fromEither[FutureUnlessShutdown](
        keyPair.toByteString(protocolVersion)
      )

      // Encrypt the keypair if a password is provided
      keyPairBytes = password match {
        case Some(password) =>
          crypto.pureCrypto
            .encryptWithPassword(serializedKeyPair, password)
            .fold(
              err => sys.error(s"Failed to encrypt key pair for export: $err"),
              _.toByteString(protocolVersion),
            )
        case None => serializedKeyPair
      }
    } yield keyPairBytes
}

class LocalKeyAdministrationGroup(
    instance: InstanceReference,
    runner: AdminCommandRunner,
    consoleEnvironment: ConsoleEnvironment,
    crypto: => Crypto,
    enableKeyDownload: => Boolean,
    loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends KeyAdministrationGroup(instance, runner, consoleEnvironment, loggerFactory) {

  private lazy val localSecretAdmin: LocalSecretKeyAdministration =
    new LocalSecretKeyAdministration(
      instance,
      runner,
      consoleEnvironment,
      crypto,
      enableKeyDownload,
      loggerFactory,
    )

  @Help.Summary("Manage secret keys")
  @Help.Group("Secret keys")
  override def secret: LocalSecretKeyAdministration = localSecretAdmin
}
