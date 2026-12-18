// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.config

import cats.Eq
import cats.implicits.toTraverseOps
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.jwt.JwksUrl
import com.digitalasset.canton.config.CantonRequireTypes.String255
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{Confidential, ConfidentialConfigWriter}
import com.digitalasset.canton.crypto.ValidatedPemCertificate
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.participant.synchronizer.SynchronizerConnectionConfig
import com.digitalasset.canton.sequencing.{
  GrpcSequencerConnection,
  SequencerConnectionPenaltyConfig,
  SequencerConnectionPoolDelays,
  SequencerConnections,
  SubmissionRequestAmplification,
  SubscriptionLivenessLimits,
}
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.{Namespace, PartyId, UniqueIdentifier}
import com.digitalasset.canton.user.IdentityProviderId
import com.digitalasset.canton.util.BinaryFileUtil
import com.digitalasset.canton.{SequencerAlias, SynchronizerAlias}
import com.digitalasset.nonempty.NonEmpty
import pureconfig.error.CannotConvert

import java.io.File
import java.nio.file.Files

/** Declarative participant config
  *
  * @param checkSelfConsistency
  *   if set to true (default), then after every sync operation we'll check again if it really
  *   succeeded
  * @param fetchedDarDirectory
  *   temporary directory to store the dars to
  * @param dars
  *   which dars should be uploaded
  * @param parties
  *   which parties should be allocated
  * @param removeParties
  *   if true, then any "excess party" found on the node will be deleted
  * @param idps
  *   which identity providers should be allocated
  * @param removeIdps
  *   if true, any excess idp found on the node will be deleted
  * @param users
  *   which users should be allocated
  * @param removeUsers
  *   if true, then any "excess user" found on the node will be deleted
  * @param connections
  *   which connections should be configured
  * @param removeConnections
  *   if true, then any excess connection will be disabled
  * @param enableMultiSynchronizerTopologyFeatureFlag
  *   if true, then the participant will enable multi-synchronizers for all synchronizers it is
  *   connected to that run a protocol version lower than 37 (multi-synchronizer is enabled without
  *   the flag from protocol version 37)
  */
final case class DeclarativeParticipantConfig(
    checkSelfConsistency: Boolean = true,
    fetchedDarDirectory: File = Files.createTempDirectory("fetched-dars").toFile,
    dars: Seq[DeclarativeDarConfig] = Seq(),
    parties: Seq[DeclarativePartyConfig] = Seq(),
    removeParties: Boolean = false,
    idps: Seq[DeclarativeIdpConfig] = Seq(),
    removeIdps: Boolean = false,
    users: Seq[DeclarativeUserConfig] = Seq(),
    removeUsers: Boolean = false,
    connections: Seq[DeclarativeConnectionConfig] = Seq(),
    removeConnections: Boolean = false,
    // TODO(#37616): Remove when removing support for PV=36
    enableMultiSynchronizerTopologyFeatureFlag: Boolean = false,
)

/** Declarative dar definition
  *
  * @param location
  *   the path (or URL) to the dar or dar directory
  * @param requestHeaders
  *   optionally add additional request headers to download the dar
  * @param expectedMainPackage
  *   which package id should be expected as the main package
  */
final case class DeclarativeDarConfig(
    location: String,
    // Header values are marked confidential since they can contain authorization details.
    requestHeaders: Confidential.HttpRequestHeaders = Confidential.HttpRequestHeaders.empty,
    expectedMainPackage: Option[String] = None,
    synchronizers: Seq[String] = Seq.empty,
)

sealed trait ParticipantPermissionConfig {
  def toNative: ParticipantPermission
}
object ParticipantPermissionConfig {

  def fromInternal(permission: ParticipantPermission): ParticipantPermissionConfig =
    permission match {
      case ParticipantPermission.Submission => Submission
      case ParticipantPermission.Confirmation => Confirmation
      case ParticipantPermission.Observation => Observation
    }

  final object Submission extends ParticipantPermissionConfig {
    val toNative: ParticipantPermission = ParticipantPermission.Submission
  }
  final object Confirmation extends ParticipantPermissionConfig {
    val toNative: ParticipantPermission = ParticipantPermission.Confirmation
  }
  final object Observation extends ParticipantPermissionConfig {
    val toNative: ParticipantPermission = ParticipantPermission.Observation
  }
}

/** Declarative party definition
  *
  * @param id
  *   the id of the party (can be prefix only which will be extended with the participant-suffix)
  * @param synchronizers
  *   if not empty, the party will be added to the selected synchronizers only, refered to by alias
  * @param permission
  *   the permission of the hosting participant
  */
final case class DeclarativePartyConfig(
    party: String,
    synchronizers: Seq[String] = Seq.empty,
    permission: ParticipantPermissionConfig = ParticipantPermissionConfig.Submission,
)

/** Declarative user rights definition
  *
  * @param actAs
  *   the name of the parties the user can act as. parties must exist. if they don't contain a
  *   namespace, then the participants namespace will be used
  * @param readAs
  *   the name of the parties the user can read as.
  * @param readAsAnyParty
  *   if true then the user can read as any party
  * @param participantAdmin
  *   if true then the user can act as a participant admin
  * @param identityProviderAdmin
  *   if true, then the user can act as an identity provider admin
  */
final case class DeclarativeUserRightsConfig(
    actAs: Set[String] = Set(),
    readAs: Set[String] = Set(),
    executeAs: Set[String] = Set(),
    actAsAnyParty: Boolean = false,
    readAsAnyParty: Boolean = false,
    executeAsAnyParty: Boolean = false,
    participantAdmin: Boolean = false,
    identityProviderAdmin: Boolean = false,
)

/** Declarative Idp config
  */
final case class DeclarativeIdpConfig(
    identityProviderId: String,
    isDeactivated: Boolean = false,
    jwksUrl: String,
    issuer: String,
    audience: Option[String] = None,
) {
  // TODO(#25043) move to config validation
  def apiIdentityProviderId: IdentityProviderId.Id =
    IdentityProviderId.Id.assertFromString(identityProviderId)
  def apiJwksUrl: JwksUrl = JwksUrl.assertFromString(jwksUrl)

}

/** Declaratively control users
  *
  * @param user
  *   the user id
  * @param primaryParty
  *   the primary party that should be used for the user
  * @param isDeactivated
  *   if true then the user is deactivatedd
  * @param annotations
  *   a property bag of annotations that can be stored alongside the user
  * @param identityProviderId
  *   the idp of the given user
  * @param primaryPartyAuthentication
  *   if we allow Party JWT authentication for the user through the primary party
  * @param rights
  *   the rights granted to the party
  */
final case class DeclarativeUserConfig(
    user: String,
    primaryParty: Option[String] = None,
    isDeactivated: Boolean = false,
    annotations: Map[String, String] = Map.empty,
    identityProviderId: String = "",
    primaryPartyAuthentication: Boolean = false,
    rights: DeclarativeUserRightsConfig = DeclarativeUserRightsConfig(),
)(val resourceVersion: String = "") {

  /** map party names to namespace
    */
  def mapPartiesToNamespace(
      namespace: Namespace
  ): DeclarativeUserConfig = {
    def mapParty(party: String): String =
      if (party.contains(UniqueIdentifier.delimiter)) party
      else
        UniqueIdentifier.tryCreate(party, namespace).toProtoPrimitive
    copy(
      primaryParty = primaryParty.map(mapParty),
      rights = rights.copy(
        actAs = rights.actAs.map(mapParty),
        readAs = rights.readAs.map(mapParty),
        executeAs = rights.executeAs.map(mapParty),
      ),
    )(resourceVersion)
  }

  def referencedParties: Set[PartyId] =
    (rights.actAs ++ rights.readAs ++ rights.executeAs ++ primaryParty)
      .map(PartyId.tryFromProtoPrimitive)

  def removeParties(unknown: Set[PartyId]): DeclarativeUserConfig = {
    val unknownStrings = unknown.map(_.toProtoPrimitive)
    copy(
      primaryParty = primaryParty.filterNot(unknownStrings.contains),
      rights = rights.copy(
        actAs = rights.actAs.diff(unknownStrings),
        readAs = rights.readAs.diff(unknownStrings),
        executeAs = rights.executeAs.diff(unknownStrings),
      ),
    )(resourceVersion)
  }

  def needsUserChange(other: DeclarativeUserConfig): Boolean =
    primaryParty =!= other.primaryParty || isDeactivated =!= other.isDeactivated || annotations =!= other.annotations ||
      primaryPartyAuthentication =!= other.primaryPartyAuthentication

}

/** Declaratively define sequencer endpoints
  *
  * @param endpoints
  *   the list of endpoints for the given sequencer. all endpoints must be of the same sequencer
  *   (same-id)
  * @param transportSecurity
  *   if true then TLS will be used
  * @param customTrustCertificates
  *   if the TLS certificate used cannot be validated against the JVMs trust store, then a trust
  *   store can be provided
  */
final case class DeclarativeSequencerConnectionConfig(
    endpoints: NonEmpty[Set[Endpoint]],
    transportSecurity: Boolean = false,
    customTrustCertificates: Option[File] = None,
)(customTrustCertificatesFromNode: Option[ValidatedPemCertificate] = None) {
  def customTrustCertificatesAsByteString: Either[String, Option[ValidatedPemCertificate]] =
    for {
      bs <- customTrustCertificates
        .traverse(x => BinaryFileUtil.readByteStringFromFile(x.getPath))

      pem <- bs.traverse(ValidatedPemCertificate.create)
    } yield pem.orElse(customTrustCertificatesFromNode)

  def isEquivalent(other: DeclarativeSequencerConnectionConfig): Boolean =
    endpoints.forgetNE === other.endpoints.forgetNE && transportSecurity === other.transportSecurity && customTrustCertificatesAsByteString === other.customTrustCertificatesAsByteString

}

object DeclarativeSequencerConnectionConfig {
  def create(endpoint: Endpoint): DeclarativeSequencerConnectionConfig =
    DeclarativeSequencerConnectionConfig(endpoints = NonEmpty.mk(Set, endpoint))()
}

/** Declarative synchronizer connection configuration
  *
  * @param synchronizerAlias
  *   the alias to refer to this connection
  * @param connections
  *   the list of sequencers with endpoints
  * @param manualConnect
  *   if true then the connection should be manual and require explicitly operator action
  * @param priority
  *   sets the priority of the connection. if a transaction can be sent to several synchronizers, it
  *   will use the one with the highest priority
  * @param initializeFromTrustedSynchronizer
  *   if true then the participant assumes that the synchronizer trust certificate of the
  *   participant is already issued
  * @param trustThreshold
  *   from how many sequencers does the node have to receive a notification to trust that it was
  *   really observed
  */
final case class DeclarativeConnectionConfig(
    synchronizerAlias: String,
    connections: NonEmpty[Map[String, DeclarativeSequencerConnectionConfig]],
    manualConnect: Boolean = false,
    priority: Int = 0,
    initializeFromTrustedSynchronizer: Boolean = false,
    trustThreshold: PositiveInt = PositiveInt.one,
    livenessMargin: NonNegativeInt = NonNegativeInt.zero,
) {

  def isEquivalent(other: DeclarativeConnectionConfig): Boolean = {
    val areConnectionsEquivalent =
      connections.keySet.forgetNE === other.connections.keySet.forgetNE &&
        connections.forall { case (name, conn) =>
          other.connections.get(name).exists(_.isEquivalent(conn))
        }

    if (areConnectionsEquivalent)
      this.copy(connections = other.connections) === other
    else false
  }

  def toSynchronizerConnectionConfig: Either[String, SynchronizerConnectionConfig] = {
    val sequencerConnectionsE = SequencerConnections
      .many(
        connections = connections.map { case (alias, conn) =>
          GrpcSequencerConnection(
            endpoints = conn.endpoints,
            transportSecurity = conn.transportSecurity,
            sequencerAlias = SequencerAlias.tryCreate(alias),
            customTrustCertificates = conn.customTrustCertificatesAsByteString.toOption.flatten,
            sequencerId = None,
          )
        }.toSeq,
        sequencerTrustThreshold = trustThreshold,
        sequencerLivenessMargin = livenessMargin,
        submissionRequestAmplification = SubmissionRequestAmplification.NoAmplification,
        sequencerConnectionPoolDelays = SequencerConnectionPoolDelays.default,
        subscriptionLivenessLimits = SubscriptionLivenessLimits.default,
        sequencerConnectionPenaltyConfig = SequencerConnectionPenaltyConfig.default,
      )

    sequencerConnectionsE.map { sequencerConnections =>
      SynchronizerConnectionConfig(
        synchronizerAlias = SynchronizerAlias.tryCreate(synchronizerAlias),
        sequencerConnections = sequencerConnections,
        manualConnect = manualConnect,
        priority = priority,
        initializeFromTrustedSynchronizer = initializeFromTrustedSynchronizer,
      )
    }
  }
}

object DeclarativeConnectionConfig {

  implicit val eqDeclarativeConnectionConfig: Eq[DeclarativeConnectionConfig] =
    Eq.fromUniversalEquals

  def tryCreate(
      alias: String,
      independentEndpoints: Map[String, Endpoint],
  ): DeclarativeConnectionConfig =
    DeclarativeConnectionConfig(
      synchronizerAlias = alias,
      connections = NonEmpty
        .from(
          independentEndpoints.map { case (name, endpoint) =>
            name -> DeclarativeSequencerConnectionConfig.create(endpoint)
          }
        )
        .getOrElse(throw new IllegalArgumentException("Empty connections")),
    )
}

object DeclarativeParticipantConfig {

  object Readers {
    import com.digitalasset.nonempty.NonEmptyUtil.instances.*
    import pureconfig.ConfigReader
    import pureconfig.generic.semiauto.*
    // import canton config to include the implicit that prevents unknown keys

    implicit val synchronizerAliasReader: ConfigReader[SynchronizerAlias] =
      ConfigReader[String255].map(SynchronizerAlias(_))

    implicit val declarativeParticipantConfigReader: ConfigReader[DeclarativeParticipantConfig] = {
      implicit val darConfigReader: ConfigReader[DeclarativeDarConfig] =
        deriveReader[DeclarativeDarConfig]

      implicit val permissionReader: ConfigReader[ParticipantPermissionConfig] = {
        implicit val submissionReader: ConfigReader[ParticipantPermissionConfig.Submission.type] =
          deriveReader[ParticipantPermissionConfig.Submission.type]
        implicit val confirmationReader
            : ConfigReader[ParticipantPermissionConfig.Confirmation.type] =
          deriveReader[ParticipantPermissionConfig.Confirmation.type]
        implicit val observerationReader
            : ConfigReader[ParticipantPermissionConfig.Observation.type] =
          deriveReader[ParticipantPermissionConfig.Observation.type]
        deriveReader[ParticipantPermissionConfig]
      }

      implicit val partyConfigReader: ConfigReader[DeclarativePartyConfig] =
        deriveReader[DeclarativePartyConfig]
      implicit val rightsConfigReader: ConfigReader[DeclarativeUserRightsConfig] =
        deriveReader[DeclarativeUserRightsConfig]
      implicit val userConfigReader: ConfigReader[DeclarativeUserConfig] =
        deriveReader[DeclarativeUserConfig]
      implicit val endpointReader: ConfigReader[Endpoint] = deriveReader[Endpoint]
      implicit val sequencerConnectionConfigReader
          : ConfigReader[DeclarativeSequencerConnectionConfig] =
        deriveReader[DeclarativeSequencerConnectionConfig].emap { parsed =>
          parsed.customTrustCertificatesAsByteString
            .leftMap(err => CannotConvert(parsed.customTrustCertificates.toString, "bytes", err))
            .map(_ => parsed)
        }
      implicit val idpConfigReader: ConfigReader[DeclarativeIdpConfig] =
        deriveReader[DeclarativeIdpConfig]
      implicit val connectionConfigReader: ConfigReader[DeclarativeConnectionConfig] =
        deriveReader[DeclarativeConnectionConfig]
      deriveReader[DeclarativeParticipantConfig]
    }

  }

  class ConfigWriters(confidential: Boolean) {
    import com.digitalasset.nonempty.NonEmptyUtil.instances.*
    import pureconfig.ConfigWriter
    import pureconfig.generic.semiauto.*

    val confidentialWriter = new ConfidentialConfigWriter(confidential)

    implicit def confidentialValueWriter[A: ConfigWriter]: ConfigWriter[Confidential[A]] =
      confidentialWriter.confidentialValueWriter[A]

    implicit val synchronizerAliasReader: ConfigWriter[SynchronizerAlias] =
      ConfigWriter.toString(_.unwrap)

    implicit val declarativeParticipantConfigWriter: ConfigWriter[DeclarativeParticipantConfig] = {
      implicit val darConfigWriter: ConfigWriter[DeclarativeDarConfig] = {
        implicit val httpRequestHeadersWriter: ConfigWriter[Confidential.HttpRequestHeaders] =
          confidentialWriter.httpRequestHeadersWriter
        deriveWriter[DeclarativeDarConfig]
      }

      implicit val permissionWriter: ConfigWriter[ParticipantPermissionConfig] = {
        implicit val submissionWriter: ConfigWriter[ParticipantPermissionConfig.Submission.type] =
          deriveWriter[ParticipantPermissionConfig.Submission.type]
        implicit val confirmationWriter
            : ConfigWriter[ParticipantPermissionConfig.Confirmation.type] =
          deriveWriter[ParticipantPermissionConfig.Confirmation.type]
        implicit val observerationWriter
            : ConfigWriter[ParticipantPermissionConfig.Observation.type] =
          deriveWriter[ParticipantPermissionConfig.Observation.type]
        deriveWriter[ParticipantPermissionConfig]
      }

      implicit val partyConfigWriter: ConfigWriter[DeclarativePartyConfig] =
        deriveWriter[DeclarativePartyConfig]
      implicit val rightsConfigWriter: ConfigWriter[DeclarativeUserRightsConfig] =
        deriveWriter[DeclarativeUserRightsConfig]
      implicit val userConfigWriter: ConfigWriter[DeclarativeUserConfig] =
        deriveWriter[DeclarativeUserConfig]
      implicit val endpointReader: ConfigWriter[Endpoint] = deriveWriter[Endpoint]
      implicit val sequencerConnectionConfigWriter
          : ConfigWriter[DeclarativeSequencerConnectionConfig] =
        deriveWriter[DeclarativeSequencerConnectionConfig]

      implicit val idpConfigWriter: ConfigWriter[DeclarativeIdpConfig] =
        deriveWriter[DeclarativeIdpConfig]
      implicit val connectionConfigWriter: ConfigWriter[DeclarativeConnectionConfig] =
        deriveWriter[DeclarativeConnectionConfig]
      deriveWriter[DeclarativeParticipantConfig]
    }

  }

}
