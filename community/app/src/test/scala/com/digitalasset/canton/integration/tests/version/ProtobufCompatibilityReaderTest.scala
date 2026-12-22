// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.version

import better.files.File
import com.digitalasset.canton.console.BufferedProcessLogger
import com.digitalasset.canton.integration.tests.ProtobufCompatibilityTest
import com.digitalasset.canton.integration.tests.ProtobufCompatibilityTest.{
  protobufImageFileName,
  runCommandWithLogger,
}
import com.digitalasset.canton.integration.util.S3Synchronization
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{Inside, LoneElement}

import scala.math.Ordered.orderingToOrdered

final class ProtobufCompatibilityReaderTest
    extends AnyWordSpec
    with Matchers
    with Inside
    with LoneElement
    with S3Synchronization {

  // when adding an exception, replace `:<LINE>:<COLUMN>:` with `:` in the error message. For example:
  //
  // original buf error messages:
  // my.proto:17:5:Field "3" with name "bar" on message "Foo" changed type from "bytes" to "string".
  //
  // modified message:
  // my.proto:Field "3" with name "bar" on message "Foo" changed type from "bytes" to "string".
  //         ^ notice the removed line and column numbers
  private val acceptedBreakingChangesByVersion: Map[(Int, Int), Seq[String]] = Map(
    (3, 7) -> Seq(
      // Added LF-Value(s)
      """com/digitalasset/daml/lf/value.proto:Previously present field "17" with name "uint256" on message "Value" was deleted.""",
      // Added `sequencer_connection_penalty_config` to `SequencerConnections` for sequencer connections penalty mechanism configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "7" with name "sequencer_connection_penalty_config" on message "SequencerConnections" was deleted.""",
      // Added new StaticSynchronizerParameters in v33
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "7" with name "v33" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "5" with name "v33" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Daml-LF archive backward compatibility is checked separately
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf1.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf2.proto" was deleted.""",
      // Fields added to the opaque, participant-internal ListKnownParties page token; older nodes simply ignore the new fields
      """daml/platform/v1/page_tokens.proto:Previously present field "2" with name "valid_at_event_seq_id" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "3" with name "version" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "4" with name "participant_id_checksum" on message "ListPartiesPageTokenPayload" was deleted.""",
      // Added `synchronizer_id` to allow streaming initialization of sequencers during onboarding or LSUs.
      """com/digitalasset/canton/sequencer/admin/v31/sequencer_administration_service.proto:Previously present field "4" with name "synchronizer_id" on message "OnboardingStateForSequencerV2" was deleted.""",
      // Added `min_stable_duration` field to `SequencerConnectionPoolDelays` for connection stability configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "5" with name "min_stable_duration" on message "SequencerConnectionPoolDelays" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "5" with name "observation_period_seconds" on message "IndividualThroughputCapConfig" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "6" with name "request_type" on message "IndividualThroughputCapConfig" was deleted.""",
      // Removal of pv=36
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "1" with name "success" on message "SnapshotResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present reserved range "[1]" on message "SnapshotResponse" is missing values: [1] were removed.""",
    ),
    (3, 8) -> Seq(
      // Removal of pv=36
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "1" with name "success" on message "SnapshotResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present reserved range "[1]" on message "SnapshotResponse" is missing values: [1] were removed.""",
    ),
  )

  // Transaction and Node are only used for internal profiling (snapshot.proto), not in production
  private val transactionProtoMovedToSnapshotChanges = Seq(
    """com/digitalasset/daml/lf/transaction.proto:File option "java_outer_classname" changed from "" to "TransactionOuterClass".""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.Exercise" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.Fetch" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.QueryByKey" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.Rollback" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "ThinContractInstance" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Transaction" was deleted from file.""",
  )

  // The 3.4 image does not contain these messages
  private def transactionProtoMovedToSnapshot(majorMinor: (Int, Int)): Seq[String] =
    if (majorMinor >= (3, 8)) Seq.empty
    else transactionProtoMovedToSnapshotChanges

  private def googleProtobufEnforceProtoLimitsBreakingChange(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 9)))
      breakingChangeEnforceProtoLimitsInGoogleProtobuf
    else Seq.empty

  private val breakingChangeEnforceProtoLimitsInGoogleProtobuf = Seq(
    """google/protobuf/descriptor.proto:Previously present field "9" with name "enforce_proto_limits" on message "FeatureSet" was deleted."""
  )

  private val reassignmentSubmissionTrackingChanges = Seq(
    // reassignment added to the SubmissionTrackingData oneof in 3.8; participant-local storage, older binaries cannot read reassignment entries
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "2" with name "reassignment" on message "SubmissionTrackingData" was deleted.""",
    // RejectionCause moved to a top-level message shared by transactions and reassignments; the wire format is unchanged
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Field "2" with name "rejection_cause" on message "TransactionSubmissionTrackingData" changed type from "com.digitalasset.canton.participant.protocol.v30.TransactionSubmissionTrackingData.RejectionCause" to "com.digitalasset.canton.participant.protocol.v30.RejectionCause".""",
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Field "2" with name "rejection_cause" on message "TransactionSubmissionTrackingData" changed type from "com.digitalasset.canton.participant.protocol.v30.RejectionCause" to "com.digitalasset.canton.participant.protocol.v30.TransactionSubmissionTrackingData.RejectionCause".""",
  )

  // Reassignment submission tracking data is added in 3.8
  private def reassignmentSubmissionTracking(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 8))) reassignmentSubmissionTrackingChanges
    else Seq.empty

  private val maxSequencingTimeTrackingChanges = Seq(
    // Versions before 3.9 do not know max_sequencing_time and ignore it; participant-local storage
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "5" with name "max_sequencing_time" on message "TransactionSubmissionTrackingData" was deleted."""
  )

  private def maxSequencingTimeTracking(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 8))) maxSequencingTimeTrackingChanges
    else Seq.empty

  "protobuf" should {
    S3Dump.getDumpBaseDirectoriesForVersion(applyVersionCap = true).foreach {
      case (dumpRef, version) =>
        s"be compatible with $version" in {
          val protoImageFile = dumpRef.localDownloadPath / protobufImageFileName
          val majorMinor = version.majorMinor

          File.temporaryFile(suffix = protobufImageFileName) { protoImageFileWithoutAlphaMessages =>
            ProtobufCompatibilityTest.removeAlphaProtoVersionMessagesFromImage(
              source = protoImageFile,
              target = protoImageFileWithoutAlphaMessages,
            )
            // run the compatibility test against the buf image that doesn't contain alpha messages
            val processLogger = new BufferedProcessLogger()
            val _ = runCommandWithLogger(
              processLogger,
              "scripts/ci/buf-checks.sh",
              protoImageFileWithoutAlphaMessages.toJava.getAbsolutePath,
            )
            val errorOutput =
              processLogger.outputLines().map(_.replaceAll(raw".proto:\d+:\d+:", ".proto:"))

            val acceptedBreakingChanges =
              acceptedBreakingChangesByVersion.getOrElse(majorMinor, Nil) ++
                googleProtobufEnforceProtoLimitsBreakingChange(majorMinor) ++
                transactionProtoMovedToSnapshot(majorMinor) ++
                reassignmentSubmissionTracking(majorMinor) ++
                maxSequencingTimeTracking(majorMinor)

            val unacceptableBreakages = errorOutput.filter(!acceptedBreakingChanges.contains(_))
            if (unacceptableBreakages.nonEmpty) {
              fail(
                s"""Detected a backwards breaking change in a protobuf file.
                   |Check with release owners whether this breaking change is acceptable or not.
                   |If it IS acceptable, add the entire line (removing the line number + column) to `acceptedBreaking` in this test.
                   |
                   |Breaking changes:
                   |${unacceptableBreakages.mkString("\n")}
                   |""".stripMargin
              )
            }

            val superfluousExceptions = acceptedBreakingChanges.filter(!errorOutput.contains(_))
            if (superfluousExceptions.nonEmpty) {
              fail(
                s"""Some exceptions in `acceptedBreakingChanges` are not valid anymore. Remove them from the list.
                   |
                   |${superfluousExceptions.mkString("\n")}""".stripMargin
              )
            }
          }
          succeed
        }
    }
  }
}
