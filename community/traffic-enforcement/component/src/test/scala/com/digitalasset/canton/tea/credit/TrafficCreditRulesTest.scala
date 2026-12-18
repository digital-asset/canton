// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.credit

import com.daml.ledger.api.v2.value.{Identifier, Record, Value}
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.PositiveLong
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.canton.tea.credit.TrafficCreditRules.{
  Credited,
  InvalidCredit,
  UntrustedPaymaster,
}
import com.digitalasset.canton.tea.daml.java.canton.api.traffic.creditv1.{
  Metadata,
  TrafficCreditReporter,
  TrafficCreditReporter_PublishCredit,
}
import com.digitalasset.canton.tea.v1.TransactionExercise
import com.digitalasset.canton.topology.PartyId
import org.scalatest.wordspec.AnyWordSpec

import scala.jdk.CollectionConverters.*

class TrafficCreditRulesTest extends AnyWordSpec with BaseTest {

  private val paymaster = PartyId.tryFromProtoPrimitive("paymaster::default")
  private val intruder = PartyId.tryFromProtoPrimitive("intruder::default")
  private val alice = AccountId.tryCreate("alice")
  private val choice = TrafficCreditReporter.CHOICE_TrafficCreditReporter_PublishCredit.name

  private def publishCredit(account: String, amount: Long): TrafficCreditReporter_PublishCredit =
    new TrafficCreditReporter_PublishCredit(
      account,
      amount,
      paymaster.toProtoPrimitive,
      Seq.empty[String].asJava,
      new Metadata(Map.empty[String, String].asJava),
    )

  private val protoInterfaceId = Identifier(
    TrafficCreditRules.interfaceId.packageId,
    TrafficCreditRules.interfaceId.qualifiedName.module.dottedName,
    TrafficCreditRules.interfaceId.qualifiedName.name.dottedName,
  )

  private def argument(account: String, amount: Long): Record =
    Record.fromJavaProto(publishCredit(account, amount).toValue.toProtoRecord)

  private def exercise(argument: Record, actingParties: Seq[PartyId]): TransactionExercise =
    TransactionExercise(
      interfaceId = Some(protoInterfaceId),
      choice = choice,
      choiceArgument = Some(Value(Value.Sum.Record(argument))),
      actingParties = actingParties.map(_.toProtoPrimitive),
    )

  private def credit(
      account: String = "alice",
      amount: Long = 1000L,
      actingParties: Seq[PartyId] = Seq(paymaster),
  ): TransactionExercise =
    exercise(argument(account, amount), actingParties)

  private def credited(exercises: TransactionExercise*): Credited =
    TrafficCreditRules.credited(exercises, Set(paymaster), alice)

  "credited" should {
    "sum the credits to the account" in {
      credited(
        credit(amount = 1L),
        credit(account = "bob", amount = 2L),
        credit(amount = 3L),
      ) shouldBe Credited(Some(PositiveLong.tryCreate(4L)), Seq.empty)
    }

    "cap to Long.MaxValue" in {
      credited(credit(amount = Long.MaxValue), credit(amount = 1L)).amount.value shouldBe
        PositiveLong.MaxValue
    }

    "ignore exercises that are not credits" in {
      forEvery(
        Seq(
          credit().copy(interfaceId = Some(protoInterfaceId.copy(packageId = "b" * 64))),
          credit().copy(interfaceId = None),
          credit().copy(choice = "Archive"),
        )
      )(exercise => credited(exercise) shouldBe Credited(None, Seq.empty))
    }

    "reject credits by untrusted or several paymasters" in {
      credited(
        credit(actingParties = Seq(intruder)),
        credit(actingParties = Seq(paymaster, intruder)),
      ) shouldBe Credited(
        None,
        Seq(
          UntrustedPaymaster(
            "paymaster intruder::default is not one of the configured top-up paymasters"
          ),
          InvalidCredit(
            "expected exactly one acting party, got paymaster::default, intruder::default"
          ),
        ),
      )
    }

    "reject malformed credits" in {
      val rejections = credited(
        credit().copy(choiceArgument = None),
        credit().copy(choiceArgument = Some(Value.defaultInstance)),
      ).rejections
      inside(rejections) { case Seq(missing, undecodable) =>
        missing shouldBe InvalidCredit("missing choice argument")
        undecodable.message should startWith("cannot decode")
      }
    }

    "decode verbose and non-verbose arguments alike" in {
      val nonVerbose = argument("alice", 1000L)
      val verbose = nonVerbose.copy(
        recordId = Some(protoInterfaceId.copy(entityName = choice)),
        fields = nonVerbose.fields
          .zip(Seq("accountId", "trafficAmount", "purchaser", "observers", "metadata"))
          .map { case (field, label) => field.copy(label = label) },
      )

      forEvery(Seq(verbose, nonVerbose)) { argument =>
        credited(exercise(argument, Seq(paymaster))).amount.value shouldBe
          PositiveLong.tryCreate(1000L)
      }
    }
  }
}
