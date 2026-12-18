// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.credit

import cats.syntax.either.*
import com.daml.ledger.api.v2.event.ExercisedEvent
import com.daml.ledger.api.v2.value.{Identifier, Value}
import com.daml.ledger.javaapi.data.{Identifier as JavaIdentifier, Value as JavaValue}
import com.digitalasset.canton.config.RequireTypes.PositiveLong
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.canton.tea.daml.java.canton.api.traffic.creditv1.{
  TrafficCreditReporter,
  TrafficCreditReporter_PublishCredit,
}
import com.digitalasset.canton.tea.v1.TransactionExercise
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.daml.lf.data.Ref

/** Which exercises credit traffic to which account, as top-up ingestion books them. */
object TrafficCreditRules {

  val subscriptionInterfaceId: JavaIdentifier = TrafficCreditReporter.INTERFACE_ID

  val interfaceId: Ref.Identifier = {
    val id = TrafficCreditReporter.INTERFACE_ID_WITH_PACKAGE_ID
    Ref.Identifier.assertFromString(s"${id.getPackageId}:${id.getModuleName}:${id.getEntityName}")
  }

  final case class Credit(account: AccountId, amount: PositiveLong)

  sealed trait Rejection extends Product with Serializable {
    def message: String
  }
  final case class UntrustedPaymaster(message: String) extends Rejection
  final case class InvalidCredit(message: String) extends Rejection

  /** An exercise of `TrafficCreditReporter_PublishCredit` on the credit interface, not decoded yet.
    */
  final case class CreditExercise private (argument: Option[Value], actingParties: Seq[String])

  object CreditExercise {

    /** Parses an exercise of a committed transaction, as delivered by the update stream. Returns
      * `None` if the exercise is not a credit exercise.
      */
    def fromExercisedEvent(event: ExercisedEvent): Option[CreditExercise] =
      create(event.interfaceId, event.choice, event.choiceArgument, event.actingParties)

    /** Parses an exercise of a transaction that has not been submitted yet. Returns `None` if the
      * exercise is not a credit exercise.
      */
    def fromTransactionExercise(exercise: TransactionExercise): Option[CreditExercise] =
      create(exercise.interfaceId, exercise.choice, exercise.choiceArgument, exercise.actingParties)

    private def create(
        interfaceId: Option[Identifier],
        choice: String,
        argument: Option[Value],
        actingParties: Seq[String],
    ): Option[CreditExercise] =
      Option.when(isCreditChoice(interfaceId, choice))(CreditExercise(argument, actingParties))
  }

  private def isCreditChoice(rawInterfaceId: Option[Identifier], choice: String): Boolean =
    rawInterfaceId.exists(id =>
      id.packageId == interfaceId.packageId &&
        id.moduleName == interfaceId.qualifiedName.module.toString &&
        id.entityName == interfaceId.qualifiedName.name.toString
    ) && choice == TrafficCreditReporter.CHOICE_TrafficCreditReporter_PublishCredit.name

  /** Decodes a credit exercise, checking that its sole acting party is one of `paymasters`. */
  def decode(exercise: CreditExercise, paymasters: Set[PartyId]): Either[Rejection, Credit] =
    for {
      argument <- exercise.argument.toRight(InvalidCredit("missing choice argument"))
      credit <- Either
        .catchNonFatal(
          TrafficCreditReporter_PublishCredit
            .valueDecoder()
            .decode(JavaValue.fromProto(Value.toJavaProto(argument)))
        )
        .leftMap(err => InvalidCredit(s"cannot decode: ${err.getMessage}"))
      paymaster <- exercise.actingParties match {
        case Seq(party) => Right(party)
        case parties =>
          Left(
            InvalidCredit(
              s"expected exactly one acting party, got ${parties.mkString(", ")}"
            )
          )
      }
      _ <- Either.cond(
        paymasters.exists(_.toProtoPrimitive == paymaster),
        (),
        UntrustedPaymaster(
          s"paymaster $paymaster is not one of the configured top-up paymasters"
        ),
      )
      _ <- Either.cond(
        credit.accountId.nonEmpty,
        (),
        InvalidCredit("account id must not be empty"),
      )
      account <- AccountId
        .create(credit.accountId)
        .leftMap(err => InvalidCredit(s"invalid account id: $err"))
      amount <- PositiveLong
        .create(credit.trafficAmount)
        .leftMap(_ =>
          InvalidCredit(s"traffic amount must be positive, got ${credit.trafficAmount}")
        )
    } yield Credit(account, amount)

  /** The traffic credited to an account, and the credit exercises that were not counted. */
  final case class Credited(amount: Option[PositiveLong], rejections: Seq[Rejection])

  /** The traffic that the credit exercises among `exercises` credit to `account`, capped to
    * `Long.MaxValue`.
    */
  def credited(
      exercises: Seq[TransactionExercise],
      paymasters: Set[PartyId],
      account: AccountId,
  ): Credited = {
    val (rejections, credits) =
      exercises
        .flatMap(CreditExercise.fromTransactionExercise)
        .map(decode(_, paymasters))
        .partitionMap(identity)

    val total = credits.collect { case Credit(`account`, amount) =>
      BigInt(amount.value)
    }.sum

    Credited(PositiveLong.create(total.min(Long.MaxValue).toLong).toOption, rejections)
  }
}
