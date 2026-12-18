// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveLong}
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.canton.tea.projection.ReservationCheck.{
  CheckAvailable,
  CheckAvailableWithCredit,
  Refusal,
  refusal,
}
import org.scalatest.wordspec.AnyWordSpec

class ReservationCheckTest extends AnyWordSpec with BaseTest {

  private def cost(value: Long) = NonNegativeLong.tryCreate(value)

  private def withCredit(credited: Long, maxOverdraft: Long) =
    CheckAvailableWithCredit(
      PositiveLong.tryCreate(credited),
      NonNegativeLong.tryCreate(maxOverdraft),
    )

  "refusal" when {
    "checking the available balance" should {
      "accept exactly the costs the balance minus reservations covers" in {
        refusal(CheckAvailable, balance = 100L, reserved = 40L, cost(60L)) shouldBe None
        refusal(CheckAvailable, balance = 100L, reserved = 40L, cost(61L)) shouldBe
          Some(Refusal(100L, 40L, cost(61L), Refusal.Insufficient))
        refusal(CheckAvailable, balance = -5L, reserved = 0L, cost(0L)) shouldBe
          Some(Refusal(-5L, 0L, cost(0L), Refusal.Insufficient))
      }
    }

    "counting a credit" should {
      "accept exactly the costs the available balance and the credit cover" in {
        refusal(withCredit(20L, 1000L), balance = 100L, reserved = 40L, cost(80L)) shouldBe None
        refusal(withCredit(20L, 1000L), balance = 100L, reserved = 40L, cost(81L)) shouldBe
          Some(
            Refusal(
              100L,
              40L,
              cost(81L),
              Refusal.InsufficientWithCredit(PositiveLong.tryCreate(20L)),
            )
          )
      }

      "refuse costs that take the available balance below the overdraft limit" in {
        refusal(withCredit(100L, 30L), balance = 0L, reserved = 0L, cost(30L)) shouldBe None
        refusal(withCredit(100L, 30L), balance = 0L, reserved = 0L, cost(31L)) shouldBe
          Some(
            Refusal(
              0L,
              0L,
              cost(31L),
              Refusal.OverdraftLimitExceeded(NonNegativeLong.tryCreate(30L)),
            )
          )
        refusal(withCredit(100L, 0L), balance = 10L, reserved = 0L, cost(11L)) shouldBe
          Some(Refusal(10L, 0L, cost(11L), Refusal.OverdraftLimitExceeded(NonNegativeLong.zero)))
      }

      "report a credit that doesn't cover the cost before the overdraft limit" in {
        refusal(withCredit(10L, 0L), balance = 0L, reserved = 0L, cost(20L)) shouldBe
          Some(
            Refusal(0L, 0L, cost(20L), Refusal.InsufficientWithCredit(PositiveLong.tryCreate(10L)))
          )
      }

      "not overflow" in {
        refusal(
          withCredit(Long.MaxValue, Long.MaxValue),
          balance = Long.MaxValue,
          reserved = 0L,
          cost(1L),
        ) shouldBe None
        refusal(
          withCredit(Long.MaxValue, 0L),
          balance = Long.MinValue,
          reserved = Long.MaxValue,
          cost(Long.MaxValue),
        ) shouldBe Some(
          Refusal(
            Long.MinValue,
            Long.MaxValue,
            cost(Long.MaxValue),
            Refusal.InsufficientWithCredit(PositiveLong.tryCreate(Long.MaxValue)),
          )
        )
      }
    }
  }

  "a refusal's error" should {
    // The available balance is 20.
    def refused(check: ReservationCheck.Checked) =
      refusal(check, balance = 30L, reserved = 10L, cost(50L)).value
    val alice = AccountId.tryCreate("alice")

    "describe a cost above the available balance" in {
      refused(CheckAvailable).toError(alice).cause shouldBe
        "Traffic cost 50 exceeds the available balance 20 of account 'alice' " +
        "(balance 30 minus 10 reserved)"
      refused(CheckAvailable).toEstimateError(alice).cause shouldBe
        "Estimated traffic cost 50 exceeds the available balance 20 of account 'alice' " +
        "(balance 30 minus 10 reserved)"
    }

    "describe a cost above the available balance and the credit" in {
      val check = withCredit(25L, maxOverdraft = 1000L)
      refused(check).toError(alice).cause shouldBe
        "Traffic cost 50 exceeds the available balance 20 of account 'alice' plus the 25 " +
        "traffic the submission credits to it (balance 30 minus 10 reserved)"
      refused(check).toEstimateError(alice).cause shouldBe
        "Estimated traffic cost 50 exceeds the available balance 20 of account 'alice' plus " +
        "the 25 traffic the submission credits to it (balance 30 minus 10 reserved)"
    }

    "describe a cost that takes the available balance below the overdraft limit" in {
      val check = withCredit(40L, maxOverdraft = 25L)
      val expected =
        "Traffic cost 50 would take the available balance 20 of account 'alice' to -30, " +
          "below the overdraft limit of -25 (balance 30 minus 10 reserved)"
      refused(check).toError(alice).cause shouldBe expected
      refused(check).toEstimateError(alice).cause shouldBe expected
    }
  }
}
