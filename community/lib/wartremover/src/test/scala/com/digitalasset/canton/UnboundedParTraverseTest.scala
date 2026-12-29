// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates.
// Proprietary code. All rights reserved.

package com.digitalasset.canton

import cats.data.{EitherT, OptionT}
import cats.instances.future.catsStdInstancesForFuture
import cats.syntax.either.*
import cats.syntax.parallel.*
import cats.{Monad, Parallel}
import com.digitalasset.canton.UnboundedParTraverseTest.{WannabeFuture, e, et}
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.wartremover.test.WartTestTraverser

import scala.concurrent.{ExecutionContext, Future}

class UnboundedParTraverseTest extends AnyWordSpec with Matchers {

  private def assertIsError(
      result: WartTestTraverser.Result,
      methodName: String,
      count: Int,
  ): Assertion = {
    result.errors.length shouldBe count
    result.errors.foreach(_ should include(UnboundedParTraverse.errorMessageFor(methodName)))
    succeed
  }

  "UnboundedParTraverse" should {
    implicit def ec: ExecutionContext = ExecutionContext.parasitic
    // Wart tests cannot depend on Canton's FutureInstances, so use a trivial Parallel instance
    implicit val parallelFuture: Parallel[Future] =
      Parallel.identity[Future](implicitly[Monad[Future]])

    "detect parTraverse with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(x => Future.successful(x))
        Parallel.parTraverse(Seq.empty[Int])(x => Future.successful(x))
      }
      assertIsError(result, "parTraverse", 2)
    }

    "detect parTraverse_ with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse_(x => Future.successful(x))
        Parallel.parTraverse_(Seq.empty[Int])(x => Future.successful(x))
      }
      assertIsError(result, "parTraverse_", 2)
    }

    "detect parTraverseVoid with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverseVoid(x => Future.successful(x))
        Parallel.parTraverseVoid(Seq.empty[Int])(x => Future.successful(x))
      }
      assertIsError(result, "parTraverseVoid", 2)
    }

    "detect parFlatTraverse with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parFlatTraverse(x => Future.successful(Seq(x)))
        Parallel.parFlatTraverse(Seq.empty[Int])(x => Future.successful(Seq(x)))
      }
      assertIsError(result, "parFlatTraverse", 2)
    }

    "detect parTraverseFilter with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverseFilter(x => Future.successful(Option(x)))
        Parallel.parTraverseFilter(Seq.empty[Int])(x => Future.successful(Option(x)))
      }
      assertIsError(result, "parTraverseFilter", 2)
    }

    "detect parFilterA with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parFilterA(_ => Future.successful(true))
        Parallel.parFilterA(Seq.empty[Int])(_ => Future.successful(true))
      }
      assertIsError(result, "parFilterA", 2)
    }

    "detect parSequence with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Future[Int]]).parSequence
        Parallel.parSequence(Seq.empty[Future[Int]])
      }
      assertIsError(result, "parSequence", 2)
    }

    "detect parSequence_ with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Future[Int]]).parSequence_
        Parallel.parSequence_(Seq.empty[Future[Int]])
      }
      assertIsError(result, "parSequence_", 2)
    }

    "detect parSequenceVoid with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Future[Int]]).parSequenceVoid
        Parallel.parSequenceVoid(Seq.empty[Future[Int]])
      }
      assertIsError(result, "parSequenceVoid", 2)
    }

    "detect parFlatSequence with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Future[Seq[Int]]]).parFlatSequence
        Parallel.parFlatSequence(Seq.empty[Future[Seq[Int]]])
      }
      assertIsError(result, "parFlatSequence", 2)
    }

    "detect parSequenceFilter with Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Future[Option[Int]]]).parSequenceFilter
        Parallel.parSequenceFilter(Seq.empty[Future[Option[Int]]])
      }
      assertIsError(result, "parSequenceFilter", 2)
    }

    "report a call that is nested in the function of another call" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse { x =>
          (??? : Seq[Int]).parTraverse(y => Future.successful(x + y))
        }
      }
      assertIsError(result, "parTraverse", 2)
    }

    "report a call that is chained or in the receiver of another call" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(x => Future.successful(x)).map(_ => ())
        Seq((??? : Seq[Int]).parTraverse(x => Future.successful(x))).parTraverse(f => f)
      }
      assertIsError(result, "parTraverse", 3)
    }

    "flag a container with at most one element and point to the method without the par prefix" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        Option(1).parTraverse(x => Future.successful(x))
        Option(1).parFlatTraverse(x => Future.successful(Option(x)))
      }
      result.errors.length shouldBe 2
      result.errors.foreach(_ should include("use the method without the par prefix"))
      succeed
    }

    "suggest the matching MonadUtil method" in {
      UnboundedParTraverse.errorMessageFor("parFlatTraverse") should include(
        "MonadUtil.parFlatTraverseUnbounded"
      )
      UnboundedParTraverse.errorMessageFor("parTraverseFilter") should include(
        "MonadUtil.parTraverseFilterUnbounded"
      )
      UnboundedParTraverse.errorMessageFor("parFilterA") should include(
        "MonadUtil.parFilterAUnbounded"
      )
      UnboundedParTraverse.errorMessageFor("parSequence") should include(
        "MonadUtil.parTraverseUnbounded(xs)(identity)"
      )
      UnboundedParTraverse.errorMessageFor("parTraverseFilter") should include(
        "MonadUtil.parTraverseFilterWithLimit"
      )
      UnboundedParTraverse.errorMessageFor("parFilterA") should include(
        "MonadUtil.parTraverseFilterWithLimit"
      )
      UnboundedParTraverse.errorMessageFor("parSequence") should include(
        "already-started collection of futures"
      )
    }

    "not flag non-future effects" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(x => x.asRight[String])
        (??? : Seq[Int]).parTraverse_(x => x.asRight[String])
        (??? : Seq[Int]).parTraverseVoid(x => x.asRight[String])
        (??? : Seq[Int]).parFlatTraverse(x => Seq(x).asRight[String])
        (??? : Seq[Int]).parTraverseFilter(x => Option(x).asRight[String])
        (??? : Seq[Int]).parFilterA(_ => true.asRight[String])
        (??? : Seq[Either[String, Int]]).parSequence
        (??? : Seq[Either[String, Int]]).parSequence_
        (??? : Seq[Either[String, Option[Int]]]).parSequenceFilter
        (??? : Seq[Either[String, Int]]).parSequenceVoid
        (??? : Seq[Either[String, Seq[Int]]]).parFlatSequence
      }
      result.errors shouldBe empty
    }

    "detect EitherT over Future, also behind a type alias" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(x => EitherT.rightT[Future, String](x))
        (??? : Seq[Int]).parTraverse(et)
      }
      assertIsError(result, "parTraverse", 2)
    }

    "detect a call through a renaming import" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        import cats.Parallel.parTraverse as renamedParTraverse
        renamedParTraverse(Seq.empty[Int])(x => Future.successful(x))
      }
      assertIsError(result, "parTraverse", 1)
    }

    "suggest the forwarder that matches the flagged method" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(x => Future.successful(x))
        (??? : Seq[Int]).parTraverse_(x => Future.successful(x))
        (??? : Seq[Int]).parTraverseVoid(x => Future.successful(x))
      }
      val messages = result.errors
      messages.length shouldBe 3
      messages.count(_.contains("MonadUtil.parTraverseUnbounded and state")) shouldBe 1
      messages.count(_.contains("MonadUtil.parTraverseUnbounded_ and state")) shouldBe 2
    }

    "detect OptionT over Future" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(x => OptionT.pure[Future](x))
      }
      assertIsError(result, "parTraverse", 1)
    }

    "detect a type annotated as future-like, also inside EitherT" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(_ => new WannabeFuture[Int])
        (??? : Seq[Int]).parTraverse(_ => (??? : EitherT[WannabeFuture, String, Int]))
      }
      assertIsError(result, "parTraverse", 2)
    }

    "not flag an alias of a non-future effect" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        (??? : Seq[Int]).parTraverse(e)
        (??? : Seq[Int]).parTraverse_(e)
      }
      result.errors shouldBe empty
    }

    "not flag a call whose effect type is an abstract type parameter" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        def traverseAll[F[_]: Parallel](xs: Seq[Int])(f: Int => F[Int]): F[Seq[Int]] =
          xs.parTraverse(f)
        traverseAll[Future](Seq.empty)(x => Future.successful(x))
      }
      result.errors shouldBe empty
    }

    "honour SuppressWarnings" in {
      val result = WartTestTraverser(UnboundedParTraverse) {
        @SuppressWarnings(Array("com.digitalasset.canton.UnboundedParTraverse"))
        def f = (??? : Seq[Int]).parTraverse(x => Future.successful(x))
        f
      }
      result.errors shouldBe empty
    }
  }
}

object UnboundedParTraverseTest {
  // Defined here, not in the tests: the Scala 3 compiler reports local definitions that are only
  // used inside the code under test as unused.
  type ET[A] = EitherT[Future, String, A]
  def et(x: Int): ET[Int] = ???

  type E[A] = Either[String, A]
  def e(x: Int): E[Int] = Right(x)

  @DoNotTraverseLikeFuture class WannabeFuture[A]

  object WannabeFuture {
    implicit def wannabeFutureParallel: Parallel[WannabeFuture] = ???
  }
}
