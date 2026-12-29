// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.syntax.parallel.*
import cats.{FlatMap, Foldable, Monad, Monoid, Parallel, Traverse, TraverseFilter}
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.nonempty.NonEmpty

import scala.collection.{IterableOps, immutable}

object MonadUtil {

  object syntax {
    implicit class IterableSyntax[A](private val xs: Iterable[A]) extends AnyVal {
      def sequentialTraverse_[M[_], B](step: A => M[B])(implicit
          monad: Monad[M]
      ): M[Unit] =
        MonadUtil.sequentialTraverse_(xs.iterator)(step)
    }
  }

  /** The caller must ensure that the underlying data structure of the iterator is immutable */
  def foldLeftM[M[_], S, A](initialState: S, iter: Iterator[A])(
      step: (S, A) => M[S]
  )(implicit monad: Monad[M]): M[S] =
    monad.tailRecM[S, S](initialState) { state =>
      if (iter.hasNext) {
        monad.map(step(state, iter.next()))(newState => Left(newState))
      } else monad.pure(Right(state))
    }

  def foldLeftM[M[_], S, A](initialState: S, xs: immutable.Iterable[A])(step: (S, A) => M[S])(
      implicit monad: Monad[M]
  ): M[S] =
    foldLeftM(initialState, xs.iterator)(step)

  /** The implementation of `traverse` in `cats` is parallel, so this provides a sequential
    * alternative. The caller must ensure that the `IterableOnce` is immutable.
    *
    * Do not use Cats' .traverse_ methods as Cats does not specify whether the `step` runs
    * sequentially or in parallel for future-like monads. In fact, this behaviour differs for
    * different versions of Cats.
    */
  def sequentialTraverse_[M[_], A, B](xs: IterableOnce[A])(step: A => M[B])(implicit
      monad: Monad[M]
  ): M[Unit] =
    foldLeftM((), xs.iterator)((_, x) => monad.void(step(x)))

  /** Monadic version of cats.Applicative.unlessA.
    *
    * The effect `falseM` is only executed if `condM` evaluates to false within the effect `M`.
    */
  def unlessM[M[_]](condM: M[Boolean])(falseM: => M[Unit])(implicit monad: Monad[M]): M[Unit] =
    monad.ifM(condM)(monad.unit, falseM)

  /** Monadic version of cats.Applicative.whenA.
    *
    * The effect `trueM` is only executed if `condM` evaluates to true within the effect `M`.
    */
  def whenM[M[_]](condM: M[Boolean])(trueM: => M[Unit])(implicit monad: Monad[M]): M[Unit] =
    monad.ifM(condM)(trueM, monad.unit)

  def when[M[_]](cond: Boolean)(trueM: => M[Unit])(implicit monad: Monad[M]): M[Unit] =
    if (cond) trueM else monad.unit

  def sequentialTraverse[X, M[_], S](
      xs: Iterator[X]
  )(f: X => M[S])(implicit monad: Monad[M]): M[Seq[S]] = {
    val result = foldLeftM(List.empty: Seq[S], xs)((ys, x) => monad.map(f(x))(y => y +: ys))
    monad.map(result)(seq => seq.reverse)
  }

  def sequentialTraverse[X, M[_], S](
      xs: immutable.Iterable[X]
  )(f: X => M[S])(implicit monad: Monad[M]): M[Seq[S]] =
    sequentialTraverse(xs.iterator)(f)

  /** Batched version of `sequentialTraverse`
    *
    * Can be used to avoid overloading the database queue. Use e.g. maxDbConnections * 2 as
    * parameter for parallelism to not overload the database queue but to make sufficient use of the
    * existing resources.
    */
  def batchedSequentialTraverse[X, C, M[_], S](
      parallelism: PositiveInt,
      chunkSize: PositiveInt,
  )(
      xs: IterableOps[X, CC, C & immutable.Iterable[X]] forSome { type CC[_] }
  )(
      processChunk: C & immutable.Iterable[X] => M[Seq[S]]
  )(implicit M: Parallel[M]): M[Seq[S]] =
    M.monad.map(
      sequentialTraverse(xs.grouped(chunkSize.value).grouped(parallelism.value))(
        _.parFlatTraverse(processChunk)
      )(M.monad)
    )(_.flatten)

  /** Batched version of `sequentialTraverse_` that discards the results
    *
    * Can be used to avoid overloading the database queue. Use e.g. maxDbConnections * 2 as
    * parameter for parallelism to not overload the database queue but to make sufficient use of the
    * existing resources.
    */
  def batchedSequentialTraverse_[X, C, M[_]](
      parallelism: PositiveInt,
      chunkSize: PositiveInt,
  )(xs: IterableOps[X, CC, C & immutable.Iterable[X]] forSome { type CC[_] })(
      processChunk: C & immutable.Iterable[X] => M[Unit]
  )(implicit M: Parallel[M]): M[Unit] =
    sequentialTraverse_(xs.grouped(chunkSize.value).grouped(parallelism.value))(
      _.parTraverse_(processChunk)
    )(M.monad)

  /** Non-empty version of [[batchedSequentialTraverse]] */
  def batchedSequentialTraverseNE[A, C, M[_], S](
      parallelism: PositiveInt,
      chunkSize: PositiveInt,
  )(xs: NonEmpty[IterableOps[A, CC, C & immutable.Iterable[A]] forSome { type CC[_] }])(
      processChunk: NonEmpty[C & immutable.Iterable[A]] => M[Seq[S]]
  )(implicit M: Parallel[M]): M[Seq[S]] =
    batchedSequentialTraverse(parallelism, chunkSize)(xs.forgetNE) { chunk =>
      NonEmpty.from(chunk).fold(M.monad.pure(Seq.empty[S]))(processChunk)
    }

  /** Non-empty version of [[batchedSequentialTraverse_]] */
  def batchedSequentialTraverseNE_[X, C, M[_]](
      parallelism: PositiveInt,
      chunkSize: PositiveInt,
  )(xs: NonEmpty[IterableOps[X, CC, C & immutable.Iterable[X]] forSome { type CC[_] }])(
      processChunk: NonEmpty[C & immutable.Iterable[X]] => M[Unit]
  )(implicit M: Parallel[M]): M[Unit] =
    batchedSequentialTraverse_(parallelism, chunkSize)(xs) { chunk =>
      NonEmpty.from(chunk).fold(M.monad.unit)(processChunk)
    }

  /** Parallel traverse with at most `parallelism` effects running at a time.
    *
    * Runs consecutive groups of `parallelism` elements and starts a group only after the previous
    * one has completed. If an effect fails (a `Left` or a failed future), later groups are not
    * started; `parTraverseUnbounded` starts every effect.
    */
  def parTraverseWithLimit[X, M[_], S](parallelism: PositiveInt)(
      xs: immutable.Iterable[X]
  )(processElement: X => M[S])(implicit M: Parallel[M]): M[Seq[S]] =
    M.monad.map(
      sequentialTraverse(xs.grouped(parallelism.value))(
        _.toSeq.parTraverse(processElement)
      )(M.monad)
    )(_.flatten)

  def parTraverseWithLimit_[X, M[_], S](parallelism: PositiveInt)(
      xs: immutable.Iterable[X]
  )(processElement: X => M[S])(implicit M: Parallel[M]): M[Unit] =
    sequentialTraverse_(xs.grouped(parallelism.value))(_.toSeq.parTraverse_(processElement))(
      M.monad
    )

  def parTraverseFilterWithLimit[X, M[_], S](parallelism: PositiveInt)(
      xs: immutable.Iterable[X]
  )(processElement: X => M[Option[S]])(implicit M: Parallel[M]): M[Seq[S]] =
    M.monad.map(
      parTraverseWithLimit(parallelism)(xs)(processElement)
    )(_.flatten)

  /** Parallel traverse with no limit on the number of concurrently running effects.
    *
    * This is a thin forwarder to Cats' `parTraverse`. It exists so that every use of unbounded
    * parallelism is a deliberate and searchable choice. Unless one of the conditions under Risks
    * holds, prefer a bounded alternative:
    *   - `parTraverseWithLimit` runs groups of `parallelism` effects, one group after the other: a
    *     slow effect delays the next group, and after a failure later groups are not started.
    *   - `batchedSequentialTraverse` processes chunks; take its parameters from `BatchingConfig`.
    *   - `sequentialTraverse` runs one effect at a time.
    *
    * '''Risks'''
    *   - All effects are started at once. If each one needs an expensive operation (typically a
    *     database query or an RPC), a large input can fill the database queue or the queue of the
    *     execution context and stall other work.
    *   - A query (or other I/O) per element is the N+1 anti-pattern. First check whether a single
    *     query or a bulk call can produce the result.
    *   - Do not nest unbounded parallel traversals: the number of concurrent effects multiplies.
    *   - Go unbounded only if the code structure bounds the input to a small number, the step does
    *     no I/O (for example, it only waits on effects that are already running), or the callee
    *     batches concurrent calls (for example a `BatchAggregator`), so that a limit would only
    *     shrink its batches. Otherwise, for per-element I/O, prefer a bounded alternative even for
    *     moderate inputs.
    *   - For a container with at most one element, such as `Option`, use plain `traverse`. There is
    *     nothing to parallelize.
    */
  def parTraverseUnbounded[T[_], M[_], A, B](ta: T[A])(
      f: A => M[B]
  )(implicit T: Traverse[T], M: Parallel[M]): M[T[B]] =
    ta.parTraverse(f)

  /** Like `parTraverseUnbounded`, but discards the results. It forwards to Cats' `parTraverse_` and
    * has the same risks; see `parTraverseUnbounded`. Bounded alternatives are
    * `parTraverseWithLimit_`, `batchedSequentialTraverse_` and `sequentialTraverse_`.
    */
  def parTraverseUnbounded_[T[_], M[_], A, B](ta: T[A])(
      f: A => M[B]
  )(implicit T: Foldable[T], M: Parallel[M]): M[Unit] =
    ta.parTraverse_(f)

  /** Like `parTraverseUnbounded`, but flattens the results. It forwards to Cats' `parFlatTraverse`
    * and has the same risks; see `parTraverseUnbounded`. A bounded alternative is
    * `parTraverseWithLimit` followed by a flatten.
    */
  def parFlatTraverseUnbounded[T[_], M[_], A, B](ta: T[A])(
      f: A => M[T[B]]
  )(implicit T: Traverse[T], F: FlatMap[T], M: Parallel[M]): M[T[B]] =
    ta.parFlatTraverse(f)

  /** Like `parTraverseUnbounded`, but drops the elements for which `f` returns `None`. It forwards
    * to Cats' `parTraverseFilter` and has the same risks; see `parTraverseUnbounded`. A bounded
    * alternative is `parTraverseFilterWithLimit`.
    */
  def parTraverseFilterUnbounded[T[_], M[_], A, B](ta: T[A])(
      f: A => M[Option[B]]
  )(implicit T: TraverseFilter[T], M: Parallel[M]): M[T[B]] =
    ta.parTraverseFilter(f)

  /** Like `parTraverseUnbounded`, but keeps the elements for which `f` returns `true`. It forwards
    * to Cats' `parFilterA` and has the same risks; see `parTraverseUnbounded`. A bounded
    * alternative is `parTraverseFilterWithLimit` with `Option.when`.
    */
  def parFilterAUnbounded[T[_], M[_], A](ta: T[A])(
      f: A => M[Boolean]
  )(implicit T: TraverseFilter[T], M: Parallel[M]): M[T[A]] =
    ta.parFilterA(f)

  /** Equivalent to sequential `traverseFilter`
    */
  def sequentialTraverseFilter[M[_], A, B](
      xs: immutable.Iterable[A]
  )(step: A => M[Option[B]])(implicit monad: Monad[M]): M[Seq[B]] = {
    val r = foldLeftM[M, Seq[B], A](Seq.empty: Seq[B], xs) { case (acc, x) =>
      monad.map(step(x)) {
        case None => acc
        case Some(b) => b +: acc
      }
    }

    monad.map(r)(_.reverse)
  }

  /** Conceptually equivalent to `sequentialTraverse(xs)(step).map(monoid.combineAll)`.
    */
  def sequentialTraverseMonoid[M[_], A, B](
      xs: immutable.Iterable[A]
  )(step: A => M[B])(implicit monad: Monad[M], monoid: Monoid[B]): M[B] =
    sequentialTraverseMonoid(xs.iterator)(step)

  /** Conceptually equivalent to `sequentialTraverse(xs)(step).map(monoid.combineAll)`.
    */
  def sequentialTraverseMonoid[M[_], A, B](
      xs: Iterator[A]
  )(step: A => M[B])(implicit monad: Monad[M], monoid: Monoid[B]): M[B] =
    foldLeftM[M, B, A](monoid.empty, xs) { (acc, x) =>
      monad.map(step(x))(monoid.combine(acc, _))
    }

}
