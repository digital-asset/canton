// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.typesig
package reader

import cats.data.Chain
import cats.instances.either.*
import cats.instances.string.*
import cats.syntax.bitraverse.*
import cats.syntax.either.*
import cats.syntax.foldable.*
import cats.syntax.functor.*
import cats.syntax.monoid.*
import cats.syntax.traverse.*
import cats.{Applicative, Monoid, Order, Traverse}
import com.digitalasset.daml.lf.data.Ref.{DottedName, Name}

import scala.collection.immutable.SortedMap
import scala.language.implicitConversions

// Free[K ==>> ?, A] with an incompatible semigroup and strict representation
final case class Errors[K, A](run: A Either (K SortedMap Errors[K, A])) {
  def fold[Z](pure: A => Z, roll: (K SortedMap Z) => Z)(implicit ordering: Ordering[K]): Z = {
    def go(self: Errors[K, A]): Z =
      self.run.fold(pure, r => roll(SortedMap.from(r.view.mapValues(go))))
    go(this)
  }

  def collectAndPrune[B](f: A PartialFunction B)(implicit ordering: Ordering[K]): Errors[K, B] = {
    def go(self: Errors[K, A]): Option[Errors[K, B]] =
      self.run.fold(
        a => f.lift(a) map Errors.point,
        { m =>
          val m2 = SortedMap.from(m.toSeq.flatMap { case (k, v) => go(v).map(k -> _) })
          if (m2.isEmpty) None else Some(Errors(Right(m2)))
        },
      )
    go(this) getOrElse Errors.zeroErrors
  }

  def locate(loc: K)(implicit ordering: Ordering[K]): Errors[K, A] =
    Errors(Right(SortedMap(loc -> this)))
}

object Errors {
  // property of a LF structure, or name of a program element
  case class ErrorLoc(loc: Symbol Either String)

  implicit final class `ErrorLoc syntax`(private val self: ErrorLoc) extends AnyVal {
    def fold[Z](property: Symbol => Z, field: String => Z): Z =
      self.loc.fold(property, field)
  }

  implicit val `ErrorLoc order`: Order[ErrorLoc] = {
    implicit val symorder: Order[Symbol] = Order.by[Symbol, String](_.name)
    Order.by[ErrorLoc, Symbol Either String](_.loc)
  }

  implicit val `ErrorLoc ordering`: Ordering[ErrorLoc] = `ErrorLoc order`.toOrdering

  def point[K, A](a: A): Errors[K, A] = Errors(Left(a))

  def zeroErrors[K, A](implicit ordering: Ordering[K]): Errors[K, A] = Errors(
    Right(SortedMap.empty)
  )

  implicit def `Errors covariant`[K]: Traverse[({ type l[a] = Errors[K, a] })#l] =
    new Traverse[({ type l[a] = Errors[K, a] })#l] {
      def foldLeft[A, B](fa: com.digitalasset.daml.lf.typesig.reader.Errors[K, A], b: B)(
          f: (B, A) => B
      ): B =
        fa.run.fold(f(b, _), _.foldl(b)((b, errors) => foldLeft(errors, b)(f)))

      def foldRight[A, B](
          fa: com.digitalasset.daml.lf.typesig.reader.Errors[K, A],
          lb: cats.Eval[B],
      )(f: (A, cats.Eval[B]) => cats.Eval[B]): cats.Eval[B] =
        fa.run.fold(f(_, lb), _.foldr(lb)(foldRight(_, _)(f)))

      // inorder fold/traversal
      override def traverse[G[_], A, B](fa: Errors[K, A])(
          f: A => G[B]
      )(implicit gApp: Applicative[G]): G[Errors[K, B]] =
        fa.run.bitraverse(f, _.traverse(traverse(_)(f))).map(Errors(_))
    }

  implicit def `Errors monoid`[K, A](implicit ordering: Ordering[K]): Monoid[Errors[K, A]] = {
    object Rec { // inst recurs on inst
      implicit val inst: Monoid[Errors[K, A]] = Monoid.instance[Errors[K, A]](
        zeroErrors,
        (l, r) => Errors(l.run |+| r.run),
      )
    }
    Rec.inst
  }

  implicit def propertyErr(s: Symbol): ErrorLoc = ErrorLoc(Left(s))
  implicit def keyedErr(s: String): ErrorLoc = ErrorLoc(Right(s))
  implicit def indexErr(i: Int): ErrorLoc = ErrorLoc(Right(i.toString))
  implicit def identifierKeyedErr(s: Name): ErrorLoc = ErrorLoc(Right(s))
  implicit def definitionErr(s: DottedName): ErrorLoc = ErrorLoc(Right(s.toString))

  def locate[K, Loc, E, A](loc: K, fa: Errors[Loc, E] Either A)(implicit
      kloc: K => Loc,
      ordering: Ordering[Loc],
  ): Errors[Loc, E] Either A =
    fa leftMap (_ locate loc)

  def rootErr[E, A, Loc](fa: E Either A): Errors[Loc, E] Either A = fa leftMap point

  def rootErrOf[Loc]: RootErrOf[Loc] = new RootErrOf()

  final class RootErrOf[Loc](private val ignore: Boolean = false) extends AnyVal {
    def apply[E, A](fa: E Either A): Errors[Loc, E] Either A = rootErr(fa)
  }

  private[reader] def stringReport[Loc, E](
      errors: Errors[Loc, E]
  )(loc: Loc => String, msg: E => String)(implicit
      ordering: Ordering[Loc]
  ): String = {
    import cats.data.Chain.catsDataInstancesForChain
    Monoid
      .combineAll[Chain[String]](
        errors
          .fold[Vector[Chain[String]]](
            e => Vector(Chain(msg(e))),
            e =>
              e.flatMap { case (l, cs) =>
                Chain(loc(l)) +: cs.map(" " +: _)
              }.toVector,
          )
      )
      .fold
  }
}
