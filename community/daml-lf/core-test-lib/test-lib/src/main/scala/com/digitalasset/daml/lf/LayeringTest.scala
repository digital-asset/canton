// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf

import com.tngtech.archunit.base.DescribedPredicate
import com.tngtech.archunit.core.domain.JavaClass
import com.tngtech.archunit.core.importer.ClassFileImporter
import com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses
import org.scalatest.wordspec.AnyWordSpec

import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*

object LayeringTest {

  sealed trait Scope
  object Scope {
    case object Main extends Scope
    case object Test extends Scope
    case object Both extends Scope
  }

  /** @param packages
    *   packages of the layer, including their subpackages
    * @param classes
    *   fully qualified names of classes outside `packages` that belong to the layer
    * @param dependsOn
    *   names of the layers this layer may use, directly or through their own `dependsOn`
    * @param scope
    *   whether the layer covers production classes, test classes, or both
    * @param excludes
    *   packages or classes of `packages` that do not belong to the layer
    */
  final case class Layer(
      name: String,
      packages: Seq[String],
      classes: Seq[String] = Seq.empty,
      dependsOn: Seq[String] = Seq.empty,
      scope: Scope = Scope.Both,
      excludes: Seq[String] = Seq.empty,
  ) {
    private def inPackage(c: JavaClass, p: String): Boolean =
      c.getPackageName == p || c.getPackageName.startsWith(p + ".")

    private def inClass(c: JavaClass, n: String): Boolean =
      c.getName.matches(Pattern.quote(n) + "(\\$.*)?")

    def contains(c: JavaClass): Boolean = {
      val isTest =
        c.getSource.map(_.getUri.toString.contains("/test-classes/")).orElse(false)
      val inScope = scope match {
        case Scope.Both => true
        case Scope.Main => !isTest
        case Scope.Test => isTest
      }
      inScope && !excludes.exists(e => inPackage(c, e) || inClass(c, e)) && (
        packages.exists(inPackage(c, _)) || classes.exists(inClass(c, _))
      )
    }
  }
}

/** Checks that a layer uses only the layers it declares in `dependsOn`, directly or through other
  * layers. Production code must not use a layer with test scope.
  */
abstract class LayeringTest(basePackage: String, layers: Seq[LayeringTest.Layer])
    extends AnyWordSpec {
  import LayeringTest.Scope

  private val byName = layers.map(l => l.name -> l).toMap
  require(byName.size == layers.size, "layer names must be unique")
  require(
    layers.forall(_.dependsOn.forall(byName.contains)),
    "dependsOn must name existing layers",
  )
  require(
    layers.forall(l =>
      l.scope == Scope.Test || l.dependsOn.forall(d => byName(d).scope != Scope.Test)
    ),
    "only test layers may depend on test layers",
  )

  private val allowed: Map[String, Set[String]] = {
    def reach(name: String, seen: Set[String]): Set[String] =
      byName(name).dependsOn.foldLeft(seen) { (acc, d) =>
        if (acc(d)) acc else reach(d, acc + d)
      }
    layers.map(l => l.name -> reach(l.name, Set.empty)).toMap
  }
  require(allowed.forall { case (name, deps) => !deps(name) }, "layers must not be cyclic")

  private val classes = new ClassFileImporter().importPackages(basePackage)

  private def inLayer(layer: LayeringTest.Layer) =
    DescribedPredicate.describe[JavaClass](
      s"are in the ${layer.name} layer",
      (c: JavaClass) => layer.contains(c),
    )

  "layering" should {

    for (layer <- layers) {
      s"find classes in the ${layer.name} layer" in {
        assert(classes.asScala.exists(layer.contains))
      }
    }

    for {
      from <- layers
      to <- layers
      if from != to && !allowed(from.name)(to.name)
    } {
      s"not let ${from.name} depend on ${to.name}" in {
        // Classes in both layers are exempt, so layers may overlap.
        noClasses()
          .that(inLayer(from).and(DescribedPredicate.not(inLayer(to))))
          .should()
          .dependOnClassesThat(inLayer(to))
          .check(classes)
      }
    }
  }
}
