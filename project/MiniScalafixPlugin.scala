// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import sbt.*
import sbt.Keys.*
import scalafix.sbt.ScalafixPlugin
import scalafix.sbt.ScalafixPlugin.autoImport.ScalafixConfig

/** Lightweight replacement for sbt-scalafix's [[ScalafixPlugin]].
  *
  * ScalafixPlugin adds a full `scalafix` configuration (`Defaults.configSettings`) to every
  * project, only to build the classpath of custom rules. We only use built-in rules, so we drop
  * that configuration and keep the rest of the plugin, which significantly reduces the number of
  * settings of the build.
  *
  * ScalafixPlugin must be disabled on every project, which `BuildCommon.project` does. This is
  * enforced when the build is loaded.
  */
object MiniScalafixPlugin extends AutoPlugin {
  override def trigger: PluginTrigger = allRequirements
  override def requires: Plugins = plugins.JvmPlugin

  private val scalafixConfigScope = Select(ConfigKey(ScalafixConfig.name))

  override lazy val projectConfigurations: Seq[Configuration] =
    ScalafixPlugin.projectConfigurations

  override lazy val projectSettings: Seq[Setting[?]] =
    ScalafixPlugin.projectSettings.filterNot(_.key.scope.config == scalafixConfigScope) ++ Seq(
      ScalafixConfig / products := Nil,
      ScalafixConfig / internalDependencyClasspath := Nil,
      ScalafixConfig / externalDependencyClasspath := Nil,
    )

  override def buildSettings: Seq[Setting[?]] = ScalafixPlugin.buildSettings

  override lazy val globalSettings: Seq[Setting[?]] = ScalafixPlugin.globalSettings ++ Seq(
    onLoad := onLoad.value.andThen { state =>
      val offenders = Project
        .extract(state)
        .structure
        .allProjects
        .filter(_.autoPlugins.contains(ScalafixPlugin))
        .map(_.id)
      if (offenders.nonEmpty) {
        throw new MessageOnlyException(
          s"""|ScalafixPlugin found in project but it should be disabled. Use `BuildCommon.project` to define project or disable ScalafixPlugin explicitly.
              |ScalafixPlugin found in: ${offenders.sorted.mkString(", ")}.""".stripMargin
        )
      }
      state
    }
  )
}
