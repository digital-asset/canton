import cats.syntax.either.*
import cats.syntax.functorFilter.*
import sbt.{io as _, *}

import SharedDependencies.*

import scala.util.chaining.scalaUtilChainingOps

object Dependencies {

  val daml_libraries_version = metabuild.BuildInfo.daml_libraries_version
  val daml_compiler_version = metabuild.BuildInfo.daml_compiler_version
  val dpm_registry = metabuild.BuildInfo.dpm_registry
  val use_custom_daml_version = metabuild.BuildInfo.use_custom_daml_version

  // Our Google artifact registry where we publish the Canton library JARs
  val daArtifactRegistry = {
    val registry = sys.env.getOrElse(
      "GOOGLE_ARTIFACT_REGISTRY",
      "europe-maven.pkg.dev/da-images-dev/playground-maven",
    )
    MavenRepository("da-artifact-registry", s"artifactregistry://$registry")
  }

  lazy val osClassifier: String =
    if (sys.props("os.name").contains("Mac")) "osx" else sys.props("os.name").toLowerCase

  // Used to exclude slf4j 1.x and logback 1.2.x transitive dependencies, since they're incompatible
  // with slf4j 2.x and logback 1.4.x currently in use.
  lazy val incompatibleLogging: Array[ExclusionRule] =
    Array(ExclusionRule("org.slf4j"), ExclusionRule("ch.qos.logback"))

  lazy val scala_version = "2.13.18"
  lazy val scala3_version = "3.3.6"
  lazy val scala_version_short = "2.13"

  lazy val pekko_projection_jdbc_version = "1.1.1"
  lazy val pekko_projection_version = "1.1.0"
  lazy val pekko_persistence_version = "1.2.1"

  lazy val ammonite_version = "3.0.9"
  lazy val apispec_version = "0.11.7"
  lazy val awaitility_version = "4.3.0"
  lazy val aws_version = "2.59.10"
  lazy val better_files_version = "3.9.2"
  lazy val cats_law_version = "2.9.0"
  lazy val cats_scalacheck_version = "0.3.2"
  lazy val cats_version = "2.13.0"
  lazy val checkerFramework_version = "4.3.1"
  lazy val chimney_version = "1.4.0"
  lazy val circe_version = "0.14.17"
  private val circe_generic_extras_version = "0.14.4"
  lazy val circe_yaml_version = "1.15.0" // added to override snakeYaml vulnerability
  lazy val dropwizard_version = "4.2.40"
  lazy val flyway_version = "12.0.2"
  // KMS follows GCP Libraries BOM 26.94.0; storage follows 26.93.0.
  // We should switch to using the BOM versioning system for these deps
  // https://docs.cloud.google.com/java/docs/bom
  lazy val google_cloud_kms_version = "2.106.0"
  lazy val google_cloud_storage_version = "2.78.0"
  lazy val zstd_version = "1.6.0-1"
  lazy val gson_version = "2.15.0"
  lazy val gson_fire_version = "1.9.0"
  lazy val h2_version = "2.2.224"
  lazy val janino_version = "3.1.12"
  lazy val javax_annotations_version = "1.3.2"
  lazy val jackson_databind_nullable_version = "0.2.13"
  lazy val jakarta_annotation_api_version = "3.0.0"
  lazy val kotlin_version = "2.5.0"
  lazy val magnolia_version = "1.1.14"
  lazy val magnolifyScalacheck_version = "0.9.8"
  lazy val magnolifyShared_version = "0.6.2"
  lazy val mockito_scala_version = "1.16.3"
  lazy val monocle_version = "3.3.0"
  lazy val munit_version = "1.3.6"
  private val netty_version = "4.1.142.Final"
  private val netty_tcnative_version = "2.0.86.Final"
  private val opentelemetry_version = "1.67.0"
  private val opentelemetry_alpha_version = "1.67.0-alpha"
  private val otel_instrumentation_version = "2.33.1"
  private val otel_instrumentation_alpha_version = "2.33.0-alpha"
  lazy val grpc_version = io_grpc_grpc_api.revision

  // AWS SDK 2.59.10 still brings in Netty 4.1.138.Final. Keep the unshaded
  // Netty modules aligned, including native transports, until AWS upgrades it.
  lazy val nettyOverrides: Seq[ModuleID] =
    Seq(
      "buffer",
      "codec",
      "codec-dns",
      "codec-haproxy",
      "codec-http",
      "codec-http2",
      "codec-memcache",
      "codec-mqtt",
      "codec-redis",
      "codec-smtp",
      "codec-socks",
      "codec-stomp",
      "codec-xml",
      "common",
      "handler",
      "handler-proxy",
      "handler-ssl-ocsp",
      "resolver",
      "resolver-dns",
      "resolver-dns-classes-macos",
      "resolver-dns-native-macos",
      "transport",
      "transport-classes-epoll",
      "transport-classes-kqueue",
      "transport-native-epoll",
      "transport-native-kqueue",
      "transport-native-unix-common",
      "transport-rxtx",
      "transport-sctp",
      "transport-udt",
    ).map(name => "io.netty" % s"netty-$name" % netty_version) ++
      Seq("tcnative", "tcnative-classes", "tcnative-boringssl-static")
        .map(name => "io.netty" % s"netty-$name" % netty_tcnative_version)

  lazy val pekko_http_backend_version = "3.11.0"
  lazy val protostuff_version = "3.1.40"
  lazy val postgres_version = "42.7.15"
  lazy val pprint_version = "0.9.6"
  lazy val protoc_gen_doc_version = "1.5.1"
  lazy val pureconfig_version = "0.14.0"
  lazy val reflections_version = "0.10.2"
  lazy val scaffeine_version = "5.3.0"
  lazy val scala_collections_contrib_version = "0.4.0"
  lazy val scala_csv_version = "2.0.0"
  lazy val scala_logging_version = "3.9.6"
  lazy val scalacheck_version = "1.20.0"
  lazy val scalafx_version = "17.0.1-R26"
  lazy val scalafx_all_version = "17-ea+8"
  lazy val scalatest_version = "3.2.19"
  lazy val scopt_version = "4.2.0"
  lazy val shapeless_version = "2.3.13"
  lazy val slf4j_version = org_slf4j_jul_to_slf4j.revision

  // if you update the slick version, please also update our forked code in community/lib/slick and community/base/slick/util
  lazy val slick_version = "3.5.2"
  lazy val sttp_version = "3.11.0"
  lazy val swagger_parser_version = "2.1.49"
  lazy val tapir_client_version = "1.9.11"
  lazy val tapir_version = "1.11.7"
  lazy val testcontainers_version = "2.0.2"
  lazy val toxiproxy_java_version = "2.1.7"
  lazy val upickle_version = "4.0.2"

  lazy val org_apache_commons_commons_text = "org.apache.commons" % "commons-text" % "1.15.0"
  lazy val org_typelevel_paiges_core = "org.typelevel" %% "paiges-core" % "0.4.2"

  lazy val reflections = "org.reflections" % "reflections" % reflections_version
  lazy val pureconfig_core =
    "com.github.pureconfig" %% "pureconfig-core" % pureconfig_version exclude ("com.chuusai", s"shapeless_$scala_version_short")
  lazy val pureconfig_cats = "com.github.pureconfig" %% "pureconfig-cats" % pureconfig_version
  lazy val pureconfig_generic =
    "com.github.pureconfig" %% "pureconfig-generic" % pureconfig_version exclude ("com.chuusai", s"shapeless_$scala_version_short")
  lazy val pureconfig_macros = "com.github.pureconfig" %% "pureconfig-macros" % pureconfig_version

  lazy val scala_collection_contrib =
    "org.scala-lang.modules" %% "scala-collection-contrib" % scala_collections_contrib_version
  lazy val scala_lang_modules_scala_parser_combinators =
    "org.scala-lang.modules" %% "scala-parser-combinators" % "1.1.2"
  lazy val scala_compiler = "org.scala-lang" % "scala-compiler" % scala_version
  lazy val scala_reflect = "org.scala-lang" % "scala-reflect" % scala_version
  lazy val shapeless = "com.chuusai" %% "shapeless" % shapeless_version

  lazy val monocle_macro = "dev.optics" %% "monocle-macro" % monocle_version

  // ammonite requires the full scala version including patch number
  lazy val ammonite = ("com.lihaoyi" % "ammonite" % ammonite_version)
    .cross(CrossVersion.full)
    .excludeAll(ExclusionRule().withOrganization("org.jline"))

  lazy val pprint = "com.lihaoyi" %% "pprint" % pprint_version

  lazy val h2 = "com.h2database" % "h2" % h2_version
  lazy val postgres = "org.postgresql" % "postgresql" % postgres_version
  lazy val flyway = "org.flywaydb" % "flyway-core" % flyway_version
  lazy val flyway_postgres = "org.flywaydb" % "flyway-database-postgresql" % flyway_version

  // scalapb-runtime also ships the well-known protos, so the build takes it in the `protobuf`
  // config; the pin itself lives in SharedDependencies.
  lazy val scalapb_runtime_protobuf = scalapb_runtime % "protobuf"

  lazy val javax_annotations =
    "javax.annotation" % "javax.annotation-api" % javax_annotations_version

  lazy val grpc_protobuf = "io.grpc" % "grpc-protobuf" % grpc_version

  // As of version 1.75.0 grpc-netty-shaded includes the following shaded netty artifacts
  // - netty-buffer
  // - netty-codec
  // - netty-codec-http
  // - netty-codec-http2
  // - netty-codec-socks
  // - netty-common
  // - netty-handler
  // - netty-handler-proxy
  // - netty-resolver
  // - netty-tcnative-boringssl-static (linux-aarch_64, linux-x86_64, osx-aarch_64, osx-x86_64, windows-x86_64)
  // - netty-transport
  // - netty-transport-native-epoll (linux-x86_64, linux-aarch_64)
  // - netty-transport-native-unix-common
  lazy val grpc_netty_shaded = "io.grpc" % "grpc-netty-shaded" % grpc_version

  lazy val gson = "com.google.code.gson" % "gson" % gson_version
  lazy val gson_fire = "io.gsonfire" % "gson-fire" % gson_fire_version

  lazy val grpc_core = "io.grpc" % "grpc-protobuf" % grpc_version
  lazy val grpc_stub = "io.grpc" % "grpc-stub" % grpc_version
  lazy val grpc_services = "io.grpc" % "grpc-services" % grpc_version
  lazy val grpc_api = "io.grpc" % "grpc-api" % grpc_version
  lazy val grpc_inprocess = "io.grpc" % "grpc-inprocess" % grpc_version

  lazy val scopt = "com.github.scopt" %% "scopt" % scopt_version

  lazy val opentelemetry_instrumentation_grpc =
    "io.opentelemetry.instrumentation" % "opentelemetry-grpc-1.6" % otel_instrumentation_alpha_version
  // https://github.com/open-telemetry/opentelemetry-java-instrumentation/tree/main/instrumentation/hikaricp-3.0/library
  lazy val opentelemetry_instrumentation_hikari =
    "io.opentelemetry.instrumentation" % "opentelemetry-hikaricp-3.0" % otel_instrumentation_alpha_version
  lazy val opentelemetry_instrumentation_api =
    "io.opentelemetry.instrumentation" % "opentelemetry-instrumentation-api" % otel_instrumentation_version
  lazy val opentelemetry_instrumentation_api_incubator =
    "io.opentelemetry.instrumentation" % "opentelemetry-instrumentation-api-incubator" % otel_instrumentation_alpha_version
  lazy val opentelemetry_instrumentation_runtime =
    "io.opentelemetry.instrumentation" % "opentelemetry-runtime-telemetry" % otel_instrumentation_alpha_version
  lazy val opentelemetry_semconv = "io.opentelemetry.semconv" % "opentelemetry-semconv" % "1.44.0"
  lazy val opentelemetry_api = "io.opentelemetry" % "opentelemetry-api" % opentelemetry_version
  lazy val opentelemetry_api_incubator =
    "io.opentelemetry" % "opentelemetry-api-incubator" % opentelemetry_alpha_version
  lazy val opentelemetry_context =
    "io.opentelemetry" % "opentelemetry-context" % opentelemetry_version
  lazy val opentelemetry_exporter_common =
    "io.opentelemetry" % "opentelemetry-exporter-common" % opentelemetry_version
  lazy val opentelemetry_exporter_otlp =
    "io.opentelemetry" % "opentelemetry-exporter-otlp" % opentelemetry_version
  lazy val opentelemetry_exporter_otlp_common =
    "io.opentelemetry" % "opentelemetry-exporter-otlp-common" % opentelemetry_version
  lazy val opentelemetry_exporter_prometheus =
    "io.opentelemetry" % "opentelemetry-exporter-prometheus" % opentelemetry_alpha_version
  lazy val opentelemetry_exporter_sender_okhttp =
    "io.opentelemetry" % "opentelemetry-exporter-sender-okhttp" % opentelemetry_version
  lazy val opentelemetry_sdk = "io.opentelemetry" % "opentelemetry-sdk" % opentelemetry_version
  lazy val opentelemetry_sdk_common =
    "io.opentelemetry" % "opentelemetry-sdk-common" % opentelemetry_version
  lazy val opentelemetry_sdk_extension_autoconfigure_spi =
    "io.opentelemetry" % "opentelemetry-sdk-extension-autoconfigure-spi" % opentelemetry_version
  lazy val opentelemetry_sdk_logs =
    "io.opentelemetry" % "opentelemetry-sdk-logs" % opentelemetry_version
  lazy val opentelemetry_sdk_metrics =
    "io.opentelemetry" % "opentelemetry-sdk-metrics" % opentelemetry_version
  lazy val opentelemetry_sdk_testing =
    "io.opentelemetry" % "opentelemetry-sdk-testing" % opentelemetry_version
  lazy val opentelemetry_sdk_trace =
    "io.opentelemetry" % "opentelemetry-sdk-trace" % opentelemetry_version

  // bump transitive dep introduced by opentelementy to address vulnerabilities
  lazy val kotlin_stdlib = "org.jetbrains.kotlin" % "kotlin-stdlib" % kotlin_version

  lazy val pekko_projection_core =
    "org.apache.pekko" %% "pekko-projection-core" % pekko_projection_version
  lazy val pekko_projection_jdbc =
    "org.apache.pekko" %% "pekko-projection-jdbc" % pekko_projection_version
  lazy val pekko_projection_slick =
    "org.apache.pekko" %% "pekko-projection-slick" % pekko_projection_version
  lazy val pekko_projection_testkit =
    "org.apache.pekko" %% "pekko-projection-testkit" % pekko_projection_version
  lazy val pekko_persistence =
    "org.apache.pekko" %% "pekko-persistence" % pekko_persistence_version
  lazy val pekko_persistence_query =
    "org.apache.pekko" %% "pekko-persistence-query" % pekko_persistence_version

  lazy val scala_logging =
    "com.typesafe.scala-logging" %% "scala-logging" % scala_logging_version excludeAll (incompatibleLogging: _*)
  lazy val scalacheck = "org.scalacheck" %% "scalacheck" % scalacheck_version
  lazy val scalatest = "org.scalatest" %% "scalatest" % scalatest_version
  lazy val scalatestScalacheck =
    "org.scalatestplus" %% "scalacheck-1-18" % (scalatest_version + ".0")
  lazy val mockito_scala = "org.mockito" %% "mockito-scala" % mockito_scala_version
  lazy val scalatestMockito = "org.scalatestplus" %% "mockito-3-4" % ("3.2.10.0")
  lazy val scalatestTestNG =
    "org.scalatestplus" %% "testng-7-5" % "3.2.17.0"

  lazy val scalatest_compatible = "org.scalatest" % "scalatest-compatible" % "3.2.20"
  lazy val scalatest_wordspec = "org.scalatest" %% "scalatest-wordspec" % "3.2.11"
  lazy val scalatest_flatspec = "org.scalatest" %% "scalatest-flatspec" % "3.2.20"
  lazy val scalatest_shouldmatchers = "org.scalatest" %% "scalatest-shouldmatchers" % "3.2.11"

  lazy val scalactic = "org.scalactic" %% "scalactic" % "3.2.20"

  // As an alternative to `mockito-scala`, available on Scala 3
  lazy val smockito = "com.bdmendes" %% "smockito" % "2.2.1"

  lazy val jupiter_interface = "net.aichler" % "jupiter-interface" % "0.11.1"
  lazy val junit_interface = "com.github.sbt" % "junit-interface" % "0.13.3"

  lazy val archunit = "com.tngtech.archunit" % "archunit" % "1.4.1"

  lazy val checkerFramework = "org.checkerframework" % "checker-qual" % checkerFramework_version

  // TODO(#10852) Gerolf says that there is little value behind the scala wrapper. so let's drop it
  //              and use caffeine directly
  lazy val scaffeine = "com.github.blemale" %% "scaffeine" % scaffeine_version

  lazy val slf4j_api = "org.slf4j" % "slf4j-api" % slf4j_version
  lazy val jul_to_slf4j = "org.slf4j" % "jul-to-slf4j" % slf4j_version

  // used for condition evaluation in logback
  lazy val janino = "org.codehaus.janino" % "janino" % janino_version

  lazy val cats = "org.typelevel" %% "cats-core" % cats_version
  lazy val cats_law = "org.typelevel" %% "cats-laws" % cats_law_version
  lazy val cats_scalacheck = "io.chrisdavenport" %% "cats-scalacheck" % cats_scalacheck_version
  lazy val alleycats = "org.typelevel" %% "alleycats-core" % cats_version

  lazy val chimney = "io.scalaland" %% "chimney" % chimney_version
  lazy val chimneyJavaConversion = "io.scalaland" %% "chimney-java-collections" % chimney_version
  lazy val jackson_databind_nullable =
    "org.openapitools" % "jackson-databind-nullable" % jackson_databind_nullable_version
  lazy val jakarta_annotation_api =
    "jakarta.annotation" % "jakarta.annotation-api" % jakarta_annotation_api_version
  lazy val magnolia = "com.softwaremill.magnolia1_2" %% "magnolia" % magnolia_version
  lazy val magnolifyShared =
    "com.spotify" % "magnolify-shared_2.13" % magnolifyShared_version exclude ("com.chuusai", s"shapeless_$scala_version_short")
  lazy val magnolifyScalacheck =
    "com.spotify" % "magnolify-scalacheck_2.13" % magnolifyScalacheck_version exclude ("com.chuusai", s"shapeless_$scala_version_short")

  // TODO(#10852) yet another json library
  lazy val circe_core = "io.circe" %% "circe-core" % circe_version
  // Scala 3 compatible Circe core required by transcode
  lazy val circe_core_for3 = ("io.circe" %% "circe-core" % circe_version)
    .cross(CrossVersion.for3Use2_13)
  lazy val circe_generic =
    "io.circe" %% "circe-generic" % circe_version exclude ("com.chuusai", s"shapeless_$scala_version_short")

  lazy val circe_generic_extras =
    "io.circe" %% "circe-generic-extras" % circe_generic_extras_version exclude ("com.chuusai", s"shapeless_$scala_version_short")

  lazy val circe_parser = "io.circe" %% "circe-parser" % circe_version
  // Scala 3 compatible Circe parser required by transcode
  lazy val circe_parser_for3 = ("io.circe" %% "circe-parser" % circe_version)
    .cross(CrossVersion.for3Use2_13)
  lazy val circe_yaml = "io.circe" %% "circe-yaml" % circe_yaml_version

  // Keep the shared protobuf runtime version at least as new as the version used by OpenTelemetry,
  // otherwise its generated code can fail at runtime.
  // Update the protobuf version override in the `community-app` sbt project definition
  // to the same version used by OpenTelemetry, otherwise the protobuf version conflict could
  // break the performance runner (and possibly other stuff).
  lazy val opentelemetry_proto =
    "io.opentelemetry.proto" % "opentelemetry-proto" % "1.11.1-alpha"

  lazy val dropwizard_metrics_core =
    "io.dropwizard.metrics" % "metrics-core" % dropwizard_version

  lazy val better_files = "com.github.pathikrit" %% "better-files" % better_files_version

  // TODO(#10852) one database library, not two
  lazy val slick =
    "com.typesafe.slick" %% "slick" % slick_version excludeAll (incompatibleLogging: _*)
  lazy val slick_hikaricp = "com.typesafe.slick" %% "slick-hikaricp" % slick_version

  lazy val testcontainers = "org.testcontainers" % "testcontainers" % testcontainers_version
  lazy val testcontainers_postgresql =
    "org.testcontainers" % "testcontainers-postgresql" % testcontainers_version

  lazy val sttp = "com.softwaremill.sttp.client3" %% "core" % sttp_version

  lazy val toxiproxy_java = "eu.rekawek.toxiproxy" % "toxiproxy-java" % toxiproxy_java_version

  lazy val wartremover_dep =
    "org.wartremover" % "wartremover" % wartremover.Wart.PluginVersion cross CrossVersion.full

  lazy val scala_csv = "com.github.tototoshi" %% "scala-csv" % scala_csv_version

  // AWS SDK for Java API to encrypt/decrypt keys using AWS KMS
  lazy val aws_kms = "software.amazon.awssdk" % "kms" % aws_version
  lazy val aws_sts = "software.amazon.awssdk" % "sts" % aws_version

  // GCP SDK for Java API to encrypt/decrypt keys using GCP KMS
  lazy val google_cloud_kms = "com.google.cloud" % "google-cloud-kms" % google_cloud_kms_version
  // GCP SDK for Java API to read from GCP buckets (used in CN topology integration testing)
  lazy val google_cloud_storage =
    "com.google.cloud" % "google-cloud-storage" % google_cloud_storage_version

  lazy val zstd = "com.github.luben" % "zstd-jni" % zstd_version

  lazy val awaitility = "org.awaitility" % "awaitility" % awaitility_version

  lazy val munit = "org.scalameta" % "munit_2.13" % munit_version

  lazy val protoc_gen_doc = "io.github.pseudomuto" % "protoc-gen-doc" % protoc_gen_doc_version
  // The codegen plugin generates stubs against io.grpc classes, so it tracks the grpc runtime
  // rather than carrying a pin of its own.
  lazy val protoc_gen_grpc_java = "io.grpc" % "protoc-gen-grpc-java" % grpc_api.revision
  // sbt-protoc runs this generator inside sbt's JVM
  lazy val protoc_gen_sbt =
    "com.thesamet.scalapb" %% "protoc-gen" % protoc_gen.revision

  // We prevent library conflicts that new tapir creates / some tests fail
  val tapirExclusions = Seq(
    ExclusionRule(
      organization = "io.circe",
      name = "circe-parser_2.13",
    ),
    ExclusionRule(
      organization = "io.circe",
      name = "circe-generic_2.13",
    ),
    ExclusionRule(
      organization = "io.circe",
      name = "circe-core_2.13",
    ),
  )

  lazy val tapir_core =
    "com.softwaremill.sttp.tapir" %% "tapir-core" % tapir_version excludeAll (tapirExclusions: _*)

  lazy val tapir_json_circe =
    "com.softwaremill.sttp.tapir" %% "tapir-json-circe" % tapir_version excludeAll (tapirExclusions: _*)

  lazy val tapir_pekko_http_server =
    "com.softwaremill.sttp.tapir" %% "tapir-pekko-http-server" % tapir_version excludeAll (tapirExclusions: _*)

  lazy val tapir_sttp_client =
    "com.softwaremill.sttp.tapir" %% "tapir-sttp-client" % tapir_client_version excludeAll (tapirExclusions: _*)

  lazy val tapir_openapi_docs =
    "com.softwaremill.sttp.tapir" %% "tapir-openapi-docs" % tapir_version excludeAll (tapirExclusions: _*)

  lazy val tapir_asyncapi_docs =
    "com.softwaremill.sttp.tapir" %% "tapir-asyncapi-docs" % tapir_version excludeAll (tapirExclusions: _*)

  lazy val sttp_apiscpec_openapi_circe_yaml =
    "com.softwaremill.sttp.apispec" %% "openapi-circe-yaml" % apispec_version excludeAll (tapirExclusions: _*)

  lazy val sttp_apiscpec_asyncapi_circe_yaml =
    "com.softwaremill.sttp.apispec" %% "asyncapi-circe-yaml" % apispec_version excludeAll (tapirExclusions: _*)

  lazy val sttp_pekko_backend =
    "com.softwaremill.sttp.client3" %% "pekko-http-backend" % pekko_http_backend_version

  lazy val swagger_parser =
    "io.swagger.parser.v3" % "swagger-parser" % swagger_parser_version

  // Transcode dependencies
  lazy val boopickle = "io.suzaku" %% "boopickle" % "1.5.0"
  lazy val fastparse = "com.lihaoyi" %% "fastparse" % "3.1.1"
  lazy val os_lib = "com.lihaoyi" %% "os-lib" % "0.11.10"
  lazy val semver = "org.semver4j" % "semver4j" % "6.0.0"
  lazy val sourcecode = "com.lihaoyi" %% "sourcecode" % "0.4.2"
  lazy val upickle = "com.lihaoyi" %% "upickle" % upickle_version

  // Transcode is written in Scala 3 and it depends on Scala 3 libraries
  // For a 2.13 project to depend on transcode it needs to resolve the conflicting Scala 2.13/3 dependencies
  lazy val excludeTranscodeConflictingDependencies = Keys.excludeDependencies ++= Seq(
    ExclusionRule("com.lihaoyi", "fastparse_3"),
    ExclusionRule("com.lihaoyi", "os-lib_3"),
    ExclusionRule("com.lihaoyi", "sourcecode_3"),
  )

  // Force override to address issue with transitive unicode lib dependency
  lazy val icu4j_version = "com.ibm.icu" % "icu4j" % "63.1"
  lazy val protostuff_parser = "io.protostuff" % "protostuff-parser" % protostuff_version

  // protoc stays on 3.x while the runtime is on 4.x: a 4.x runtime reads 3.x gencode but not the
  // reverse, so 3.x gencode keeps our published Java bindings usable on protobuf-java 3.x.
  // Keep in step with scalapb, which consumes protoc's output: no stable release targets
  // protobuf 4 yet (0.11.20 still targets 3.25.8), so only bump this once scalapb does.
  lazy val protoc_version = "3.25.9"

  lazy val jol_core = "org.openjdk.jol" % "jol-core" % "0.17"

  // Pre-built Z3 release with Java bindings, downloaded from GitHub.
  object z3 {
    val version = "4.16.0"

    private val os = sys.props("os.name").toLowerCase
    private val arch = sys.props("os.arch").toLowerCase

    val (url, sha256, dirName) =
      if (os.contains("linux"))
        (
          s"https://github.com/Z3Prover/z3/releases/download/z3-$version/z3-$version-x64-glibc-2.39.zip",
          "7288c49a5bd6dbafd7b0b0d1f65956b91672da24b08f09242919af159be3418e",
          s"z3-$version-x64-glibc-2.39",
        )
      else if (os.contains("mac") && (arch == "aarch64" || arch == "arm64"))
        (
          s"https://github.com/Z3Prover/z3/releases/download/z3-$version/z3-$version-arm64-osx-15.7.3.zip",
          "41828fa07d5cb77bfaee326e8e6dac074f26329c09c633f9e66012bb917cf8ae",
          s"z3-$version-arm64-osx-15.7.3",
        )
      else
        throw new RuntimeException(s"Unsupported OS/arch for Z3: os.name=$os, os.arch=$arch")
  }

}
