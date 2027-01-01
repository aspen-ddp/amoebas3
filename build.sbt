// Aspen and async-s3-server are not published to a public repository yet: run "sbt publishLocal" in a checkout of each
// (normally ../aspen and ../async-s3-server), and again after every change to them that should be seen here
val aspenVersion   = "0.6-SNAPSHOT"
val asyncS3Version = "0.1-SNAPSHOT"
// Likewise ../amoebasqlite, but only nativeTest needs it
val amoebaSqliteVersion = "0.1-SNAPSHOT"

lazy val root = (project in file(".")).
  settings(

    name         := "amoebas3",
    version      := "0.1-SNAPSHOT",
    scalaVersion := "3.7.3",
    organization := "io.github.aspen-ddp",
    homepage     := Some(url("https://github.com/aspen-ddp/amoebas3")),

    scalacOptions ++= Seq("-feature", "-deprecation"),

    // scaffeine, scribe, scopt, os-lib, netty and the like come with Aspen, in the versions it uses
    libraryDependencies ++= Seq(
      // The test part has the fixtures that run a whole Aspen system in memory (IntegrationTestSuite, TestNetwork)
      "io.github.aspen-ddp"  %% "aspen"                   % aspenVersion % "compile->compile;test->test",
      "io.github.aspen-ddp"  %% "async-s3-server-core"    % asyncS3Version,
      "io.github.aspen-ddp"  %% "async-s3-server-netty"   % asyncS3Version,
      // The StorageBackend conformance suite. It brings ScalaTest, so test scope only
      "io.github.aspen-ddp"  %% "async-s3-server-testkit" % asyncS3Version % "test",
      "org.scalatest"        %% "scalatest"               % "3.2.18" % "test",
    ),

    Compile / PB.targets := Seq(
      scalapb.gen(flatPackage = true, scala3Sources = true) -> (Compile / sourceManaged).value
    ),

    Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5"),
    // Aspen's test fixtures: silences logging
    Test / testOptions += Tests.Setup(cl => cl.loadClass("io.github.aspen_ddp.aspen.TestLoggingConfig$").getField("MODULE$").get(null)),
  )

// The application that scripts/native.sh runs on real hosts: a user of amoebas3 and of amoebasqlite. root does not
// aggregate it, so nothing but that script needs amoebasqlite
lazy val nativeTest = (project in file("native-test")).
  dependsOn(root).
  settings(
    name           := "amoebas3-native-test",
    version        := "0.1-SNAPSHOT",
    scalaVersion   := "3.7.3",
    organization   := "io.github.aspen-ddp",
    publish / skip := true,

    scalacOptions ++= Seq("-feature", "-deprecation"),

    libraryDependencies += "io.github.aspen-ddp" %% "amoebasqlite" % amoebaSqliteVersion,
  )
