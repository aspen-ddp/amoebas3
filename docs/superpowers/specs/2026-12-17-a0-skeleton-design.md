# A0: amoeba-s3 skeleton

Date: 2026-12-17. Status: approved. Chunk A0 of `2026-12-16-s3-server-design.md`.

## Intent

An empty, building `amoeba-s3` sbt project wired to Aspen and async-s3-server, so that A2 onwards starts on code,
not build setup.

## Goals

- `sbt test` passes in this repository, against locally published Aspen and async-s3-server
- The Aspen boundary is enforced from the first commit (`AspenBoundarySuite`)
- Protobuf generation is set up for this project's own formats
- CLAUDE.md tells a future session how the project is built and which rules apply

## Non-goals

- Any backend, registry, persisted format or program code (A2 onwards)
- Changes to async-s3-server or Aspen

## Constraints

- AmoebaFS conventions: single project, Scala 3.7.3, sbt 1.11.6, sbt-protoc 1.0.7, scalapb compilerplugin 0.11.17,
  scalatest 3.2.18, `-feature -deprecation`, ScalaTest `-W 10 5`, Aspen's `TestLoggingConfig` setup
- Both Aspen and async-s3-server come from `sbt publishLocal` (async-s3-server had never been published; A0 does it)
- Netty: both use 4.2.19.Final, no conflict

## Approaches

Only one sensible way: mirror AmoebaFS's build, which is what the parent design asks for. A multi-project build was
not considered; the parent design fixes amoeba-s3 as a single project.

## Design

- `build.sbt`: organization `io.github.aspen-ddp`, name `amoeba-s3`, version `0.1-SNAPSHOT`. Dependencies:
  `aspen` 0.6-SNAPSHOT `compile->compile;test->test`; `async-s3-server-core` and `async-s3-server-netty` 0.1-SNAPSHOT;
  `async-s3-server-testkit` and scalatest in test scope. ScalaPB generation as in AmoebaFS (flat package)
- `project/build.properties`, `project/plugins.sbt` (sbt-protoc), `project/protoc.sbt` (compilerplugin)
- Package root `io.github.aspen_ddp.amoebas3`, with a small placeholder main source (the boundary suite requires
  main sources to exist)
- `src/main/protobuf/amoebas3.proto`: header only, package `io.github.aspen_ddp.amoebas3.codec`, no import of
  Aspen's `codec.proto`
- `AspenBoundarySuite`: AmoebaFS's, adapted to this package
- A dependency smoke test referencing one class each from Aspen, async-s3-server core, netty and testkit
- `CLAUDE.md` in AmoebaFS's style, adding the async-s3-server publish step and pointing at the parent design

## Left to the builder

- The placeholder's exact content and the smoke test's chosen classes
- README is not required in A0
