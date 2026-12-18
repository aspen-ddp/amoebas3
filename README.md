# amoebas3

amoebas3 is an S3-compatible object store whose data lives in Aspen, a distributed database. It implements the
`StorageBackend` interface of the async-s3-server library, which provides the HTTP server, routing and SigV4
authentication, on Aspen. It is written in Scala 3.

## Status

Work in progress. Implemented so far:

- Named services in Aspen, each with its access keys (the credentials SigV4 authenticates against), its gateways
  and its buckets
- CreateBucket, HeadBucket, ListBuckets and DeleteBucket. Every object and multipart operation answers
  `501 NotImplemented` until it arrives

The `amoebas3` program, which will create services, manage access keys and serve a gateway, is still to come.

## Building

Aspen and async-s3-server are not yet published to a public repository. Run `sbt publishLocal` in a checkout of each
(normally `../aspen` and `../async-s3-server`), then `sbt test` here.

## Deploying: amoebas3's jar on the Aspen hosts

Part of amoebas3 runs inside the Aspen hosts: the trees that hold each bucket's index keep their roots in entries of
another tree, and the actions that finish their splits and joins execute on the hosts. A host that cannot load
amoebas3's types cannot run those actions, so every host of the system amoebas3 uses must load amoebas3's jar:

1. Put amoebas3's jar, with the jars of its dependencies that Aspen does not bring (async-s3-server's), or one fat
   jar, in a version directory under the host's directory: `<host-directory>/jars/<version>/`
2. Start the host with `aspen host --load-jars=<version> <host-directory>`

`<version>` may be a symlink such as `latest`, so a startup script can stay fixed while the link is repointed to the
version loaded on the next start. The host finds amoebas3's types through `ServiceLoader` (`AmoebaS3TypeProvider`).

## Pool configuration

Object data is stored in segments of up to 8 MiB (Aspen's per-object cap, or less if the data pool's IDA allows
less). On an erasure-coded pool with fixed-size slots (FSIF), each segment takes one slot on each store: configure such
pools with slots sized for the share of an 8 MiB object, since slots larger than that leave part of each one empty for
every segment.
