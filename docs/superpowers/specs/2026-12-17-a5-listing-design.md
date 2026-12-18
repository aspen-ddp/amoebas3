# A5: Listing

Date: 2026-12-17. Status: approved. Chunk A5 of `2026-12-16-s3-server-design.md`; builds on A1
(`2026-12-17-a1-aspen-backend-design.md`), A2, A3 and A4, which this design follows and does not repeat.

## Intent

Make ListObjects V1 and V2 work over a bucket's index tree: prefix, delimiter and common prefixes, `after` (the
library maps markers, `start-after` and continuation tokens onto it) and `max-keys`, with S3's exact semantics and
order. Tombstones read as absent. A delimiter listing seeks past each common prefix instead of walking it (the
outline's Phase 1 promise).

## Goals

- `AspenBackend.listObjects` answers the library's `ListObjectsRequest` contract; the testkit's
  `ListingConformance` passes against it, and V1/V2 work over HTTP
- Strong consistency: the record and every index node a listing reads are settled reads, so any PUT or DELETE
  already answered is reflected
- A common prefix spanning many nodes costs one descent, not a walk of its nodes
- S3's listing rules live in one place, the library

## Non-goals

- ListMultipartUploads and ListParts (A6). The pager below is generic, so A6 can reuse it over the uploads tree
- Bounding the time a page spends stepping over tombstones. A long run of tombstones makes a page slow until A7's
  queue purges them. Ending a page early at a tombstone is ruled out: V1 clients without a delimiter use the last
  key returned as the next marker, so a short or empty truncated page must still end on a listed item
- Versions (`ListObjectVersions`, Phase 3)

## Anti-goals

- Grouping rules (skipping `after`'s group, counting entries and prefixes together, `truncated`) written a second
  time in amoebas3
- A listing that reads every node of a large common prefix
- A listing that misses an answered write, or fails silently on an unreadable entry

## Decisions made with the user

1. **An incremental pager in the library.** `Listing.page` takes a synchronous `Iterator`, which does not fit an
   asynchronous walk that stops and re-seeks. The library gains a push-style pager that is handed one key at a
   time and says what to do next; `Listing.page` is reimplemented over it, so the in-memory backend and the
   conformance suite are unchanged

## Approaches

- **Chosen: an incremental pager in async-s3-server** (decision 1). One implementation of the rules, reusable by A6
  and by any backend with an asynchronous ordered scan. Costs a library change and a `publishLocal`
- Rejected: duplicating the grouping logic in amoebas3. No library change, but two copies of protocol rules that
  can drift, against CLAUDE.md's "fixes to the protocol belong in async-s3-server"
- Rejected: collecting a batch of raw keys and handing it to `Listing.page`. The walk still has to know when a page
  is full and when to seek, so it would need the grouping rules anyway

## The library: `Listing.Pager`

In `io.github.aspen_ddp.asyncs3.storage.Listing` (names are the builder's):

- `Listing.Pager[A](prefix, delimiter, after, maxKeys)` is a mutable pager, not thread safe (one per
  listing)
- `pager.start: String` is where the scan begins (`Listing.start(prefix, after)`)
- `pager.offer(key, value): Step` for each key in `Utf8Order`, keys distinct. A backend may leave keys out (a
  tombstone, the keys it seeks past) as long as the rest are in order. `Step` is one of:
  - `Continue`: offer the next key
  - `SkipGroup(group)`: the key started (or fell in) the common prefix `group`, and every key starting with `group`
    will be ignored; a backend may seek to the first key past them, or keep offering (they are ignored)
  - `Done`: the page is complete (full with one more item seen, or past `prefix`); offer nothing more
- `pager.result: ListingPage[A]` at the end of the scan, whether it ended on `Done` or ran out of keys
- `Listing.page` becomes a loop of `offer` over the iterator, stopping at `Done`; its behaviour and its "reads no
  further than it must" property are unchanged
- `Listing.successorBytes(group): Array[Byte]`, the least byte string greater than every key starting with
  `group`, for backends that seek by UTF-8 bytes: `group`'s UTF-8 bytes with the last byte incremented (UTF-8 has
  no 0xFF byte, so there is no carry; the result need not be valid UTF-8, which a byte-ordered seek does not mind)
- Library tests: the existing `Listing.page` tests unchanged and passing; new pager tests for each `Step`, for
  `SkipGroup` on the group of `after`, for keys omitted by the caller, and for `maxKeys` 0

## amoebas3: `ObjectStore.list` (or a `Listings` object in `objects`)

- Settled read of the bucket record; `NoSuchBucket` if absent. A bucket being deleted lists as `get` does today
- The index tree, settled. (amended, final review) Each node read gets its own read deadline
  (`buckets.indexTree(name, record, deadlinePerRead = true)`, through `PerReadSettledReader`): one deadline for the
  whole page could fail a large page with the same 503 on every retry, and `GatewayConfig.readDeadline` is documented
  as the wait of each settled read
- A loop of walks. Each walk is `foreachFrom(seekKey, fn, stopWhen)`, starting at the pager's `start`
  ((amended, final review) at `pager.startBytes`: past the group of `after` when it falls in one):
  - `fn` must tell a tombstone from an entry during the walk (tombstones are not offered), so it parses, but never
    throws: per the A2 note on swallowed callback failures, it parses inside a `Try`, and a value that does not
    parse is recorded in a variable that stops the walk; the listing then fails with `InternalError`
  - A tombstone is skipped. An object entry is offered to the pager as `(key, entry)`
  - On `SkipGroup(g)`: if the last key of the node `fn` was handed starts with `g`, every key left in that node is
    in the group, so stop this walk and start the next at `successorBytes(g)`. Otherwise keep walking: the
    remaining keys are in memory, and the pager ignores the group's keys
  - On `Done`: stop
  - `stopWhen` reads the flag `fn` sets
- After the last walk: `pager.result`, entries mapped to `ObjectInfo` through `IndexEntries.info`, into
  `ListObjectsResult(objects, commonPrefixes, truncated, nextAfter)`
- A settled read reaching its deadline fails with `ServiceUnavailable` (503), as other reads do
- Concurrent splits and joins: `foreachFrom` already restarts from the last key handed out when a node it was about
  to read was deleted (`TierEngine.walk`), so a page sees each key once

## Tests

- `AspenConformanceSuite` mixes in `ListingConformance`
- A listing suite in amoebas3 for what the conformance suite cannot see:
  - tombstones are skipped, including a run of them across a page boundary and a page of only tombstones
  - a common prefix spanning several index nodes is crossed by a re-seek: count node reads (or walks) with a seam,
    small tree nodes so a few hundred keys span many nodes
  - a common prefix that ends inside a node keeps walking (no re-seek)
  - keys with multi-byte UTF-8 (U+E000-U+FFFF and above U+FFFF) list in UTF-8 byte order
  - an unparsable index value fails the listing rather than being skipped
  - strong consistency under `LaggingStores`: a PUT and a DELETE answered before the listing are reflected
- Over HTTP: V1 and V2 with a delimiter through `AspenBackendHttpSuite`
- `PinAudit` is unaffected (listings write nothing)

## Left to the builder

- Names in the library and in amoebas3, and whether the listing code sits in `ObjectStore` or its own object
- How a test counts re-seeks
- Whether `Pager` also serves A6's ListMultipartUploads now or is extended there
