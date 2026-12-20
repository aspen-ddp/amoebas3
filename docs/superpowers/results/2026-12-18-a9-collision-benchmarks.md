# A9 collision benchmarks: results

Runs of 2026-12-18 and 2026-12-19, by the design in
`docs/superpowers/specs/2026-12-18-a9-collision-benchmarks-design.md`.

## Summary

| Pattern | Verdict | In one line |
|---|---|---|
| 1. rising-keys (1 and 2 gateways) | **change called for** | 54% of the control at 1 writer, 12-22% from 8 writers on; collides at `object.put`. After split-on-append and one read per PUT: see "Rising keys after the changes" |
| 2. one-upload (1 and 2 gateways) | fine | 93-104% of the control at every concurrency |
| 3. queue | fine | 75-94% of the control |
| 4. delete-objects | **no change of its own; the queue's cap** | both sides delete about 25-27 keys/s; requests of 1000 keys outlast the window from 4 writers on |
| 5. large-puts | fine | 106-154% of the control |
| warp check | passes | warp PUT 180.7 obj/s against the rising-keys control's 186.2 keys/s, both at 16 writers |

Beyond the verdicts, the runs found:

- **Every write that updates one shared object is capped at about 20-25 commits per second on this machine, and most
  of that cap is the disk.** Each commit on a hot object waits for three durable writes in turn on its stores (the
  vote's CRL save, the Accept's CRL save, the backend commit). All three hosts share one consumer NVMe drive without
  power-loss protection, where a flush takes 10-30 ms. On tmpfs the same rising-keys run is 5-10 × faster (below).
  The objects that are shared: an index tree's rightmost leaf (rising keys), the gateway's cleanup queue's rightmost
  leaf (every overwrite and DELETE), and the FSIF pool's single allocation bitmap (every non-inline write). Patterns
  2, 3 and 5 are "fine" because hot and control share the same cap, not because the cap is high
- **Aspen's hosts died of OutOfMemoryError twice.** Under 32 MiB PUTs, from the object cache's default (fixed in
  Aspen d4aa5347; the FalsePin reported then was a store missing a lost prepare's data, mislabelled, also fixed).
  Under delete-objects' prefill, from a burst of allocation finalization actions all running at once on the hosts
  (fixed in Aspen 83fe3c91, FinalizationGates)
- **A TKVL ordering issue in Aspen, open**: running TKVL's split finalization actions in limited batches, instead of
  all at once, leaves a split node unindexed by its upper tier (TKVLBatchSuite)
- **A production race**: concurrent first DELETEs (and first bucket creates, access-key adds and gateway
  registrations) on a fresh gateway or service could fail InternalError. Fixed in f370a76

## Cluster and versions

- Machine: Intel i9-12900K (24 threads), 62 GB RAM, one Samsung SSD 990 PRO 1 TB (ext4), Linux 7.3.0-15
- `scripts/cluster.sh`: three Aspen hosts as processes on loopback (`-Xmx2g`, object cache 512 MB), one storage
  device each on that one drive; metadata pool `validation-pool` (replication 3/2/2, RocksDB); data pool
  `validation-data` (FSIF, random-access-reed-solomon 3/2/2, objects up to 8 MiB, 65536 slots per store). The bench
  runs its gateways in its own JVM (`-Xmx2g`); stamp interval 2 s, data grace period 5 s, cleanup poll 1 s
- amoebas3: commits through 8daee7d. Aspen: d4aa5347 for the large-puts, one-upload (2 gateways) and warp runs,
  83fe3c91 for delete-objects; ec0a45cb (before the cache fix) for rising-keys, one-upload (1 gateway) and queue,
  whose objects are inline or 64 KiB-1 MiB and never came near the heap
- warp v1.8.2

## Command lines

```
scripts/bench.sh all                                  # run 1, 2026-12-18 14:20: rising-keys, one-upload, queue kept
scripts/bench.sh large-puts                           # 2026-12-19 09:38
scripts/bench.sh one-upload --gateways 2              # 2026-12-19 10:53
scripts/warp.sh                                       # 2026-12-19 11:31
scripts/bench.sh delete-objects --repeat 1            # 2026-12-19 13:47 (Aspen 83fe3c91); an attempt at 12:01 ran
                                                      # the hosts out of memory
AMOEBAS3_CLUSTER_DIR=/dev/shm/amoebas3-cluster \
  scripts/bench.sh rising-keys --concurrency 1,16 --repeat 1 --duration 20s   # the tmpfs comparison
```

Defaults: concurrencies 1, 2, 4, 8, 16, 32, 64; warm-up 5 s; window 30 s (delete-objects: 120 s, no warm-up,
concurrencies up to 8); 3 repeats, alternating hot and control; the tables give medians over repeats.

## Tables

Columns: keys per second hot and control, their ratio, p50 and p99 latency in ms, and retries per operation counted
by amoebas3's retry sites (excluding terminal failures).

### 1. rising-keys: PUT `log/%016d` (counter), 1 KiB, against random keys

1 gateway (run 1):

| conc | hot keys/s | ctl keys/s | ratio | hot p50 | hot p99 | ctl p50 | ctl p99 | hot retry/op | ctl retry/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 13.9 | 25.7 | 54.2% | 61.8 | 201.5 | 32.0 | 93.5 | 0.063 | 0.002 |
| 2 | 17.4 | 42.3 | 41.1% | 86.4 | 349.1 | 31.2 | 135.1 | 0.277 | 0.003 |
| 4 | 20.2 | 76.4 | 26.5% | 175.7 | 494.6 | 39.4 | 128.7 | 0.634 | 0.005 |
| 8 | 23.6 | 108.0 | 21.9% | 325.1 | 1070.8 | 72.6 | 150.2 | 1.137 | 0.005 |
| 16 | 29.0 | 186.2 | 15.6% | 482.2 | 1659.2 | 90.3 | 182.5 | 1.675 | 0.006 |
| 32 | 35.5 | 280.4 | 12.6% | 847.9 | 2403.3 | 108.6 | 271.5 | 1.874 | 0.009 |
| 64 | 44.3 | 239.2 | 18.5% | 1418.8 | 3646.8 | 240.7 | 737.5 | 1.888 | 0.012 |

2 gateways (run 1):

| conc | hot keys/s | ctl keys/s | ratio | hot p50 | hot p99 | ctl p50 | ctl p99 | hot retry/op | ctl retry/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 12.9 | 24.4 | 52.9% | 71.8 | 207.6 | 33.3 | 92.0 | 0.047 | 0.001 |
| 2 | 17.7 | 41.4 | 42.8% | 91.0 | 299.7 | 44.0 | 108.9 | 0.244 | 0.003 |
| 4 | 20.8 | 69.0 | 30.2% | 172.8 | 521.6 | 48.4 | 122.6 | 0.637 | 0.004 |
| 8 | 23.9 | 111.0 | 21.6% | 357.0 | 800.3 | 70.7 | 159.8 | 1.059 | 0.005 |
| 16 | 30.3 | 175.0 | 17.3% | 521.7 | 1483.8 | 91.6 | 214.4 | 1.265 | 0.008 |
| 32 | 36.1 | 319.5 | 11.3% | 822.8 | 2372.4 | 95.0 | 317.7 | 1.584 | 0.008 |
| 64 | 38.3 | 326.7 | 11.7% | 1583.3 | 3972.4 | 175.1 | 669.2 | 1.982 | 0.011 |

Verdict: **a change is called for**, at every concurrency, both gateway counts; the collisions are at `object.put`.
See "Rising keys: why" below.

### 2. one-upload: UploadPart of 1 MiB parts into one upload, against one upload per writer

1 gateway (run 1):

| conc | hot keys/s | ctl keys/s | ratio | hot p50 | hot p99 | ctl p50 | ctl p99 | hot retry/op | ctl retry/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 14.1 | 15.2 | 93.0% | 68.7 | 124.2 | 64.3 | 116.0 | 0.013 | 0.009 |
| 2 | 16.2 | 16.3 | 99.6% | 115.8 | 358.1 | 120.0 | 237.5 | 0.046 | 0.025 |
| 4 | 17.8 | 17.6 | 100.9% | 204.0 | 557.8 | 215.2 | 479.6 | 0.097 | 0.056 |
| 8 | 18.2 | 18.6 | 97.5% | 410.7 | 1075.5 | 382.5 | 953.1 | 0.206 | 0.103 |
| 16 | 19.9 | 20.6 | 96.8% | 706.7 | 2063.9 | 670.1 | 1956.4 | 0.382 | 0.326 |
| 32 | 20.8 | 20.4 | 101.6% | 1215.8 | 5136.3 | 1253.2 | 5007.2 | 0.721 | 0.581 |
| 64 | 19.0 | 19.7 | 96.3% | 2671.1 | 11373.3 | 2292.4 | 14479.7 | 1.430 | 1.118 |

2 gateways (2026-12-19):

| conc | hot keys/s | ctl keys/s | ratio | hot p50 | hot p99 | ctl p50 | ctl p99 | hot retry/op | ctl retry/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 11.2 | 11.2 | 100.3% | 84.3 | 158.5 | 88.8 | 157.1 | 0.012 | 0.009 |
| 2 | 16.1 | 16.8 | 96.0% | 122.0 | 261.8 | 117.9 | 233.0 | 0.041 | 0.028 |
| 4 | 17.8 | 18.9 | 94.4% | 214.8 | 449.4 | 204.6 | 401.0 | 0.107 | 0.044 |
| 8 | 20.0 | 20.0 | 100.0% | 384.0 | 817.2 | 372.2 | 873.6 | 0.162 | 0.128 |
| 16 | 19.8 | 19.4 | 101.9% | 741.3 | 2270.2 | 680.6 | 2104.4 | 0.335 | 0.389 |
| 32 | 19.8 | 21.0 | 94.6% | 1219.6 | 5400.0 | 1228.1 | 5334.7 | 0.726 | 0.531 |
| 64 | 18.9 | 19.5 | 97.3% | 2411.1 | 11580.5 | 2356.8 | 13183.6 | 1.283 | 1.050 |

Verdict: **fine**. Both sides stop at about 20 parts/s: the shared-object cap (a part is a non-inline write,
allocating from the FSIF bitmap). The run-1 attempt with 2 gateways was invalid (machine load from other work, about
25 on 24 threads, made stamps miss their deadline) and was rerun on the quiet machine.

### 3. queue: overwrites of 64 KiB objects (each queues a FreeData), drainer on, against the drainer off

| conc | hot keys/s | ctl keys/s | ratio | hot p50 | hot p99 | ctl p50 | ctl p99 | hot retry/op | ctl retry/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 11.9 | 15.1 | 78.8% | 76.6 | 186.3 | 64.4 | 108.8 | 0.003 | 0.000 |
| 2 | 14.7 | 17.4 | 84.5% | 125.3 | 254.4 | 113.5 | 186.9 | 0.016 | 0.007 |
| 4 | 16.1 | 21.3 | 75.5% | 229.3 | 529.6 | 183.3 | 358.8 | 0.053 | 0.040 |
| 8 | 19.7 | 22.0 | 89.4% | 382.6 | 1055.5 | 337.7 | 747.2 | 0.109 | 0.116 |
| 16 | 20.1 | 23.6 | 85.4% | 667.8 | 2218.4 | 594.3 | 1753.4 | 0.262 | 0.210 |
| 32 | 21.3 | 22.9 | 93.0% | 1154.2 | 4704.2 | 1081.5 | 4587.7 | 0.566 | 0.443 |
| 64 | 21.2 | 22.6 | 94.1% | 2086.5 | 12649.5 | 1795.6 | 10822.0 | 1.041 | 1.012 |

Verdict: **fine**. The drainer costs 6-25%. Both sides are at the shared-object cap: every overwrite inserts at the
right end of the cleanup queue and allocates from the bitmap, and the pattern's 1000 keys share few index leaves.

### 4. delete-objects: DeleteObjects of 1000 keys, against single DELETEs at 16 × the writers

One repeat, Aspen 83fe3c91. An operation is a DeleteObjects of 1000 keys on the hot side and one DELETE on the
control's, so keys per second and retries per *key* are the comparison (the design's rule for this pattern).

| conc (hot / ctl writers) | hot keys/s | ctl keys/s | ratio | hot p50 per request | ctl p50 | hot retry/key | ctl retry/key |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 / 16 | 25.0 | 25.8 | 96.9% | 38.3 s | 600 ms | 0.59 | 0.52 |
| 2 / 32 | 16.7 | 26.6 | 62.7% | 74.3 s | 1196 ms | 1.53 | 0.99 |
| 4 / 64 | invalid | 27.3 | - | > 180 s | 2341 ms | - | 1.41 |
| 8 / 128 | invalid | 21.3 | - | > 180 s | 5821 ms | - | 1.55 |

Verdict: **no change of DeleteObjects' own; it runs at the cleanup queue's cap, as single DELETEs do.** Every deleted
key inserts at the right end of the gateway's cleanup queue, the one shared object of both sides, and both delete
about 25-27 keys/s: at 2 writers the two requests deleted 2000 keys in 74 s, 27 keys/s, the control's rate. The 63%
at 2 writers and the invalid points from 4 on are the measurement's granularity, not a collision penalty: a request
of 1000 keys shares the cap with the others in flight, so it takes about 38 s × the writers, and from 4 writers none
completes within the 120 s window and its 60 s grace. The retries per key differ by 0.07 and 0.54, under the rule's 1.
By the letter of the rule the pattern is invalid; what it shows is the queue's cap, which the options below address.

The first attempt (12:01, Aspen d4aa5347) ran the hosts out of memory at 4 writers: see below.

### 5. large-puts: 32 MiB PUTs (4 segments, staged), against the same at distinct keys

| conc | hot keys/s | ctl keys/s | ratio | hot p50 | hot p99 | ctl p50 | ctl p99 | hot retry/op | ctl retry/op |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1.6 | 1.5 | 106.5% | 559.4 | 944.2 | 666.2 | 818.5 | 0.077 | 0.024 |
| 2 | 2.1 | 1.6 | 131.9% | 997.8 | 1224.9 | 1307.0 | 1916.2 | 0.067 | 0.113 |
| 4 | 2.4 | 1.9 | 128.1% | 1642.4 | 2351.4 | 2087.9 | 3915.3 | 0.151 | 0.431 |
| 8 | 2.8 | 2.3 | 121.7% | 2810.9 | 5290.7 | 3068.4 | 6068.7 | 0.235 | 0.424 |
| 16 | 3.2 | 3.0 | 106.6% | 4135.0 | 9711.0 | 5003.1 | 9611.4 | 0.670 | 0.802 |
| 32 | 3.5 | 2.3 | 153.6% | 8463.3 | 18439.6 | 10117.6 | 22931.4 | 1.487 | 1.623 |
| 64 | 2.3 | 2.0 | 111.5% | 22983.9 | 34519.2 | 24990.5 | 32904.2 | 4.013 | 4.589 |

Verdict: **fine**. 50-110 MiB/s on both sides. Retries per operation grow to about 4 at 64 writers on both sides:
each of a large PUT's segments is an allocation from the shared bitmap.

## The warp check

`scripts/warp.sh` (16 concurrent, 60 s each, 1 KiB objects for put and get):

| Benchmark | Result |
|---|---|
| put | 180.7 obj/s (median second 208.0); p50 78.1 ms, p99 321.5 ms |
| get | 2910.6 obj/s; p50 5.2 ms, p99 11.8 ms |
| multipart (download of the assembled object) | 389.7 MiB/s, 77.9 obj/s |

The check passes: warp's PUT (180.7 obj/s) is within a factor of two of the rising-keys control at 16 writers and
1 gateway (186.2 keys/s). The HTTP stack is not the bottleneck.

## Stamp retries and exits

`stamp.retry` and `stamp.exit` were 0 in every run on the quiet machine (large-puts, one-upload with 2 gateways). In run 1, under load from other work, gateways exited for stamps that missed their 4 s
deadline (the bench's 2 s interval; production's default is 5 s and 10 s): the invalid one-upload run with
2 gateways. In the tmpfs comparison's on-disk half, one exit right after the cluster started: a transaction's first
vote took 900 ms and it aborted. A8's watch item (whether the stamp's 25 ms retries win against the sweep's guards)
saw no retries to judge.

## Hosts out of memory, twice

1. **Large PUTs at 16 writers, run 1.** Aspen's object cache defaulted to a quarter of the machine's memory (about
   15 GB) inside a 2 GiB heap; the heap dump held 404 cached 4 MiB FSIF slices. Under the memory pressure a store
   lost a prepare and reported the commit's update as FalsePin. Fixed: Aspen d4aa5347 (the default is a quarter of
   the heap; a store without an update's data reports MissingObjectUpdate) and `cluster.sh` 8ee7ccc. The rerun of
   large-puts at every concurrency had no OutOfMemoryError
2. **delete-objects at 4 writers, fixed.** With the cache bounded at 512 MB, all three hosts ran out of memory again.
   The heap dump of host-b held 5.5 million client-side key-value entries, kept by host-side reads
   (`SimpleReadDriver` under `BackgroundTaskManager`) and TKVL batch updates (`ListBatch`, `TierEngine`) of the
   metadata pool's allocation tree (its root node: 11154 slow-read reports). The mechanism, inferred: the prefill
   splits index nodes at hundreds per minute; each new node's allocation queues a finalization action on a host that
   inserts into the allocation tree; those inserts share the tree's node, so they commit at the shared-object cap;
   the backlog grows without bound, and each pending action holds its own decoded copies (one per store reply) of a
   1 MiB node. Fixed in Aspen 83fe3c91 and 401e8285: a host runs at most 16 AllocationFinalizationActions of a
   pool at once (`FinalizationGates`, host config `finalization-concurrency`; per pool, so that an action never
   waits behind one writing another pool's tree in a lower admission tier); the rest wait holding only their description, and
   their transactions' CRL entries make CRL admission the back-pressure. The rerun reached 8 writers with no
   OutOfMemoryError. Limiting TKVL's split and join actions the same way exposed an ordering issue in TKVL (a split
   node left unindexed by its upper tier, TKVLBatchSuite), so those are not limited; the issue is open

## Rising keys: why

Every PUT of a rising key inserts into the index tree's rightmost leaf, so the inserts are one object's updates,
which Aspen commits one at a time (an object takes its next transaction once the previous commit is persisted).
On top of that cap:

- The leaf (16 KiB nodes, 1 KiB inline entries) splits about every 6 inserts; a split requires the whole node, so it
  collides with the inserts in flight, which then also fail WithinRange against the moved boundary and retry
  (retries per PUT reach 1.9)
- A PUT reads the tree twice (once to check, once in the transaction's attempt), and each call builds a fresh
  TierCache

Even on tmpfs a single rising-key writer keeps only 50% of the random-key control's rate, so part of the cost is
amoebas3's and the tree's, not the disk's.

## Rising keys after the changes

Split-on-append in Aspen's TKVL (Aspen 4cb8b535, e944092a, 5dfdc4c8), its reporting insert (8c6a7fe6), and in
amoebas3 the write-path tier caches (46dfad0) and one leaf read per PUT of a new key (7254c9a). Both runs on
2026-12-19, 1 gateway, the default points (30 s windows, 3 repeats), nothing else loading the machine: before on
amoebas3 1f25f68 and Aspen 4afe8ba2, after on amoebas3 06fe32c and Aspen 8c6a7fe6. Splits are the TKVL splits the
gateway's process planned in the window (counted at planning, so an aborted attempt's split counts too; the splits
of upper tiers, planned on the hosts, are not counted), as end/balanced.

| conc | hot before | hot after | ctl before | ctl after | ratio before | ratio after | hot retry/op before | after | hot splits end/bal |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 12.9 | 14.1 | 23.9 | 28.2 | 53.9% | 49.9% | 0.071 | 0.026 | 32/0 |
| 2 | 17.5 | 19.5 | 43.2 | 57.3 | 40.4% | 34.1% | 0.269 | 0.155 | 85/26 |
| 4 | 20.5 | 23.6 | 70.1 | 100.5 | 29.2% | 23.4% | 0.645 | 0.565 | 148/137 |
| 8 | 24.0 | 25.0 | 108.0 | 176.0 | 22.3% | 14.2% | 1.120 | 1.230 | 107/758 |
| 16 | 29.0 | 31.4 | 178.3 | 292.4 | 16.3% | 10.8% | 1.576 | 1.841 | 74/1559 |
| 32 | 35.4 | 36.8 | 243.0 | 266.3 | 14.6% | 13.8% | 1.545 | 1.622 | 36/876 |
| 64 | 43.6 | 42.4 | 204.7 | 218.4 | 21.3% | 19.4% | 1.881 | 1.834 | 103/1010 |

(keys/s; the verdict is still "a change is called for" at every concurrency.)

Reading:

- **Two of the spec's goals were missed.** The 1-writer ratio fell (53.9% to 49.9%): the hot run gained 9% but the
  control gained 18%. Retries per PUT rose at 8, 16 and 32 writers (1.120 to 1.230, 1.576 to 1.841, 1.545 to
  1.622) and fell only at 1, 2, 4 and 64. Whether those retry differences are beyond the noise of 3 repeats is not
  established: there is one run each side, 3 repeats, medians
- **The read changes help every PUT, so the control gains most.** The control (random keys) rose 18% at 1 writer
  and 64% at 16; the hot run 9% and 8%. The ratio, which the verdict uses, fell for that reason: the hot run
  improved too, but less
- **At 1 writer the end split does what it was for**: every split is an end split (32/0), retries per PUT fell
  63%, from 0.071 to 0.026. The hot p50 (63.5 ms) is still twice the control's (31.9 ms) although only one PUT in
  13 splits: consecutive PUTs to one leaf wait for the previous commit's cycle on that object, which is the
  per-object cap, not the tree
- **From 8 writers on, balanced splits dominate (107 end against 758 balanced at 8 writers, 74 against 1559 at
  16), and the counts allow two readings:**
  - (a) The strict rule rarely fires because a retried lower key commits with a newer timestamp, so its node no
    longer qualifies for an end split
  - (b) An end split leaves its left node 100% full, so every late key must split it (balanced), and concurrent
    attempts on that full node take the whole-node lock and abort each other. At 8 writers about 750 PUTs planned
    865 splits with about 920 retries, nearly every retried attempt planning a split; a balanced split used to
    leave half-full nodes that absorb late keys

  Under (b) loosening the rule would make high-concurrency retries worse. Before anyone loosens it, measure
  committed splits (not only planned) or leaf fill at the end of a run
- The hot run's throughput from 8 writers on is unchanged within noise (25-42 keys/s): one object commits one
  transaction at a time, and only fewer durable writes per commit (option 4) or batching (option 3) raise that

## Disk or code: the tmpfs comparison

The same rising-keys points (20 s window, 1 repeat) with the cluster directory on disk and on `/dev/shm`:

| | disk | tmpfs |
|---|---:|---:|
| hot, 1 writer | 19.2 keys/s, p50 42.8 ms | 107.9 keys/s, p50 6.4 ms |
| control, 1 writer | invalid (a stamp exit) | 214.6 keys/s, p50 4.3 ms |
| hot, 16 writers | 43.8 keys/s | 461.0 keys/s |
| control, 16 writers | 303.3 keys/s | 607.6 keys/s |

Aspen's BackendTiming lines on disk show CRL writes of about 21 ms, RocksDB writes of about 21 ms with batches of
one, FSIF journal writes of about 10 ms and data forces of 13-20 ms. The per-object commit cycle of three serial
durable writes is about 40-50 ms here; on drives with power-loss protection, or one drive per host, it would be a
fraction of that.

## Options for the changes called for

Rising keys:

1. **Split-on-append in Aspen's TKVL**: a leaf that fills at its right end keeps its entries and starts a new empty
   right sibling, instead of halving. Halves the splits for rising keys and leaves full nodes. Small
2. **One read per PUT attempt and a long-lived tree per bucket** in amoebas3. Small
3. **Batching concurrent inserts to the same leaf** into one transaction in the gateway. Large
4. **Fewer durable writes per commit in Aspen** (send the outcome to the stores once the votes decide it, skipping
   the Accept's CRL save; or let the next transaction vote once a commit is applied, before the backend syncs).
   Raises every hot object's cap, not only rising keys'. A protocol change needing a design and a safety argument

The shared-object cap that patterns 2-5 share has its own options: several cleanup queues per gateway (amoebas3),
a sharded FSIF allocation bitmap (Aspen), and option 4.

## Caveats

- One machine, one drive for all three hosts: absolute numbers are this disk's, and the tmpfs comparison shows how
  much. Ratios are the measurement
- One bench JVM drives all writers and runs the gateways; warp, a separate client, agrees with it at 16 writers
- Run 1's rising-keys, one-upload (1 gateway) and queue ran while other work loaded the machine (load average up to
  about 25 on 24 threads); their verdicts are far from the thresholds, so they were not rerun
- delete-objects ran one repeat, not three, and its hot points from 4 writers on cannot complete a request in the
  window. Its teardown no longer
  deletes the prefill's leftover inline keys (8daee7d): at the queue's capped rate that took longer than a point
- Background work (drainer, frees, stamps, splits on the hosts) is not in the retry counts; warp has no warm-up
- The jsonl files under `target/bench/` are appended to; points of aborted attempts were moved aside
