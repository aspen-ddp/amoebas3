# Take-over of dead gateways, and removing a gateway

Date: 2026-12-27. Status: implemented. It was item 10 of Phase 2 (`Todo.txt`).

"Decided" marks what the user decided; "shown" what was proposed to the user, who did not object; "my call" a choice made
while writing this, open to correction.

## Intent

A gateway that goes down for good leaves its cleanup queue, in-flight tree, durable tasks and waiting list behind. Space
leaks, bucket deletions never finish, and objects are never rewritten. The other gateways must notice, and finish that
work. Lifecycle rules (item 11) need the same: a periodic task must not depend on one gateway staying up.

## Goals

- The work of a gateway that is down is done by another gateway of its service, without an operator
- It is caretaking (decided): the gateway keeps its identity, and gets its work back when it returns, however long it was
  away. An ordinary restart of a gateway under caretaking succeeds without `--force`
- No data is lost, and nothing in use is freed, when the gateway was only slow, when the caretaker dies or is slow, or
  when both processes run at once
- `gateway-list` shows who looks after whom (shown)
- `gateway-remove` retires a gateway for good (decided)

## Non-goals

- Serving the absent gateway's requests: clients reach another gateway through a load balancer or DNS
- Balancing: several absent gateways may end up with one caretaker, and stay there
- Automatic removal of gateways that never return
- Having a DeleteBucket sent to one gateway wait for a deletion another runs: it answers OperationAborted, as today

## Anti-goals

- A restart that is refused, or waits before serving, because a caretaker holds the stamp
- A caretaker's trouble with another gateway's work ending the caretaker's own process
- A second set of rules for running a gateway's work beside those of a restart

## Approaches

- **A. The survivor runs the absent gateway's background work in its own process (decided).** It takes the gateway's
  stamp as a restarted process would, and after the settle period runs its tasks, drainer, sweep and repacker. Nothing
  moves, the protections of a restart (A8) apply as they are, and a caretaker's death is the same case again. The cost
  is a stamp and a set of polling loops per absent gateway
- B. Moving the entries into the survivor's own queue and lists: one set of loops, but each kind of entry needs a move of
  its own (purges, tasks and rewrites name their gateway or list), and a crash midway, or a slow gateway still adding
  entries, makes new cases. It suits a permanent take-over better
- C. Every survivor works on the queue, with no owner: no hand-over, but they collide on every entry, and nothing guards
  the in-flight sweep

## The stamp

`GatewayStamp` gains `caretaker`: the id of the gateway whose process looks after this one (16 UUID bytes), empty in the
stamp of the gateway's own process. The rest is as in A8. Every write of the stamp still requires the revision last seen,
which decides every race below.

`Liveness` is used by a caretaker too, with these differences:
- Its first stamp requires the revision the watcher saw unmoved, or no stamp if there was none. If another process wrote
  it meanwhile, the take-over is dropped quietly
- When it can no longer hold the stamp (another process wrote it, or no stamp committed for two intervals), it stops that
  gateway in this process (`Gateway.stop`), not the process. A caretaker frozen or cut off thus gives up on waking, and
  its own gateway's stamp ends the process under the existing rule

## Noticing and taking over

A new watcher (`Caretaker`, in the `gateway` or a new package) is started by `Serve` with the background work, once the
gateway has settled.

- **Look.** Every quarter of `takeOverAfter` (my call), with some random jitter, it reads the gateway registry and each
  other gateway's stamp, settled. For each it keeps the stamp's revision and when, by its own monotonic clock, it first
  saw it. Wall clocks and `written_millis` play no part. A read that fails, or a stamp that does not parse, is logged,
  affects no other gateway, and leaves what was remembered
- **Dead** is a stamp at one revision for `max(takeOverAfter, 3 × the interval it records)`. `takeOverAfter` is a new
  setting, default 1 minute (shown), `--take-over-after`. A holder exits by itself after two of its intervals without a
  stamp, so such a gateway has exited, or is frozen. A registered gateway without a stamp is judged alike, on its absence
- **At most one take-over per look** (shown), so that several dead gateways tend to spread over the survivors. Whoever
  writes the stamp first has it; the others see it move
- **Taking over**: load the gateway from the registry, write the marked stamp, keep stamping, and after the settle period
  (three times the longer of the two intervals, as for a restart) start its background work. A task the dead gateway
  enrolled must be found even if it was enrolled late: see "Tasks"
- **Loading never registers.** `Gateway.start` registers an id it does not find; a take-over must fail instead, as the
  gateway may have been removed since the look
- The caretaken gateway runs with the caretaker's own settings, but for its id and name. `dataGracePeriod` is the same on
  every gateway of a service already
- A take-over that fails (a damaged state object, say) stops that gateway here, is logged, and is tried again with the
  drainer's backoff (5 s doubling to 5 min)
- A caretaker keeps the gateway until it loses the stamp, also when nothing is left to do (shown): a slow process may
  still add entries, and they are then handled

### Tasks

`SimpleTaskExecutor.resumeTasks` resumes what the executor object listed when the executor was opened. A process that was
slow may enrol a bucket deletion after that. So the background work of every gateway, caretaken or not, also calls
`takeOverTasksEvery` (Aspen's public call for executors several processes share), at `takeOverAfter` (my call).
`BucketDeletionTask` already allows two processes to run one task. This also closes the same gap for a `--force` start
today. `BucketDeletionTask` finds its gateway through `Gateway.lookup`, which finds a caretaken one as it is started here.

## The gateway returns

`serve` starts and listens as today, then:
- It finds a stamp with a caretaker: it takes it at once, without a watch. The settle period then runs as today, by whose
  end the caretaker has seen its stamp gone and stopped, or is frozen
- Its stamp moves while it is watching, and the new one names a caretaker: likewise, instead of refusing. A caretaker took
  over during the watch
- Its write fails because the caretaker stamped in between: it reads again, and takes the stamp again while it names a
  caretaker. If it now names none, a second process of this gateway won: it refuses and exits, as today
- `--force` is unchanged

Until its first stamp commits, the caretaker's sweep may retire the returning process's large uploads. They fail 503 and
the client tries again. A8 accepts the same for a start that watches; here the time is one transaction.

After it stops, a caretaker's handlers, task steps and rewrites under way run to their end beside the returned gateway's.
All of them allow that; the sweep, which would not, requires the stamp.

## A gateway that is slow, not dead

What protects each part, once a caretaker holds the stamp of a process that still runs:

| Work | Why both may run |
|---|---|
| Requests | They only add to the queue, tree and lists, which stay where they are |
| Large uploads and Completes | The caretaker's sweep retires them, and they fail 503. The commit requires the in-flight entry's revision, so it either commits or is retired |
| Cleanup handlers | Each step decides from settled reads, and the last deletes the entry under its revision |
| Bucket deletion tasks | Each step commits under the step key's revision |
| Rewrites | Each segment and the switch are written by one of them |
| The slow process's own sweep | Requires its own stamp's revision, so it retires nothing |

The slow process exits at its next stamp, or two intervals after its last. If something restarts it, it takes its work
back as above.

If the caretaker dies, both its own stamp and the caretaken one stop. A third gateway finds both, and takes them over in
two looks. If none is left, the work waits for the next gateway to start, whichever it is.

## gateway-list

Each line gets the caretaker after the stamp's age: its name, or its id if it has none, or `-`. The waiting rewrites stay
the last column, which `scripts/repack.sh` reads.

## gateway-remove

`amoebas3 gateway-remove <service> <gateway>`, by name, or by id for one without a name. It removes only a gateway that is
not running and has nothing left to do (shown):

1. It counts the entries of the cleanup queue, the in-flight tree (tombstones included) and the waiting list, and the
   pending tasks. If any are left it refuses, printing the counts and that a running gateway of the service will finish
   them. That can take a while: a waiting rewrite falls due two data grace periods after its Complete, and what it
   replaced is freed one later, so up to about 45 minutes with the default of 15
2. It takes the stamp as a caretaker would, naming itself by a random id: at once if the stamp names a caretaker, else
   after the watch of a normal start, refusing if the gateway itself stamps. It then holds the stamp for the settle
   period, doing no background work, so that no other process still adds entries
3. It counts again, and refuses as in 1 if something was added. A caretaker takes the gateway back a minute later
4. One transaction removes the gateway from the registry, its name from the name registry, and every key from the state
   object. It requires the stamp's revision, the executor object's revision, and that no task object holds a task, so a
   bucket deletion enrolled since the count makes the removal fail
5. It frees the state object, the waiting list's object, the executor object with its pooled task objects, and the empty
   trees' nodes. A crash between 4 and 5 leaks these few small objects (my call)

A process of the gateway that was frozen, or had loaded it but not stamped, may wake after step 4. Its requests that
queue something find no queue, and fail. Two writes would not notice, so both must also require the state object's id key,
at the revision read when the gateway was loaded (my call):
- **The first stamp**, forced or not. It is written over an absent stamp as replay-safe because a stamp is never deleted,
  which step 4 makes untrue. A process that finds the id key gone exits, saying that the gateway was removed
- **DeleteBucket's mark**, which writes the bucket and a task object only. Without this the bucket would stay marked for a
  task nobody runs: no write to it, and no later DeleteBucket, would succeed. With the id key gone the request fails, not
  retried, and the bucket is untouched

Emptying the state object comes before freeing it because a transaction cannot both require a key of an object and
change the object's refcount. A gateway that returns before 4 takes its stamp, and the removal fails, changing nothing. One
that starts after 4 registers anew under the name. An entry added between the count in 3 and the commit in 4, by a process
frozen for longer than the settle period, is lost: that leaks space or leaves a tombstone, and never frees data in use (my
call to accept).

A command that is interrupted before 4 changed only the stamp. A gateway whose state object is damaged cannot be removed
(non-goal).

**Aspen** has no call to unregister an id. It needs a public one beside `prepareRegisterId`:
`prepareUnregisterId(namespace, name, objectId)`, which removes the name if it is registered to that id, and is pinned.

## Benchmarks

`bench` leaves finished gateways behind, which the cluster's own gateway would now look after while later points are
measured. `scripts/bench.sh` therefore starts it with a `--take-over-after` longer than any run (my call).

## Testing

In `sbt test`, with short intervals and the fixtures of `LivenessSuite`, `ServeSuite` and `OtherProcess`:
- A dead gateway's queue, in-flight entry, bucket deletion and waiting rewrite are each finished by another
- A gateway that stamps is never taken over; one with a longer recorded interval is given that longer time; a gateway
  that never stamped is taken over
- Two watchers, one dead gateway: one takes it. Two dead gateways: at most one per look
- A slow gateway: its running upload fails cleanly, its commit and the retirement race with one winner, its late queue
  entry and late task are handled
- The caretaker dies: a third takes both. The caretaker cannot stamp: it stops that gateway only, and still serves
- A return while caretaken, during the caretaker's first stamp, and two returns at once
- `gateway-remove`: refused while running, and with each kind of work left; a return in the middle wins; the name can be
  used again; nothing is left of the gateway's objects; a process that loaded the gateway before the removal can neither
  stamp nor mark a bucket after it; a mark between the count and the removal makes the removal fail

On three hosts, a new `scripts/takeover.sh` starts a second gateway, `kill -9`s it with uploads, deletes and a bucket
deletion in progress, and checks that the first finishes all of it (`gateway-list` shows the queue at 0, the bucket is
gone), that a restart gets its work back, and that `gateway-remove` then works on it once stopped. `scripts/cluster.sh`
may need a way to start a second gateway. The s3-tests pass lists do not change.

## Done

- All of the above tested, in both ways
- `CLAUDE.md` and `README.md` say what a caretaker does and how to retire a gateway; Aspen's docs name the new call
- Item 10 leaves `Todo.txt`, and "Failure detection of down gateways" leaves `Backlog.txt`

## Left to the builder

- Class names and packages, how `Liveness` is told which of its two uses it serves, and the log messages
- The size of the jitter
- Which seams the tests need
