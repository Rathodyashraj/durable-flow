<!-- Draft for the author to edit and publish. Numbers are from DEVLOG.md. -->

# What I learned building a durable execution engine in Go

I built DurableFlow, a small Temporal-style workflow engine: you write a Go
function that reserves inventory, charges a card, sleeps, and sends an
invoice, and the engine guarantees it finishes — through worker crashes,
server restarts and network faults — without charging the card twice. It runs
on Go and PostgreSQL, nothing else.

Here are the things I did not expect.

## 1. One transaction buys you most of the correctness

Every change to a workflow run — append history events, update its state,
enqueue the next task, arm its timers — commits in one Postgres transaction.
That single rule deleted a whole category of bugs before I could write them:
there is no state where history says "activity scheduled" but no task exists
to run it. Task queues are tables claimed with `FOR UPDATE SKIP LOCKED`;
`LISTEN/NOTIFY` only shortens the wait (8 ms instead of the 1-s re-check).
A spike claimed ~19,700 tasks per second on a laptop — far more than the
engine needs.

## 2. Exactly-once is a property of the callee, not the engine

The engine can only promise *at least once* for activities. Exactly-once
charges come from the payment provider honouring an idempotency key that is
the same on every retry. My chaos suite found the gap in my own example: if
every attempt's charge committed but every reply was lost, the retries ran
out, the saga released the inventory — and kept the money. The fix was to fix
the key *before* the first attempt, so the compensation can look the charge up
and refund it even though no attempt ever heard back. I would not have found
that by reasoning; I found it because a checker counted charges per workflow.

## 3. A checker that cannot fail proves nothing

The chaos runner kills workers and servers every ~15 s, pauses Postgres,
injects latency and connection resets, and crashes the server at
failpoints — then checks six invariants (no history gaps, nothing lost, at
most one charge per key, no early timers, every history replays, at most one
outcome per activity). The most useful test I wrote breaks the data six
different ways and asserts each break is caught by the right invariant.

## 4. My worst bugs were in the test harness

An interrupted chaos runner left an orphaned child process that kept starting
workflows and killing containers inside the *next* run. A laptop on battery
shut down mid-run. Neither was the engine's fault, both cost a run, and both
taught me to make the harness defend itself (a lock file, sleep inhibition,
healing failpoints off for the grace period).

## 5. Replay is elegant and quadratic

Replay makes workflow code look like straight-line Go: every workflow task
re-runs the function from the start against recorded history. It is also
O(N²) over a run. A sticky cache that keeps paused workflows in memory and
replays only new events cut a 1,600-activity run from 6.8 s of CPU to 13.5 ms
— but end to end, on short runs, it changed nothing, because each step waits
on a database commit. Measure where the time goes before optimising.

## 6. Fencing beats trusting the clock or the lock

A task token names the activity attempt it is for. When a paused worker wakes
up after its attempt timed out, its late answer is rejected. Timer fires claim
their row inside the transaction that applies them, so even two timer owners
apply a timer once — which mattered, because under heavy CPU starvation I saw
two replicas briefly both believe they owned the timers.

## What I'd do next

Fenced per-shard timer leases instead of one advisory lock, batched commits
for workflow-task completions, and an honest benchmark at higher load on real
hardware.

Code, design doc and chaos results: <repository link>.
