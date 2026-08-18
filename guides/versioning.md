# Versioning: deploying over work that is still running

A job that finishes in two seconds is never a deploy problem. A job that waits
three days for a signal, or three weeks for a filing, absolutely is — you *will*
deploy over it, and the code that resumes it will not be the code that started
it.

That matters because Belay replays a job's journal by step name. If the new code
asks for a different sequence of steps than the old code committed, the journal
no longer describes the program being run.

## Declare a version

```elixir
defmodule MyApp.Reconcile do
  use Belay.Worker, queue: :missions, version: 3
end
```

The version is recorded on every job this worker inserts. When a later attempt
picks the job up, Belay compares the version stamped on the row against the
version the running code declares, and refuses to resume a mismatch:

```
version mismatch: job 4821 was created by MyApp.Reconcile version 2, but this
node runs version 3. Resuming it could replay the journal against a different
step sequence. Deploy the old version to drain in-flight jobs, or set
version_mismatch: :ignore to run it anyway.
```

The job settles `failed` on that attempt without running the worker, and
`[:belay, :job, :version_mismatch]` fires.

**Declare it as a number you bump by hand, not a hash of the module.** A hash
changes when a comment changes; the question being asked is "did the step
sequence change", and only you know that.

## When it does not fire

This is deliberately conservative, so that adopting it cannot break a working
deployment:

- **A worker with no `version:`** behaves exactly as it always has. Nothing is
  stamped, nothing is compared.
- **A job inserted before you added `version:`** carries no stamp, so it resumes
  normally. Adding a version does not fail your backlog.
- **`version_mismatch: :ignore`** on the instance turns the check off entirely.

Only a job that *has* a stamp, running against code that *declares* a version,
with the two differing, is refused.

## The deploy question, answered before you deploy

Bumping the version tells you a mismatch happened. It does not tell you whether
the mismatch would actually have broken anything — plenty of worker changes are
perfectly safe to resume into.

For that, replay the new code against the journals of jobs that are in flight
right now:

```console
$ mix belay.replay 4821 --url $DATABASE_URL

diverged at step "settle_v2"

The journal has: fetch, normalize, match, price, settle
Today's code asked for "settle_v2", which production never ran.
```

`completed` means this job resumes cleanly under the new code. `diverged`
names the exact step where it would not. Sample the parked jobs for a worker,
replay each, and you have a direct answer rather than a guess. See the
[debugging guide](debugging.md).

That is also the honest way to decide whether a change needs a version bump at
all: if nothing diverges, the change is resume-safe.

## Draining instead

The other half of the answer is operational. When a change *is* breaking:

1. Bump `version:`, so in-flight jobs fail loudly instead of resuming into code
   that does not match their journal.
2. Keep nodes running the old version until the parked jobs drain — they still
   claim and finish their own jobs, since the stamp matches their code.
3. Retire the old nodes once the backlog is empty.

Jobs that failed on a mismatch are ordinary failed jobs: `Belay.retry_job/2`
puts one back once compatible code is running.

## What this does not do yet

`:pin` — routing a job only to nodes serving its version — is not implemented.
It needs the version in an indexed column rather than `meta`, and a claim-path
change, and neither is worth doing before someone actually needs it. Until then
the choice is fail-fast or ignore.
