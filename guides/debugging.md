# Debugging: a production failure is a test case

A job failed in production three hours ago. The process is gone, the machine
may be gone, and the logs tell you *that* it failed, not what it saw.

But the journal is still there. Every step the job committed, with the exact
value it returned. That is enough to run the job's code again, locally, and
watch it make the same decisions on the same data.

```console
$ mix belay.replay 4821 --url $DATABASE_URL

replaying job 4821 (MyApp.Reconcile) over 6 steps

diverged at step "settle_v2"

The journal has: fetch, normalize, match, price, settle
Today's code asked for "settle_v2", which production never ran.
```

Nothing executed. Steps, sleeps, and spawns replayed from the recording,
`emit/2` and `debit/3` were inert, and the database was only read. Replaying a
job that is *still running* is safe — no ack, no attempt consumed, no lease
touched.

## The four answers

| | what it means |
|---|---|
| **completed** | today's code walks the path the journal recorded, and returns this |
| **diverged at `<step>`** | the code asked for a step the journal doesn't have |
| **blocked on `<control>`** | the recording stops at a signal or sleep that never resolved |
| **raised** | the code itself raised during the replay |

**Divergence is the interesting one.** It names the exact point where today's
code departs from what production ran — which is also how you answer *"will
the jobs currently in flight survive this deploy?"* before you deploy. Replay a
sample of live jobs against the new code; every divergence is a job that will
break on resume.

## Freezing it as a test

```console
$ mix belay.replay 4821 --url $DATABASE_URL \
    --out test/regressions/job_4821_test.exs

wrote test/regressions/job_4821_test.exs (6 steps)
```

The file is self-contained — the worker, the input, and the journal:

```elixir
defmodule Belay.Regression.Job4821Test do
  use ExUnit.Case, async: true

  @input %{"account" => "ACC-9931"}

  @steps [
    %{name: "fetch", value: <<131, ...>>, usd_micros: 0, tokens: 0},
    ...
  ]

  test "job 4821 replays against its recorded journal" do
    assert {:ok, _result, _trace} =
             Belay.Replay.from_journal(MyApp.Reconcile, @input, @steps)
  end
end
```

No database. No Belay instance. It runs anywhere `mix test` runs, which is what
turns an incident into permanent coverage: fix the bug, keep the file, and the
exact production data that broke you is now in CI forever.

> #### Fixtures carry production values {: .warning}
>
> The step values are copied out of your database and may contain personal data
> or secrets. Review a fixture before committing it, and treat it like any
> other file holding real values. If the instance encrypts at rest, values are
> embedded as stored and replaying them needs the same key.

## From the API

`mix belay.replay` is a wrapper over two functions you can call directly.

Against a running instance:

```elixir
Belay.Replay.dry_run(MyApp.Belay, 4821)
#=> {:blocked, {:missing_step, "settle_v2"}, trace}
```

Against a journal you already hold, with no instance at all:

```elixir
Belay.Replay.from_journal(MyApp.Reconcile, input, steps)
```

`from_journal/4` is what the generated fixture calls. It stands up an ephemeral
in-memory instance for the duration and tears it down afterwards, so it is safe
to call from a test, a script, or an IEx session on a laptop with no database
configured.

## Checking that replay is trustworthy at all

Everything above assumes the code between steps is deterministic. When it is
not, replay is not just unhelpful — it is quietly wrong: a branch on `:rand`,
on the wall clock, or on ambient state makes a later attempt take a path the
original never did, and steps get memoized against the wrong identity. Nothing
raises. The job simply produces a different answer than its journal says it did.

```console
$ mix belay.replay 4821 --url $DATABASE_URL --check-determinism

replaying job 4821 (MyApp.Reconcile) 3 times

non-deterministic: runs asked for different steps

  one run:     fetch, normalize, price_live
  another run: fetch, normalize, price_cached

Code between steps took a different path on the same journal. Look for :rand,
the wall clock, or ambient state driving a branch.
```

Divergence here is proof of non-determinism. Agreement is not proof of the
opposite — it is a cheap, real check, not an exhaustive one. `--runs N` raises
the number of attempts if a branch is rarely taken.

## Why this works

Belay journals the *result* of every step, not just that it ran. Replay is
therefore not a simulation — it is the same code, taking the same branches, on
the same values, because every value it reads is the value production wrote.

The one thing replay cannot reproduce is work that was never journaled: code
*between* steps runs again for real during a replay. If that code is
non-deterministic — a branch on `:rand`, on the wall clock, on ambient state —
a replay may take a path the original never did. Keeping decisions inside steps
is what makes replay trustworthy, and is a good idea for
[durability](durable-steps.md) anyway.
