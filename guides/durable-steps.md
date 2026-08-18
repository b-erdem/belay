# Durable steps

A plain background job retries *from the top*. That was fine when jobs were
"send an email"; it's ruinous when attempt one spent ninety seconds and $0.40
of LLM tokens before a network blip. Belay's core primitive fixes the unit
of retry:

```elixir
def run(ctx) do
  text    = Belay.step(ctx, :transcribe, fn -> whisper!(ctx.job.input["url"]) end)
  summary = Belay.step(ctx, :summarize, fn -> llm!(text) end, cost: [usd: 0.02, tokens: 1200])

  Belay.step(ctx, :store, fn -> MyApp.Store.put!(summary) end)

  {:ok, summary}
end
```

A step's **committed result is memoized once per job and name**. Its return
value is serialized (`:erlang.term_to_binary/1`) into the journal; every later
attempt that sees that row returns the stored value without executing the
function.

The body itself is at-least-once until that write commits. A crash after an
external side effect but before the journal write can execute the body again.
Use a provider idempotency key derived from `{job_id, step_name}`, or make the
effect naturally idempotent. If the job crashes after `:summarize` has
committed, the retry replays `:transcribe` and `:summarize` in microseconds and
resumes at `:store`.

## Semantics worth internalizing

- **Returned values are memoized — including `{:error, _}` tuples.** If a
  step should be re-run on retry, raise (or let the failing call raise)
  instead of returning an error value.
- **Step names are the identity, and Belay enforces it.** Using one name twice
  in a single attempt returns the first call's value for both, and the second
  body never runs. Belay logs a warning and emits `[:belay, :step, :duplicate]`;
  set `duplicate_steps: :raise` to fail the job instead (the default in 3.0).
  Loop iterations need distinct names: `Belay.step(ctx, "iteration-#{n}", ...)`.
  Re-using a memoized value is a variable binding, not a second call.
- **Values must be term-serializable.** No pids, refs, or functions; there's
  a 1 MB per-value limit to keep the journal honest.
- **An oversized result is final.** The size is only knowable once the body has
  run, so overflow raises `Belay.NonRetryableError` and settles the job on that
  attempt — retrying would re-run the step to produce the same oversized value
  and burn every remaining attempt. Pass `spill:` to store it instead:

  ```elixir
  Belay.step(ctx, :render, fn -> big_pdf() end, spill: &MyApp.Blobs.put/1)
  ```

  The hook receives the value, stores it, and returns a small handle; the
  handle is what gets journaled and returned.
- **A transient failure can be retried in place.** Re-entering through the
  job's own backoff replays every earlier step to arrive back at this one, so
  for failures that are merely flaky, retry the body instead:

  ```elixir
  Belay.step(ctx, :fetch, &pull/0,
    retry: [max: 3, backoff: {:exp, 2}, on: [Req.TransportError]])
  ```

  Exhausting the retries re-raises, so job-level retry still catches it. The
  wait is bounded (half of `lease_ttl` by default) because it holds a worker
  slot — for longer waits use `Belay.sleep/3`, which parks the job instead.
- **Steps are the cancellation and budget checkpoints.** Cooperative
  cancellation and budget limits take effect at step boundaries — long-running
  step *functions* should be as small as the work allows.

## Long-running jobs: collapsing the journal

Nothing bounds journal growth on its own. A job that loops for weeks
accumulates a row per step, and every attempt reads all of them.

Nest the work and collapse what becomes unreachable:

```elixir
def run(ctx) do
  Belay.step(ctx, "phase-1", fn ->
    for item <- items, do: Belay.step(ctx, "item-#{item.id}", fn -> handle(item) end)
  end)

  Belay.collapse_journal(ctx)

  Belay.step(ctx, "phase-2", fn -> ... end)
end
```

Once `"phase-1"` is journaled, its memo short-circuits the body on every later
attempt, so the `item-*` steps inside can never be requested again. Those are
the rows `collapse_journal/1` drops — transitively, and only those. Top-level
steps are kept, because a later attempt can still ask for them.

The rule, and the fact that the parent must commit *before* anything under it
is dropped, are model-checked in `verify/nested_collapse`. Its mutant reaches a
re-run step body in four states.

Two things to know: spend lives on the job row, so budgets are unaffected; and
collapsed steps leave `steps/2` and any replay fixture, so you trade history
for a bounded journal. Collapse also assumes the code between steps is
deterministic — the same assumption replay makes, checkable with
`mix belay.replay --check-determinism`.

## Durable sleep

```elixir
Belay.step(ctx, :send_offer, fn -> send_offer!(user) end)
Belay.sleep(ctx, :cooling_off, 3 * 86_400)
Belay.step(ctx, :follow_up, fn -> follow_up!(user) end)
```

`sleep/3` memoizes its wake time under the given name and parks the job —
no process, no connection, no slot. Deploys and crashes during the three days
don't matter: on wake the replay skips `:send_offer`, passes the recorded
sleep, and runs `:follow_up`.

## Costs and budgets

Steps carry declared cost columns (`usd`, `tokens`). Budgets provide a
fail-after-crossing limit:

```elixir
Belay.insert(MyApp.Belay,
  MyApp.ResearchAgent.new(%{"topic" => topic}, budget: [usd: 5.00, tokens: 500_000]))
```

The engine checks accumulated spend both *before* each unfinished step and
*after* recording its declared cost. The crossing step runs, commits, and then
fails the job with `:budget_exceeded`; later unfinished steps are refused. In
the modeled single-attempt path, overshoot is bounded by one step's declared
cost. The failed job keeps its journal, so `Belay.steps/2` shows exactly what
Belay recorded.

This is not a payment-provider hard stop. Actual usage can differ from the
declared estimate, and a provider charge made in the crash-before-journal
window can repeat. Reconcile actuals with `Belay.debit/3` and use provider
idempotency keys when a true external-spend guarantee matters.

## The journal is a debugging asset

Because every step's value is recorded, `Belay.Replay.dry_run/2` can re-run
a job's *code* against its *journal*: memoized reads return recorded values,
nothing side-effectful executes, and the first thing the recording never saw
is reported precisely. See the moduledoc of `Belay.Replay` — it turns
"what did production actually do?" from archaeology into a function call.
