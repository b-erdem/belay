# Belay — remediation and long-running-work plan

Working plan for the items in the 2026-08-17 assessment. Written for a published library with
users: **nothing here breaks a working setup without a release cycle of warning first.**

Current: `2.0.0`, Elixir `~> 1.15`, 8,636 lines, 187 tests / 0 failures.

---

## 0. Standards this plan must meet

These are Belay's existing standards, taken from the 2.0.0 CHANGELOG. Every item below inherits
them; they are not restated per-item.

1. **Every fix ships with a regression test that fails on the previous version.** Stated in the
   2.0.0 changelog; keep it true.
2. **Every breaking change gets: the behaviour, the *why*, the upgrade path, and a one-line escape
   hatch.** Match the 2.0.0 changelog's voice — it explains reasoning, not just diffs.
3. **Rolling-upgrade safety is documented explicitly**, including whether mixed-version nodes can
   share a database.
4. **No migration unless unavoidable.** "No database migration is required" was a headline feature
   of 2.0.0. Two items below could demand a column; both are designed to avoid it.
5. `@doc` + `@spec` on every public function; `@moduledoc false` on internals. Already consistent.
6. Guides are part of the change, not a follow-up. `guides/` has seven; each item names which it
   touches.
7. Anything that alters the durable-execution protocol gets **DST coverage**, and anything that
   alters commit/resume invariants gets a **TLA+ model update**.

---

## 1. Release train

Three releases. Everything lands additively first, users get a full cycle of warnings with
telemetry to detect exposure, then defaults flip.

| | Contents | Breaking? |
|---|---|---|
| **2.1.0** | duplicate-step detection (warn), step overflow marker, notify batching, step-level retry, `mix belay.replay`, version stamping (opt-in, enforcing) | no |
| **2.2.0** | `Belay.checkpoint/2` + journal collapsing, replay divergence detector | no |
| **3.0.0** | duplicate-step warn → raise | yes, one item |

Rationale for the split: 2.1 is entirely safe to adopt, which means the telemetry that tells users
whether 3.0 will affect them is in their hands for two releases before it matters.

---

## 2. Items

### 2.1 — Duplicate step name within an attempt

**Problem.** Steps are memoized by `(job_id, name)`. Two `step/4` calls with the same name return the
first result silently. `guides/durable-steps.md` makes this the user's responsibility; documentation
does not prevent a wrong answer, and this is the only failure class in Belay that returns plausible
garbage rather than failing.

**Design — the precise rule.** Do *not* raise on any name reuse: calling a step again to re-read its
memoized value is the documented semantic of memoization, and some users will legitimately rely on
it. The bug is narrower:

> Raise when the same step name is requested **more than once within a single attempt**.

Cross-attempt replay is untouched. A genuine "read it again" within one attempt is a variable
binding and always was. This rule has effectively no false positives, which is what makes it safe to
ship on a warn→raise path rather than needing a major on day one.

**Implementation.** A `MapSet` of names seen this attempt, on `Belay.Ctx`. Reset per attempt, not
per job — it must not be persisted, since replay legitimately re-requests every name.

```elixir
# lib/belay/runner.ex, in step/4 before the storage lookup
case Ctx.mark_step(ctx, name) do
  :ok -> :ok
  {:duplicate, _} -> on_duplicate_step(config, job, name)
end
```

**Behaviour by release.**

- **2.1.0** — `Logger.warning/1` naming the job, worker, and step, plus a telemetry event
  `[:belay, :step, :duplicate]` with `%{job_id, worker, step}` so users can alert on it before 3.0.
  Config `duplicate_steps: :warn | :raise`, defaulting to `:warn`.
- **3.0.0** — default flips to `:raise`. Escape hatch stays: `duplicate_steps: :warn`.

The raise message must teach, not just refuse:

```
step "fetch" already ran in this attempt of MyApp.Worker (job 1234).
Step names are the memoization key, so the second call returned the first
call's result. In a loop, use a distinct name per iteration:

    Belay.step(ctx, "fetch-#{i}", fn -> ... end)

To re-use a memoized value, bind it once:

    value = Belay.step(ctx, "fetch", fn -> ... end)
```

**Tests.** Duplicate name in one attempt warns under `:warn` and raises under `:raise`; the same name
across two *attempts* never warns (replay path); telemetry fires exactly once per duplicate; the
existing loop pattern from the guide still passes.

**Docs.** `guides/durable-steps.md` — replace the advisory bullet with the enforced rule and the
telemetry name. CHANGELOG under 2.1.0 "Deprecations", then 3.0.0 "Breaking changes" with the full
why/upgrade/escape-hatch treatment. `@doc` on `Belay.step/4`.

---

### 2.2 — Oversized step result discards completed work

**Problem.**

```elixir
result = fun.()
bin = Belay.Codec.encode(result)
if byte_size(bin) > @max_step_bytes do
  raise ArgumentError, "step #{name} result is #{byte_size(bin)} bytes (limit ...)"
end
```

The check runs *after* the function. The side effect happened, nothing is journaled, the job retries,
the step re-runs, produces an oversized result again, and fails again — every attempt burned on work
that can never be recorded.

**Design.** Journal an **overflow marker** before raising, so the retry short-circuits with the same
error instead of re-doing the work. The marker is a distinct journal entry kind, not a value, so
`Belay.steps/2` and the dashboard can render it honestly ("step produced 4.2 MB, over the 1 MB
limit") and `Belay.Replay` can reproduce the failure without executing anything.

Storage: no schema change — encode the marker as a tagged term in the existing step value column,
tagged so it can never collide with a user value (`{:belay_overflow, byte_size, limit}` under a
private codec tag).

**Optional, same release.** A spill hook so large results are usable rather than merely fatal:

```elixir
Belay.step(ctx, :render, fun, spill: &MyApp.Blobs.put/1)
```

On overflow, `spill` receives the encoded value, returns a reference term, and the reference is
journaled instead. Purely additive; unset means today's behaviour plus the marker.

**Tests.** Oversized result journals a marker and raises; the retry does **not** re-invoke the
function (assert via a counter in the test worker) — this is the regression test that fails on 2.0.0;
`Belay.steps/2` renders the marker; replay reproduces the failure without side effects; `spill:`
journals the reference and the job continues.

**Docs.** `guides/durable-steps.md` — the 1 MB limit section gains the marker behaviour and the spill
hook. `Belay.step/4` `@doc`. CHANGELOG "Fixed" + "Added".

---

### 2.3 — Batch `pg_notify` inside the caller's transaction

**Problem.** `Belay.Txn.notify_in_txn/3` issues one round-trip per distinct queue **inside somebody
else's business transaction**, extending their critical section.

**Design.** One statement regardless of queue count:

```sql
SELECT pg_notify($1, payload) FROM unnest($2::text[]) AS payload
```

Payload construction is unchanged, so the notifier wire contract is untouched and mixed-version
nodes interoperate.

**Tests.** Multi-queue `insert_all/3` in one transaction issues exactly one query (assert with a
counting Postgrex wrapper); listeners on every queue still wake; rollback still wakes nobody.

**Docs.** CHANGELOG "Changed" (performance, no behaviour change). No guide change.

---

### 2.4 — Step-level retry policy

**Problem.** Retry is job-level only. A transient failure in step 7 burns a whole job attempt and
re-enters through the job's backoff, re-running the job's code from the last journaled step.

**Design.** Contained entirely in `Runner.step/4`; no storage change, because only successful results
are journaled.

```elixir
Belay.step(ctx, :fetch, fun,
  retry: [max: 3, backoff: {:exp, 2}, on: [Req.TransportError]])
```

- `max:` attempts **within** the current job attempt
- `backoff:` `{:exp, base}` | `{:const, seconds}` | `fun/1`
- `on:` exception modules, or a `fun/1` predicate; default is any raise

The in-step sleep must respect the job's remaining lease — clamp total in-step retry time to a
fraction of the lease TTL, mirroring the existing chunk-gather clamp (which is already clamped to
half the lease). Exhausting `max:` re-raises the last exception, so job-level retry still applies.

**Interaction with budgets:** each in-step attempt does **not** re-charge `cost:` — cost is charged
once, on the journal write. Document this explicitly; it is the intuitive behaviour but silently
wrong the other way.

**Tests.** Transient failure retried in-step without incrementing `job.attempt`; `on:` filters
correctly; exhaustion falls through to job-level retry; in-step retry never outlives the lease;
budget charged once.

**Docs.** New section in `guides/durable-steps.md`; `guides/comparison.md` — the Temporal row on
per-activity retry becomes accurate. CHANGELOG "Added".

---

### 2.5 — Code versioning for jobs that outlive a deploy

**Problem, and why it is the biggest one.** A job started under v1 and resumed under v2 may request a
different step sequence. Journaled results get re-attributed to the wrong steps, or replay throws
`:missing_step`. For a job that runs minutes this is theoretical; for a mission that waits three
weeks it is **certain** — you will deploy over it. This is Temporal's most-cited operational pain.

**Design — no migration.** Stamp the worker's declared version into the existing `meta` jsonb at
insert (`meta["$v"]`), not a new column. `:fail_fast` does not need an index; add a real column later
only if `:pin` routing demands it.

Declared by the user, never derived from a hash — a hash changes when a comment changes:

```elixir
defmodule MyApp.Mission do
  use Belay.Worker, queue: :missions, version: 3
end
```

On resume, compare the running module's version with the job's stamp:

| policy | behaviour |
|---|---|
| `:fail_fast` (**default when a version is declared**) | settle the job `failed` with a clear error naming both versions; never touch the journal |
| `:ignore` | today's behaviour; the default when no version is declared |
| `:pin` | only claim on nodes serving that version (deferred — needs the column and claim-path work) |

**This is not a breaking change**, because a worker without `version:` behaves exactly as today. That
is what lets it ship in a minor.

**Replay integration.** `Belay.Replay` gains a compatibility check so you can answer *"will v2 safely
resume the v1 jobs currently in flight?"* **before** deploying — run the new code against real
journals from production and report divergence. This is precisely what Temporal's replay tooling
exists for, and Belay is one small step from it.

**TLA+.** The resume-under-changed-code path changes the model's assumptions about which step
sequences a replay may request. Model it and re-check before implementing, per the project's own
spec-first rule.

**Tests.** Version mismatch under `:fail_fast` settles failed without journal mutation; unversioned
workers behave identically to 2.0.0 (regression); replay compat check detects an added, removed, and
reordered step; mixed-version nodes against one database do not corrupt each other (DST scenario).

**Docs.** New `guides/versioning.md` — the deploy story for long-running jobs, with the
"test v2 against in-flight v1 journals" workflow front and centre. `guides/operations.md` gains a
rolling-deploy section. `use Belay.Worker` `@doc`. CHANGELOG "Added", with an explicit note that
existing workers are unaffected.

---

### 2.6 — `Belay.checkpoint/2` and journal collapsing *(2.2.0)*

**Problem.** Nothing bounds journal growth. A long mission accumulates steps forever: replay cost
grows linearly, the row grows, `steps/2` is unbounded. Temporal has continue-as-new because
unbounded history is a hard operational wall.

**Design — better than continue-as-new.** Because Belay's steps are already independently addressed,
the job need not be restarted with new input:

```elixir
state = Belay.checkpoint(ctx, state)
```

Journals `state` as a checkpoint entry, marks every prior step **collapsible**, and replay starts
from the newest checkpoint. Collapsed steps are archived rather than deleted, so the audit trail
survives — which continue-as-new does not preserve.

Retention is a config, not a hard-coded rule: `checkpoint_retention: :archive | {:drop_after, days}`.

**Tests.** Replay after checkpoint starts from the checkpoint; collapsed steps remain readable via
`steps/2`; a crash mid-checkpoint leaves the journal consistent (DST); replay cost is bounded across
1,000 steps with periodic checkpoints.

**Docs.** `guides/durable-steps.md` gains a long-running section. `guides/operations.md` gains
journal-growth guidance. TLA+ update: checkpointing changes the replay-start invariant.

---

### 2.7 — `mix belay.replay <job_id>` — the differentiator *(2.1.0)*

**Why this one matters commercially.** `Belay.Replay` plus `Clock.Sim`, the DST harness, TLA+
(188M states), and lockstep is a deterministic-reproduction story **nobody else in durable execution
ships**. Oban has no replay; Temporal's is aimed narrowly at versioning-safety tests. Today it is an
API. As a workflow it is a reason to choose Belay.

**Design.** The framing is *"a production failure is a test case."*

```
mix belay.replay 1234 --repo MyApp.Repo --out test/fixtures/job_1234.exs
```

1. Fetch the job + journal (read-only; never writes to the source database)
2. Emit a **self-contained fixture** — input, journal, clock, config — with no database dependency
3. Run the worker's code against it deterministically, with every external effect served from the
   journal
4. Report: completed / diverged at step N / blocked on signal

The emitted fixture is a regular ExUnit file, so a production failure becomes a committed regression
test in one command. That is the story.

**Secrets:** journals may contain sensitive values. The task must support `--redact` with the
instance's encryption key handling, and the docs must state plainly what a fixture contains.

**Tests.** Fixture round-trips and reproduces a known failure; divergence is reported with the step
name; redaction removes encrypted values; the task never writes to the source database.

**Docs.** New `guides/debugging.md` built entirely around this workflow, and it should be linked from
the README — this is the feature that differentiates, so it belongs above the fold.

---

### 2.8 — Replay divergence detector for non-determinism *(2.2.0)*

**Problem.** Code between steps re-runs each attempt. A branch on `:rand`, `DateTime.utc_now/0`, or
ambient state diverges across attempts and steps get memoized against the wrong identity.

**Design.** Reuse 2.7's machinery: re-run the journal N times and report any run that requests a
different step sequence. Cheap, deterministic, and it finds real bugs. Ship as
`mix belay.replay <id> --check-determinism`.

A Credo check for `:rand` / `DateTime.utc_now` / `System.system_time` inside `perform/2` is a
possible follow-up; a real sandbox is not worth it in Elixir.

---

## 3. Execution order

Within 2.1.0, order by *unblocking* and by risk:

1. **2.3** notify batching — smallest, no behaviour change, warms up the test harness
2. **2.2** overflow marker — self-contained correctness fix
3. **2.1** duplicate-step detection (warn) — needs `Ctx` change; do before anything else touches `Ctx`
4. **2.4** step-level retry — also touches `Runner.step/4`; land after 2.1 to avoid conflict
5. **2.7** `mix belay.replay` — independent, and it is the release's headline
6. **2.5** versioning — largest; TLA+ first, then implementation

Then 2.2.0 (**2.6** checkpoint, **2.8** determinism check), then 3.0.0 (flip **2.1** to raise).

---

## 4. Definition of done, per item

- [ ] Regression test that fails on the previous released version
- [ ] DST scenario if the durable-execution protocol changed (2.5, 2.6)
- [ ] TLA+ model updated and re-checked if commit/resume invariants changed (2.5, 2.6)
- [ ] `@doc` + `@spec` on every new public function
- [ ] Named guide updated in the same commit, not a follow-up
- [ ] CHANGELOG entry in the 2.0.0 voice: behaviour, *why*, upgrade path, escape hatch
- [ ] Rolling-upgrade note: can mixed-version nodes share a database?
- [ ] `mix format`, Credo, and Dialyzer clean
- [ ] Full CI matrix green (PostgreSQL 14–18)

## 5. Release checklist additions

For 2.1.0, the changelog needs one thing 2.0.0 did not: a **"How to tell if 3.0 will affect you"**
section, telling users to watch `[:belay, :step, :duplicate]` telemetry for the duplicate-step
deprecation. Shipping the detector two releases before the enforcement is the whole point of the
train, and it only works if users are told to look.
