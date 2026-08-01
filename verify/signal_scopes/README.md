# Signal-scope wake exploration (Lockstep)

A controlled-concurrency model of Belay's signal/await **scope** protocol,
explored with [Lockstep](https://hex.pm/packages/lockstep) — every interesting
interleaving scheduled deterministically instead of sampled by chaos.

`Belay.await/3` reads a priority list of scopes (an optional custom scope, the
job's own `job:<id>`, and its workflow's `wf:<id>`), but a parked row records
only one of them. This model answers what delivery has to match for the park
to be wakeable at all.

Three variants share one model (a serialized "database" process standing in
for Postgres plus the `belay_sig:<scope>` advisory locks); only the delivery
rule and the atomicity of the park differ:

- **`parked_scope_only`** — the rule Belay 1.0.0 shipped: wake only when the
  signalled scope equals the parked one. Lockstep finds the lost wake as a
  deadlock at **iteration 1** and saves the schedule to `traces/`. It is not
  really a race — a workflow-wide release simply never reaches a job parked on
  its own job scope, so with no deadline that job sleeps forever.
- **`scope_set_unlocked`** — delivery matches the whole read set, but the
  park's re-check and the park itself are not serialized against delivery
  (what you get by locking only the parked scope). Lockstep finds the narrower
  race at **iteration 6**: the signal lands in the gap between the re-check and
  the park. This is why the fix locks every scope it is about to park on, not
  just the one it records.
- **`scope_set`** — the shipped fix: delivery matches the whole read set and
  the park holds a lock on every scope in it. **No failing schedule in 400
  explored interleavings.**

Run:

```bash
mix deps.get
mix test
```

Replay a saved failing schedule:

```bash
mix lockstep.replay traces/<file>.lockstep
```

This is a standalone project on purpose: it models the protocol abstractly and
never imports Belay code, so Belay's dependency tree stays untouched.
