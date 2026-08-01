# Chaos soak report — 2026-08-01

Accelerated chaos soak: 150 workload waves against 3 worker OS processes,
`kill -9` roughly every 4s, 2 full Postgres restart(s) mid-run.
This is the rc gate's accelerated soak; the 48h endurance run remains open.

## Verdict: **PASS**

## Load
- Total jobs processed: 2122 (10 from cron)
- Ledgered by kind: await=300, budget=37, flow=225, parent=150, step=900, uni=50
- Final states: failed=37, succeeded=2085

## Chaos
- Worker kills (kill -9): 107
- Postgres restarts: 2

## At-least-once accounting
- Step bodies executed: 5210 for 5198 distinct steps
- Duplicated step executions (crash windows between side effect and journal
  write): 12 — expected to be > 0 under kill -9 and bounded by the
  kill count; results above prove journaled values stayed correct regardless.

## Invariants
- [x] quiescence
- [x] lost-jobs
- [x] step
- [x] parent
- [x] await
- [x] flow
- [x] flow-order
- [x] uni
- [x] budget
- [x] attempts
- [x] spawn-idempotency
- [x] cron-dedup
- [x] duplicate-rate

## Worker-side observations (from logs)
- Fenced stale acks: 0
- Claim rounds skipped during outages: 30
