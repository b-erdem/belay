# Nested-step collapse

Why a long-running job can drop most of its journal without ever re-running a
step body.

## The problem

Steps memoize by name. A job that loops for weeks accumulates journal rows
without bound: replay reads all of them on every attempt, `Belay.steps/2`
grows unbounded, and the table does too.

Deleting rows is the obvious fix and the obvious way to corrupt a job. If a row
is gone and the code asks for that name again, `step/4` sees `:none` and **runs
the body**. For a step that charged a card or called an API, that is the worst
failure this library has.

## The rule

Two facts make the safe set decidable:

1. a step's body is the **only** place its children are requested;
2. a journaled step returns its memo **without running its body**.

Together: every descendant of a journaled step is unreachable on replay, and
nothing else is. So a row may be dropped exactly when it has a present
journaled ancestor.

The dangerous ordering is the reverse — collapsing before the parent's journal
write commits. Then the parent's body runs again, asks for a child that is
gone, and re-executes it.

## What was checked

`NestedCollapse.tla` models one job with two independent nested subtrees, so
the collapses interleave. TLC explored the complete state graph:

**24 distinct states (57 generated), depth 8, zero violations.**

| Checked property | Claim inside the abstraction |
|---|---|
| `NoStepRunsTwice` | Collapsing a journal never lets a step body run a second time. |
| `RemovedOnlyUnderPresentAncestor` | Every deleted row sits under a still-present ancestor. |
| `TypeOK` | The bounded state stays within its declared domains. |

## The mutant

`mutations/PreFixCollapseOrder.tla` drops the ordering guard — children may be
collapsed before the parent commits, which is the natural implementation if you
collapse eagerly while the body unwinds. It is checked against
`NoStepRunsTwice` alone, so what it proves is the consequence, not a
restatement of the rule:

```
Error: Invariant NoStepRunsTwice is violated.
State 1: execCount = [outer |-> 0, i1 |-> 0, ...]
State 2: <Collapse>          \* children removed while outer is still uncommitted
State 3: <Exec>  execCount = [i1 |-> 1, ...]
State 4: <Exec>  execCount = [i1 |-> 2, ...]   \* the body ran twice
```

Four states from `Init` to a repeated side effect.

## Scope, honestly

One job, two levels of nesting, no concurrency. Deeper trees are the same
argument applied transitively; this checks the argument, not every shape. It
says nothing about the SQL that implements the rule — that is what the
adapter-equivalence and DST suites are for.

It also assumes the program is **deterministic**: the model has a fixed parent
relation, so it cannot express code that asks for `inner` outside `outer` on a
later attempt. Collapse inherits that assumption from replay itself, which is
why `mix belay.replay --check-determinism` exists.
