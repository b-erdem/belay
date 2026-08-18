--------------------------- MODULE PreFixCollapseOrder ---------------------------
EXTENDS Naturals, FiniteSets

(***************************************************************************)
(* Journal collapse for nested steps.                                      *)
(*                                                                         *)
(* A step memoizes by name, so deleting its row is safe only if replay can  *)
(* never ask for that name again. Two facts make that decidable:            *)
(*                                                                         *)
(*   1. a step's body is the ONLY place its children are requested;         *)
(*   2. a journaled step returns its memo WITHOUT running its body.         *)
(*                                                                         *)
(* Together: every descendant of a journaled step is unreachable, and       *)
(* nothing else is. The dangerous ordering is collapse-before-journal --    *)
(* the parent's body runs again, asks for a child that is gone, and         *)
(* re-executes a side effect. mutations/PreFixCollapseOrder.tla drops the   *)
(* ordering guard and must violate NoStepRunsTwice.                         *)
(*                                                                         *)
(* MUTANT of NestedCollapse: Collapse no longer requires its root to be     *)
(* present. TLC must report a violation of NoStepRunsTwice.                 *)
(*                                                                          *)
(* Scope: one job, two independent nested subtrees, so the two collapses  *)
(* interleave. Deeper trees are the same argument applied transitively;    *)
(* this checks the argument, not every shape.                             *)
(***************************************************************************)

Steps == {"outer", "i1", "i2", "top", "t1"}
NoParent == "-"

\* Static nesting: whose body requests this step.
Parent ==
  [s \in Steps |-> CASE s \in {"i1", "i2"} -> "outer"
                     [] s = "t1"            -> "top"
                     [] OTHER               -> NoParent]

Children(p) == {s \in Steps : Parent[s] = p}

VARIABLES
  journaled,   \* names ever committed to the journal
  removed,     \* rows a collapse deleted
  execCount    \* [Steps -> Nat] times a body actually ran

vars == <<journaled, removed, execCount>>

\* A row a replay can still read.
Present == journaled \ removed

\* Fact 2: a present memo short-circuits the body.
BodyRunning(p) == p \notin Present

\* Fact 1: children are requested only from inside the parent's body.
Requestable(s) == Parent[s] = NoParent \/ BodyRunning(Parent[s])

\* A parent commits only after the body that requested its children returned.
ChildrenDone(s) == \A c \in Children(s) : c \in journaled

MaxRuns == 2

Init ==
  /\ journaled = {}
  /\ removed = {}
  /\ execCount = [s \in Steps |-> 0]

\* Run a step body and journal it. Reachable whenever no memo short-circuits
\* it -- which, after a crash, is exactly what a retry does.
Exec(s) ==
  /\ s \notin Present
  /\ Requestable(s)
  /\ ChildrenDone(s)
  /\ execCount[s] < MaxRuns
  /\ execCount' = [execCount EXCEPT ![s] = @ + 1]
  /\ journaled' = journaled \cup {s}
  /\ UNCHANGED removed

\* MUTANT: the ordering guard is gone -- children may be collapsed before the
\* parent's journal write commits. This is the natural implementation if you
\* collapse eagerly while the body is still unwinding.
Collapse(p) ==
  /\ TRUE
  /\ Children(p) \ removed # {}
  /\ removed' = removed \cup Children(p)
  /\ UNCHANGED <<journaled, execCount>>

Done ==
  /\ \A s \in Steps : execCount[s] >= 1
  /\ UNCHANGED vars

Next == \/ \E s \in Steps : Exec(s) \/ Collapse(s)
        \/ Done

Spec == Init /\ [][Next]_vars

--------------------------------------------------------------------------

TypeOK ==
  /\ journaled \subseteq Steps
  /\ removed \subseteq Steps
  /\ execCount \in [Steps -> 0..MaxRuns]

\* The property the whole feature rests on: collapsing a journal must never
\* let a step body run a second time.
NoStepRunsTwice == \A s \in Steps : execCount[s] <= 1

\* The structural rule stated directly: a deleted row always sits under a
\* still-present ancestor.
RemovedOnlyUnderPresentAncestor ==
  \A s \in removed : Parent[s] # NoParent /\ Parent[s] \in Present

=============================================================================
