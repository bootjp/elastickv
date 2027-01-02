import Std

/-!
Local decision rules for optional latency improvements. All decisions use
fresh authoritative state at the point of effect. This file checks the rules
in isolation. It does not prove their callers obtain such state atomically,
that a quorum is available, or that the Go paths implement these rules.
-/
namespace RaftWriteGuards

namespace Sync

-- One obligation for each retained file touched by the save. A cut needs
-- both the sealed segment and the new segment, plus separate directory sync.
structure Span where
  owner : Nat
  sequence : Nat
  segment : Nat
  endOffset : Nat
  deriving DecidableEq

def covers (evidence need : Span) : Bool :=
  evidence.owner == need.owner && evidence.sequence == need.sequence &&
  evidence.segment == need.segment && decide (need.endOffset ≤ evidence.endOffset)

def reuse (required synced : List Span) (dirsDurable : Bool) : Bool :=
  dirsDurable && !required.isEmpty &&
  required.all (fun need => synced.any (fun done => covers done need))

theorem every_span_covered {required synced : List Span} {dirs : Bool}
    (ok : reuse required synced dirs = true) :
    dirs = true ∧ required ≠ [] ∧ ∀ need ∈ required, ∃ done ∈ synced,
      done.owner = need.owner ∧ done.sequence = need.sequence ∧
      done.segment = need.segment ∧ need.endOffset ≤ done.endOffset := by
  simp [reuse, covers, List.all_eq_true, List.any_eq_true] at ok
  exact ⟨ok.1.1, ok.1.2, fun need member => by
    obtain ⟨done, mem, ⟨⟨ho, hs⟩, seg⟩, pos⟩ := ok.2 need member
    exact ⟨done, mem, ho, hs, seg, pos⟩⟩

theorem cut_requires_new_segment :
    let old : Span := ⟨3, 7, 41, 4096⟩
    let fresh : Span := ⟨3, 7, 42, 64⟩
    reuse [old, fresh] [old] true = false ∧
    reuse [old, fresh] [old, fresh] false = false ∧
    reuse [old, fresh] [old, fresh] true = true := by decide

end Sync

namespace Transfer

structure Sample where
  term : Nat
  voter : Bool
  recent : Bool
  matched : Nat
  ready : Bool   -- fresh disk/apply headroom sample for a planned move

def eligible (term last lag : Nat) (x : Sample) : Bool :=
  x.term == term && x.voter && x.recent && decide (last ≤ x.matched + lag)

-- Metrics may order candidates arbitrarily. Sample again at dispatch.
def choose (order : List Nat) (current : Nat → Sample) (term last lag : Nat) : Option Nat :=
  order.find? (fun id => (current id).ready && eligible term last lag (current id))

theorem ranking_cannot_bypass_eligibility {order : List Nat} {current : Nat → Sample}
    {term last lag id : Nat} (picked : choose order current term last lag = some id) :
    (current id).term = term ∧ (current id).voter = true ∧
    (current id).recent = true ∧ last ≤ (current id).matched + lag := by
  have h := List.find?_some (show
    order.find? (fun i => (current i).ready && eligible term last lag (current i)) = some id from picked)
  simp [eligible] at h
  exact ⟨h.2.1.1.1, h.2.1.1.2, h.2.1.2, h.2.2⟩

end Transfer

namespace HLC

-- One already bootstrapped authority. A waiter sees the same attempt but
-- may have a different wall time and a different last-issued timestamp.
structure Authority where
  epoch : Nat
  targets : List Nat
  deriving DecidableEq

structure Attempt where
  authority : Authority
  proposed : Nat
  requiredAdmissionOK : Bool

structure AtIssue where
  authority : Authority
  blocked : Bool
  applied : Nat
  wall : Nat
  previous : Nat
  logical : Nat
  limit : Nat

-- Model the fenced physical part of the next single timestamp. A carry
-- out of the logical field advances the previous physical component.
def candidate (s : AtIssue) : Nat :=
  max s.applied (s.previous + if s.logical ≥ s.limit then 1 else 0)

def wake (a : Attempt) (s : AtIssue) (canceled : Bool) : Option Nat :=
  if canceled || s.blocked || !a.requiredAdmissionOK then none
  else if a.authority = s.authority ∧ s.wall < s.applied ∧ candidate s ≤ s.applied
    then some (candidate s) else none

theorem issue_requires_applied_headroom {a : Attempt} {s : AtIssue} {c : Bool} {ts : Nat}
    (issued : wake a s c = some ts) :
    c = false ∧ s.blocked = false ∧ a.requiredAdmissionOK = true ∧
    a.authority = s.authority ∧ s.wall < s.applied ∧
    ts = s.applied ∧ (s.previous = s.applied → s.logical < s.limit) := by
  unfold wake at issued
  split at issued
  · contradiction
  next ok =>
    simp at ok
    split at issued
    next h =>
      simp [candidate] at h issued
      rcases h with ⟨auth, wall, bound⟩
      refine ⟨ok.1.1, ok.1.2, ok.2, auth, wall, ?_, ?_⟩
      · omega
      · intro equal
        by_cases carry : s.limit ≤ s.logical
        · rw [if_pos carry] at bound
          omega
        omega
    · contradiction

-- A callback with a high proposed ceiling is insufficient. A late apply
-- can help a live waiter. A canceled waiter still cannot issue.
theorem timeout_then_apply :
    let auth : Authority := ⟨7, [1]⟩
    let a : Attempt := ⟨auth, 130, true⟩
    let s : AtIssue := ⟨auth, false, 100, 105, 100, 2, 65535⟩
    wake a s false = none ∧ wake a { s with applied := 130 } false = some 130 ∧
      wake a { s with applied := 130 } true = none := by decide

end HLC

namespace PutItem

-- Scoped to one bucket, canonical item location and group. A writer touches
-- the seal in the same atomic apply as the item. Payload and authority are
-- exact symbolic identities. Eligibility and lock validation are inputs.
structure Command where
  generation : Nat
  route : Nat
  attempt : Nat
  start : Nat
  commit : Nat
  payload : Nat
  deriving DecidableEq

structure State where
  generation : Nat
  route : Nat
  sealTS : Nat
  version : Nat
  payload : Nat
  receipts : List Command
  deriving DecidableEq

def guards (s : State) (c : Command) : Prop :=
  c.generation = s.generation ∧ c.route = s.route ∧
    s.sealTS ≤ c.start ∧ s.version ≤ c.start ∧ c.start < c.commit

instance (s : State) (c : Command) : Decidable (guards s c) := by
  unfold guards
  infer_instance

def install (s : State) (c : Command) : State :=
  { s with sealTS := c.commit, version := c.commit,
           payload := c.payload, receipts := c :: s.receipts }

-- Exact redelivery is a no-op. A replan with changed timestamps requires
-- a separate attempt-resolution protocol and cannot use this rule.
def execute (s : State) (c : Command) (eligible locksOK : Bool) : Option State :=
  if eligible && locksOK then
    if c.generation ≠ s.generation ∨ c.route ≠ s.route then none
    else if c ∈ s.receipts then some s
    else if s.receipts.any (fun r => r.attempt == c.attempt) then none
    else if guards s c then some (install s c) else none
  else none

variable {s t : State} {c : Command} {eligible locksOK : Bool}

theorem successful_change (ok : execute s c eligible locksOK = some t) (changed : t ≠ s) :
    eligible = true ∧ locksOK = true ∧ guards s c ∧ t = install s c := by
  unfold execute at ok
  split at ok
  next h =>
    simp at h
    split at ok
    · contradiction
    split at ok
    · exact False.elim (changed (Option.some.inj ok).symm)
    split at ok
    · contradiction
    split at ok
    next g => exact ⟨h.1, h.2, g, (Option.some.inj ok).symm⟩
    · contradiction
  · contradiction

theorem successful_change_advances_both (ok : execute s c eligible locksOK = some t)
    (changed : t ≠ s) :
    s.sealTS < t.sealTS ∧ s.version < t.version ∧
      t.sealTS = t.version ∧ t.payload = c.payload ∧ c ∈ t.receipts := by
  obtain ⟨_, _, ⟨_, _, prevSeal, ver, ts⟩, rfl⟩ := successful_change ok changed
  exact ⟨Nat.lt_of_le_of_lt prevSeal ts, Nat.lt_of_le_of_lt ver ts, rfl, rfl, by simp [install]⟩

theorem exact_redelivery (ok : execute s c eligible locksOK = some t) :
    execute t c eligible locksOK = some t := by
  by_cases same : t = s
  · subst t
    exact ok
  obtain ⟨rfl, rfl, ⟨gen, route, _⟩, rfl⟩ := successful_change ok same
  simp [execute, install, gen, route]

theorem delayed_writer_cannot_change (ok : execute s c eligible locksOK = some t)
    (old : c.start < s.sealTS) : t = s := by
  by_cases same : t = s
  · exact same
  · have g := (successful_change ok same).2.2.1
    exact False.elim (Nat.not_le_of_lt old g.2.2.1)

-- The OCC projection also applies to pre-existing writers in the same seal
-- bucket, even when they write another item with an independent version.
def oldWriterAllowed (start sealTS : Nat) : Bool := decide (sealTS ≤ start)

theorem delayed_peer_rejected {start : Nat}
    (ok : execute s c eligible locksOK = some t) (changed : t ≠ s)
    (late : start < c.commit) : oldWriterAllowed start t.sealTS = false := by
  obtain ⟨_, _, _, rfl⟩ := successful_change ok changed
  simp [oldWriterAllowed, install, Nat.not_le_of_lt late]

-- A floor read without a seal leaves the delayed writer admissible.
theorem floor_alone_is_insufficient :
    let s : State := ⟨1, 2, 4, 4, 0, []⟩
    let c : Command := ⟨1, 2, 7, 8, 10, 99⟩
    execute s c true true = some (install s c) ∧
    oldWriterAllowed 5 s.sealTS = true ∧
    oldWriterAllowed 5 (install s c).sealTS = false ∧
    execute { s with generation := 2 } c true true = none := by decide

end PutItem

#print axioms Sync.every_span_covered
#print axioms Transfer.ranking_cannot_bypass_eligibility
#print axioms HLC.issue_requires_applied_headroom
#print axioms PutItem.delayed_peer_rejected
#print axioms PutItem.exact_redelivery

end RaftWriteGuards
