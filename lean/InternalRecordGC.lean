import Std

/-! Safety model for implemented internal record GC in a fixed Raft roster.

One transaction identity is modeled at a time. Its group state projects the
replicated PREPARE gate and its live and staged dependencies. Membership probes
model the evidence at batch admission. Raft log durability, complete roster
coverage, and the correspondence between live store rows and the model's
dependencies are refinement premises. This file does not model the Go runtime
or certify the proposed dynamic-roster protocol.
-/

namespace InternalRecordGC

structure View where
  term : Nat
  configuration : Nat
  pending : Bool
  protocol : Nat
deriving DecidableEq

def BatchReady {Replica : Type} (members : Replica → Prop)
    (sampled current : Replica → View) (requiredProtocol : Nat) : Prop :=
  ∀ r, members r →
    (sampled r).protocol = requiredProtocol ∧
    (sampled r).pending = false ∧ (current r).pending = false ∧
    (sampled r).term = (current r).term ∧
    (sampled r).configuration = (current r).configuration

theorem old_protocol_blocks_batch {R : Type} {members : R → Prop}
    {sampled current : R → View} {requiredProtocol : Nat} {r : R}
    (member : members r) (old : (sampled r).protocol ≠ requiredProtocol) :
    ¬ BatchReady members sampled current requiredProtocol :=
  fun ready => old (ready r member).1

theorem pending_configuration_blocks_batch {R : Type} {members : R → Prop}
    {sampled current : R → View} {requiredProtocol : Nat} {r : R}
    (member : members r) (pending : (current r).pending = true) :
    ¬ BatchReady members sampled current requiredProtocol := by
  intro ready
  have quiet := (ready r member).2.2.1
  rw [pending] at quiet
  contradiction

theorem changed_configuration_blocks_batch {R : Type} {members : R → Prop}
    {sampled current : R → View} {requiredProtocol : Nat} {r : R}
    (member : members r) (changed : (sampled r).configuration ≠ (current r).configuration) :
    ¬ BatchReady members sampled current requiredProtocol :=
  fun ready => changed (ready r member).2.2.2.2

theorem changed_term_blocks_batch {R : Type} {members : R → Prop}
    {sampled current : R → View} {requiredProtocol : Nat} {r : R}
    (member : members r) (changed : (sampled r).term ≠ (current r).term) :
    ¬ BatchReady members sampled current requiredProtocol :=
  fun ready => changed (ready r member).2.2.2.1

/-- The worker takes one tick below the minimum committed retention/commit
    sample across the roster. A retained read exactly at the minimum survives. -/
theorem cutoff_excludes_retained_read {sample minimum start : Nat}
    (known : 0 < minimum) (minimumBelowGroup : minimum ≤ sample)
    (retainedRead : sample ≤ start) : minimum - 1 < start := by
  omega

namespace Decision

structure Group where
  closed : Bool := false
  lock : Bool := false
  intent : Bool := false
  staged : Bool := false
  drained : Bool := false
  retired : Bool := false

def Empty (g : Group) : Prop :=
  g.lock = false ∧ g.intent = false ∧ g.staged = false

def SafeGroup (g : Group) : Prop :=
  (g.drained = true → g.closed = true ∧ Empty g) ∧
  (g.retired = true → g.drained = true)

inductive Outcome where
  | committed
  | rolledBack

inductive Record where
  | live (outcome : Outcome)
  | tombstone
  | absent

inductive Phase where
  | prepare
  | commit
  | abort
  | onePhase

def admits (g : Group) (phase : Phase) : Bool :=
  match phase with
  | .prepare => !g.closed
  | .commit | .abort | .onePhase => !g.retired

inductive Lookup where
  | decided (outcome : Outcome)
  | expired
  | unknown

def lookup (g : Group) (record : Record) : Lookup :=
  if g.retired then .expired else
    match record with
    | .live outcome => .decided outcome
    | .tombstone | .absent => .unknown

structure State (G : Type) where
  groups : G → Group
  record : Record

def changeGroup [DecidableEq G] (s : State G) (g : G) (next : Group) : State G :=
  { s with groups := fun current => if current = g then next else s.groups current }

def AllDrained (s : State G) : Prop := ∀ g, (s.groups g).drained = true
def AllRetired (s : State G) : Prop := ∀ g, (s.groups g).retired = true

def Safe (s : State G) : Prop :=
  (∀ g, SafeGroup (s.groups g)) ∧
  (match s.record with
    | .live _ => True
    | .tombstone | .absent => AllRetired s)

inductive GroupStep (allDrained batchReady : Prop) : Group → Group → Prop where
  | close (g) (ready : batchReady) : GroupStep allDrained batchReady g { g with closed := true }
  | prepare (g) (allowed : admits g .prepare = true) :
      GroupStep allDrained batchReady g { g with lock := true, intent := true }
  | importStage (g) (openGate : g.closed = false) :
      GroupStep allDrained batchReady g { g with staged := true }
  | promote (g) (staged : g.staged = true) :
      GroupStep allDrained batchReady g { g with staged := false, lock := true }
  | resolve (g) :
      GroupStep allDrained batchReady g { g with lock := false, intent := false, staged := false }
  | drain (g) (closed : g.closed = true) (empty : Empty g) (ready : batchReady) :
      GroupStep allDrained batchReady g { g with drained := true }
  | retire (g) (localDrained : g.drained = true) (globalDrained : allDrained) (ready : batchReady) :
      GroupStep allDrained batchReady g { g with retired := true }

inductive Step [DecidableEq G] (batchReady : Prop) : State G → State G → Prop where
  | group (s g next) (step : GroupStep (AllDrained s) batchReady (s.groups g) next) :
      Step batchReady s (changeGroup s g next)
  | sweep (s outcome) (live : s.record = .live outcome)
      (retired : AllRetired s) (ready : batchReady) :
      Step batchReady s { s with record := .tombstone }
  | reclaim (s) (certified : s.record = .tombstone) (ready : batchReady) :
      Step batchReady s { s with record := .absent }
  | lateTerminal (s g outcome) (absent : s.record = .absent)
      (admitted : admits (s.groups g) (match outcome with
        | .committed => .commit
        | .rolledBack => .abort) = true) :
      Step batchReady s { s with record := .live outcome }
  | resume (s) : Step batchReady s s

private theorem local_preserves {gate ready : Prop} {before after : Group}
    (step : GroupStep gate ready before after) (safe : SafeGroup before) : SafeGroup after := by
  cases step with
  | close => exact ⟨fun h => ⟨rfl, (safe.1 h).2⟩, safe.2⟩
  | prepare allowed =>
    have openGate : before.closed = false := by simpa [admits] using allowed
    refine ⟨fun h => ?_, safe.2⟩
    have closed := (safe.1 h).1
    rw [openGate] at closed
    contradiction
  | importStage openGate =>
    refine ⟨fun h => ?_, safe.2⟩
    have closed := (safe.1 h).1
    rw [openGate] at closed
    contradiction
  | promote staged =>
    refine ⟨fun h => ?_, safe.2⟩
    have absent := (safe.1 h).2.2.2
    rw [staged] at absent
    contradiction
  | resolve => exact ⟨fun h => ⟨(safe.1 h).1, rfl, rfl, rfl⟩, safe.2⟩
  | drain closed empty _ => exact ⟨fun _ => ⟨closed, empty⟩, fun _ => rfl⟩
  | retire localDrained _ _ => exact ⟨safe.1, fun _ => localDrained⟩

private theorem local_keeps_retired {gate ready : Prop} {before after : Group}
    (step : GroupStep gate ready before after) (retired : before.retired = true) :
    after.retired = true := by
  cases step <;> first | rfl | exact retired

theorem step_preserves [DecidableEq G] {ready : Prop} {before after : State G}
    (step : Step ready before after) (safe : Safe before) : Safe after := by
  cases step with
  | group g next transition =>
    refine ⟨?_, ?_⟩
    · intro h
      by_cases same : h = g
      · subst h
        simpa [changeGroup] using local_preserves transition (safe.1 g)
      · simpa [changeGroup, same] using safe.1 h
    · cases hr : before.record with
      | live => simp [changeGroup, hr]
      | tombstone | absent =>
        have retired : AllRetired before := by simpa [hr] using safe.2
        simp only [changeGroup, hr, AllRetired]
        intro h
        by_cases same : h = g
        · subst h
          simp [local_keeps_retired transition (retired g)]
        · simp [same, retired h]
  | sweep _ _ retired _ => exact ⟨safe.1, retired⟩
  | reclaim certified _ => exact ⟨safe.1, by simpa [AllRetired, certified] using safe.2⟩
  | lateTerminal _ _ _ _ => exact ⟨safe.1, trivial⟩
  | resume => exact safe

private theorem lateTerminal_blocked {s : State G} {g : G} {outcome : Outcome}
    (safe : Safe s) (absent : s.record = .absent) :
    admits (s.groups g) (match outcome with
      | .committed => .commit
      | .rolledBack => .abort) = false := by
  have retired : AllRetired s := by simpa [absent] using safe.2
  cases outcome <;> simp [admits, retired g]

theorem blocked_keeps_decision_record [DecidableEq G] {ready : Prop} {before after : State G}
    (blocked : ¬ ready) (safe : Safe before) (step : Step ready before after) : after.record = before.record := by
  cases step with
  | group => rfl
  | sweep _ _ _ admitted => exact (blocked admitted).elim
  | reclaim _ admitted => exact (blocked admitted).elim
  | lateTerminal _ _ absent admitted => rw [lateTerminal_blocked safe absent] at admitted; contradiction
  | resume => rfl

inductive Run [DecidableEq G] (ready : Prop) : State G → State G → Prop where
  | initial (s) : Run ready s s
  | advance {first before after} :
      Run ready first before → Step ready before after → Run ready first after

private theorem step_keeps_decision_absent [DecidableEq G] {ready : Prop}
    {before after : State G} (step : Step ready before after)
    (safe : Safe before) (absent : before.record = .absent) : after.record = .absent := by
  cases step with
  | group => exact absent
  | sweep _ live _ _ => rw [absent] at live; contradiction
  | reclaim => rfl
  | lateTerminal _ _ _ admitted => rw [lateTerminal_blocked safe absent] at admitted; contradiction
  | resume => exact absent

theorem run_keeps_decision_absent [DecidableEq G] {ready : Prop}
    {before after : State G} (run : Run ready before after)
    (safe : Safe before) (absent : before.record = .absent) : after.record = .absent := by
  suffices Safe after ∧ after.record = .absent from this.2
  induction run with
  | initial => exact ⟨safe, absent⟩
  | advance _ step ih => exact ⟨step_preserves step ih.1, step_keeps_decision_absent step ih.1 ih.2⟩

def initial (outcome : Outcome) : State G :=
  ⟨fun _ => {}, .live outcome⟩

theorem reachable_safe [DecidableEq G] {ready : Prop} {s : State G}
    (outcome : Outcome) (run : Run ready (initial outcome) s) : Safe s := by
  induction run with
  | initial => exact ⟨fun _ => by simp [initial, SafeGroup], trivial⟩
  | advance _ step ih => exact step_preserves step ih

theorem removed_decision_has_no_dependents [DecidableEq G] {ready : Prop} {s : State G}
    (outcome : Outcome) (run : Run ready (initial outcome) s)
    (removed : s.record = .absent) :
    ∀ g, Empty (s.groups g) ∧ lookup (s.groups g) s.record = .expired ∧
      ∀ phase, admits (s.groups g) phase = false := by
  intro g
  have safe := reachable_safe outcome run
  have allRetired : AllRetired s := by simpa [removed] using safe.2
  have retired := allRetired g
  have settled := (safe.1 g).1 ((safe.1 g).2 retired)
  refine ⟨settled.2, by simp [lookup, retired], ?_⟩
  intro phase
  cases phase <;> simp [admits, settled.1, retired]


theorem unresolved_dependency_keeps_decision [DecidableEq G] {ready : Prop} {s : State G}
    (outcome : Outcome) (run : Run ready (initial outcome) s) (g : G)
    (pending : ¬ Empty (s.groups g)) : ∃ decision, s.record = .live decision := by
  have safe := reachable_safe outcome run
  cases recorded : s.record with
  | live decision => exact ⟨decision, rfl⟩
  | tombstone | absent =>
    have retired : AllRetired s := by simpa [recorded] using safe.2
    exact (pending ((safe.1 g).1 ((safe.1 g).2 (retired g))).2).elim

end Decision

namespace Redis

/-- Timestamps are positive for real fences. Zero represents the absence of a
    live fence. The ghost field tracks the latest logical fence even after GC. -/
structure Fence where
  live : Nat := 0
  floor : Nat := 0
  logical : Nat := 0

def evidence (f : Fence) : Nat := max f.live f.floor
def PreservesEvidence (f : Fence) : Prop := f.logical ≤ evidence f
def accepts (f : Fence) (start : Nat) : Prop := evidence f ≤ start

inductive Step (batchReady : Prop) : Fence → Fence → Prop where
  | write (f) (version : Nat) (fresh : evidence f < version) :
      Step batchReady f { f with live := version, logical := version }
  | retire (f) (candidate : Nat) (latest : f.live = candidate) (ready : batchReady) :
      Step batchReady f { f with live := 0, floor := max f.floor candidate }
  | resume (f) : Step batchReady f f

theorem step_preserves {ready : Prop} {before after : Fence}
    (step : Step ready before after) (safe : PreservesEvidence before) :
    PreservesEvidence after := by
  cases step with
  | write version _ => exact Nat.le_max_left version before.floor
  | retire candidate latest _ =>
    simp [PreservesEvidence, evidence, latest, Nat.max_comm] at safe ⊢
    exact safe
  | resume => exact safe

theorem blocked_keeps_redis_floor {ready : Prop} {before after : Fence}
    (blocked : ¬ ready) (step : Step ready before after) : after.floor = before.floor := by
  cases step with
  | write => rfl
  | retire _ _ admitted => exact (blocked admitted).elim
  | resume => rfl

theorem retirement_preserves_conflict_evidence (f : Fence) (candidate : Nat)
    (latest : f.live = candidate) :
    evidence { f with live := 0, floor := max f.floor candidate } = evidence f := by
  simp [evidence, latest, Nat.max_comm]

def retireCandidate (f : Fence) (candidate : Nat) : Option Fence :=
  if f.live = candidate then some { f with live := 0, floor := max f.floor candidate } else none

theorem stale_candidate_cannot_retire_replacement (f : Fence) (candidate : Nat)
    (different : f.live ≠ candidate) : retireCandidate f candidate = none := by
  simp [retireCandidate, different]

inductive Run (ready : Prop) : Fence → Fence → Prop where
  | initial (f) : Run ready f f
  | advance {first before after} :
      Run ready first before → Step ready before after → Run ready first after

theorem reachable_preserves_evidence {ready : Prop} {f : Fence} (run : Run ready {} f) :
    PreservesEvidence f := by
  induction run with
  | initial => simp [PreservesEvidence, evidence]
  | advance _ step ih => exact step_preserves step ih

theorem accepted_observation_is_fresh {ready : Prop} {f : Fence} (run : Run ready {} f)
    (start : Nat) (accepted : accepts f start) : f.logical ≤ start :=
  Nat.le_trans (reachable_preserves_evidence run) accepted

def inherit (target : Fence) (sourceFloor : Nat) : Fence :=
  { target with floor := max target.floor sourceFloor }

def CutoverReady (source target : Fence) (required : Nat) : Prop :=
  source.floor ≤ required ∧ required ≤ target.floor

theorem ready_target_rejects_a_removed_fence (source target : Fence) (required start : Nat)
    (ready : CutoverReady source target required)
    (safe : PreservesEvidence source) (removed : source.live = 0)
    (stale : start < source.logical) :
    ¬ accepts target start := by
  have cover : source.logical ≤ source.floor := by
    simpa [PreservesEvidence, evidence, removed] using safe
  intro accepted
  have visible : target.floor ≤ start := Nat.le_trans (Nat.le_max_right _ _) accepted
  rcases ready with ⟨currentSource, appliedTarget⟩
  omega

theorem cutover_preserves_a_removed_fence (source target : Fence) (start : Nat)
    (safe : PreservesEvidence source) (removed : source.live = 0)
    (stale : start < source.logical) :
    ¬ accepts (inherit target source.floor) start :=
  ready_target_rejects_a_removed_fence source (inherit target source.floor) source.floor start
    ⟨Nat.le_refl _, Nat.le_max_right _ _⟩ safe removed stale

end Redis

#print axioms old_protocol_blocks_batch
#print axioms pending_configuration_blocks_batch
#print axioms changed_configuration_blocks_batch
#print axioms changed_term_blocks_batch
#print axioms cutoff_excludes_retained_read
#print axioms Decision.blocked_keeps_decision_record
#print axioms Decision.run_keeps_decision_absent
#print axioms Decision.removed_decision_has_no_dependents
#print axioms Decision.unresolved_dependency_keeps_decision
#print axioms Redis.blocked_keeps_redis_floor
#print axioms Redis.accepted_observation_is_fresh
#print axioms Redis.stale_candidate_cannot_retire_replacement
#print axioms Redis.retirement_preserves_conflict_evidence
#print axioms Redis.ready_target_rejects_a_removed_fence
#print axioms Redis.cutover_preserves_a_removed_fence

end InternalRecordGC
