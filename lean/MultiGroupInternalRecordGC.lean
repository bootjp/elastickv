import Std

/-! Safety model for topology changes and internal record GC.

A decision is modeled for one transaction, with its immutable enrollment set.
An enrolled participant may be offline. A receipt seals its enrollment and
certifies that its live and staged recovery state is empty. Moving unresolved
state must preserve its source obligation. A Redis fence is modeled for one key
and version, using each group's conservative conflict boundary. Raft ordering,
durable snapshots, and the mapping from store rows to obligations are refinement
premises.
-/

namespace MultiGroupInternalRecordGC

structure Incarnation where
  group : Nat
  generation : Nat
deriving DecidableEq

namespace Decision

structure State where
  serving : Incarnation → Prop
  enrolled : Incarnation → Prop
  sealed : Incarnation → Prop
  needsRecovery : Incarnation → Prop
  present : Bool

def Ready (s : State) : Prop :=
  ∀ p, s.enrolled p → s.sealed p ∧ ¬ s.needsRecovery p

def Safe (s : State) : Prop :=
  (∀ p, s.needsRecovery p → s.enrolled p) ∧
  (s.present = false → Ready s)

/-- Routing changes can move service eligibility. An unresolved obligation
    stays with its original incarnation, even if the shard has moved. -/
inductive Step : State → State → Prop where
  | topology (s : State) (serving : Incarnation → Prop) :
      Step s { s with serving := serving }
  | prepare (s : State) (p : Incarnation) :
      s.enrolled p → s.serving p → ¬ s.sealed p →
      Step s { s with needsRecovery := fun q => q = p ∨ s.needsRecovery q }
  | resolve (s : State) (p : Incarnation) :
      s.enrolled p → s.present = true →
      Step s { s with
        sealed := fun q => q = p ∨ s.sealed q
        needsRecovery := fun q => q ≠ p ∧ s.needsRecovery q }
  | reclaim (s : State) :
      Ready s → Step s { s with present := false }

theorem step_safe {s t : State} (safe : Safe s) (step : Step s t) : Safe t := by
  cases step with
  | topology => exact safe
  | prepare p enrolled _ openEnrollment =>
    refine ⟨?_, ?_⟩
    · intro q h
      rcases h with same | prev
      · simpa [same] using enrolled
      · exact safe.1 q prev
    · intro absent
      exact False.elim (openEnrollment (safe.2 absent p enrolled).1)
  | resolve p _ present =>
    exact ⟨fun q needs => safe.1 q needs.2, fun absent => by simp [present] at absent⟩
  | reclaim ready => exact ⟨safe.1, fun _ => ready⟩

inductive History : State → State → Prop where
  | refl (s : State) : History s s
  | next : History s m → Step m t → History s t

theorem history_safe {s t : State} (safe : Safe s) (trace : History s t) : Safe t := by
  induction trace with
  | refl => exact safe
  | next _ step ih => exact step_safe ih step

theorem enrollment_immutable {s t : State} (trace : History s t) :
    t.enrolled = s.enrolled := by
  induction trace with
  | refl => rfl
  | next _ step ih => cases step <;> exact ih

theorem recovery_keeps_decision {s t : State} {p : Incarnation}
    (safe : Safe s) (trace : History s t) (needed : t.needsRecovery p) :
    t.present = true := by
  have inv := history_safe safe trace
  cases h : t.present
  · exact False.elim ((inv.2 h p (inv.1 p needed)).2 needed)
  · rfl

theorem delayed_prepare_after_reclaim_denied {s t : State} {p : Incarnation}
    (safe : Safe s) (trace : History s t) (absent : t.present = false)
    (enrolled : t.enrolled p) : t.sealed p :=
  (history_safe safe trace |>.2 absent p enrolled).1

theorem replacement_cannot_resolve_old_participant {s : State} {old replacement : Incarnation}
    (different : old.generation ≠ replacement.generation) (needed : s.needsRecovery old) :
    ({ s with needsRecovery := fun q => q ≠ replacement ∧ s.needsRecovery q } :
      State).needsRecovery old := by
  exact ⟨fun same => different (congrArg Incarnation.generation same), needed⟩

theorem leaving_does_not_certify_resolution {s : State} {old : Incarnation}
    (enrolled : s.enrolled old) (needed : s.needsRecovery old)
    (serving : Incarnation → Prop) :
    ¬ Ready { s with serving := serving } :=
  fun ready => (ready old enrolled).2 needed

theorem joined_group_cannot_prepare_old_identity {s t : State} {newGroup : Incarnation}
    (trace : History s t) (notEnrolled : ¬ s.enrolled newGroup) :
    ¬ t.enrolled newGroup := by
  rw [enrollment_immutable trace]
  exact notEnrolled

end Decision

namespace Fence

structure State where
  sourceVersion : Bool
  targetVersion : Bool
  sourceFloor : Nat
  targetFloor : Nat
  moving : Bool
  targetServing : Bool

def Evidence (version : Nat) (exact : Bool) (floor : Nat) : Prop :=
  exact = true ∨ version ≤ floor

def Safe (version : Nat) (s : State) : Prop :=
  Evidence version s.sourceVersion s.sourceFloor ∧
  (s.targetServing = true → Evidence version s.targetVersion s.targetFloor)

inductive Step (v : Nat) : State → State → Prop where
  | retireSource (s : State) :
      s.moving = false → s.targetServing = false →
      Step v s { s with sourceVersion := false, sourceFloor := max s.sourceFloor v }
  | retireTarget (s : State) :
      s.moving = false → s.targetServing = true →
      Step v s { s with targetVersion := false, targetFloor := max s.targetFloor v }
  | beginMove (s : State) :
      s.targetServing = false →
      Step v s { s with moving := true }
  | cutover (s : State) :
      s.moving = true → s.sourceFloor ≤ s.targetFloor →
      (s.sourceVersion = true → s.targetVersion = true) →
      Step v s { s with moving := false, targetServing := true }
  | install (s : State) (floor : Nat) (version : Bool) :
      s.moving = true → s.targetServing = false →
      Step v s { s with targetFloor := max s.targetFloor floor, targetVersion := version }
  | rollback (s : State) :
      Step v s { s with moving := false, targetServing := false }

theorem step_safe {v : Nat} {s t : State} (safe : Safe v s) (step : Step v s t) : Safe v t := by
  cases step with
  | retireSource _ idle =>
    exact ⟨Or.inr (Nat.le_max_right ..), fun live => by simp [idle] at live⟩
  | retireTarget => exact ⟨safe.1, fun _ => Or.inr (Nat.le_max_right ..)⟩
  | beginMove => exact safe
  | cutover _ bound copied =>
    refine ⟨safe.1, fun _ => ?_⟩
    exact safe.1.elim (fun live => Or.inl (copied live)) (fun le => Or.inr (Nat.le_trans le bound))
  | install _ _ _ idle => exact ⟨safe.1, fun live => by simp [idle] at live⟩
  | rollback => exact ⟨safe.1, fun live => by simp at live⟩

inductive History (v : Nat) : State → State → Prop where
  | refl (s : State) : History v s s
  | next : History v s m → Step v m t → History v s t

theorem history_safe {v : Nat} {s t : State} (safe : Safe v s)
    (trace : History v s t) : Safe v t := by
  induction trace with
  | refl => exact safe
  | next _ step ih => exact step_safe ih step

theorem delayed_after_move_conflicts {v start : Nat} {s t : State}
    (safe : Safe v s) (trace : History v s t) (serving : t.targetServing = true)
    (deleted : t.targetVersion = false) (stale : start < v) :
    start < t.targetFloor := by
  rcases (history_safe safe trace).2 serving with live | floor
  · simp [deleted] at live
  · exact Nat.lt_of_lt_of_le stale floor

theorem rollback_keeps_source_evidence {v : Nat} {s t : State} (safe : Safe v s)
    (trace : History v s t) : Evidence v t.sourceVersion t.sourceFloor :=
  (history_safe safe trace).1

theorem next_move_starts_with_evidence {v : Nat} {s t u : State}
    (safe : Safe v s) (trace : History v s t) (serving : t.targetServing = true)
    (sameVersion : u.sourceVersion = t.targetVersion)
    (sameFloor : u.sourceFloor = t.targetFloor) (idle : u.targetServing = false) :
    Safe v u := by
  refine ⟨?_, fun live => by simp [idle] at live⟩
  rw [sameVersion, sameFloor]
  exact (history_safe safe trace).2 serving

end Fence

end MultiGroupInternalRecordGC

#print axioms MultiGroupInternalRecordGC.Decision.recovery_keeps_decision
#print axioms MultiGroupInternalRecordGC.Decision.leaving_does_not_certify_resolution
#print axioms MultiGroupInternalRecordGC.Fence.delayed_after_move_conflicts
