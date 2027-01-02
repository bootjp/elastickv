import Std

/-!
Ordinary authenticated saves between verified snapshot bases. A frame is one
symbolic physical append including its framing, any cut, and the full logical
update. Receipt authentication is modeled by exact symbolic equality with
an independently authorized value. The owner serializes writes. Successful
syncs and atomic file replacements are explicit transitions. Silent media
faults can change the disk independently of what the writer submitted.

We distinguish a storage completion from Raft committing a prefix. The
ordered apply worker and Raft decide which committed entries to request.
No assertion about CRC implementations, cryptography, election, or liveness.
-/
namespace WALWritePath

structure Frame where
  keep : Nat       -- old uncommitted entries retained before a replacement
  entries : List Nat
  promote : Nat    -- increase in HardState.Commit
  metadata : Nat   -- symbolic complete state, routes and physical encoding
  deriving DecidableEq, Repr

abbrev Log := List Frame

structure View where
  committed : List Nat
  tail : List Nat
  deriving DecidableEq, Repr

def extend (v : View) (d : Frame) : View :=
  let suffix := v.tail.take d.keep ++ d.entries
  ⟨v.committed ++ suffix.take d.promote, suffix.drop d.promote⟩

def view (xs : Log) : View := xs.foldl extend ⟨[], []⟩

def Legal (xs : Log) (d : Frame) : Prop :=
  d.keep ≤ (view xs).tail.length ∧ d.promote ≤ d.keep + d.entries.length ∧
  (d.entries = [] → d.keep = (view xs).tail.length)

theorem committed_prefix {xs ys : Log} (h : xs <+: ys) :
    (view xs).committed <+: (view ys).committed := by
  obtain ⟨zs, rfl⟩ := h
  simp only [view, List.foldl_append]
  generalize List.foldl extend _ xs = v
  induction zs generalizing v with
  | nil => exact List.prefix_refl _
  | cons d ds ih =>
    exact List.IsPrefix.trans (show v.committed <+: (extend v d).committed from ⟨_, rfl⟩)
      (ih (extend v d))

-- A preparation binds the entire preceding receipt (including sequence),
-- the externally provisioned generation and the exact authorized frame.
structure Prepare where
  scope : Nat
  prior : Log
  frame : Frame
  deriving DecidableEq, Repr

inductive Phase
  | ready
  | prepared (d : Frame)
  | written (d emitted : Frame)
  | synced (d : Frame) (redo : Bool)
  | installed
  | closed (pending : Option Frame)
  | quarantined
  | rebuilding (d : Frame)
  deriving DecidableEq, Repr

def Phase.pending : Phase → Option Frame
  | .prepared d | .written d _ | .synced d _ | .rebuilding d => some d
  | .closed p => p
  | .ready | .installed | .quarantined => none

structure State where
  scope : Nat       -- group, replica, lineage and storage generation
  epoch : Nat       -- worker lifetime within that generation
  receipt : Log     -- authorized physical history named by the durable commit
  disk : Log        -- independent medium, may contain an incomplete suffix
  synced : Log      -- ghost history covered by successful writer syncs
  visible : Log     -- history released to the owner
  applied : List Nat
  phase : Phase
  deriving DecidableEq, Repr

def initial (scope : Nat) (base : Log) : State :=
  ⟨scope, 0, base, base, base, base, [], .ready⟩

inductive Event
  | prepare | append | sync | commit | ack (epoch seq : Nat)
  | apply (epoch : Nat) (entries : List Nat)
  | crash | redo (p : Prepare) | verifyRedo | reopen (scope : Nat) (body : Log) | damage | detect
  deriving DecidableEq, Repr

-- A crash before an atomic replacement leaves the preceding state. A crash
-- after it sees the new record. An installed commit with a matching stale
-- preparation is normalized to no pending work after tag verification.
inductive Step (s : State) : Event → State → Prop
  | prepare (d : Frame) (ready : s.phase = .ready) (valid : Legal s.receipt d) :
      Step s .prepare { s with phase := .prepared d }
  | append (d out : Frame) (prepared : s.phase = .prepared d) :
      Step s .append { s with disk := s.disk ++ [out], phase := .written d out }
  | sync (d out : Frame) (written : s.phase = .written d out) (matchesPlan : out = d) :
      Step s .sync { s with synced := s.receipt ++ [out], phase := .synced d false }
  | commit (d : Frame) (redo : Bool) (done : s.phase = .synced d redo) :
      Step s .commit { s with receipt := s.receipt ++ [d],
                               phase := if redo then .closed none else .installed }
  | ack (e seq : Nat) (done : s.phase = .installed) (owner : e = s.epoch)
      (token : seq = s.receipt.length) :
      Step s (.ack e seq) { s with visible := s.receipt, phase := .ready }
  | apply (e : Nat) (batch : List Nat) (owner : e = s.epoch) (ready : s.phase = .ready)
      (checked : s.applied ++ batch <+: (view s.visible).committed) :
      Step s (.apply e batch) { s with applied := s.applied ++ batch }
  -- The unconfirmed portion may be lost, partially persisted or repeated.
  | crash (suffix : Log) (active : s.phase ≠ .quarantined) :
      Step s .crash { s with
        epoch := s.epoch + 1
        phase := .closed s.phase.pending
        disk := if s.phase.pending.isSome ∧ s.receipt.length ≤ s.disk.length then
                  s.disk.take s.receipt.length ++ suffix else s.disk }
  | redo (d : Frame) (p : Prepare) (closed : s.phase = .closed (some d))
      (auth : p = ⟨s.scope, s.receipt, d⟩)
      (verified : s.disk.take s.receipt.length = s.receipt) :
      Step s (.redo p) { s with disk := s.disk.take s.receipt.length ++ [p.frame], phase := .rebuilding d }
  | verifyRedo (d : Frame) (rebuilt : s.phase = .rebuilding d)
      (observed : s.disk = s.receipt ++ [d]) :
      Step s .verifyRedo { s with synced := s.disk, phase := .synced d true }
  -- The opener must independently check both the authenticated receipt
  -- and the actual WAL. Unknown/missing records have no successful step.
  | reopen (scope : Nat) (body : Log) (closed : s.phase = .closed none)
      (identity : scope = s.scope) (authenticated : body = s.receipt)
      (observed : s.disk = body) :
      Step s (.reopen scope body) { s with visible := body, phase := .ready }
  | damage (bytes : Log) : Step s .damage { s with disk := bytes }
  | detect (bad : s.disk.take s.receipt.length ≠ s.receipt) :
      Step s .detect { s with epoch := s.epoch + 1, phase := .quarantined }

-- A synced candidate can be newer than the receipt. A receipt can in turn
-- be newer than the last completion. They coincide on an idle live worker.
structure Safe (s : State) : Prop where
  stored : s.receipt <+: s.synced
  fenced : s.visible <+: s.receipt
  applied : s.applied <+: (view s.visible).committed
  exactSync : ∀ d r, s.phase = .synced d r → s.synced = s.receipt ++ [d]
  idle : s.phase = .ready → s.visible = s.receipt
  pending : ∀ d, s.phase.pending = some d → Legal s.receipt d

theorem initial_safe (scope : Nat) (base : Log) : Safe (initial scope base) := by
  constructor <;> simp [initial, Phase.pending]

theorem preserves {s t : State} {e : Event} (h : Safe s) (step : Step s e t) : Safe t := by
  have throughReceipt := h.applied.trans (committed_prefix h.fenced)
  cases step with
  | prepare d _ valid =>
    refine ⟨h.stored, h.fenced, h.applied, ?_, ?_, ?_⟩ <;> simp [Phase.pending, valid]
  | append d out prepared =>
    have hd := h.pending d (by simp [prepared, Phase.pending])
    refine ⟨h.stored, h.fenced, h.applied, ?_, ?_, ?_⟩ <;> simp [Phase.pending, hd]
  | sync d out written matchesPlan =>
    have hd := h.pending d (by simp [written, Phase.pending])
    refine ⟨List.prefix_append _ _, h.fenced, h.applied, ?_, ?_, ?_⟩ <;>
      simp [Phase.pending, hd, matchesPlan]
  | commit d redo done =>
    have eq := h.exactSync d redo done
    refine ⟨?_, h.fenced.trans (List.prefix_append _ _), h.applied, ?_, ?_, ?_⟩ <;>
      cases redo <;> simp [Phase.pending, eq]
  | ack =>
    refine ⟨h.stored, List.prefix_refl _, throughReceipt, ?_, ?_, ?_⟩ <;> simp [Phase.pending]
  | apply _ _ _ _ checked =>
    exact ⟨h.stored, h.fenced, checked, h.exactSync, h.idle, h.pending⟩
  | crash =>
    refine ⟨h.stored, h.fenced, h.applied, ?_, ?_, h.pending⟩ <;> simp
  | redo d p closed =>
    have hd := h.pending d (by simp [closed, Phase.pending])
    refine ⟨h.stored, h.fenced, h.applied, ?_, ?_, ?_⟩ <;> simp [Phase.pending, hd]
  | verifyRedo d rebuilt observed =>
    have hd := h.pending d (by simp [rebuilt, Phase.pending])
    refine ⟨?_, h.fenced, h.applied, ?_, ?_, ?_⟩ <;> simp [observed, Phase.pending, hd]
  | reopen _ body _ _ auth =>
    subst body
    refine ⟨h.stored, List.prefix_refl _, throughReceipt, ?_, ?_, ?_⟩ <;> simp [Phase.pending]
  | damage => exact ⟨h.stored, h.fenced, h.applied, h.exactSync, h.idle, h.pending⟩
  | detect =>
    refine ⟨h.stored, h.fenced, h.applied, ?_, ?_, ?_⟩ <;> simp [Phase.pending]

-- Finite traces include arbitrarily many crashes, interrupted recoveries,
-- term changes and silent faults. A new base requires a new verified origin.
inductive Run (s : State) : State → Prop
  | refl : Run s s
  | next {t u e} : Run s t → Step t e u → Run s u

theorem invariant {base : Log} {scope : Nat} {s : State}
    (trace : Run (initial scope base) s) : Safe s := by
  induction trace with
  | refl => exact initial_safe _ _
  | next _ step ih => exact preserves ih step


variable {s t u : State} {e : Event} {scope epoch seq expectedScope : Nat} {base body : Log}

theorem receipt_grows (step : Step s e t) : s.receipt <+: t.receipt := by
  cases step <;> simp

theorem receipt_stable (step : Step s e t) (other : e ≠ .commit) :
    s.receipt = t.receipt := by
  cases step <;> simp_all

theorem commit_requires_sync (trace : Run (initial scope base) s)
    (step : Step s .commit t) :
    t.receipt = s.synced ∧ ∃ d, Legal s.receipt d ∧ t.receipt = s.receipt ++ [d] := by
  cases step with
  | commit d redo done =>
    have h := invariant trace
    exact ⟨(h.exactSync d redo done).symm,
      d, h.pending d (by simp [done, Phase.pending]), rfl⟩

theorem ack_covers_sync (trace : Run (initial scope base) s)
    (step : Step s (.ack epoch seq) t) :
    epoch = s.epoch ∧ seq = t.visible.length ∧
    t.visible = s.receipt ∧ t.visible <+: s.synced := by
  cases step with
  | ack _ _ _ owner token => exact ⟨owner, token, rfl, (invariant trace).stored⟩

theorem apply_covers_sync {batch : List Nat} (trace : Run (initial scope base) s)
    (step : Step s (.apply epoch batch) t) :
    epoch = s.epoch ∧ t.applied = s.applied ++ batch ∧
    t.applied <+: (view s.receipt).committed ∧ t.applied <+: (view s.synced).committed := by
  cases step with
  | apply _ _ owner _ checked =>
    have h := invariant trace
    have covered := checked.trans (committed_prefix h.fenced)
    exact ⟨owner, rfl, covered, covered.trans (committed_prefix h.stored)⟩

theorem history_grows (trace : Run s t) : s.receipt <+: t.receipt := by
  induction trace with
  | refl => exact List.prefix_refl _
  | next _ step ih => exact ih.trans (receipt_grows step)

theorem open_checks_disk (step : Step s (.reopen expectedScope body) t) :
    s.disk = s.receipt ∧ t.visible = s.disk ∧ t.phase = .ready := by
  cases step with
  | reopen _ _ _ _ auth observed => exact ⟨observed.trans auth, observed.symm, rfl⟩

-- Even after a silent fault and multiple recovery attempts, any successful
-- reopen must contain the previously completed Raft-committed prefix. The
-- uncommitted tail may have changed and is deliberately excluded.
theorem ack_survives_reopen {v : State} (ack : Step s (.ack epoch seq) t)
    (later : Run t u) (opened : Step u (.reopen expectedScope body) v) :
    (view t.visible).committed <+: (view v.visible).committed := by
  have info := open_checks_disk opened
  rw [info.2.1, info.1]
  apply committed_prefix
  have hist := history_grows later
  cases ack
  exact hist

theorem applied_survives_reopen (trace : Run (initial scope base) s)
    (later : Run s t) (opened : Step t (.reopen expectedScope body) u) :
    s.applied <+: (view u.visible).committed := by
  have h := invariant trace
  have info := open_checks_disk opened
  rw [info.2.1, info.1]
  exact h.applied.trans (committed_prefix (h.fenced.trans (history_grows later)))

theorem quarantine_sticky (q : s.phase = .quarantined) (trace : Run s t) :
    t.phase = .quarantined := by
  induction trace with
  | refl => exact q
  | next _ step ih => cases step <;> simp_all

theorem detected_fault_cannot_publish (detected : Step s .detect t) (trace : Run t u) :
    u.phase = .quarantined := by
  apply quarantine_sticky _ trace
  cases detected
  rfl

-- Relate receipt contents to physical storage under reliable sync. While a
-- preparation is pending at a crash, only its prior prefix must be intact.
def Healthy (s : State) : Prop :=
  match s.phase with
  | .written _ out => s.disk = s.receipt ++ [out]
  | .synced d _ | .rebuilding d => s.disk = s.receipt ++ [d]
  | .closed (some _) => s.receipt <+: s.disk
  | _ => s.disk = s.receipt

theorem healthy_prefix (h : Healthy s) : s.receipt <+: s.disk := by
  unfold Healthy at h
  split at h <;> simp_all

theorem healthy_preserved (h : Healthy s) (step : Step s e t) (reliable : e ≠ .damage) :
    Healthy t := by
  have prior := healthy_prefix h
  have len := prior.length_le
  have old := (List.prefix_iff_eq_take.mp prior).symm
  cases step with
  | crash =>
    cases ph : s.phase <;> simp [Healthy, ph, Phase.pending, len, old] at h ⊢ <;> try assumption
    rename_i pending
    cases pending <;> simp_all
  | commit _ redo => cases redo <;> simp_all [Healthy]
  | detect => simp_all
  | _ => simp_all [Healthy]


inductive ReliableRun (start : State) : State → Prop
  | refl : ReliableRun start start
  | next {s t e} : ReliableRun start s → Step s e t → e ≠ .damage → ReliableRun start t

theorem disk_invariant (trace : ReliableRun (initial scope base) s) : Healthy s := by
  induction trace with
  | refl => rfl
  | next _ step reliable ih => exact healthy_preserved ih step reliable

theorem reliable_ack_has_disk (trace : ReliableRun (initial scope base) s)
    (ack : Step s (.ack epoch seq) t) : t.disk = t.visible := by
  have h := disk_invariant trace
  cases ack with
  | ack _ _ done _ _ => simpa [Healthy, done] using h

theorem open_binds_receipt (opened : Step s (.reopen expectedScope body) t) :
    expectedScope = s.scope ∧ body = s.receipt := by
  cases opened with
  | reopen _ _ _ identity auth _ => exact ⟨identity, auth⟩

theorem redo_checks_prior {p : Prepare} (step : Step s (.redo p) t) :
    p.scope = s.scope ∧ p.prior = s.receipt ∧ s.receipt <+: s.disk ∧
    s.phase = .closed (some p.frame) ∧ t.disk = s.receipt ++ [p.frame] := by
  cases step with
  | redo d p closed auth verified =>
    subst p
    exact ⟨rfl, rfl, List.prefix_iff_eq_take.mpr verified.symm, closed,
      congrArg (· ++ [d]) verified⟩

theorem damaged_prefix_stops_recovery (mismatch : ¬ s.receipt <+: s.disk) :
    (∀ p t, ¬ Step s (.redo p) t) ∧ (∀ g b t, ¬ Step s (.reopen g b) t) := by
  constructor
  · intro p t step
    exact mismatch (redo_checks_prior step).2.2.1
  · intro g b t step
    exact mismatch (by rw [(open_checks_disk step).1]; exact List.prefix_refl _)

-- Construct a successful redo from every arbitrary suffix, including a
-- second partial redo. The staged result depends only on the old receipt
-- and its authenticated preparation.
theorem recovery_from_prefix {d : Frame} (closed : s.phase = .closed (some d))
    (old : s.receipt <+: s.disk) :
    ∃ t, Run s t ∧ t.phase = .ready ∧ t.visible = s.receipt ++ [d] ∧ t.disk = t.visible := by
  have verified := (List.prefix_iff_eq_take.mp old).symm
  let p : Prepare := ⟨s.scope, s.receipt, d⟩
  have a := Step.redo d p closed rfl verified
  have b := Step.verifyRedo d rfl (congrArg (· ++ [d]) verified)
    (s := {s with disk := s.disk.take s.receipt.length ++ [p.frame], phase := .rebuilding d})
  have c := Run.next (Run.next (Run.next Run.refl a) b) (Step.commit d true rfl)
  have f := Run.next c (Step.reopen s.scope (s.receipt ++ [d]) rfl rfl rfl
    (congrArg (· ++ [d]) verified))
  exact ⟨_, f, rfl, rfl, congrArg (· ++ [d]) verified⟩

def target (s : State) : Log := s.receipt ++ s.phase.pending.toList

-- A clean interrupted worker can always recover to the old commit, or to
-- the whole prepared update after the preparation became durable.
theorem recoverable_after_crash (trace : ReliableRun (initial scope base) s)
    (crash : Step s .crash t) :
    ∃ u, Run t u ∧ u.phase = .ready ∧ u.visible = target s ∧ u.disk = u.visible := by
  have h := disk_invariant (ReliableRun.next trace crash (by decide))
  have closed : t.phase = .closed s.phase.pending := by cases crash; rfl
  have same : t.receipt = s.receipt := by cases crash; rfl
  unfold target
  rw [← same]
  cases hp : s.phase.pending with
  | some d =>
    rw [hp] at closed
    exact recovery_from_prefix closed (healthy_prefix h)
  | none =>
    rw [hp] at closed
    have exactDisk : t.disk = t.receipt := by simpa [Healthy, closed] using h
    have op := Step.reopen t.scope t.receipt closed rfl rfl exactDisk
    exact ⟨_, Run.next Run.refl op, rfl, by simp, exactDisk⟩

theorem crash_does_not_change_target (step : Step s .crash t) : target t = target s := by
  cases step
  rfl

theorem redo_does_not_change_target {p : Prepare} (step : Step s (.redo p) t) :
    target t = target s := by
  cases step with
  | redo _ _ closed => simp [target, closed, Phase.pending]

theorem check_does_not_change_target (step : Step s .verifyRedo t) :
    target t = target s := by
  cases step with
  | verifyRedo _ rebuilt => simp [target, rebuilt, Phase.pending]

theorem commit_does_not_change_target (step : Step s .commit t) :
    target t = target s := by
  cases step with
  | commit _ redo done => cases redo <;> simp [target, done, Phase.pending]


theorem stale_completion_rejected (old : epoch ≠ s.epoch) :
    ¬ Step s (.ack epoch seq) t := by
  intro step
  cases step with
  | ack _ _ _ owner _ => exact old owner

theorem no_ack_before_install (waiting : s.phase ≠ .installed) :
    ¬ Step s (.ack epoch seq) t := by
  intro step
  cases step with
  | ack _ _ done _ _ => exact waiting done

theorem no_apply_while_pending {batch : List Nat} (waiting : s.phase ≠ .ready) :
    ¬ Step s (.apply epoch batch) t := by
  intro step
  cases step with
  | apply _ _ _ ready _ => exact waiting ready

-- Concrete replacement of an uncommitted suffix. A one-frame preparation
-- may represent many Raft entries. A torn suffix has no authority.
private def first : Frame := ⟨0, [100, 101], 1, 3⟩
private def replaceTail : Frame := ⟨0, [201, 202], 2, 4⟩

theorem replacement_example :
    Legal [first] replaceTail ∧ (view [first]).committed = [100] ∧
    (view [first]).tail = [101] ∧
    (view [first, replaceTail]).committed = [100, 201, 202] := by
  simp [Legal, view, extend, first, replaceTail]

-- Counterexample to immediate media verification. A previously confirmed
-- frame changes BEFORE the next ordinary save. No step on the normal path
-- reads the old disk bytes, so the correct authorized update can be released
-- while the next independent recovery must refuse this image.
theorem silent_damage_counterexample :
    ∃ a b c, Run (initial 7 [first]) a ∧ Step a (.ack 0 2) b ∧
      b.disk ≠ b.visible ∧ Step b .crash c ∧
      (∀ g body t, ¬ Step c (.reopen g body) t) ∧
      (∀ p t, ¬ Step c (.redo p) t) := by
  let bad := {first with entries := [999, 101]}
  have changed := Step.damage (s := initial 7 [first]) [bad]
  have a := Run.next Run.refl changed
  have b := Run.next a (Step.prepare replaceTail rfl replacement_example.1)
  have c := Run.next b (Step.append replaceTail replaceTail rfl)
  have d := Run.next c (Step.sync replaceTail replaceTail rfl rfl)
  have f := Run.next d (Step.commit replaceTail false rfl)
  refine ⟨_, _, _, f, Step.ack 0 2 rfl rfl rfl, ?_, Step.crash [] (by decide), ?_⟩
  · decide
  · apply And.symm
    apply damaged_prefix_stops_recovery
    rw [List.prefix_iff_eq_take]
    decide

-- Pinning an earlier completed view is safe for the data comparison. This
-- theorem alone cannot authorize a later publication after a failure.
theorem pinned_apply_matches_later_receipt {batch : List Nat}
    (trace : Run (initial scope base) s) (later : Run s t)
    (checked : s.applied ++ batch <+: (view s.visible).committed) :
    s.applied ++ batch <+: (view t.receipt).committed := by
  have h := invariant trace
  exact checked.trans (committed_prefix (h.fenced.trans (history_grows later)))

-- A scrub reads the pinned end only. Arbitrary growth beyond it cannot
-- change a previously committed interval on reliable media.
theorem scrub_while_appending (later : Run s t) (healthy : Healthy t) :
    t.disk.take s.receipt.length = s.receipt :=
  (List.prefix_iff_eq_take.mp
    ((history_grows later).trans (healthy_prefix healthy))).symm

-- Breaking a wait on a later save must not bypass epoch or cursor checks.
structure Pin where
  scope : Nat
  epoch : Nat
  fence : Nat
  applied : List Nat
  batch : List Nat

def Pin.grant (p : Pin) (now : State) (failed switching : Bool) : Bool :=
  !failed && !switching && decide (p.scope = now.scope) && decide (p.epoch = now.epoch) &&
  decide (p.applied = now.applied) && decide (p.fence ≤ now.visible.length)

theorem pin_grant_protects_apply {p : Pin} {failed switching : Bool}
    (trace : Run (initial scope base) s) (later : Run s t)
    (pinned : p.applied = s.applied)
    (checked : s.applied ++ p.batch <+: (view s.visible).committed)
    (grant : p.grant t failed switching = true) :
    failed = false ∧ switching = false ∧ p.scope = t.scope ∧ p.epoch = t.epoch ∧
    p.fence ≤ t.visible.length ∧ t.applied ++ p.batch <+: (view t.receipt).committed := by
  simp [Pin.grant] at grant
  rcases grant with ⟨⟨⟨⟨⟨f, sw⟩, sc⟩, ep⟩, cursor⟩, fence⟩
  rw [← cursor, pinned]
  exact ⟨f, sw, sc, ep, fence, pinned_apply_matches_later_receipt trace later checked⟩

-- An ordinary successful round requires no observation of s.disk. The
-- writer only appends. In particular there is no disk-equality hypothesis.
theorem normal_save {d : Frame} (ready : s.phase = .ready) (legal : Legal s.receipt d) :
    ∃ t, Run s t ∧ t.phase = .ready ∧ t.visible = s.receipt ++ [d] ∧
      t.synced = t.visible ∧ t.disk = s.disk ++ [d] := by
  have a := Run.next Run.refl (Step.prepare d ready legal)
  have b := Run.next a (Step.append d d rfl)
  have c := Run.next b (Step.sync d d rfl rfl)
  have f := Run.next c (Step.commit d false rfl)
  exact ⟨_, Run.next f (Step.ack s.epoch _ rfl rfl rfl), rfl, rfl, rfl, rfl⟩


-- A fatal storage failure is modeled by closing the owner at the failing
-- step (crash). Only the verifier and redo worker can act until reopen.
def Offline : Phase → Prop
  | .closed _ | .rebuilding _ | .synced _ true | .quarantined => True
  | _ => False

def IsOpen : Event → Prop
  | .reopen _ _ => True
  | _ => False

theorem offline_step (offline : Offline s.phase) (step : Step s e t)
    (noOpen : ¬ IsOpen e) :
    Offline t.phase ∧ t.visible = s.visible ∧ t.applied = s.applied := by
  cases step with
  | commit _ r => cases r <;> simp_all [Offline]
  | reopen => exact False.elim (noOpen trivial)
  | damage => exact ⟨offline, rfl, rfl⟩
  | _ => simp_all [Offline]

inductive BeforeOpen (start : State) : State → Prop
  | refl : BeforeOpen start start
  | next {s t e} : BeforeOpen start s → Step s e t → ¬ IsOpen e → BeforeOpen start t

theorem freeze_until_verified_open (closed : Step s .crash t) (trace : BeforeOpen t u) :
    Offline u.phase ∧ u.visible = s.visible ∧ u.applied = s.applied := by
  induction trace with
  | refl => cases closed; exact ⟨trivial, rfl, rfl⟩
  | next _ step noOpen ih =>
    obtain ⟨off, fence, cursor⟩ := offline_step ih.1 step noOpen
    exact ⟨off, fence.trans ih.2.1, cursor.trans ih.2.2⟩

-- Reopening creates a different worker even if generation and sequence
-- are unchanged. Previously issued pin tokens must not survive.
theorem epoch_monotone (trace : Run s t) : s.epoch ≤ t.epoch := by
  induction trace with
  | refl => exact Nat.le_refl _
  | next _ step ih =>
    apply Nat.le_trans ih
    cases step <;> simp

theorem prior_pin_rejected {p : Pin} {failed switching : Bool}
    (old : p.epoch = s.epoch) (closed : Step s .crash t) (later : Run t u) :
    p.grant u failed switching = false := by
  have growth := epoch_monotone later
  have inc : t.epoch = s.epoch + 1 := by cases closed; rfl
  have mismatch : p.epoch ≠ u.epoch := by omega
  simp [Pin.grant, mismatch]

-- Observe an actual application on a reliable trace, then lose part of a
-- subsequent preparation in a crash. Verify the first restart, a second
-- interruption before commit, and successful final publication.
theorem interrupted_redo_example :
    ∃ a b c d v, ReliableRun (initial 7 []) a ∧ a.applied = [100] ∧
      Step a .crash b ∧ Step b (.redo ⟨7, [first], replaceTail⟩) c ∧
      Step c .crash d ∧ Run d v ∧ v.phase = .ready ∧
      v.visible = [first, replaceTail] ∧ v.disk = v.visible := by
  have legal : Legal [] first := by simp [Legal, first, view]
  have a := ReliableRun.next ReliableRun.refl
    (Step.prepare (s := initial 7 []) first rfl legal) (by decide)
  have b := ReliableRun.next a (Step.append first first rfl) (by decide)
  have c := ReliableRun.next b (Step.sync first first rfl rfl) (by decide)
  have d := ReliableRun.next c (Step.commit first false rfl) (by decide)
  have f := ReliableRun.next d (Step.ack 0 1 rfl rfl rfl) (by decide)
  have g := ReliableRun.next f (Step.apply 0 [100] rfl rfl (by decide)) (by decide)
  have h := ReliableRun.next g (Step.prepare replaceTail rfl replacement_example.1) (by decide)
  have i := ReliableRun.next h (Step.append replaceTail replaceTail rfl) (by decide)
  have j := ReliableRun.next i (Step.crash [first] (by decide)) (by decide)
  have k := ReliableRun.next j
    (Step.redo replaceTail ⟨7, [first], replaceTail⟩ rfl rfl (by decide)) (by decide)
  obtain ⟨v, run, ready, visible, disk⟩ := recoverable_after_crash k (Step.crash [] (by decide))
  exact ⟨_, _, _, _, v, i, rfl, Step.crash [first] (by decide),
    Step.redo replaceTail _ rfl rfl (by decide), Step.crash [] (by decide),
    run, ready, visible, disk⟩

#print axioms invariant
#print axioms ack_survives_reopen
#print axioms applied_survives_reopen
#print axioms reliable_ack_has_disk
#print axioms recoverable_after_crash
#print axioms freeze_until_verified_open
#print axioms silent_damage_counterexample
#print axioms interrupted_redo_example

end WALWritePath
