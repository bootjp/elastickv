import Std

/-!
One lifetime of an ordered WAL worker, ordinary appends only. Disk sequence
numbers are NOT Raft indices. needs e i is the disk fence of the committed
apply batch containing i. A successful check certifies a physical prefix
and a durable receipt, never just a submitted write. Raft supplies the
committed history, the application supplies exact prefix snapshots.
-/
namespace AsyncWALRead

structure State where
  epoch : Nat
  issued : Nat
  retired : Nat
  applied : Nat
  stopped : Bool
  deriving DecidableEq, Repr

structure Contract where
  needs : Nat → Nat → Nat
  ordered : ∀ e i j, i ≤ j → needs e i ≤ needs e j
  base : ∀ e, needs e 0 = 0
  verified : Nat → Nat → Prop

def initial (e : Nat) : State := ⟨e, 0, 0, 0, false⟩

def Accept (s : State) (e n : Nat) : Prop :=
  s.stopped = false ∧ e = s.epoch ∧ n = s.retired + 1 ∧ n ≤ s.issued

inductive Step (c : Contract) : State → State → Prop where
  -- An owner that already passed its precheck can still reserve a slot.
  -- Issuance is unobservable and grants no permission to retire or read.
  | issue (s : State) :
      Step c s {s with issued := s.issued + 1}
  | complete (s e n) (accept : Accept s e n) (ok : c.verified e n) :
      Step c s {s with retired := n}
  -- Overapproximate settlement of pre-authorized work after latch by
  -- allowing any forward update within the frozen verified prefix.
  | applyBatch (s : State) (i : Nat)
      (forward : s.applied ≤ i) (gate : c.needs s.epoch i ≤ s.retired) :
      Step c s {s with applied := i}
  | stop (s) : Step c s {s with stopped := true}
  -- On reopen, index zero denotes the newly authenticated recovery base.
  | reopen (s : State) (closed : s.stopped = true) :
      Step c s (initial (s.epoch + 1))

def Safe (c : Contract) (s : State) : Prop :=
  s.retired ≤ s.issued ∧ c.needs s.epoch s.applied ≤ s.retired ∧
  ∀ n, 0 < n → n ≤ s.retired → c.verified s.epoch n

theorem initial_safe (c : Contract) (e : Nat) : Safe c (initial e) := by
  simp [Safe, initial, c.base]
  omega

theorem preserves {c : Contract} {s t : State} (safe : Safe c s)
    (step : Step c s t) : Safe c t := by
  rcases safe with ⟨bound, applied, cert⟩
  cases step with
  | issue => exact ⟨Nat.le.step bound, applied, cert⟩
  | complete e n accept ok =>
    rcases accept with ⟨_, rfl, next, limit⟩
    refine ⟨limit, Nat.le_trans applied (by show s.retired ≤ n; omega), ?_⟩
    intro k pos le
    change k ≤ n at le
    by_cases eq : k = n
    · subst k; exact ok
    · exact cert k pos (by omega)
  | applyBatch _ _ gate => exact ⟨bound, gate, cert⟩
  | stop => exact ⟨bound, applied, cert⟩
  | reopen => exact initial_safe _ _

inductive Reachable (c : Contract) : State → Prop where
  | start (e) : Reachable c (initial e)
  | next {s t} : Reachable c s → Step c s t → Reachable c t

theorem invariant {c : Contract} {s : State} (run : Reachable c s) : Safe c s := by
  induction run with
  | start => exact initial_safe _ _
  | next _ step ih => exact preserves ih step

-- Relative zero denotes the authenticated base, not a missing ReadIndex.
def CanRead (s : State) (target : Nat) : Prop :=
  s.stopped = false ∧ target ≤ s.applied

theorem recovered_base_readable (e : Nat) : CanRead (initial e) 0 := by
  simp [CanRead, initial]

theorem read_depends_only_on_verified_work {c : Contract} {s : State}
    (run : Reachable c s) {target i n : Nat} (read : CanRead s target)
    (visible : i ≤ target) (pos : 0 < n) (needed : n ≤ c.needs s.epoch i) :
    c.verified s.epoch n := by
  obtain ⟨_, gate, cert⟩ := invariant run
  exact cert n pos (Nat.le_trans needed (Nat.le_trans (c.ordered s.epoch i _ (Nat.le_trans visible read.2)) gate))

theorem pending_blocks_dependent_read {c : Contract} {s : State}
    (run : Reachable c s) {target : Nat} (pending : s.retired < c.needs s.epoch target) :
    ¬ CanRead s target := by
  intro read
  exact Nat.not_lt_of_ge (Nat.le_trans (c.ordered s.epoch _ _ read.2)
    (invariant run).2.1) pending

theorem independent_read_survives_issue {s : State} {target : Nat}
    (read : CanRead s target) : CanRead {s with issued := s.issued + 1} target := read

theorem failed_worker_blocks_reads (s : State) (target : Nat) :
    ¬ CanRead {s with stopped := true} target := by simp [CanRead]

theorem stale_or_unordered (s : State) (e n : Nat)
    (bad : e ≠ s.epoch ∨ n ≤ s.retired ∨ s.retired + 1 < n ∨ s.issued < n) :
    ¬ Accept s e n := by
  unfold Accept
  omega

-- A read index is sampled by a valid quorum within the request interval.
-- Discrete ticks split batches in log order. A pinned view contains exactly
-- stateAfter s.applied. No bound on verification latency is assumed.
structure History where
  commit : Nat → Nat
  mono : ∀ i j, i ≤ j → commit i ≤ commit j
  unitStep : ∀ i, commit (i+1) ≤ commit i + 1

theorem linearizable {α : Type} (h : History) (stateAfter : Nat → α)
    (s : State) (start sample capture reply : Nat)
    (ordered : start ≤ sample ∧ sample ≤ capture ∧ capture ≤ reply)
    (read : CanRead s (h.commit sample)) (committed : s.applied ≤ h.commit capture) :
    ∃ t, start ≤ t ∧ t ≤ reply ∧ stateAfter (h.commit t) = stateAfter s.applied := by
  have lo := read.2
  have within : ∀ k, sample ≤ k → s.applied ≤ h.commit k →
      ∃ t, sample ≤ t ∧ t ≤ k ∧ h.commit t = s.applied := by
    intro k
    induction k with
    | zero =>
      intro a b
      have eq : sample = 0 := by omega
      subst sample
      exact ⟨0, by omega, by omega, by omega⟩
    | succ k ih =>
      intro a b
      by_cases eq : sample = k+1
      · subst sample; exact ⟨k+1, by omega, by omega, by omega⟩
      by_cases earlier : s.applied ≤ h.commit k
      · obtain ⟨t, l, u, hit⟩ := ih (by omega) earlier
        exact ⟨t, l, by omega, hit⟩
      · have jump := h.unitStep k
        exact ⟨k+1, a, by omega, by omega⟩
  obtain ⟨t, l, u, hit⟩ := within capture ordered.2.1 committed
  exact ⟨t, Nat.le_trans ordered.1 l, Nat.le_trans u ordered.2.2, congrArg stateAfter hit⟩

-- The application can observe a later prefix than the ReadIndex target.
-- Certify every disk dependency of that actual view, including its suffix.
theorem safe_linearizable_read {α : Type} (h : History) (stateAfter : Nat → α)
    {c : Contract} {s : State} (run : Reachable c s)
    (start sample capture reply : Nat)
    (ordered : start ≤ sample ∧ sample ≤ capture ∧ capture ≤ reply)
    (read : CanRead s (h.commit sample)) (committed : s.applied ≤ h.commit capture) :
    ∃ t, start ≤ t ∧ t ≤ reply ∧ h.commit t = s.applied ∧
      stateAfter (h.commit t) = stateAfter s.applied ∧
      ∀ i, i ≤ h.commit t → ∀ n, 0 < n → n ≤ c.needs s.epoch i → c.verified s.epoch n := by
  obtain ⟨t, lo, hi, eq⟩ := linearizable h id s start sample capture reply ordered read committed
  change h.commit t = s.applied at eq
  refine ⟨t, lo, hi, eq, congrArg stateAfter eq, ?_⟩
  intro i visible n pos needed
  rw [eq] at visible
  obtain ⟨_, gate, cert⟩ := invariant run
  exact cert n pos (Nat.le_trans needed (Nat.le_trans (c.ordered s.epoch _ _ visible) gate))

theorem closed_steps {c : Contract} {s t : State}
    (closed : s.stopped = true) (step : Step c s t) :
    t.stopped = true ∨ t = initial (s.epoch + 1) := by
  cases step with
  | issue => exact Or.inl closed
  | complete _ _ accept _ => simp [Accept, closed] at accept
  | applyBatch => exact Or.inl closed
  | stop => exact Or.inl rfl
  | reopen => exact Or.inr rfl

-- Erase outstanding jobs. The reference machine has no queue and performs
-- each successful durable Save atomically. A failed Save closes admission.
structure Sync where
  epoch : Nat
  durable : Nat
  applied : Nat
  stopped : Bool

def project (s : State) : Sync := ⟨s.epoch, s.retired, s.applied, s.stopped⟩

inductive Atomic (c : Contract) : Sync → Sync → Prop where
  | save (s : Sync) (live : s.stopped = false)
      (ok : c.verified s.epoch (s.durable + 1)) :
      Atomic c s {s with durable := s.durable + 1}
  | applyBatch (s : Sync) (i : Nat)
      (forward : s.applied ≤ i) (gate : c.needs s.epoch i ≤ s.durable) :
      Atomic c s {s with applied := i}
  | stop (s) : Atomic c s {s with stopped := true}
  | reopen (s : Sync) (closed : s.stopped = true) :
      Atomic c s ⟨s.epoch + 1, 0, 0, false⟩

theorem simulates_atomic {c : Contract} {s t : State} (step : Step c s t) :
    project s = project t ∨ Atomic c (project s) (project t) := by
  cases step with
  | issue => exact Or.inl rfl
  | complete e n accept ok =>
    obtain ⟨live, rfl, rfl, _⟩ := accept
    exact Or.inr (.save _ live ok)
  | applyBatch i f g => exact Or.inr (.applyBatch _ i f g)
  | stop => exact Or.inr (.stop _)
  | reopen closed => exact Or.inr (.reopen _ closed)

-- Observations record both the quorum target and the prefix actually seen.
-- Induct over executions, preserving the whole observation list in order.
abbrev Observations := List (Nat × Nat)

inductive Trace (c : Contract) : State → Observations → State → Prop where
  | done (s) : Trace c s [] s
  | step {s u t obs} : Step c s u → Trace c u obs t → Trace c s obs t
  | read {s t obs i} : CanRead s i → Trace c s obs t →
      Trace c s ((i, s.applied) :: obs) t

inductive Serial (c : Contract) : Sync → Observations → Sync → Prop where
  | done (s) : Serial c s [] s
  | step {s u t obs} : Atomic c s u → Serial c u obs t → Serial c s obs t
  | read {s t : Sync} {obs i} : s.stopped = false → i ≤ s.applied →
      Serial c s obs t → Serial c s ((i, s.applied) :: obs) t

theorem same_observations {c : Contract} {s t : State} {obs : Observations}
    (run : Trace c s obs t) : Serial c (project s) obs (project t) := by
  induction run with
  | done => exact .done _
  | step transition _ ih =>
    rcases simulates_atomic transition with eq | atom
    · rw [eq]; exact ih
    · exact .step atom ih
  | read r _ ih => exact .read r.1 r.2 ih

-- One ordinary completion as seen by the owner. ok represents the result
-- of Save after sync, physical readback and journal confirmation.
structure Receipt where
  epoch : Nat
  seqNo : Nat
  ok : Bool

def receive (s : State) (r : Receipt) : State :=
  if s.stopped = false ∧ r.epoch = s.epoch ∧ r.seqNo ≠ 0 ∧
     r.seqNo = s.retired + 1 ∧ r.seqNo ≤ s.issued ∧ r.ok = true then
    {s with retired := r.seqNo}
  else {s with stopped := true}

theorem receive_refines_step {c : Contract} (s : State) (r : Receipt)
    (sound : r.ok = true → c.verified r.epoch r.seqNo) :
    Step c s (receive s r) := by
  unfold receive
  split
  · rename_i valid
    obtain ⟨live, epoch, _, next, limit, ok⟩ := valid
    exact .complete s r.epoch r.seqNo ⟨live, epoch, next, limit⟩ (sound ok)
  · exact .stop s

theorem failed_or_invalid_receipt (s : State) (r : Receipt)
    (bad : r.ok = false ∨ ¬ Accept s r.epoch r.seqNo) :
    (receive s r).retired = s.retired ∧ ∀ i, ¬ CanRead (receive s r) i := by
  unfold receive
  split
  · rename_i valid
    obtain ⟨live, epoch, _, next, limit, ok⟩ := valid
    rcases bad with fail | invalid
    · simp [fail] at ok
    · exact False.elim (invalid ⟨live, epoch, next, limit⟩)
  · exact ⟨rfl, failed_worker_blocks_reads s⟩

-- A completion from the previous lifetime cannot release even the first
-- outstanding job after a reopen, regardless of sequence-number reuse.
theorem previous_epoch_receipt (e n : Nat) :
    let fresh := {initial (e + 1) with issued := 1}
    (receive fresh ⟨e, n, true⟩).retired = 0 := by
  simp [receive, initial]

-- Refine the owner/worker race into the abstract machine. stopped means
-- firstFailure has latched, even before the owner starts fatal shutdown.
-- A graceful close without a worker fault is a separate protocol.
structure Gate where
  core : State
  received : Nat
  draining : Bool
  deriving Repr

def Gate.Agrees (g : Gate) : Prop :=
  (g.core.stopped = false → g.received = g.core.retired) ∧
  (g.draining = true → g.core.stopped = true)

def latch (g : Gate) : Gate := {g with core := {g.core with stopped := true}}

def beginDrain (g : Gate) : Gate := {latch g with draining := true}

-- First delivery validates ownership before touching either permit. The
-- worker can fail between validation and retiring the fence. The latter
-- observes the latest failure under failureMu. A valid receipt still
-- consumes a slot in the physical FIFO while draining.
def deliver (g : Gate) (r : Receipt) : Gate :=
  if r.epoch = g.core.epoch ∧ r.seqNo ≠ 0 ∧ r.seqNo = g.received + 1 ∧
     r.seqNo ≤ g.core.issued then
    {g with received := r.seqNo, core :=
      if g.core.stopped = false ∧ r.ok = true then
        {g.core with retired := r.seqNo}
      else {g.core with stopped := true}}
  else latch g

theorem delivery_refines_receive {g : Gate} (inv : g.Agrees) (r : Receipt) :
    (deliver g r).core = receive g.core r ∧ (deliver g r).Agrees := by
  obtain ⟨aligned, draining⟩ := inv
  cases live : g.core.stopped with
  | true =>
    unfold deliver
    split <;> simp [Gate.Agrees, latch, receive, live]
  | false =>
    have active : g.draining = false := by
      cases h : g.draining with
      | false => rfl
      | true => have := draining h; simp [live] at this
    unfold deliver
    rw [aligned live]
    split
    · rename_i valid
      obtain ⟨epoch, nz, next, bound⟩ := valid
      rw [next] at bound
      cases ok : r.ok <;> simp [Gate.Agrees, receive, live, active, epoch, next, bound, ok]
    · rename_i invalid
      simp [Gate.Agrees, latch, receive, live, active]
      intro he hn hs hb
      exact False.elim (invalid ⟨he, hn, hs, hb⟩)

theorem failure_freezes_fence (g : Gate) (r : Receipt) :
    (deliver (latch g) r).core = (latch g).core ∧
    (deliver (beginDrain g) r).core = (latch g).core := by
  unfold deliver
  split <;> simp [latch, beginDrain] at * <;> split <;> rfl

-- A read selected from pendingReads can lose the race. Publication is
-- the buffered send under the same mutex as latch. The owner does not
-- change applied or reopen between selection and the send.
def sendSuccess (g : Gate) : Bool := !g.core.stopped

theorem failure_wins_even_after_selection (g : Gate) (r : Receipt) :
    sendSuccess (latch g) = false ∧ sendSuccess (beginDrain g) = false ∧
    sendSuccess (deliver (latch g) r) = false := by
  unfold sendSuccess
  rw [(failure_freezes_fence g r).1]
  simp [latch, beginDrain]

theorem success_observes_verified_prefix {g : Gate} {c : Contract}
    (run : Reachable c g.core) {target : Nat}
    (selected : target ≤ g.core.applied)
    (sent : sendSuccess g = true) :
    CanRead g.core target ∧ ∀ n, 0 < n → n ≤ c.needs g.core.epoch g.core.applied →
      c.verified g.core.epoch n := by
  have live : g.core.stopped = false := by simpa [sendSuccess] using sent
  obtain ⟨_, gate, cert⟩ := invariant run
  exact ⟨⟨live, selected⟩, fun n pos need => cert n pos (Nat.le_trans need gate)⟩

-- Publication of the verdict of an already authorized apply can finish
-- after failure. The final FSM cursor can increase, but cannot grant a
-- read or require verification beyond the fence frozen at latch.
def settle (g : Gate) (i : Nat) : Gate :=
  {g with core := {g.core with applied := i}}

-- Both transitions are in Trace, so same_observations also covers
-- arbitrary interleavings of reservations and prefix settlement on drain.
theorem drain_steps {c : Contract} (g : Gate) (i : Nat)
    (forward : g.core.applied ≤ i) (authorized : c.needs g.core.epoch i ≤ g.core.retired) :
    let s := (latch g).core
    let t := {s with issued := s.issued + 1}
    Step c s t ∧ project s = project t ∧
      Step c t {(settle (latch g) i).core with issued := t.issued} :=
  ⟨.issue _, rfl, .applyBatch _ i forward authorized⟩

theorem settled_prefix {c : Contract} {g : Gate} (inv : Safe c g.core)
    (i : Nat) (authorized : c.needs g.core.epoch i ≤ g.core.retired) :
    Safe c (settle (latch g) i).core ∧ sendSuccess (settle (latch g) i) = false ∧
    ∀ n, 0 < n → n ≤ c.needs g.core.epoch i → c.verified g.core.epoch n := by
  obtain ⟨bound, _, cert⟩ := inv
  exact ⟨⟨bound, authorized, cert⟩, rfl,
    fun n pos needed => cert n pos (Nat.le_trans needed authorized)⟩

theorem rejected_delivery_preserves_slot (g : Gate) (r : Receipt)
    (bad : r.epoch ≠ g.core.epoch ∨ r.seqNo ≤ g.received ∨
      g.received + 1 < r.seqNo ∨ g.core.issued < r.seqNo) :
    deliver g r = latch g := by
  unfold deliver
  split
  · rename_i valid
    omega
  · rfl

#print axioms rejected_delivery_preserves_slot
#print axioms drain_steps
#print axioms settled_prefix
#print axioms delivery_refines_receive
#print axioms failure_freezes_fence
#print axioms failure_wins_even_after_selection
#print axioms success_observes_verified_prefix
#print axioms receive_refines_step
#print axioms failed_or_invalid_receipt
#print axioms same_observations
#print axioms safe_linearizable_read
#print axioms closed_steps
#print axioms invariant
#print axioms read_depends_only_on_verified_work
#print axioms linearizable
end AsyncWALRead
