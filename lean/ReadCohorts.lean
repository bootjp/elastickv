import Std

/-! One fixed ReadOnlySafe leader, term, voter configuration and readOnly
instance. Ordinals are positive positions in its issue history. A remote Ack
denotes an accepted response to a real probe; dispatch alone has no transition.
The leader also records its local vote on issue. -/
namespace ReadCohorts

abbrev Votes := Nat → Nat

structure Ack where
  voter : Nat
  ordinal : Nat

def observe (a : Votes) (e : Ack) : Votes :=
  fun p => if p = e.voter then max (a p) e.ordinal else a p

def replay (a : Votes) (events : List Ack) : Votes := events.foldl observe a

private theorem observe_comm (a : Votes) (x y : Ack) :
    observe (observe a x) y = observe (observe a y) x := by
  funext p
  simp only [observe]
  split <;> split <;> simp_all <;> omega

private theorem replay_comm (a : Votes) (x : Ack) (xs : List Ack) :
    replay (observe a x) xs = observe (replay a xs) x := by
  induction xs generalizing a with
  | nil => rfl
  | cons y ys ih =>
    change replay (observe (observe a x) y) ys = observe (replay (observe a y) ys) x
    rw [observe_comm a x y, ih]

-- Remove one dominated delivery anywhere before the real later response.
-- Equality of the entire vote map allows repeated deletions, any joint
-- configuration, and arbitrary common activity between/after the deliveries.
theorem omitDominated (a : Votes) (p lo hi : Nat) (between after : List Ack)
    (ordered : lo ≤ hi) :
    replay a (⟨p, lo⟩ :: between ++ ⟨p, hi⟩ :: after) =
    replay a (between ++ ⟨p, hi⟩ :: after) := by
  simp only [replay, List.foldl_cons, List.foldl_append]
  rw [show between.foldl observe (observe a ⟨p, lo⟩) =
      observe (between.foldl observe a) ⟨p, lo⟩ from replay_comm ..]
  congr 1
  funext q
  by_cases h : q = p <;> simp [observe, h, Nat.max_assoc, Nat.max_eq_right ordered]

structure Config where
  incoming : List Nat
  outgoing : List Nat

-- Each list represents a set of distinct voter IDs. An empty outgoing half
-- is the ordinary (non-joint) case. Only membership of a voter set counts.
def votesAt (voters : List Nat) (a : Votes) (k : Nat) : Nat :=
  (voters.filter fun p => decide (k ≤ a p)).length

def Majority (voters : List Nat) (a : Votes) (k : Nat) : Prop :=
  voters.length < 2 * votesAt voters a k

def Covered (c : Config) (a : Votes) (k : Nat) : Prop :=
  Majority c.incoming a k ∧ (c.outgoing = [] ∨ Majority c.outgoing a k)

-- Transfer quorum coverage whenever every supporting vote is preserved.
private theorem coveredOfSupport {c : Config} {a b : Votes} {hi lo : Nat}
    (transfer : ∀ p, hi ≤ a p → lo ≤ b p) (h : Covered c a hi) : Covered c b lo := by
  have down (vs : List Nat) (m : Majority vs a hi) : Majority vs b lo := by
    have counts : votesAt vs a hi ≤ votesAt vs b lo := by
      clear m
      induction vs with
      | nil => simp [votesAt]
      | cons p ps ih =>
        by_cases high : hi ≤ a p
        · simp [votesAt, high, transfer p high] at ih ⊢
          exact ih
        · by_cases low : lo ≤ b p <;> simp [votesAt, high, low] at ih ⊢ <;> omega
    unfold Majority at *
    omega
  exact ⟨down _ h.1, h.2.imp_right (down _)⟩

theorem coveredPrefix {c : Config} {a : Votes} {lo hi : Nat} (le : lo ≤ hi)
    (h : Covered c a hi) : Covered c a lo :=
  coveredOfSupport (fun _ => Nat.le_trans le) h

structure Binding where
  operation : Nat
  receipt : Option Nat
  deriving DecidableEq

structure Request where
  id : Nat                    -- the application's unique RequestCtx
  binding : Binding
  waitApplied : Bool

structure Issued where
  request : Request
  index : Nat                 -- committed index when queued by readOnly

structure ReadState where
  requestCtx : Nat
  index : Nat
  deriving DecidableEq

def Issued.result (r : Issued) : ReadState := ⟨r.request.id, r.index⟩

abbrev Live := Binding → Prop

def Authorized (live : Live) (r : Request) (presented : Binding) : Prop :=
  presented = r.binding ∧ live presented

-- One accepted native action appends one entry. Pre-current-term-commit
-- buffering and singleton reads are outside this multi-voter abstraction.
inductive Issue (live : Live) (history : List Issued) (r : Request)
    (presented : Binding) (index : Nat) : List Issued → Prop where
  | checked : Authorized live r presented →
      Issue live history r presented index (history ++ [⟨r, index⟩])

theorem issueAppendsOwnRead {live history r b index next}
    (h : Issue live history r b index next) :
    Authorized live r b ∧ next[history.length]? = some ⟨r, index⟩ := by
  cases h with
  | checked ok => exact ⟨ok, by simp⟩

-- A zero-based slot requires the corresponding one-based quorum ordinal.
def Published (c : Config) (a : Votes) (history : List Issued) (slot : Nat)
    (rs : ReadState) : Prop :=
  Covered c a (slot + 1) ∧ (history[slot]?).map Issued.result = some rs

theorem sameAcceptedPrefix (c : Config) (a : Votes) (history : List Issued)
    (p lo hi : Nat) (between after : List Ack) (ordered : lo ≤ hi) :
    Published c (replay a (⟨p, lo⟩ :: between ++ ⟨p, hi⟩ :: after)) history =
    Published c (replay a (between ++ ⟨p, hi⟩ :: after)) history := by
  rw [omitDominated a p lo hi between after ordered]

-- Even if the retained probe never gets an answer, removing a delivery
-- cannot create a newly publishable read under the same other deliveries.
theorem omissionCannotCreateResult (c : Config) (a : Votes) (e : Ack)
    (rest : List Ack) (history : List Issued) (slot : Nat) (rs : ReadState)
    (pub : Published c (replay a rest) history slot rs) :
    Published c (replay a (e :: rest)) history slot rs := by
  change Published c (replay (observe a e) rest) history slot rs
  rw [replay_comm]
  refine ⟨coveredOfSupport (fun p hp => ?_) pub.1, pub.2⟩
  by_cases hit : p = e.voter
  · exact Nat.le_trans hp (by simpa only [observe, if_pos hit] using Nat.le_max_left (replay a rest p) e.ordinal)
  · simpa [observe, hit] using hp

theorem missingQuorum {c a history slot rs}
    (missing : ¬ Majority c.incoming a (slot + 1) ∨
      (c.outgoing ≠ [] ∧ ¬ Majority c.outgoing a (slot + 1))) :
    ¬ Published c a history slot rs := by
  intro h
  rcases missing with no | ⟨joint, no⟩
  · exact no h.1.1
  · exact no (h.1.2.resolve_left joint)

theorem lateIssueCannotUseOldPrefix {live history r b index next}
    (issue : Issue live history r b index next) (c : Config) (old : Votes)
    (bounded : ∀ p ∈ c.incoming, old p ≤ history.length) (rs : ReadState) :
    next[history.length]? = some ⟨r, index⟩ ∧ ¬ Published c old next history.length rs := by
  refine ⟨(issueAppendsOwnRead issue).2, ?_⟩
  apply missingQuorum
  left
  have none : (c.incoming.filter fun p => decide (history.length + 1 ≤ old p)) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro p hp
    have := bounded p hp
    simp only [decide_eq_true_eq]
    omega
  simp [Majority, votesAt, none]

theorem issuedResultKeepsContextAndIndex {live history r b index next c a rs}
    (h : Issue live history r b index next)
    (pub : Published c a next history.length rs) : rs = ⟨r.id, index⟩ := by
  have result := pub.2
  rw [(issueAppendsOwnRead h).2] at result
  exact (Option.some.inj result).symm

-- Result authorization is a separate observation, after issue and quorum.
def Consume (live : Live) (r : Request) (b : Binding) (rs : ReadState)
    (applied : Nat) : Prop :=
  Authorized live r b ∧ rs.requestCtx = r.id ∧ (r.waitApplied = true → rs.index ≤ applied)

def revoke (live : Live) (lost : Binding) : Live := fun b => live b ∧ b ≠ lost

theorem otherCallerCannotUseResult {live history r b index next c a rs}
    (issue : Issue live history r b index next) (pub : Published c a next history.length rs)
    (other : Request) (distinct : r.id ≠ other.id) (now handle applied) :
    ¬ Consume now other handle rs applied := by
  intro used
  rw [issuedResultKeepsContextAndIndex issue pub] at used
  exact distinct used.2.1

theorem revokedCannotConsume (live : Live) (r : Request) (b rs applied) :
    ¬ Consume (revoke live r.binding) r b rs applied := by
  intro h
  exact h.1.2.2 h.1.1

theorem independentCanStillConsume {live r b rs applied lost}
    (distinct : r.binding ≠ lost) :
    Consume (revoke live lost) r b rs applied ↔ Consume live r b rs applied := by
  constructor
  · intro h
    exact ⟨⟨h.1.1, h.1.2.1⟩, h.2⟩
  · intro h
    exact ⟨⟨h.1.1, h.1.2, h.1.1 ▸ distinct⟩, h.2⟩

theorem appliedReadReachedOwnIndex {live history r b index next c a rs now handle applied}
    (issue : Issue live history r b index next) (pub : Published c a next history.length rs)
    (used : Consume now r handle rs applied) (waits : r.waitApplied = true) :
    index ≤ applied := by
  rw [issuedResultKeepsContextAndIndex issue pub] at used
  exact used.2.2 waits

-- One waiter's pending-map slot. Registration samples ctx.Err inside the
-- same mutex used for cleanup. Cancellation is sticky; cleanup can lag it.
structure Waiter where
  cancelled : Bool
  pending : Bool

def register (s : Waiter) : Waiter := if s.cancelled then s else { s with pending := true }
def cancel (s : Waiter) : Waiter := { s with cancelled := true }
def cleanup (s : Waiter) : Waiter := { s with pending := false }

theorem noOrphanAtRegistration (s : Waiter) :
    (register (cleanup (cancel s))).pending = false ∧
    (cleanup (register (cancel s))).pending = false ∧
    (cleanup (cancel (register s))).pending = false := by
  simp [register, cleanup, cancel]

end ReadCohorts
