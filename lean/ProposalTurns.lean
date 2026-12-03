import Std

/-! Protected synchronous leader, one stable Raft history. Positions are offsets
from a common base index. Original context and digest below are provenance:
the Raft envelope contains only ID and payload. Assume owned immutable bytes,
correct hashing, fresh pending IDs in this process, and faithful envelope and
waiter matching. The owner observations abstract handleProposalTurn and
IsProposalTurnPayload. persistReady, applyCommitted and publishNormalApply
supply the Ready transitions. The per-scope check and acceptance, Raft commit
evidence, and truthful WAL/FSM sync completion are lower-layer inputs.
This safety model does not verify Go races, OS/device behavior, quorum
formation, liveness or performance.
-/
namespace ProposalTurns

structure Request where
  ctx : Nat
  id : Nat
  payload : List UInt8
  digest : Nat
  deriving DecidableEq

/-- One observation per invocation, including failures. The check is scoped to
this invocation of WithNative. The other guards include cancellation, leader
and configuration fences; nativeOK denotes actual acceptance of RawNode.Propose. -/
structure Attempt where
  request : Request
  guards : Bool
  check : Nat → List UInt8 → Nat → Bool
  nativeOK : Bool
  dataOnly : Bool

def Attempt.checked (a : Attempt) : Bool :=
  a.check a.request.ctx a.request.payload a.request.digest

def Attempt.entry (a : Attempt) : Option Request :=
  if a.guards && a.checked && a.nativeOK then some a.request else none

theorem independent_issue (a : Attempt) (r : Request) :
    a.entry = some r ↔
      a.guards = true ∧ a.checked = true ∧ a.nativeOK = true ∧ a.request = r := by
  simp [Attempt.entry, and_assoc]

def entries (attempts : List Attempt) := attempts.filterMap Attempt.entry

/-- An accepted request occupies exactly one slot between the accepted prefix
and suffix, even when some surrounding candidates were denied. -/
theorem one_original_entry (before after : List Attempt) (a : Attempt)
    (accepted : a.entry = some a.request) :
    entries (before ++ a :: after) = entries before ++ [a.request] ++ entries after := by
  simp [entries, accepted]

/-- Changing the partition at Ready boundaries preserves every original entry,
including its position, for the *same* observations at each native scope.
Different schedules need not observe the same authorization or acceptance. -/
theorem partition_preserves_entries (turns : List (List Attempt)) :
    (turns.map entries).flatten = entries turns.flatten := by
  induction turns with
  | nil => rfl
  | cons t ts ih => simpa [entries] using congrArg (entries t ++ ·) ih

theorem earlier_acceptance_cannot_issue_denied_member {a b : Attempt}
    (first : a.entry = some a.request) (denied : b.checked = false) :
    entries [a, b] = [a.request] := by
  have no : b.entry = none := by simp [Attempt.entry, denied]
  simp [entries, first, no]

/-- Observations of nonblocking polls, in owner order. none stands for a
boundary (read/recovery read, admin, tick, close, step, snapshot, dispatch
or changed owner state). The suffix is left for subsequent owner work. -/
def extras : Nat → Nat → List (Option Attempt) → List Attempt
  | fuel + 1, bytes, some a :: rest =>
    if bytes > 0 ∧ a.dataOnly ∧ a.request.payload.length ≤ bytes then
      a :: extras fuel (bytes - a.request.payload.length) rest
    else []
  | _, _, _ => []

/-- First request is immediate even when oversized. extendOK represents the
owner eligibility and Ready tests around that first handleProposal call. -/
def members (first : Attempt) (extendOK : Bool) (polls : List (Option Attempt)) :=
  first :: (if extendOK && first.dataOnly then
    extras 31 (131072 - first.request.payload.length) polls else [])

def byteCount (xs : List Attempt) := (xs.map (fun a => a.request.payload.length)).sum

theorem extras_bounds (fuel bytes polls) :
    (extras fuel bytes polls).length ≤ fuel ∧ byteCount (extras fuel bytes polls) ≤ bytes ∧
    ((extras fuel bytes polls).map some) <+: polls := by
  induction fuel generalizing bytes polls with
  | zero => simp [extras, byteCount]
  | succ fuel ih =>
    cases polls with
    | nil => simp [extras, byteCount]
    | cons p rest =>
      cases p with
      | none => simp [extras, byteCount]
      | some a =>
        simp only [extras]
        split
        · rename_i ok
          obtain ⟨count, size, tail⟩ := ih (bytes - a.request.payload.length) rest
          refine ⟨by simpa using count, ?_, List.cons_prefix_cons.mpr ⟨rfl, tail⟩⟩
          simp only [byteCount, List.map_cons, List.sum_cons] at size ⊢
          omega
        · simp [byteCount]

theorem turn_bounds (a ext polls) :
    (members a ext polls).length ≤ 32 ∧
    (members a ext polls = [a] ∨ byteCount (members a ext polls) ≤ 131072) := by
  unfold members
  split
  · obtain ⟨count, size, _⟩ := extras_bounds 31 (131072 - a.request.payload.length) polls
    by_cases large : 131072 ≤ a.request.payload.length
    · simp only [Nat.sub_eq_zero_of_le large] at *
      cases polls with
      | nil => simp [extras]
      | cons p ps => cases p <;> simp [extras]
    · refine ⟨by simpa using count, Or.inr ?_⟩
      simp only [byteCount, List.map_cons, List.sum_cons] at size ⊢
      omega
  · simp

structure Applied where
  original : Request
  response : Nat -- opaque return value of applying this entry

structure State where
  log : List Request := []
  wal : Nat := 0
  committed : Nat := 0
  applied : List Applied := []
  published : Nat := 0

/-- wal counts durable entry bytes by whole entries. committed is the prefix
exposed for local apply after Ready persistence, not the instant a quorum
first commits. Later Ready can expose entries persisted in an earlier Ready.
syncApply denotes completed required synchronous FSM work. publish counts
ordered resolution attempts, including ones without a matching pending caller.
Transport enqueue/issue/coalescing supplies no quorum, apply or receipt. -/
inductive Step (s : State) : State → Prop
  | turn (first ext polls) : Step s
      { s with log := s.log ++ entries (members first ext polls) }
  | message : Step s s
  | persist (k) : s.wal ≤ k → k ≤ s.log.length → Step s { s with wal := k }
  | commitReady (k) : s.committed ≤ k → k ≤ s.wal → Step s { s with committed := k }
  | syncApply (r value) : s.applied.length < s.committed →
      s.log[s.applied.length]? = some r →
      Step s { s with applied := s.applied ++ [⟨r, value⟩] }
  | publish : s.published < s.applied.length → Step s { s with published := s.published + 1 }

structure Safe (s : State) : Prop where
  callbacks : s.published ≤ s.applied.length
  fsm : s.applied.length ≤ s.committed
  commit : s.committed ≤ s.wal
  durable : s.wal ≤ s.log.length
  originals : s.applied.map Applied.original = s.log.take s.applied.length

theorem step_safe (h : Step s t) (ok : Safe s) : Safe t := by
  obtain ⟨p, f, c, w, originals⟩ := ok
  cases h with
  | turn =>
    exact ⟨p, f, c, by simp; omega, by
      simpa only [List.take_append_of_le_length (show s.applied.length ≤ s.log.length by omega)]
        using originals⟩
  | message => exact ⟨p, f, c, w, originals⟩
  | persist _ grows bound => exact ⟨p, f, Nat.le_trans c grows, bound, originals⟩
  | commitReady _ grows bound => exact ⟨p, Nat.le_trans f grows, bound, w, originals⟩
  | syncApply r v below atSlot =>
    refine ⟨?_, ?_, c, w, ?_⟩
    · simpa using Nat.le_step p
    · simpa using below
    · simp [List.take_succ, atSlot, originals]
  | publish next => exact ⟨next, f, c, w, originals⟩

inductive Reachable : State → Prop
  | initial : Reachable {}
  | next : Reachable s → Step s t → Reachable t

theorem reachable_safe (h : Reachable s) : Safe s := by
  induction h with
  | initial => constructor <;> decide
  | next _ step ih => exact step_safe step ih

/-- Later turns and Ready events retain the old log, its durable prefix,
the per-entry application results, and the published callback prefix. -/
theorem step_preserves_prefixes (h : Step s t) :
    s.log <+: t.log ∧ s.log.take s.wal <+: t.log.take t.wal ∧
    s.applied <+: t.applied ∧ s.applied.take s.published <+: t.applied.take t.published := by
  have growth : s.log <+: t.log ∧ s.wal ≤ t.wal ∧
      s.applied <+: t.applied ∧ s.published ≤ t.published := by
    cases h <;> simp_all
  obtain ⟨logPrefix, wal, fsmPrefix, callbacks⟩ := growth
  exact ⟨logPrefix, List.prefix_take_iff.mpr ⟨(List.take_prefix ..).trans logPrefix,
    Nat.le_trans (List.length_take_le ..) wal⟩, fsmPrefix,
    List.prefix_take_iff.mpr ⟨(List.take_prefix ..).trans fsmPrefix,
    Nat.le_trans (List.length_take_le ..) callbacks⟩⟩

/-- A single successful Save through the grouped suffix covers every accepted
member in that suffix by position. There is no requirement to commit or
publish it in that Ready. -/
theorem grouped_wal_covers (old : List Request) (xs : List Attempt) (i k : Nat)
    (covers : old.length + (entries xs).length ≤ k) (inside : i < (entries xs).length) :
    ((old ++ entries xs).take k)[old.length + i]? = (entries xs)[i]? := by
  rw [List.getElem?_take_of_lt (by omega), List.getElem?_append_right (by omega)]
  simp

/-- For an extant waiter r, resolveProposal matches ID and digest, and
nativeProposalResult separately validates the original caller context.
The slot is the callback's index (base+i+1); clients may consume out of order.
A missing waiter has no channel delivery. Error/ambiguous outcomes are outside
this success predicate. The validation instant is the return linearization
point: later revocation cannot withdraw a completed valid reply. -/
def Success (s : State) (now : Nat → Bool) (r : Request) (i response : Nat) : Prop :=
  i < s.published ∧ ∃ a, s.applied[i]? = some a ∧
    a.original.id = r.id ∧ a.original.digest = r.digest ∧
    a.response = response ∧ now r.ctx = true

theorem issue_cannot_create_reply (s : State) (first ext polls now r i v) :
    Success { s with log := s.log ++ entries (members first ext polls) } now r i v ↔
    Success s now r i v := Iff.rfl

theorem success_requires_original_durable_prefix (h : Reachable s)
    (ret : Success s now r i v)
    (ownID : ∀ e ∈ s.log, e.id = r.id → e = r) :
    i < s.applied.length ∧ i < s.committed ∧ i < s.wal ∧
    (s.log.take s.wal)[i]? = some r ∧ s.applied[i]? = some ⟨r, v⟩ ∧ now r.ctx = true := by
  obtain ⟨p, f, c, _, originals⟩ := reachable_safe h
  obtain ⟨pub, ⟨e, value⟩, atSlot, idMatch, _, rfl, validated⟩ := ret
  have lookup := congrArg (fun xs : List Request => xs[i]?) originals
  simp only [List.getElem?_map, atSlot, Option.map_some,
    List.getElem?_take_of_lt (show i < s.applied.length by omega)] at lookup
  obtain rfl := ownID e (List.mem_of_getElem? lookup.symm) idMatch
  exact ⟨by omega, by omega, by omega, by
    rw [List.getElem?_take_of_lt (by omega)]
    exact lookup.symm, atSlot, validated⟩

theorem denied_cannot_consume (denied : now r.ctx = false) :
    ¬ Success s now r i v := by
  rintro ⟨_, _, _, _, _, _, valid⟩
  exact Bool.noConfusion (denied.symm.trans valid)

/-- A previous validation and a later denial refer to different instants,
even if exactly the same durable state and callback are visible at both. -/
theorem later_revocation (prior : Success s thenValid r i v)
    (revoked : now r.ctx = false) :
    Success s thenValid r i v ∧ ¬ Success s now r i v :=
  ⟨prior, denied_cannot_consume revoked⟩

private def sample (n : Nat) : Attempt where
  request := ⟨n, n + 10, [UInt8.ofNat n], n + 100⟩
  guards := true
  check := fun ctx payload digest =>
    ctx == n && payload == [UInt8.ofNat n] && digest == n + 100
  nativeOK := true
  dataOnly := true

/-- One two-member turn, one WAL frontier advance, two applications and two
ordered publications. At the first publication the second caller cannot yet
return; at the end each can observe its own value. -/
theorem two_members_one_save :
    ∃ middle final, Reachable middle ∧ Reachable final ∧
      middle.wal = 2 ∧ Success middle (· == 1) (sample 1).request 0 71 ∧
      (∀ v, ¬ Success middle (· == 2) (sample 2).request 1 v) ∧
      Success final (· == 2) (sample 2).request 1 82 := by
  have turn := Reachable.initial.next (.turn (sample 1) true [some (sample 2)])
  have wal := turn.next (.persist 2 (by decide) (by decide))
  have committed := wal.next (.commitReady 2 (by decide) (by decide))
  have first := committed.next (.syncApply (sample 1).request 71 (by decide) rfl)
  have middle := first.next (.publish (by decide))
  have second := middle.next (.syncApply (sample 2).request 82 (by decide) rfl)
  have final := second.next (.publish (by decide))
  refine ⟨_, _, middle, final, rfl, ⟨by decide, _, rfl, rfl, rfl, rfl, rfl⟩, ?_,
    ⟨by decide, _, rfl, rfl, rfl, rfl, rfl⟩⟩
  rintro v ⟨tooEarly, _⟩
  exact Nat.lt_irrefl 1 tooEarly

#print axioms partition_preserves_entries
#print axioms reachable_safe
#print axioms success_requires_original_durable_prefix
#print axioms two_members_one_save

end ProposalTurns
