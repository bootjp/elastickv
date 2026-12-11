import Std

/-!
# Received snapshot installation and ordinary WAL commit durability

Refinement obligations from docs/design/2026_12_04_proposed_received_snapshot_restore_order.md
(230664d6). One group, serialized owner, fixed committed history. Index coverage
means recoverable effects on that history. Entry contents and replay are abstract.

* handleTransportMessage → enqueueProtectedStep/enqueueStep and
  handleStepWithAdmission/handleProtectedStep → stepWithReceivedLease → stepRawNode:
  isolate MsgSnap, check the current receipt at protected Step, drain its immediate
  Ready. Only an actual nonempty isolated Ready (commit S, no entries or tail)
  reaches beginInstall. handleProtectedAppendQueue must preserve this boundary.
* persistReadyWithSnapshotLocked / persistReadyToWAL: retain exact predecessor,
  inspect retained WAL suffix, stabilize absent operation names. Pin full input,
  publish the local record without replacement, sync parent, SaveSnap, sync snap/
  directory, save HardState, explicitly Sync. Labels stand for verified full
  descriptor and payload bytes. Record.binding stands for local identity, WAL
  preparation, exact roster and operation-specific names/nonce. Binding equality
  assumes actual decoding, independent identity checks and exclusive ownership.
* For a divergent suffix, exchange abstracts building/syncing and independently
  reopening the private sibling at S with exact HardState and empty suffix.
  Atomic canonical-name exchange + parent sync selects a whole WAL. The old
  choice retains its suffix. The new choice has none. No suffix algorithm here.
* Run → LoadKEKAfterPreNonceStartupGuards, baselineLockDirectory, prepareDataDirs:
  own root and store lifecycle before selection/replacement/cleanup. ReadAll and
  stabilize the canonical WAL and required directories before cold Restore.
  Old selection requires quarantining all owned candidate names and reselecting
  the predecessor before unlink. Missing/corrupt/uncertain inputs stop progress.
* restoreReadySnapshotFSM / restoreSnapshotStateFromToken / openAndRestoreFSMSnapshot:
  compare the exact verified descriptor and pinned body, run full Restore,
  then check the marker observed in the replaced private store. After directory repair the model observes the surviving
  image at a swap cut. Partial bytes and backup renames are external obligations.
  checkpointForDurableFSM(..., false), recoverVerifiedNamespace,
  restoreSnapshotWithOrigin, prepareOpenState / validateOpenPeers /
  saveOpenPeerInventory must establish the full semantic result and config floor.
* buildShardGroupsWithEncryptionWiring before CheckMembershipStartupGuardsBeforeEngine
  and BuildWriteWiring, BuildProtectedDedicatedTSOGroup before Peek/construction,
  newBootstrapStartupForGroup / RecoveredAdmission: enforce the actual startup,
  identity, encryption and activation checks while fenced. Validation includes
  durable store/parent, peers/parent, marker and sibling retirement before unlink.
  applyAndDispatchReady retains native responses, tickets and Advance ordering.
  The external permission below is input. No transition issues authority.
* docs/design/2026_12_04_proposed_commit_only_ready_durability.md:
  entrySave abstracts a durable entry-bearing WAL.Save. saveCommit is a positive
  entry-free HardState Save over existing entry bytes; it can return while its
  commit is only buffered. Only successful Sync returns the synchronous turn
  to applyAndDispatchReady. For persistAsyncStorageAppend, follow one issued
  disk task and the work whose diskFence names it: Sync precedes successful
  disk retirement, which releases dependent apply, response routing or readiness.
  completePipelineDisk / publishPipelineAppend map to retireDisk on success.
  Retirement for cleanup after an error maps to failed, never to retireDisk.
  Concurrent independent work, response-only flushes, response identity/order
  and the native owner's choice of when to Advance are external obligations.
* Ordinary no-pending Open inventories the canonical WAL under exclusive
  ownership. selectAbsent observes either the stable prefix or the single
  saved commit that survived the crash; observation alone changes no marker
  or durability floor. Sync covers the exact selected segments, directory and
  any required descriptor/payload evidence.
  coldFull returns the snapshot index as the private replay cursor. coldSkip
  models a successful verified skip retaining its cursor. A crash preserves
  that private cursor even mid-replay. publishCold requires replay through
  the selected commit and successful policy and identity checks. A held Sync stutters.
  An error (including ambiguous success) fences this owner until crash/reopen.

Truthful sync, atomic namespace operations, verified immutable input, decoder
correctness and stable committed history are assumptions for Go fault tests.
The model checks ordering. It does not extract Go or verify filesystems,
cryptography, all of Raft, availability, or performance.
-/
namespace ReceivedSnapshotInstall

structure Image where
  index : Nat
  descriptor : Nat -- full Raft serialization including term and ConfState
  payload : Nat
  importedMarker : Nat -- observed in the body after full Restore, before the setter
  deriving DecidableEq, Repr

structure Record where
  prior : Image
  floor : Nat
  candidate : Image
  binding : Nat
  deriving DecidableEq, Repr

structure History where
  image : Image
  config : Nat
  released : Nat -- proven prefix already handed to the owner
  acked : Nat
  extent : Nat       -- durable entry bytes or installed snapshot
  committed : Nat    -- ghost committed prefix, independent of cached HardState
  stableCommit : Nat -- known durable HardState (lower bound after an ambiguous sync)
  nativeCommit : Nat -- last saved commit; on cold selection, the readable commit
  deriving Repr

-- Fixed independent validation context. A successful full check returns the
-- proved configuration index (positive for protected groups, S for legacy).
abbrev Decoder := Image → Option Nat

def History.Sound (decode : Decoder) (h : History) : Prop :=
  h.image.index ≤ h.stableCommit ∧ h.stableCommit ≤ h.committed ∧
  h.image.index ≤ h.released ∧ h.acked ≤ h.released ∧ h.released ≤ h.stableCommit ∧
  h.committed ≤ h.extent ∧ decode h.image = some h.config ∧
  h.stableCommit ≤ h.nativeCommit ∧ h.nativeCommit ≤ h.committed ∧
  h.image.importedMarker ≤ h.image.index

def Record.Fits (r : Record) (h : History) : Prop :=
  r.prior = h.image ∧ r.floor = h.config ∧ h.image.index < r.candidate.index ∧
  h.committed ≤ r.candidate.index ∧ h.released ≤ r.candidate.index

def Record.Validated (r : Record) (decode : Decoder) : Prop :=
  r.candidate.importedMarker ≤ r.candidate.index ∧
  ∃ i, decode r.candidate = some i ∧ r.floor ≤ i ∧ i ≤ r.candidate.index

def finish (decode : Decoder) (h : History) (r : Record) : History :=
  let s := r.candidate.index
  ⟨r.candidate, (decode r.candidate).getD 0, s, h.acked, s, s, s, s⟩

-- A process restart can retain a cached S. A power restart can lose it.
inductive ReadCut | cached | durable | installed | finalized deriving DecidableEq, Repr
inductive Stage
  | pinned | publishing | published | recordSaved | descriptorSynced | commitWritten
  | exchange | readOld | readCandidate (cut : ReadCut) | ready (cut : ReadCut)
  | swapped | rejected | validated | unlinked | oldUnlinked
  deriving DecidableEq, Repr

def Stage.installed : Stage → Bool
  | .readCandidate .installed | .readCandidate .finalized | .ready .installed | .ready .finalized | .swapped | .rejected | .validated | .unlinked => true
  | _ => false

def Stage.commitDurable : Stage → Bool
  | .readCandidate .durable | .readCandidate .installed | .readCandidate .finalized | .ready _ | .swapped
  | .rejected | .validated | .unlinked => true
  | _ => false

def Stage.passed : Stage → Bool
  | .validated | .unlinked => true
  | _ => false

-- Selection assumes the exact canonical WAL and stabilized descriptor names.
-- readCandidate means readable commit exactly S, empty suffix and matching
-- local binding/descriptor/payload. readOld identifies the retained predecessor.
-- This table lists resumable observations. Corrupt inputs stay fenced.
-- Unlinked can be observed absent after process death while the old name can
-- still return on power loss. A surviving *durable* absence uses powerAbsent.
def restart (k : Stage) (priorAtS : Bool) : List Stage :=
  match k with
  | .pinned => []
  | .publishing | .published | .readOld => [.readOld]
  | .recordSaved | .descriptorSynced =>
    if priorAtS then [.readCandidate .durable] else [.readOld]
  | .commitWritten | .readCandidate .cached =>
    if priorAtS then [.readCandidate .durable] else
      [.readOld, .readCandidate .cached, .readCandidate .durable]
  | .exchange => [.readOld, .readCandidate .durable]
  | .readCandidate .durable | .ready .cached | .ready .durable => [.readCandidate .durable]
  | .readCandidate .installed | .ready .installed | .swapped | .rejected =>
    [.readCandidate .installed, .readCandidate .durable] -- backup or replacement after rename repair
  | .readCandidate .finalized | .ready .finalized | .validated => [.readCandidate .finalized]
  | .unlinked => [.readCandidate .finalized, .unlinked]
  | .oldUnlinked => [.readOld, .oldUnlinked]

-- A repaired swap may expose the original imported marker. Validation and the
-- durable setter establish S before unlink, including on later pending retries.
def Stage.marker (h : History) (r : Record) : Stage → Nat
  | .readCandidate .installed | .ready .installed | .swapped | .rejected => r.candidate.importedMarker
  | .readCandidate .finalized | .ready .finalized | .validated | .unlinked => r.candidate.index
  | _ => h.released

inductive Event
  | internal | crash | syncWAL | restore (observed : Image) | validate
  | syncParent | tail (index : Nat) | ack (index : Nat) | advance
  | syncError | retireDisk | response (index : Nat) | publishReady
  | selectAbsent | coldFull | coldSkip | replay (index : Nat) | publishCold
  deriving DecidableEq

-- Guards stand for successful operations. On error the owner stops at the
-- cut, and only restart is relevant. A late decoder rejection is explicit.
inductive Local (decode : Decoder) (h : History) (r : Record) : Stage → Event → Stage → Prop
  | publish : Local decode h r .pinned .internal .publishing
  | syncCreate : Local decode h r .publishing .syncParent .published
  | saveSnap : Local decode h r .published .internal .recordSaved
  | syncDescriptor : Local decode h r .recordSaved .internal .descriptorSynced
  | saveCommit : Local decode h r .descriptorSynced .internal .commitWritten
  | syncCommit : Local decode h r .commitWritten .syncWAL (.ready .durable)
  | exchangeWAL : Local decode h r .published .internal .exchange
  | syncExchangeParent : Local decode h r .exchange .syncParent (.ready .durable)
  | crash (seen : next ∈ restart k (h.stableCommit == r.candidate.index)) :
      Local decode h r k .crash next
  | coldSync (marker : (Stage.readCandidate cut).marker h r
        ≤ r.candidate.index) :
      Local decode h r (.readCandidate cut) .syncWAL (.ready cut)
  | full (same : observed = r.candidate) :
      Local decode h r (.ready cut) (.restore observed) .swapped
  | reject (bad : ¬ r.Validated decode) : Local decode h r .swapped .validate .rejected
  | validate (ok : r.Validated decode) : Local decode h r .swapped .validate .validated
  | unlink : Local decode h r .validated .internal .unlinked
  | quarantineAndUnlink (below : h.stableCommit < r.candidate.index)
      (marker : h.released ≤ h.stableCommit) :
      Local decode h r .readOld .internal .oldUnlinked

inductive Owner | sync | async deriving Repr

inductive State
  | serving (h : History)
  | boot (h : History) (cursor : Nat) -- durable absence, startup still fenced
  | selected (h : History) (cursor : Nat)
  | stabilized (h : History) (cursor : Nat)
  | replaying (h : History) (cursor : Nat)
  | saving (h : History) (owner : Owner)
  | diskSynced (h : History)
  | failed (h : History) (cursor : Nat)
  | installing (base : History) (record : Record) (stage : Stage)
  deriving Repr

inductive Step (d : Decoder) (permit : Event → Prop) : State → Event → State → Prop
  | beginInstall (priorSynced : h.stableCommit = h.committed) (bound : r.Fits h) :
      Step d permit (.serving h) .internal (.installing h r .pinned)
  | localStep (move : Local d h r k e j) : Step d permit (.installing h r k) e (.installing h r j)
  | clear : Step d permit (.installing h r .unlinked) .syncParent (.serving (finish d h r))
  | retire : Step d permit (.installing h r .oldUnlinked) .syncParent (.serving h)
  | powerAbsent : Step d permit (.installing h r .unlinked) .crash (.boot (finish d h r) r.candidate.index)
  | powerOldAbsent (killed : k = .pinned ∨ k = .publishing ∨ k = .oldUnlinked) :
      Step d permit (.installing h r k) .crash (.boot h h.released)
  | shutdown : Step d permit (.serving h) .crash (.boot h h.released)
  | bootCrash : Step d permit (.boot h cursor) .crash (.boot h cursor)
  | selectAbsent (seen : i = h.stableCommit ∨ i = h.nativeCommit) (marker : cursor ≤ i) :
      Step d permit (.boot h cursor) .selectAbsent (.selected {h with nativeCommit := i} cursor)
  | coldSync : Step d permit (.selected h cursor) .syncWAL
      (.stabilized {h with stableCommit := h.nativeCommit} cursor)
  | coldError : Step d permit (.selected h cursor) .syncError (.failed h cursor)
  | selectedCrash : Step d permit (.selected h cursor) .crash (.boot h cursor)
  | stabilizedCrash : Step d permit (.stabilized h cursor) .crash (.boot h cursor)
  | coldFull : Step d permit (.stabilized h cursor) .coldFull (.replaying h h.image.index)
  | coldSkip (verified : h.image.index ≤ cursor) :
      Step d permit (.stabilized h cursor) .coldSkip (.replaying h cursor)
  | replay (available : cursor + 1 ≤ h.nativeCommit) :
      Step d permit (.replaying h cursor) (.replay (cursor + 1)) (.replaying h (cursor + 1))
  | replayCrash : Step d permit (.replaying h cursor) .crash (.boot h cursor)
  | publishCold (caughtUp : cursor = h.nativeCommit) (authorized : permit .publishCold) :
      Step d permit (.replaying h cursor) .publishCold (.serving {h with released := cursor})
  | entrySave (extendsPrefix : h.nativeCommit ≤ i) (entries : i ≤ last) :
      Step d permit (.serving h) .internal (.serving {h with
        stableCommit := i, nativeCommit := i, committed := max h.committed i, extent := max h.extent last})
  | saveCommit (extendsPrefix : h.nativeCommit ≤ i) (positive : 0 < i) (bytes : i ≤ h.extent) :
      Step d permit (.serving h) .internal (.saving {h with
        nativeCommit := i, committed := max h.committed i} owner)
  | syncOrdinary : Step d permit (.saving h .sync) .syncWAL (.serving {h with stableCommit := h.nativeCommit})
  | syncDisk : Step d permit (.saving h .async) .syncWAL (.diskSynced {h with stableCommit := h.nativeCommit})
  | retireDisk : Step d permit (.diskSynced h) .retireDisk (.serving h)
  | diskCrash : Step d permit (.diskSynced h) .crash (.boot h h.released)
  | saveError : Step d permit (.saving h owner) .syncError (.failed h h.released)
  | saveCrash : Step d permit (.saving h owner) .crash (.boot h h.released)
  | failedCrash : Step d permit (.failed h cursor) .crash (.boot h cursor)
  | applyTail (available : h.released + 1 ≤ h.nativeCommit) :
      Step d permit (.serving h) (.tail (h.released + 1)) (.serving {h with released := h.released + 1})
  | ack (authorized : permit (.ack i)) (covered : i ≤ h.released) :
      Step d permit (.serving h) (.ack i) (.serving {h with acked := max h.acked i})
  | response (authorized : permit (.response i)) (covered : i ≤ h.nativeCommit) :
      Step d permit (.serving h) (.response i) (.serving h)
  | publishReady (authorized : permit .publishReady) : Step d permit (.serving h) .publishReady (.serving h)
  | advance (authorized : permit .advance) : Step d permit (.serving h) .advance (.serving h)

inductive Reachable (d : Decoder) (permit : Event → Prop) : State → Prop
  | start (ok : h.Sound d) (synced : h.nativeCommit = h.stableCommit) : Reachable d permit (.serving h)
  | step : Reachable d permit s → Step d permit s e t → Reachable d permit t

def State.Safe (d : Decoder) : State → Prop
  | .serving h | .boot h _ | .selected h _ | .stabilized h _ | .replaying h _ | .saving h _ | .diskSynced h | .failed h _ => h.Sound d
  | .installing h r k => h.Sound d ∧ r.Fits h ∧ (k.passed = true → r.Validated d)

private theorem finish_sound (base : h.Sound d) (fits : r.Fits h) (ok : r.Validated d) :
    (finish d h r).Sound d := by
  obtain ⟨marker, i, same, _, _⟩ := ok
  simp [finish, History.Sound, same, marker, Nat.le_trans base.2.2.2.1 fits.2.2.2.2]

private theorem local_passed (m : Local d h r k e j) (old : k.passed = true → r.Validated d)
    (passed : j.passed = true) : r.Validated d := by
  cases m with
  | validate ok => exact ok
  | unlink => exact old rfl
  | crash seen =>
    cases j <;> simp [Stage.passed] at passed
    all_goals
      cases k <;> (try cases ‹ReadCut›) <;> (try cases ‹Bool›) <;>
        simp_all [restart, Stage.passed] <;> split at seen <;> simp_all
  | _ => contradiction

-- The native prefix available to apply/replay agrees with disk at each release
-- point. In particular, neither apply transition assumes a per-entry fsync.
def State.commitAligned : State → Prop
  | .serving h | .stabilized h _ | .replaying h _ | .diskSynced h | .installing h _ _ => h.nativeCommit = h.stableCommit
  | _ => True

theorem released_commit_aligned (run : Reachable d p s) : s.commitAligned := by
  induction run with
  | start _ synced => exact synced
  | step _ move ih => cases move <;> simp_all [State.commitAligned, finish]

theorem reachable_safe (run : Reachable d p s) : s.Safe d := by
  induction run with
  | start ok _ => exact ok
  | step prior move ih =>
    have aligned := released_commit_aligned prior
    cases move with
    | beginInstall _ bound => exact ⟨ih, bound, by simp [Stage.passed]⟩
    | localStep m => exact ⟨ih.1, ih.2.1, local_passed m ih.2.2⟩
    | clear | powerAbsent => exact finish_sound ih.1 ih.2.1 (ih.2.2 rfl)
    | retire | powerOldAbsent => exact ih.1
    | shutdown | bootCrash | advance | selectedCrash | replayCrash | coldError
    | retireDisk | diskCrash | saveError | saveCrash | failedCrash | response | publishReady
    | stabilizedCrash | coldFull | coldSkip | replay => exact ih
    | entrySave | saveCommit | syncOrdinary | syncDisk | applyTail | ack | selectAbsent | coldSync | publishCold =>
      simp only [State.Safe, History.Sound, State.commitAligned] at *
      grind

-- The private FSM cursor can rewind on ordinary full restore or expose
-- malformed bytes during pending installation. Only the released prefix is
-- promised to later owners.
def State.cursor : State → Nat
  | .boot _ c | .selected _ c | .stabilized _ c | .replaying _ c | .failed _ c => c
  | .serving h | .saving h _ | .diskSynced h => h.released
  | .installing h r k => k.marker h r

def State.released : State → Nat
  | .serving h | .boot h _ | .selected h _ | .stabilized h _ | .replaying h _ | .saving h _
  | .diskSynced h | .failed h _ | .installing h _ _ => h.released

def State.imageIndex : State → Nat
  | .serving h | .boot h _ | .selected h _ | .stabilized h _ | .replaying h _ | .saving h _ | .diskSynced h | .failed h _ => h.image.index
  | .installing h r k => if k.installed then r.candidate.index else h.image.index

def State.durableCommit : State → Nat
  | .serving h | .boot h _ | .selected h _ | .stabilized h _ | .replaying h _ | .saving h _ | .diskSynced h | .failed h _ => h.stableCommit
  | .installing h r k => if k.commitDurable then r.candidate.index else h.stableCommit

def State.acked : State → Nat
  | .serving h | .boot h _ | .selected h _ | .stabilized h _ | .replaying h _ | .saving h _ | .diskSynced h | .failed h _
  | .installing h _ _ => h.acked

theorem image_and_ack_coverage (run : Reachable d p s) :
    s.imageIndex ≤ s.durableCommit ∧ s.acked ≤ s.released := by
  have ok := reachable_safe run
  cases s with
  | installing h r k =>
    have base := ok.1
    have fresh := ok.2.1
    have oldImage := base.1
    have older := Nat.le_of_lt fresh.2.2.1
    have ack := base.2.2.2.1
    have bound := Nat.le_trans ack fresh.2.2.2.2
    cases k <;> (try cases ‹ReadCut›) <;> (try cases ‹Bool›) <;>
      simp_all [State.imageIndex, State.durableCommit, State.released,
        State.acked, Stage.installed, Stage.commitDurable]
  | _ => exact ⟨ok.1, ok.2.2.2.1⟩

theorem pending_prefix_bound (run : Reachable d p (.installing h r k)) :
    (State.installing h r k).released ≤ r.candidate.index := by
  exact (reachable_safe run).2.1.2.2.2.2

theorem released_and_ack_durable (run : Reachable d p s) :
    s.released ≤ s.durableCommit ∧ s.acked ≤ s.durableCommit := by
  suffices released : s.released ≤ s.durableCommit from
    ⟨released, Nat.le_trans (image_and_ack_coverage run).2 released⟩
  have ok := reachable_safe run
  cases s with
  | installing h r k =>
    have old := ok.1.2.2.2.2.1
    have candidate := ok.2.1.2.2.2.2
    cases k <;> (try cases ‹ReadCut›) <;> (try cases ‹Bool›) <;>
      simp_all [State.released, State.durableCommit, Stage.commitDurable]
  | _ => exact ok.2.2.2.2.1

-- For an unchecked pending image the marker bound is conditional. For
-- ordinary states (including mid-replay and a crash there) it is unconditional.
def State.CursorCovered (s : State) : Prop :=
  match s with
  | .installing _ r _ => r.candidate.importedMarker ≤ r.candidate.index → s.cursor ≤ s.durableCommit
  | _ => s.cursor ≤ s.durableCommit

theorem cursor_covered (run : Reachable d p s) : s.CursorCovered := by
  induction run with
  | start ok _ => exact ok.2.2.2.2.1
  | step prior move ih =>
    have safe := reachable_safe prior
    have aligned := released_commit_aligned prior
    cases move with
    | localStep m =>
      have old := safe.1.2.2.2.2.1
      have bound := safe.2.1.2.2.2.2
      rename_i k
      cases k <;> (try cases ‹ReadCut›) <;>
        simp_all [State.CursorCovered, State.cursor, Stage.marker, State.durableCommit, Stage.commitDurable]
    | clear | powerAbsent => exact Nat.le_refl _
    | retire | powerOldAbsent => exact safe.1.2.2.2.2.1
    | _ =>
      simp_all [State.CursorCovered, State.cursor, State.durableCommit, Stage.marker,
        Stage.commitDurable, State.Safe, State.commitAligned, History.Sound] <;> omega

-- The WAL covers the index in the *pre-state* of each dependent effect.
theorem ordinary_effect_requires_durable_commit (run : Reachable d p s) (move : Step d p s e t)
    (effect : e = .tail i ∨ e = .replay i ∨ e = .response i ∨ e = .ack i) : i ≤ s.durableCommit := by
  have aligned := released_commit_aligned run
  have durable := (released_and_ack_durable run).1
  cases move <;> simp_all [State.commitAligned, State.durableCommit, State.released]
  case localStep m => cases m <;> simp_all
  all_goals omega

theorem commit_only_waits_for_sync (move : Step d p (.saving h owner) e t)
    (progress : e ≠ .crash) (success : e ≠ .syncError) :
    e = .syncWAL ∧ t = (match owner with
      | .sync => .serving {h with stableCommit := h.nativeCommit}
      | .async => .diskSynced {h with stableCommit := h.nativeCommit}) := by
  cases move <;> simp_all

theorem async_requires_retirement (move : Step d p (.diskSynced h) e t) (progress : e ≠ .crash) :
    e = .retireDisk ∧ t = .serving h := by cases move <;> simp_all

theorem failed_sync_fences_owner (move : Step d p (.failed h cursor) e t) :
    e = .crash ∧ t = .boot h cursor := by cases move; exact ⟨rfl, rfl⟩

theorem ordinary_cold_requires_sync (move : Step d p (.selected h cursor) e t)
    (progress : e ≠ .crash) (success : e ≠ .syncError) :
    e = .syncWAL ∧ t = .stabilized {h with stableCommit := h.nativeCommit} cursor := by
  cases move <;> simp_all

theorem ahead_marker_refuses_selection (ordered : h.stableCommit ≤ h.nativeCommit)
    (ahead : h.nativeCommit < cursor) :
    ¬ Step d p (.boot h cursor) .selectAbsent t := by
  intro move
  cases move
  grind

theorem cold_publication_covers_replay (run : Reachable d p s) (move : Step d p s .publishCold t) :
    ∃ h c, s = .replaying h c ∧ t = .serving {h with released := c} ∧
      c = h.stableCommit ∧ h.acked ≤ c ∧ h.released ≤ c := by
  cases move with
  | publishCold caughtUp _ =>
    have eq := caughtUp.trans (released_commit_aligned run)
    have ok := reachable_safe run
    exact ⟨_, _, rfl, rfl, eq, eq ▸ Nat.le_trans ok.2.2.2.1 ok.2.2.2.2.1, eq ▸ ok.2.2.2.2.1⟩
  | localStep m => cases m

theorem restore_requires_coverage (move : Step d p s (.restore bytes) t) :
    ∃ h r was, s = .installing h r (.ready was) ∧ bytes = r.candidate ∧
      s.durableCommit = bytes.index := by
  cases move with
  | localStep m => cases m with
    | full same => exact ⟨_, _, _, rfl, same, by simp [same, State.durableCommit, Stage.commitDurable]⟩

theorem cold_read_requires_sync (m : Local d h r (.readCandidate cut) e next)
    (progress : e ≠ .crash) : e = .syncWAL ∧ next = .ready cut := by
  cases m <;> simp_all

theorem foreground_requires_release (move : Step d p s e t)
    (foreground : (∃ i, e = .tail i ∨ e = .ack i ∨ e = .response i) ∨
      e = .advance ∨ e = .publishReady) :
    ∃ h, s = .serving h := by
  cases move <;> simp_all
  case localStep m => cases m <;> simp_all

theorem failed_image_cannot_serve (run : Reachable d p (.serving h)) (bad : d c = none) :
    h.image ≠ c := by
  intro same
  have ok := (reachable_safe run).2.2.2.2.2.2.1
  simp_all

-- The whole committed prefix is on fixed durable history (snapshot plus WAL
-- entry bytes), including the ordinary prefix released after WAL Sync.
def State.extent : State → Nat
  | .serving h | .boot h _ | .selected h _ | .stabilized h _ | .replaying h _ | .saving h _ | .diskSynced h | .failed h _ => h.extent
  | .installing h r k => if k.commitDurable then r.candidate.index else h.extent

theorem released_has_replay_coverage (run : Reachable d p s) : s.released ≤ s.extent := by
  have ok := reachable_safe run
  cases s with
  | installing h r k =>
    have old := Nat.le_trans ok.1.2.2.2.2.1 (Nat.le_trans ok.1.2.1 ok.1.2.2.2.2.2.1)
    have fresh := ok.2.1.2.2.2.2
    cases k <;> (try cases ‹ReadCut›) <;> (try cases ‹Bool›) <;>
      simp_all [State.released, State.extent, Stage.commitDurable]
  | _ => exact Nat.le_trans ok.2.2.2.2.1 (Nat.le_trans ok.2.1 ok.2.2.2.2.2.1)

theorem released_monotone (run : Reachable d p s) (move : Step d p s e t) :
    s.released ≤ t.released := by
  cases move with
  | clear | powerAbsent => exact (reachable_safe run).2.1.2.2.2.2
  | applyTail => exact Nat.le_succ _
  | publishCold caughtUp _ =>
    exact Nat.le_trans (Nat.le_trans (reachable_safe run).2.2.2.2.1 (reachable_safe run).2.2.2.2.2.2.2.1)
      (Nat.le_of_eq caughtUp.symm)
  | _ => exact Nat.le_refl _

inductive Run (d : Decoder) (p : Event → Prop) : State → State → Prop
  | nil : Run d p s s
  | cons : Step d p s e t → Run d p t u → Run d p s u

theorem no_later_rollback (start : Reachable d p s) (steps : Run d p s t) :
    s.released ≤ t.released := by
  induction steps with
  | nil => exact Nat.le_refl _
  | cons move _ ih => exact Nat.le_trans (released_monotone start move) (ih (.step start move))

private theorem run_reachable (start : Reachable d p s) (steps : Run d p s t) : Reachable d p t := by
  induction steps with
  | nil => exact start
  | cons move _ ih => exact ih (.step start move)

-- At every later cut the WAL commit and retained history cover the ACK.
-- Whenever a later owner serves, its actual cursor includes the ACK as well.
theorem ack_survives (start : Reachable d p s) (ack : Step d p s (.ack i) t)
    (later : Run d p t u) : i ≤ u.released ∧ i ≤ u.durableCommit ∧ i ≤ u.extent ∧
      (∀ h, u = .serving h → i ≤ u.cursor) := by
  have afterAck := start.step ack
  have now := run_reachable afterAck later
  have covered : i ≤ t.released := by
    cases ack with
    | ack _ applied => exact applied
    | localStep m => cases m
  have kept := Nat.le_trans covered (no_later_rollback afterAck later)
  exact ⟨kept, Nat.le_trans kept (released_and_ack_durable now).1, Nat.le_trans kept (released_has_replay_coverage now),
    fun _ same => by subst u; exact kept⟩

private def retrying (h : History) (r : Record) (s : State) : Prop :=
  ∃ k, s = .installing h r k ∧
    (k = .rejected ∨ k = .readCandidate .installed ∨ k = .readCandidate .durable ∨
      k = .ready .installed ∨ k = .ready .durable ∨ k = .swapped)

private theorem retry_step (bad : ¬ r.Validated d) (inside : retrying h r s)
    (move : Step d p s e t) : retrying h r t := by
  obtain ⟨k, rfl, site⟩ := inside
  rcases site with rfl | rfl | rfl | rfl | rfl | rfl <;> cases move with
  | localStep m =>
    cases m <;> simp_all [retrying, restart] <;> grind
  | powerOldAbsent impossible => simp at impossible

private theorem retry_fenced (bad : ¬ r.Validated d) (inside : retrying h r s)
    (later : Run d p s t) : ∀ live, t ≠ .serving live := by
  induction later with
  | nil => obtain ⟨_, rfl, _⟩ := inside; simp
  | cons move _ ih => exact ih (retry_step bad inside move)

theorem rejection_stays_fenced (bad : ¬ r.Validated d)
    (later : Run d p (.installing h r .rejected) t) : ∀ live, t ≠ .serving live :=
  retry_fenced bad ⟨_, rfl, by simp⟩ later

-- Even a crash after the swap but before the rejection cannot bypass the guard.
theorem ahead_import_stays_fenced (ahead : r.candidate.index < r.candidate.importedMarker)
    (later : Run d p (.installing h r .swapped) t) : ∀ live, t ≠ .serving live :=
  retry_fenced (fun ok => Nat.not_le_of_gt ahead ok.1) ⟨_, rfl, by simp⟩ later

namespace Examples

private def old : Image := ⟨1, 100, 101, 1⟩
private def candidate : Image := ⟨10, 200, 201, 10⟩
private def base : History := ⟨old, 1, 1, 1, 1, 1, 1, 1⟩
private def op : Record := ⟨old, 1, candidate, 42⟩
private def good : Decoder := fun c => some (if c = candidate then 4 else 1)
private def corrupt : Decoder := fun c => if c = candidate then none else some 1

-- Old swap-before-SaveSnap imports marker/rows 10 while recovery selects 1.
def earlyImage : Nat × Nat :=
  let imported := { base with image := candidate, released := candidate.index }
  (imported.image.index, imported.stableCommit)

-- Incorrect owner releases on visible absence, serves/ACKs entry 11. A power
-- loss restores the old name. Mandatory reinstall from that name imports 10.
def lostTail : Nat × Nat :=
  let exposed := finish good base op
  let i := exposed.released + 1
  let tail := { exposed with nativeCommit := i, stableCommit := i, committed := i, extent := i,
                             released := i, acked := i }
  let reboot := restart .unlinked false
  (tail.acked, if .readCandidate .finalized ∈ reboot then op.candidate.index else tail.released)

-- The header-only shortcut wrongly opens on marker equality after the full
-- decoder rejected this exact image. Both observations refer to one restart.
def markerSkip : Bool × Bool :=
  let reboot := State.installing base op (.readCandidate .installed)
  (corrupt op.candidate |>.isSome, reboot.cursor == op.candidate.index)

#eval earlyImage
#eval lostTail
#eval markerSkip
theorem negative_controls : earlyImage.1 > earlyImage.2 ∧ lostTail.1 > lostTail.2 ∧
    markerSkip = (false, true) := by decide

-- Constructible revised path, including process death while the original
-- commit Sync is outstanding. Reading the cache leaves durableCommit at 1.
private theorem written (fits : r.Fits base) : Reachable good p (.installing base r .commitWritten) := by
  have start : Reachable good p (.serving base) := .start (by unfold History.Sound; decide) rfl
  have pin := start.step (.beginInstall rfl fits)
  exact (((((pin.step (.localStep .publish)).step (.localStep .syncCreate)).step
    (.localStep .saveSnap)).step (.localStep .syncDescriptor)).step (.localStep .saveCommit))

-- Full Restore can import 12 from an image declaring 10 even when the
-- configuration decoder succeeds. The WAL covers 10 and the owner released 1.
theorem ahead_import_rejected :
    let r := {op with candidate := {candidate with importedMarker := 12}}
    let swapped := State.installing base r .swapped
    let rejected := State.installing base r .rejected
    Reachable good p swapped ∧ Step good p swapped .validate rejected ∧
      rejected.cursor = 12 ∧ rejected.durableCommit = 10 ∧ rejected.released = 1 ∧
      (∀ t, Run good p swapped t → ∀ live, t ≠ .serving live) := by
  dsimp only
  have saved := written (p := p) (r := {op with candidate := {candidate with importedMarker := 12}})
    (by unfold Record.Fits; decide)
  exact ⟨(saved.step (.localStep .syncCommit)).step (.localStep (.full rfl)),
    .localStep (.reject (fun ok => (by decide : ¬ 12 ≤ 10) ok.1)), rfl, rfl, rfl,
    fun _ => ahead_import_stays_fenced (by decide)⟩

theorem cached_crash_choices :
    Reachable good p (.installing base op .readOld) ∧
    Reachable good p (.installing base op (.readCandidate .durable)) ∧
    Reachable good p (.installing base op (.readCandidate .cached)) ∧
    (State.installing base op (.readCandidate .cached)).durableCommit = 1 := by
  have cached := written (p := p) (r := op) (by unfold Record.Fits; decide) |>.step (.localStep (.crash (next := .readCandidate .cached) (by decide)))
  exact ⟨cached.step (.localStep (.crash (by decide))), cached.step (.localStep (.crash (by decide))),
    cached, rfl⟩

theorem recovered_install_completes : Reachable good p (.serving (finish good base op)) := by
  have read := (cached_crash_choices (p := p)).2.2.1
  have ready := read.step (.localStep (.coldSync (by decide)))
  have swapped := ready.step (.localStep (.full rfl))
  have validated := swapped.step (.localStep (.validate ⟨by decide, 4, rfl, by decide, by decide⟩))
  exact (validated.step (.localStep .unlink)).step .clear

-- Entry 11 was written before the commit-only turn. Saving that HardState
-- permits a cached read of 11 while the last known durable commit is still 10.
private def saved : History := {finish good base op with extent := 11, committed := 11, nativeCommit := 11}

private theorem saving (owner : Owner) : Reachable good p (.saving saved owner) := by
  have logged := (recovered_install_completes (p := p)).step
    (.entrySave (i := 10) (last := 11) (by decide) (by decide))
  exact logged.step (.saveCommit (i := 11) (by decide) (by decide) (by decide))

theorem ordinary_ack_after_sync (owner : Owner) :
    Reachable good (fun _ => True) (.saving saved owner) ∧
    ∃ h, Run good (fun _ => True) (.saving saved owner) (.serving h) ∧
      h.acked = 11 ∧ h.stableCommit = 11 := by
  refine ⟨saving owner, ?_⟩
  have tail : Run good (fun _ => True) (.serving {saved with stableCommit := 11})
      (.serving {saved with stableCommit := 11, released := 11, acked := 11}) :=
    .cons (.applyTail (by decide)) (.cons (.ack trivial (i := 11) (by decide)) .nil)
  refine ⟨{saved with stableCommit := 11, released := 11, acked := 11}, ?_, rfl, rfl⟩
  cases owner with
  | sync => exact .cons .syncOrdinary tail
  | async => exact .cons .syncDisk (.cons .retireDisk (.cons (.response (i := 11) trivial (by decide)) tail))

-- The event list fixes every intervening step, including which side of the
-- startup WAL sync the second crash hits.
inductive Trace (d : Decoder) (p : Event → Prop) : State → List Event → State → Prop
  | nil : Trace d p s [] s
  | cons : Step d p s e t → Trace d p t es u → Trace d p s (e :: es) u

private def lost : History := {saved with nativeCommit := 10}
private def stable : History := {saved with stableCommit := 11}
private def caughtUp : History := {stable with released := 11}

theorem ordinary_replay_survives_reopen (owner : Owner) (publish : p .publishCold) :
    Reachable good p (.saving saved owner) ∧
    Step good p (.saving saved owner) .crash (.boot saved 10) ∧
    Step good p (.boot saved 10) .selectAbsent (.selected saved 10) ∧
    (Step good p (.selected saved 10) .crash (.boot saved 10) ∧
      Trace good p (.boot saved 10) [.selectAbsent, .syncWAL, .coldFull, .publishCold]
        (.serving lost) ∧ lost.released = 10 ∧ lost.stableCommit = 10) ∧
    (Trace good p (.selected saved 10) [.syncWAL, .coldFull, .replay 11, .publishCold]
        (.serving caughtUp) ∧
      Step good p (.serving caughtUp) .crash (.boot caughtUp 11) ∧
      Trace good p (.boot caughtUp 11) [.selectAbsent, .syncWAL, .coldFull, .replay 11, .publishCold]
        (.serving caughtUp) ∧ caughtUp.released = 11 ∧ caughtUp.stableCommit = 11) := by
  refine ⟨saving owner, .saveCrash, .selectAbsent (.inr rfl) (by decide), ?_, ?_⟩
  · exact ⟨.selectedCrash, .cons (.selectAbsent (i := 10) (.inl rfl) (by decide))
      (.cons .coldSync (.cons .coldFull (.cons (.publishCold rfl publish) .nil))), rfl, rfl⟩
  · exact ⟨.cons .coldSync (.cons .coldFull (.cons (.replay (by decide))
        (.cons (.publishCold rfl publish) .nil))), .shutdown,
      .cons (.selectAbsent (i := 11) (.inl rfl) (by decide)) (.cons .coldSync (.cons .coldFull
        (.cons (.replay (by decide)) (.cons (.publishCold rfl publish) .nil)))), rfl, rfl⟩

-- Crash a second time *during* recovery of an acknowledged ordinary entry.
-- The private cursor is 10 across this crash. The WAL and released prefix
-- still cover ACK 11, and a new owner can replay and publish 11 again.
theorem acked_rewind_crash (owner : Owner) :
    let p := fun _ : Event => True
    let h := {caughtUp with acked := 11}
    Run good p (.saving saved owner) (.serving h) ∧
      Trace good p (.serving h) [.crash, .selectAbsent, .syncWAL, .coldFull] (.replaying h 10) ∧
      Step good p (.replaying h 10) .crash (.boot h 10) ∧
      h.acked = 11 ∧ h.stableCommit = 11 ∧
      Trace good p (.boot h 10) [.selectAbsent, .syncWAL, .coldFull, .replay 11, .publishCold]
        (.serving h) := by
  dsimp only
  refine ⟨?_, .cons .shutdown (.cons (.selectAbsent (.inl rfl) (by decide))
    (.cons .coldSync (.cons .coldFull .nil))), .replayCrash, rfl, rfl, ?_⟩
  · have tail : Run good (fun _ => True) (.serving stable) (.serving {caughtUp with acked := 11}) :=
      .cons (.applyTail (by decide)) (.cons (.ack (i := 11) trivial (by decide)) .nil)
    cases owner with
    | sync => exact .cons .syncOrdinary tail
    | async => exact .cons .syncDisk (.cons .retireDisk tail)
  · exact .cons (.selectAbsent (i := 11) (.inl rfl) (by decide)) (.cons .coldSync (.cons .coldFull
      (.cons (.replay (by decide)) (.cons (.publishCold rfl trivial) .nil))))

end Examples

#print axioms reachable_safe
#print axioms released_commit_aligned
#print axioms cursor_covered
#print axioms released_and_ack_durable
#print axioms ordinary_effect_requires_durable_commit
#print axioms commit_only_waits_for_sync
#print axioms async_requires_retirement
#print axioms failed_sync_fences_owner
#print axioms ordinary_cold_requires_sync
#print axioms ahead_marker_refuses_selection
#print axioms cold_publication_covers_replay
#print axioms image_and_ack_coverage
#print axioms released_has_replay_coverage
#print axioms restore_requires_coverage
#print axioms cold_read_requires_sync
#print axioms foreground_requires_release
#print axioms pending_prefix_bound
#print axioms no_later_rollback
#print axioms ack_survives
#print axioms released_monotone
#print axioms ahead_import_stays_fenced
#print axioms Examples.ahead_import_rejected
#print axioms rejection_stays_fenced
#print axioms failed_image_cannot_serve
#print axioms Examples.negative_controls
#print axioms Examples.cached_crash_choices
#print axioms Examples.recovered_install_completes
#print axioms Examples.ordinary_ack_after_sync
#print axioms Examples.acked_rewind_crash
#print axioms Examples.ordinary_replay_survives_reopen

end ReceivedSnapshotInstall
