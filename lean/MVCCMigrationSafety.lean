import Std

/-!
Safety model for the MemComparable migration protocol.

The visibility model fixes a lineage, retired range, and retirement cut.
It treats a snapshot's physical residual versions as arbitrary. A local
verification represents a check of the selected contents and a durable record.

The recovery model uses exact symbolic inputs for digests and authenticated
journals. Raft admission and filesystem durability are trusted. A local
snapshot marker, its snapshot and logical base, and the physical boundary are
published together. An authenticated journal pins the old boundary for redo.
Native handoff starts at the selected FSM's applied index. It accepts a commit
only from the current runtime's synced WAL readback, then applies its exact
committed prefix.

The learner model tracks one member slot through retries and re-enrollment.
An install represents the durable generation commit. Leader-local send attempts
and receipt verification are distinct from the replicated completion proposal.
-/

namespace MVCCMigrationSafety

inductive Reachable {State Event : Type} (step : State → Event → State → Prop)
    (initial : State) : State → Prop
  | refl : Reachable step initial initial
  | tail : Reachable step initial prior → step prior event next →
      Reachable step initial next

theorem reachableInvariant {State Event : Type} {step : State → Event → State → Prop}
    {initial final : State}
    (inv : State → Prop) (base : inv initial)
    (preserved : ∀ {prior event next}, inv prior → step prior event next → inv next)
    (run : Reachable step initial final) : inv final := by
  induction run with
  | refl => exact base
  | tail _ moved ih => exact preserved ih moved

namespace Visibility

structure State where
  generation : Nat
  hasRetiredVersion : Bool
  released : Bool
  checkedGeneration : Option Nat

def initial (residual : Bool) : State := ⟨0, residual, false, none⟩

def State.safe (s : State) : Prop :=
  s.checkedGeneration = some s.generation → s.hasRetiredVersion = false

def State.readable (s : State) : Prop :=
  s.released = true ∧ s.checkedGeneration = some s.generation

inductive Event
  | collect
  | confirm (generation : Nat)
  | release
  | replace (residual released : Bool)
  | restart
  | read (retired : Bool)

inductive Step : State → Event → State → Prop
  | collect :
      Step s .collect { s with hasRetiredVersion := false }
  | confirm (current : generation = s.generation) (clean : s.hasRetiredVersion = false) :
      Step s (.confirm generation) { s with checkedGeneration := some generation }
  -- Permit release even when its remote evidence has become stale.
  | release :
      Step s .release { s with released := true }
  | replace :
      Step s (.replace residual released) ⟨s.generation + 1, residual, released, none⟩
  | restart :
      Step s .restart s
  | read (allowed : s.readable) :
      Step s (.read s.hasRetiredVersion) s

theorem stepPreservesSafety (safe : s.safe) (step : Step s e next) : next.safe := by
  cases step <;> simp_all [State.safe]

theorem noRetiredRead (run : Reachable Step (initial residual) s)
    (read : Step s (.read observed) next) : observed = false := by
  have safe := reachableInvariant State.safe (by simp [State.safe, initial])
    stepPreservesSafety run
  cases read with
  | read allowed => exact safe allowed.2

theorem snapshotRevokesReleaseForLocalReads (step : Step s (.replace residual released) next) :
    ¬ next.readable := by
  cases step
  simp [State.readable]

theorem generationDoesNotRewind (bound : lower ≤ prior.generation)
    (step : Step prior event next) : lower ≤ next.generation := by
  cases step <;> simp_all <;> omega

theorem formerGenerationCannotConfirm
    (replacement : Step s (.replace residual released) next)
    (later : Reachable Step next current) :
    ¬ Step current (.confirm s.generation) final := by
  have advanced : s.generation + 1 ≤ next.generation := by
    cases replacement
    exact Nat.le_refl _
  have laterGeneration := reachableInvariant (fun state : State =>
    s.generation + 1 ≤ state.generation) advanced generationDoesNotRewind later
  intro receipt
  cases receipt with
  | confirm equal _ => omega

end Visibility

namespace SnapshotRecovery

-- All fields correspond to immutable data of a candidate until publication.
structure Snapshot where
  group : Nat
  lineage : Nat
  index : Nat
  term : Nat
  configuration : List Nat
  activationEvidence : List Nat
  reference : List Nat
  body : List Nat

structure Entry where
  index : Nat
  term : Nat
  kind : Nat
  payload : List Nat

structure HardState where
  term : Nat
  vote : Nat
  commit : Nat

structure Admission where
  snapshot : Snapshot
  hardState : HardState
  committed : List Entry
  uncommitted : List Entry

def follows : Nat → List Entry → Prop
  | _, [] => True
  | index, entry :: entries => entry.index = index + 1 ∧ follows entry.index entries

structure FSM where
  generation : Nat
  applied : Nat
  configuration : List Nat

structure WAL where
  generation : Nat
  base : Snapshot
  hardState : HardState
  entries : List Entry
  uncommitted : List Entry
  markerBoundary : Nat
  physicalBoundary : Nat

def WAL.target (w : WAL) : Nat := max w.base.index w.hardState.commit

structure Binding where
  generation : Nat
  base : Snapshot
  entries : List Entry

structure Image where
  fsm : FSM
  wal : WAL
  binding : Binding
  admitted : Admission

def Image.matchesAdmission (image : Image) (admitted : Admission) : Prop :=
  image.wal.base = admitted.snapshot ∧
  image.binding.base = admitted.snapshot ∧
  image.wal.hardState = admitted.hardState ∧
  image.wal.entries = admitted.committed ∧
  image.binding.entries = admitted.committed ∧
  image.wal.uncommitted = admitted.uncommitted

def Image.valid (image : Image) : Prop :=
  image.fsm.generation = image.wal.generation ∧
  image.binding.generation = image.wal.generation ∧
  image.matchesAdmission image.admitted ∧
  image.wal.base.index ≤ image.wal.hardState.commit ∧
  follows image.wal.base.index image.wal.entries ∧
  image.wal.base.index + image.wal.entries.length = image.wal.target ∧
  image.fsm.applied = image.wal.target ∧
  follows image.wal.target image.wal.uncommitted ∧
  image.wal.markerBoundary ≤ image.wal.physicalBoundary

structure NativeView where
  generation : Nat
  applied : Nat
  configuration : List Nat
  hardState : HardState

def NativeView.aligned (native : NativeView) (selected : Image) : Prop :=
  native.generation = selected.fsm.generation ∧ native.applied = selected.fsm.applied ∧
  native.configuration = selected.fsm.configuration ∧ native.hardState = selected.wal.hardState

def Image.nativeView (selected : Image) : NativeView :=
  ⟨selected.fsm.generation, selected.fsm.applied, selected.fsm.configuration, selected.wal.hardState⟩

structure Synced where
  fsm : Bool
  wal : Bool
  binding : Bool

inductive State
  | live (active : Image)
  | staging (old candidate : Image) (admitted : Admission) (synced : Synced)
  | prepared (old candidate : Image)
  | exchanged (old candidate : Image)
  | closed (selected : Image)
  | parentSynced (selected : Image)
  | reopened (selected : Image)
  | managementReady (selected : Image)
  | nativeReady (selected : Image) (native : NativeView)
  | recorded (selected : Image)

def State.safe : State → Prop
  | .live active | .closed active | .parentSynced active | .reopened active
  | .managementReady active | .recorded active => active.valid
  | .nativeReady active native => active.valid ∧ native.aligned active
  | .staging old _ _ _ => old.valid
  | .prepared old candidate | .exchanged old candidate => old.valid ∧ candidate.valid

def State.selected : State → Image
  | .live active | .closed active | .parentSynced active | .reopened active
  | .managementReady active | .nativeReady active _ | .recorded active => active
  | .staging old _ _ _ | .prepared old _ => old
  | .exchanged _ candidate => candidate

inductive Event
  | begin (admitted : Admission)
  | syncFSM
  | syncWAL
  | syncBinding
  | prepare
  | exchange
  | crash
  | syncParent
  | reopen
  | restoreManagement
  | rebuildNative
  | syncCommitRecord
  | listen
  | receive
  | acknowledge

inductive Step : State → Event → State → Prop
  -- The event carries immutable input from Raft, independent of the candidate.
  | begin (group : admitted.snapshot.group = active.wal.base.group)
      (lineage : admitted.snapshot.lineage = active.wal.base.lineage)
      (index : active.wal.target ≤ admitted.snapshot.index)
      (fresh : active.wal.generation < candidate.wal.generation) :
      Step (.live active) (.begin admitted) (.staging active candidate admitted ⟨false, false, false⟩)
  | syncFSM : Step (.staging old candidate admitted synced) .syncFSM
      (.staging old candidate admitted { synced with fsm := true })
  | syncWAL : Step (.staging old candidate admitted synced) .syncWAL
      (.staging old candidate admitted { synced with wal := true })
  | syncBinding : Step (.staging old candidate admitted synced) .syncBinding
      (.staging old candidate admitted { synced with binding := true })
  | prepare (admissionRecorded : candidate.admitted = admitted) (verified : candidate.valid) :
      Step (.staging old candidate admitted ⟨true, true, true⟩) .prepare (.prepared old candidate)
  | exchange : Step (.prepared old candidate) .exchange (.exchanged old candidate)
  | crashStaging : Step (.staging old candidate admitted synced) .crash (.closed old)
  | crashPrepared : Step (.prepared old candidate) .crash (.closed old)
  -- An exchange whose parent was not synced can survive or be dropped.
  | crashExchangeBeforeSyncOld : Step (.exchanged old candidate) .crash (.closed old)
  | crashExchangeBeforeSyncNew : Step (.exchanged old candidate) .crash (.closed candidate)
  | crashLive : Step (.live active) .crash (.closed active)
  | crashClosed : Step (.closed selected) .crash (.closed selected)
  | crashParentSynced : Step (.parentSynced selected) .crash (.closed selected)
  | crashReopened : Step (.reopened selected) .crash (.closed selected)
  | crashManagementReady : Step (.managementReady selected) .crash (.closed selected)
  | crashNativeReady : Step (.nativeReady selected native) .crash (.closed selected)
  | crashRecorded : Step (.recorded selected) .crash (.closed selected)
  | syncExchangeParent : Step (.exchanged old candidate) .syncParent (.parentSynced candidate)
  | syncRecoveredParent : Step (.closed selected) .syncParent (.parentSynced selected)
  | reopen (verified : selected.valid) :
      Step (.parentSynced selected) .reopen (.reopened selected)
  | restoreManagement : Step (.reopened selected) .restoreManagement (.managementReady selected)
  | rebuildNative (aligned : native.aligned selected) :
      Step (.managementReady selected) .rebuildNative (.nativeReady selected native)
  | syncCommitRecord : Step (.nativeReady selected native) .syncCommitRecord (.recorded selected)
  | listen : Step (.recorded selected) .listen (.live selected)
  | receive : Step (.live active) .receive (.live active)
  | acknowledge : Step (.live active) .acknowledge (.live active)

theorem stepPreservesSafety (safe : s.safe) (step : Step s e next) : next.safe := by
  cases step <;> simp_all [State.safe]

theorem selectedFromOneGeneration (run : Reachable Step (.live initial) s)
    (valid : initial.valid) :
    s.selected.valid := by
  have base : (State.live initial).safe := valid
  have safe := reachableInvariant State.safe base stepPreservesSafety run
  cases s <;> simp_all [State.safe, State.selected]

theorem crashClosesReceiver (crashed : Step s .crash next) :
    ∃ selected, next = .closed selected := by
  cases crashed <;> exact ⟨_, rfl⟩

theorem crashedStateCannotReceive (crashed : Step s .crash next) :
    ¬ Step next .receive final := by
  obtain ⟨selected, rfl⟩ := crashClosesReceiver crashed
  intro received
  cases received

def State.listenerClosed : State → Prop
  | .live _ => False
  | _ => True

def WithoutListen (s : State) (event : Event) (next : State) : Prop :=
  Step s event next ∧ event ≠ .listen

theorem withoutListenKeepsReceiverClosed
    (closed : s.listenerClosed) (step : WithoutListen s event next) :
    next.listenerClosed := by
  obtain ⟨moved, notListen⟩ := step
  cases moved <;> simp_all [State.listenerClosed]

theorem recoveryCannotReceiveBeforeRelisten (crashed : Step s .crash restart)
    (recovering : Reachable WithoutListen restart waiting) :
    ¬ Step waiting .receive final := by
  have closed : restart.listenerClosed := by
    obtain ⟨_, rfl⟩ := crashClosesReceiver crashed
    trivial
  have waitingClosed := reachableInvariant State.listenerClosed closed
    withoutListenKeepsReceiverClosed recovering
  intro received
  cases received
  exact waitingClosed

theorem afterParentSyncCrashKeepsSelection
    (crashed : Step (.parentSynced selected) .crash next) :
    next = .closed selected := by
  cases crashed
  rfl

theorem listenRequiresRestoredAndRecorded
    (published : Step before .listen next) :
    ∃ selected, before = .recorded selected ∧ next = .live selected := by
  cases published
  exact ⟨_, rfl, rfl⟩

theorem verifiedSelectionCanResume (valid : selected.valid) :
    Reachable Step (.closed selected) (.live selected) := by
  have rebuilt : selected.nativeView.aligned selected := ⟨rfl, rfl, rfl, rfl⟩
  exact .tail (.tail (.tail (.tail (.tail (.tail .refl Step.syncRecoveredParent)
    (Step.reopen valid)) Step.restoreManagement) (Step.rebuildNative rebuilt))
    Step.syncCommitRecord) Step.listen

theorem rebuildUsesAppliedConfiguration
    (rebuilt : Step (.managementReady selected) .rebuildNative (.nativeReady selected native)) :
    native.aligned selected := by
  cases rebuilt with
  | rebuildNative aligned => exact aligned

theorem admittedLogsUseVerifiedImage (run : Reachable Step (.live initial) s)
    (valid : initial.valid) (received : Step s .receive next) :
    ∃ active, next = .live active ∧ active.valid := by
  cases received
  exact ⟨_, rfl, selectedFromOneGeneration run valid⟩

theorem preparationMatchesAdmission
    (prepared : Step (.staging old candidate admitted ⟨true, true, true⟩) .prepare next) :
    candidate.admitted = admitted ∧ candidate.matchesAdmission admitted := by
  cases prepared with
  | prepare recorded verified => exact ⟨recorded, recorded ▸ verified.2.2.1⟩

theorem changedSnapshotCannotPrepare (different : candidate.wal.base.body ≠ admitted.snapshot.body) :
    ¬ Step (.staging old candidate admitted ⟨true, true, true⟩) .prepare next := by
  intro prepared
  exact different (congrArg Snapshot.body (preparationMatchesAdmission prepared).2.1)

theorem changedPayloadCannotPrepare (different : candidate.wal.entries ≠ admitted.committed) :
    ¬ Step (.staging old candidate admitted ⟨true, true, true⟩) .prepare next := by
  intro prepared
  exact different (preparationMatchesAdmission prepared).2.2.2.2.1

theorem changedHardStateCannotPrepare (different : candidate.wal.hardState ≠ admitted.hardState) :
    ¬ Step (.staging old candidate admitted ⟨true, true, true⟩) .prepare next := by
  intro prepared
  exact different (preparationMatchesAdmission prepared).2.2.2.1

theorem changedUncommittedSuffixCannotPrepare
    (different : candidate.wal.uncommitted ≠ admitted.uncommitted) :
    ¬ Step (.staging old candidate admitted ⟨true, true, true⟩) .prepare next := by
  intro prepared
  exact different (preparationMatchesAdmission prepared).2.2.2.2.2.2

-- There is no premise that the old WAL contains entries up to the new base.
theorem canPrepareAcrossGap (group : admitted.snapshot.group = old.wal.base.group)
    (lineage : admitted.snapshot.lineage = old.wal.base.lineage)
    (gap : old.wal.target < admitted.snapshot.index)
    (fresh : old.wal.generation < candidate.wal.generation)
    (recorded : candidate.admitted = admitted) (verified : candidate.valid) :
    Reachable Step (.live old) (.prepared old candidate) := by
  have staged : Reachable Step (.live old) (.staging old candidate admitted ⟨false, false, false⟩) :=
    .tail .refl (Step.begin group lineage (Nat.le_of_lt gap) fresh)
  have fsmSynced : Reachable Step (.live old) (.staging old candidate admitted ⟨true, false, false⟩) :=
    .tail staged Step.syncFSM
  have walSynced : Reachable Step (.live old) (.staging old candidate admitted ⟨true, true, false⟩) :=
    .tail fsmSynced Step.syncWAL
  have allSynced : Reachable Step (.live old) (.staging old candidate admitted ⟨true, true, true⟩) :=
    .tail walSynced Step.syncBinding
  exact .tail allSynced (Step.prepare recorded verified)

end SnapshotRecovery

namespace WALUpdate

open SnapshotRecovery (Entry HardState Snapshot)

structure Checkpoint where
  snapshot : Snapshot
  markerIndex : Nat
  markerTerm : Nat
  markerConfiguration : List Nat
  logicalBase : List Nat
  markerBoundary : Nat
  peerMetadata : List Nat

structure Image where
  hardState : HardState
  entries : List Entry
  checkpoint : Option Checkpoint
  boundary : Nat

def Image.checkpointMatches (image : Image) : Prop :=
  ∀ checkpoint, image.checkpoint = some checkpoint →
    checkpoint.markerIndex = checkpoint.snapshot.index ∧ checkpoint.markerTerm = checkpoint.snapshot.term ∧
    checkpoint.markerConfiguration = checkpoint.snapshot.configuration ∧
    checkpoint.markerIndex ≤ image.hardState.commit ∧ checkpoint.markerBoundary ≤ image.boundary

def Image.committedAfter (image : Image) (previous : Nat) : List Entry :=
  image.entries.filter (fun entry => previous < entry.index ∧ entry.index ≤ image.hardState.commit)

def Checkpoint.ofSelected (selected : SnapshotRecovery.Image) : Checkpoint :=
  let base := selected.wal.base
  ⟨base, base.index, base.term, base.configuration, selected.binding.base.body, selected.wal.markerBoundary, []⟩

def Image.ofSelected (selected : SnapshotRecovery.Image) : Image :=
  ⟨selected.wal.hardState, selected.wal.entries ++ selected.wal.uncommitted,
    if selected.wal.base.index = 0 then none else some (Checkpoint.ofSelected selected),
    selected.wal.physicalBoundary⟩

inductive Record
  | entry (value : Entry)
  | hardState (value : HardState)
  | snapshotMarker (value : Checkpoint)

def write (image : Image) : Record → Image
  | .entry value =>
      { image with entries := image.entries.takeWhile (fun entry => entry.index < value.index) ++ [value]
                   boundary := image.boundary + 1 }
  | .hardState value => { image with hardState := value, boundary := image.boundary + 1 }
  | .snapshotMarker value =>
      { image with checkpoint := some { value with markerBoundary := image.boundary + 1 }
                   boundary := image.boundary + 1 }

theorem snapshotMarkerPinsNewBoundary (image : Image) (checkpoint : Checkpoint) :
    (write image (.snapshotMarker checkpoint)).checkpoint =
      some { checkpoint with markerBoundary := (write image (.snapshotMarker checkpoint)).boundary } := rfl

structure Scope where
  group : Nat
  lineage : Nat
  replica : Nat
  generation : Nat

structure RecordID where
  scope : Scope
  sequence : Nat
  tag : Nat

structure CommitBoundary where
  id : RecordID
  image : Image

structure BoundaryEvidence where
  observed : CommitBoundary
  authenticated : CommitBoundary

def BoundaryEvidence.validFor (evidence : BoundaryEvidence) (scope : Scope) (image : Image) : Prop :=
  evidence.observed = evidence.authenticated ∧ evidence.observed.id.scope = scope ∧
    evidence.observed.image = image

inductive SnapshotCapture
  | published (applied : Nat)
  | fencedConfiguration (publishedApplied : Nat) (configuration peers : List Nat)

def SnapshotCapture.ready (capture : SnapshotCapture) (previous : Image) (checkpoint : Checkpoint) : Prop :=
  checkpoint.snapshot.index ≤ previous.hardState.commit ∧
    match capture with
    | .published applied => checkpoint.snapshot.index = applied
    | .fencedConfiguration applied configuration peers =>
        checkpoint.snapshot.index = applied + 1 ∧ checkpoint.snapshot.configuration = configuration ∧
          checkpoint.peerMetadata = peers

structure Update where
  before : Image
  records : List Record
  after : Image
  scope : Scope
  sequence : Nat
  previousRecord : RecordID
  tag : Nat
  capture : Option SnapshotCapture

def Update.recordID (update : Update) : RecordID := ⟨update.scope, update.sequence, update.tag⟩

def Update.replay (update : Update) (pinned : Image) : Image := update.records.foldl write pinned

-- A MAC is represented by the canonical transaction its authentication binds.
-- The expected authorization is independent of the record read from storage.
structure Journal where
  body : Update
  authenticatedBody : Update

def Journal.seal (update : Update) : Journal := ⟨update, update⟩

def Journal.validFor (journal : Journal) (authorized : Update) : Prop :=
  journal.body = journal.authenticatedBody ∧ journal.authenticatedBody = authorized

structure FileSync where
  snapshot : Bool
  fsm : Bool
  snapshotParent : Bool
  fsmParent : Bool

-- The pinned image is read through the previously synced boundary. The observed
-- tail describes material beyond that boundary, which is not a recovery input.
inductive State
  | live (image : Image)
  | stagingFiles (pinned : Image) (checkpoint : Checkpoint) (synced : FileSync)
  | writing (pinned : Image) (tail : List Record)
  | closed (pinned : Image) (tail : List Record)
  | rebuilt (pinned : Image) (tail : List Record) (candidate : Image)
  | synced (pinned : Image) (tail : List Record) (candidate : Image)

inductive Event
  | captureFiles
  | syncSnapshotFile
  | syncFSMFile
  | syncSnapshotParent
  | syncFSMParent
  | prepare
  | append
  | crash
  | rebuild (journal : Journal)
  | syncAndVerify
  | publish
  | releaseOldCheckpoint
  | exposeConfiguration (publishedApplied newApplied : Nat)

inductive Step (update : Update) : State → Event → State → Prop
  | captureFiles (plan : update.records = [.snapshotMarker checkpoint]) (source : update.capture = some capture)
      (eligible : capture.ready pinned checkpoint) :
      Step update (.live pinned) .captureFiles (.stagingFiles pinned checkpoint ⟨false, false, false, false⟩)
  | syncSnapshotFile : Step update (.stagingFiles pinned checkpoint synced) .syncSnapshotFile
      (.stagingFiles pinned checkpoint { synced with snapshot := true })
  | syncFSMFile : Step update (.stagingFiles pinned checkpoint synced) .syncFSMFile
      (.stagingFiles pinned checkpoint { synced with fsm := true })
  | syncSnapshotParent (file : synced.snapshot = true) :
      Step update (.stagingFiles pinned checkpoint synced) .syncSnapshotParent
        (.stagingFiles pinned checkpoint { synced with snapshotParent := true })
  | syncFSMParent (file : synced.fsm = true) :
      Step update (.stagingFiles pinned checkpoint synced) .syncFSMParent
        (.stagingFiles pinned checkpoint { synced with fsmParent := true })
  -- Both preparation paths sync the journal before allowing a WAL append.
  | prepare (trusted : pinned = update.before) (replays : update.replay pinned = update.after)
      (ordinary : ∀ checkpoint, .snapshotMarker checkpoint ∉ update.records) :
      Step update (.live pinned) .prepare (.writing pinned [])
  | prepareCheckpoint (trusted : pinned = update.before) (replays : update.replay pinned = update.after)
      (plan : update.records = [.snapshotMarker checkpoint]) (source : update.capture = some capture)
      (eligible : capture.ready pinned checkpoint) :
      Step update (.stagingFiles pinned checkpoint ⟨true, true, true, true⟩) .prepare (.writing pinned [])
  | crashBeforePrepare : Step update (.stagingFiles pinned checkpoint synced) .crash (.live pinned)
  | append (ordered : update.records[tail.length]? = some record) :
      Step update (.writing pinned tail) .append (.writing pinned (tail ++ [record]))
  -- The disk can expose a partial or unreadable suffix beyond the boundary.
  | crashWriting : Step update (.writing pinned tail) .crash (.closed pinned observed)
  | crashRebuilt : Step update (.rebuilt pinned tail candidate) .crash (.closed pinned observed)
  | crashSynced : Step update (.synced pinned tail candidate) .crash (.closed pinned observed)
  | rebuild (trusted : pinned = update.before) (authenticated : journal.validFor update) :
      Step update (.closed pinned tail) (.rebuild journal) (.rebuilt pinned tail (journal.body.replay pinned))
  | syncLive (written : tail = update.records) (verified : tail.foldl write pinned = update.after)
      (checkpoint : update.after.checkpointMatches) :
      Step update (.writing pinned tail) .syncAndVerify (.synced pinned tail (tail.foldl write pinned))
  | syncRebuilt (verified : candidate = update.after) (checkpoint : update.after.checkpointMatches) :
      Step update (.rebuilt pinned tail candidate) .syncAndVerify (.synced pinned tail candidate)
  | publish : Step update (.synced pinned tail update.after) .publish (.live update.after)
  | releaseOldCheckpoint (replaced : update.before.checkpoint ≠ update.after.checkpoint)
      (installed : update.after.checkpoint = some checkpoint) :
      Step update (.live update.after) .releaseOldCheckpoint (.live update.after)
  | exposeConfiguration (plan : update.records = [.snapshotMarker checkpoint])
      (source : update.capture = some (.fencedConfiguration applied configuration peers)) :
      Step update (.live update.after) (.exposeConfiguration applied checkpoint.snapshot.index) (.live update.after)

-- A normal Ready prepares directly. A local checkpoint first captures its
-- files and syncs both names while retaining the same authorized transaction.
def PreparedFrom (update : Update) (selected : Image) (staged : State) : Prop :=
  ∃ before, Reachable (Step update) (.live selected) before ∧ Step update before .prepare staged

theorem canRecoverAnyInterruptedTail (trusted : pinned = update.before)
    (replays : update.replay pinned = update.after) (checkpoint : update.after.checkpointMatches) :
    Reachable (Step update) (.closed pinned tail) (.live update.after) := by
  have rebuilt := Reachable.tail Reachable.refl (Step.rebuild (tail := tail) (journal := Journal.seal update)
    trusted ⟨rfl, rfl⟩)
  have synced := Reachable.tail rebuilt (Step.syncRebuilt replays checkpoint)
  change Reachable (Step update) (.closed pinned tail) (.synced pinned tail (update.replay pinned)) at synced
  rw [replays] at synced
  exact .tail synced .publish

def State.usesPinnedBoundary (s : State) (update : Update) : Prop :=
  match s with
  | .live _ | .stagingFiles _ _ _ => True
  | .writing pinned _ | .closed pinned _ | .rebuilt pinned _ _ | .synced pinned _ _ =>
      pinned = update.before

theorem stepPreservesPinnedBoundary (trusted : s.usesPinnedBoundary update)
    (step : Step update s event next) : next.usesPinnedBoundary update := by
  cases step <;> simp_all [State.usesPinnedBoundary]

theorem interruptedPreparedUpdateRecovers (prepared : Step update source .prepare staged)
    (run : Reachable (Step update) staged current) (crash : Step update current .crash (.closed pinned observed))
    (checkpoint : update.after.checkpointMatches) :
    Reachable (Step update) (.closed pinned observed) (.live update.after) := by
  have expected : update.replay update.before = update.after := by
    cases prepared with
    | prepare trusted replays _ | prepareCheckpoint trusted replays _ _ _ => exact trusted ▸ replays
  have stagedTrusted : staged.usesPinnedBoundary update := by
    cases prepared with
    | prepare trusted _ _ | prepareCheckpoint trusted _ _ _ _ => exact trusted
  have trusted := reachableInvariant (fun state => state.usesPinnedBoundary update)
    stagedTrusted stepPreservesPinnedBoundary (.tail run crash)
  exact canRecoverAnyInterruptedTail trusted (trusted.symm ▸ expected) checkpoint

theorem unverifiedBoundaryCannotRebuild (different : pinned ≠ update.before) :
    ¬ Step update (.closed pinned tail) (.rebuild journal) next := by
  intro step
  cases step with
  | rebuild trusted _ => exact different trusted

theorem rebuildUsesAuthenticatedJournal (step : Step update s (.rebuild journal) next) :
    journal.body = update := by
  cases step with
  | rebuild _ verified => exact verified.1.trans verified.2

theorem alteredJournalCannotRebuild (changed : journal.body ≠ update) :
    ¬ Step update s (.rebuild journal) next := by
  intro step
  exact changed (rebuildUsesAuthenticatedJournal step)

theorem invalidJournalAuthenticationCannotRebuild (changed : journal.authenticatedBody ≠ update) :
    ¬ Step update s (.rebuild journal) next := by
  intro step
  cases step with
  | rebuild _ verified => exact changed verified.2

theorem publicationUsesAuthorizedWAL (step : Step update s .publish next) :
    next = .live update.after ∧ ∃ pinned tail, s = .synced pinned tail update.after := by
  cases step
  exact ⟨rfl, _, _, rfl⟩

theorem checkpointReleaseRequiresPublishedBoundary (step : Step update s .releaseOldCheckpoint next) :
    s = .live update.after ∧ next = s ∧
      ∃ checkpoint, update.after.checkpoint = some checkpoint ∧ update.before.checkpoint ≠ some checkpoint := by
  cases step with
  | releaseOldCheckpoint replaced installed => exact ⟨rfl, rfl, _, installed, installed ▸ replaced⟩

theorem uncheckedCheckpointCannotBeReleased (different : image ≠ update.after) :
    ¬ Step update (.live image) .releaseOldCheckpoint next := by
  intro release
  exact different (State.live.inj (checkpointReleaseRequiresPublishedBoundary release).1)

theorem verifiedCheckpointMatchesBoundary (step : Step update s .syncAndVerify next) :
    update.after.checkpointMatches := by
  cases step with
  | syncLive _ _ checkpoint | syncRebuilt _ checkpoint => exact checkpoint

theorem preparationPinsSelectedImage (step : Step update (.live current) .prepare next) :
    current = update.before := by
  cases step with
  | prepare trusted _ _ => exact trusted

theorem localSnapshotCommitsOneBoundary (planned : update.records = [.snapshotMarker captured])
    (prepared : Step update (.stagingFiles old captured files) .prepare staged)
    (published : Step update synced .publish next) :
    next = .live
      { old with checkpoint := some { captured with markerBoundary := old.boundary + 1 }
                 boundary := old.boundary + 1 } := by
  have result : (write old (.snapshotMarker captured)) = update.after := by
    cases prepared with
    | prepareCheckpoint _ replays => simpa [Update.replay, planned] using replays
  rw [(publicationUsesAuthorizedWAL published).1, ← result]
  rfl

theorem checkpointPrepareRequiresSyncedNames
    (prepared : Step update (.stagingFiles old checkpoint files) .prepare staged) :
    files.snapshotParent = true ∧ files.fsmParent = true := by
  cases prepared
  exact ⟨rfl, rfl⟩

theorem fencedCheckpointMayPrepareBeforeApplyPublication
    (prepared : Step update (.stagingFiles old checkpoint files) .prepare staged)
    (fence : update.capture = some (.fencedConfiguration applied configuration peers)) :
    checkpoint.snapshot.index = applied + 1 ∧ checkpoint.snapshot.configuration = configuration ∧
      checkpoint.peerMetadata = peers ∧ checkpoint.snapshot.index ≤ old.hardState.commit := by
  cases prepared with
  | prepareCheckpoint _ _ _ captured ready =>
    have same := Option.some.inj (captured.symm.trans fence)
    subst same
    exact ⟨ready.2.1, ready.2.2.1, ready.2.2.2, ready.1⟩

theorem fencedConfigurationExposesOnlyPublishedCheckpoint
    (exposed : Step update before (.exposeConfiguration applied nextApplied) next) :
    before = .live update.after ∧ next = before := by
  cases exposed
  exact ⟨rfl, rfl⟩

theorem nextUpdatePinsPublishedCheckpoint (published : Step first earlier .publish selected)
    (prepare : Step second selected .prepare next) : second.before = first.after := by
  rw [(publicationUsesAuthorizedWAL published).1] at prepare
  exact (preparationPinsSelectedImage prepare).symm

end WALUpdate

namespace NativeHandoff

open SnapshotRecovery (Entry HardState follows)

def isConfiguration (entry : Entry) : Prop :=
  entry.kind = 1 ∨ entry.kind = 2

structure WALReceipt where
  incarnation : Nat
  sequence : Nat
  readback : WALUpdate.Image

inductive WALWork
  | idle
  | pending (update : WALUpdate.Update)
  | verified (receipt : WALReceipt)

-- A view is pinned by the owner, separately from a proposed WAL update. A
-- configuration fence retains the exact committed entry until publication.
inductive CheckpointView
  | free
  | published (checkpoint : WALUpdate.Checkpoint)
  | fenced (entry : Entry) (checkpoint : WALUpdate.Checkpoint)
  | fencedCommitted (entry : Entry) (checkpoint : WALUpdate.Checkpoint)

def CheckpointView.permitsApply : CheckpointView → Prop
  | .free | .published _ => True
  | .fenced _ _ | .fencedCommitted _ _ => False

def CheckpointView.afterWAL : CheckpointView → CheckpointView
  | .fenced entry checkpoint => .fencedCommitted entry checkpoint
  | .free | .published _ => .free
  | .fencedCommitted entry checkpoint => .fencedCommitted entry checkpoint

structure Runtime where
  incarnation : Nat
  applied : Nat
  confirmedCommit : Nat
  authorized : List Entry
  nextStorageRequest : Nat
  pendingStorage : Option Nat
  wal : WALUpdate.Image
  walScope : WALUpdate.Scope
  walAnchor : Option WALUpdate.RecordID
  nextWAL : Nat
  walWork : WALWork
  checkpointView : CheckpointView

def Runtime.authorizesCapture (s : Runtime) (update : WALUpdate.Update) : Prop :=
  match s.checkpointView with
  | .free => update.capture = none
  | .published checkpoint => checkpoint.snapshot.index = s.applied ∧
      update.capture = some (.published s.applied) ∧ update.records = [.snapshotMarker checkpoint]
  | .fenced entry checkpoint => entry.index = s.applied + 1 ∧
      checkpoint.snapshot.index = entry.index ∧
      update.capture = some (.fencedConfiguration s.applied checkpoint.snapshot.configuration checkpoint.peerMetadata) ∧
      update.records = [.snapshotMarker checkpoint]
  | .fencedCommitted _ _ => False

-- The old RawNode, its Ready, and its callbacks belong to the old incarnation.
def activate (old : Runtime) (selected : SnapshotRecovery.Image) : Runtime :=
  ⟨old.incarnation + 1, selected.fsm.applied, selected.fsm.applied, [], 0, none,
    WALUpdate.Image.ofSelected selected,
    ⟨selected.wal.base.group, selected.wal.base.lineage, old.walScope.replica, selected.wal.generation⟩,
    none, 0, .idle, .free⟩

theorem restoredCommitMatchesHardState (verified : selected.valid) :
    (activate old selected).confirmedCommit = selected.wal.hardState.commit := by
  obtain ⟨_, _, _, lower, _, _, applied, _⟩ := verified
  simp [activate, applied, SnapshotRecovery.WAL.target, Nat.max_eq_right lower]

inductive Event
  | installBoundary (evidence : WALUpdate.BoundaryEvidence)
  | pinPublishedView (owner generation : Nat) (checkpoint : WALUpdate.Checkpoint)
  | discardPublishedView
  | pinFencedView (owner generation : Nat) (entry : Entry) (checkpoint : WALUpdate.Checkpoint)
  | publishFencedApply (entry : Entry)
  | authorizeWAL (owner : Nat) (update : WALUpdate.Update)
  | finishWAL (owner sequence : Nat) (readback : WALUpdate.Image)
  | confirmCommit (owner sequence : Nat) (verifiedState : HardState) (entries : List Entry)
  | applyReady (owner : Nat) (entries : List Entry)
  | issueStorage
  | storageReply (owner request : Nat)

inductive Step : Runtime → Event → Runtime → Prop
  -- The durable record is verified against the selected WAL before its first Ready.
  | installBoundary (missing : s.walAnchor = none) (idle : s.walWork = .idle)
      (verified : evidence.validFor s.walScope s.wal) :
      Step s (.installBoundary evidence)
        { s with walAnchor := some evidence.observed.id, nextWAL := evidence.observed.id.sequence + 1 }
  -- Pin events observe the FSM under the owner loop's apply barrier.
  | pinPublishedView (owner : incarnation = s.incarnation) (sameGeneration : generation = s.walScope.generation)
      (free : s.checkpointView = .free) (idle : s.walWork = .idle)
      (position : checkpoint.snapshot.index = s.applied) :
      Step s (.pinPublishedView incarnation generation checkpoint) { s with checkpointView := .published checkpoint }
  | discardPublishedView (pinned : s.checkpointView = .published checkpoint) (idle : s.walWork = .idle) :
      Step s .discardPublishedView { s with checkpointView := .free }
  | pinFencedView (owner : incarnation = s.incarnation) (sameGeneration : generation = s.walScope.generation)
      (free : s.checkpointView = .free) (idle : s.walWork = .idle)
      (queued : s.authorized = entry :: remaining) (fresh : entry.index = s.applied + 1)
      (committed : entry.index ≤ s.confirmedCommit) (configuration : isConfiguration entry)
      (position : checkpoint.snapshot.index = entry.index) :
      Step s (.pinFencedView incarnation generation entry checkpoint)
        { s with checkpointView := .fenced entry checkpoint }
  | publishFencedApply (durable : s.checkpointView = .fencedCommitted entry checkpoint)
      (idle : s.walWork = .idle) (queued : s.authorized = entry :: remaining) (fresh : entry.index = s.applied + 1) :
      Step s (.publishFencedApply entry)
        { s with applied := entry.index, authorized := remaining, checkpointView := .free }
  | authorizeWAL (owner : incarnation = s.incarnation) (idle : s.walWork = .idle)
      (scope : update.scope = s.walScope) (fresh : update.sequence = s.nextWAL) (before : update.before = s.wal)
      (parent : s.walAnchor = some update.previousRecord) (capture : s.authorizesCapture update) :
      Step s (.authorizeWAL incarnation update) { s with walWork := .pending update }
  -- The worker completes precisely the update authorized by the current owner.
  | finishWAL (owner : incarnation = s.incarnation) (pending : s.walWork = .pending update)
      (scope : update.scope = s.walScope) (sequence : update.sequence = number) (fresh : number = s.nextWAL)
      (parent : s.walAnchor = some update.previousRecord)
      (prepared : WALUpdate.PreparedFrom update s.wal staged)
      (run : Reachable (WALUpdate.Step update) staged synced)
      (published : WALUpdate.Step update synced .publish (.live readback)) :
      Step s (.finishWAL incarnation number readback)
        { s with wal := readback, walAnchor := some update.recordID, nextWAL := number + 1
                 walWork := .verified ⟨incarnation, number, readback⟩, checkpointView := s.checkpointView.afterWAL }
  | confirmCommit (owner : incarnation = s.incarnation)
      (verified : s.walWork = .verified ⟨incarnation, number, readback⟩)
      (contiguous : follows s.confirmedCommit (readback.committedAfter s.confirmedCommit))
      (throughCommit : s.confirmedCommit + (readback.committedAfter s.confirmedCommit).length =
        readback.hardState.commit) :
      Step s (.confirmCommit incarnation number readback.hardState (readback.committedAfter s.confirmedCommit))
        { s with confirmedCommit := readback.hardState.commit
                 authorized := s.authorized ++ readback.committedAfter s.confirmedCommit
                 walWork := .idle }
  | applyReady (owner : incarnation = s.incarnation) (fresh : first.index = s.applied + 1)
      (queued : s.authorized = (first :: rest) ++ remaining) (unfenced : s.checkpointView.permitsApply)
      (dataOnly : ∀ entry ∈ first :: rest, ¬ isConfiguration entry) :
      Step s (.applyReady incarnation (first :: rest))
        { s with applied := s.applied + (first :: rest).length, authorized := remaining }
  | issueStorage (idle : s.pendingStorage = none) :
      Step s .issueStorage
        { s with nextStorageRequest := s.nextStorageRequest + 1, pendingStorage := some s.nextStorageRequest }
  | storageReply (owner : incarnation = s.incarnation) (pending : s.pendingStorage = some request) :
      Step s (.storageReply incarnation request) { s with pendingStorage := none }

def Runtime.readbackProvenance (s : Runtime) : Prop :=
  ∀ receipt, s.walWork = .verified receipt →
    receipt.incarnation = s.incarnation ∧ receipt.readback = s.wal ∧ receipt.sequence + 1 = s.nextWAL ∧
    ∃ update previous staged synced, update.scope = s.walScope ∧ update.sequence = receipt.sequence ∧
      s.walAnchor = some update.recordID ∧
      WALUpdate.PreparedFrom update previous staged ∧
      Reachable (WALUpdate.Step update) staged synced ∧
      WALUpdate.Step update synced .publish (.live receipt.readback)

theorem stepKeepsReadbackProvenance (provenance : s.readbackProvenance) (step : Step s event next) :
    next.readbackProvenance := by
  cases step with
  | finishWAL owner pending scope sequence fresh parent prepared run published =>
    intro receipt verified
    have same := WALWork.verified.inj verified
    subst receipt
    exact ⟨owner, rfl, rfl, _, _, _, _, scope, sequence, rfl, prepared, run, published⟩
  | installBoundary _ idle _ => simp [Runtime.readbackProvenance, idle]
  | authorizeWAL | confirmCommit => simp [Runtime.readbackProvenance]
  | pinPublishedView | discardPublishedView | pinFencedView | publishFencedApply
  | applyReady | issueStorage | storageReply => exact provenance

theorem confirmCommitUsesSynchronizedReadback (run : Reachable Step (activate old selected) live)
    (confirmed : Step live (.confirmCommit owner sequence hardState entries) next) :
    owner = live.incarnation ∧ hardState = live.wal.hardState ∧
    entries = live.wal.committedAfter live.confirmedCommit ∧
    ∃ update previous staged synced, update.scope = live.walScope ∧ update.sequence = sequence ∧
      live.walAnchor = some update.recordID ∧
      WALUpdate.PreparedFrom update previous staged ∧
      Reachable (WALUpdate.Step update) staged synced ∧
      WALUpdate.Step update synced .publish (.live live.wal) := by
  have proven := reachableInvariant Runtime.readbackProvenance
    (by simp [Runtime.readbackProvenance, activate]) stepKeepsReadbackProvenance run
  cases confirmed with
  | confirmCommit owner verified contiguous throughCommit =>
    obtain ⟨_, fromWAL, _, update, previous, staged, synced, scope, seq, anchor, prepared, progress, published⟩ :=
      proven _ verified
    exact ⟨owner, congrArg WALUpdate.Image.hardState fromWAL,
      congrArg (fun wal => wal.committedAfter live.confirmedCommit) fromWAL,
      update, previous, staged, synced, scope, seq, anchor, prepared, progress, fromWAL ▸ published⟩

theorem changedReadbackEntriesCannotConfirm (run : Reachable Step (activate old selected) live)
    (changed : entries ≠ live.wal.committedAfter live.confirmedCommit) :
    ¬ Step live (.confirmCommit owner sequence hardState entries) next := by
  intro confirmed
  exact changed (confirmCommitUsesSynchronizedReadback run confirmed).2.2.1

theorem confirmCommitConsumesReceipt (confirmed : Step s (.confirmCommit owner sequence hardState entries) next) :
    next.walWork = .idle := by
  cases confirmed
  rfl

theorem unverifiedRuntimeCannotConfirm (idle : s.walWork = .idle) :
    ¬ Step s (.confirmCommit owner sequence hardState entries) next := by
  intro confirmed
  cases confirmed with
  | confirmCommit _ verified _ _ => simp_all

theorem finishedWALHasAuthorizedResult (pending : s.walWork = .pending update)
    (finished : Step s (.finishWAL owner sequence readback) next) : readback = update.after := by
  cases finished with
  | finishWAL _ expected _ _ _ _ _ _ published =>
    have same := WALWork.pending.inj (expected.symm.trans pending)
    exact (WALUpdate.State.live.inj (WALUpdate.publicationUsesAuthorizedWAL published).1).trans
      (congrArg WALUpdate.Update.after same)

theorem boundaryInstallMatchesSelectedWAL (installed : Step s (.installBoundary evidence) next) :
    evidence.validFor s.walScope s.wal ∧ next.walAnchor = some evidence.observed.id := by
  cases installed with
  | installBoundary _ _ verified => exact ⟨verified, rfl⟩

theorem installedBoundaryRetainsSelectedCheckpoint
    (installed : Step (activate old selected) (.installBoundary evidence) next)
    (nonempty : selected.wal.base.index ≠ 0) :
    evidence.observed.image.checkpoint = some (WALUpdate.Checkpoint.ofSelected selected) ∧
      evidence.observed.image.boundary = selected.wal.physicalBoundary := by
  have selectedWAL := (boundaryInstallMatchesSelectedWAL installed).1.2.2
  refine ⟨?_, congrArg WALUpdate.Image.boundary selectedWAL⟩
  simpa [activate, WALUpdate.Image.ofSelected, nonempty] using congrArg WALUpdate.Image.checkpoint selectedWAL

theorem installedEmptyBoundaryHasNoCheckpoint
    (installed : Step (activate old selected) (.installBoundary evidence) next)
    (empty : selected.wal.base.index = 0) : evidence.observed.image.checkpoint = none := by
  have selectedWAL := (boundaryInstallMatchesSelectedWAL installed).1.2.2
  simpa [activate, WALUpdate.Image.ofSelected, empty] using congrArg WALUpdate.Image.checkpoint selectedWAL

theorem boundaryWithDifferentSnapshotCannotInstall
    (proposed : evidence.observed.image.checkpoint = some checkpoint)
    (different : checkpoint.snapshot ≠ selected.wal.base) :
    ¬ Step (activate old selected) (.installBoundary evidence) next := by
  intro installed
  by_cases empty : selected.wal.base.index = 0
  · have contradiction := proposed.symm.trans (installedEmptyBoundaryHasNoCheckpoint installed empty)
    cases contradiction
  · have selectedBase := (installedBoundaryRetainsSelectedCheckpoint installed empty).1
    exact different (congrArg WALUpdate.Checkpoint.snapshot (Option.some.inj (proposed.symm.trans selectedBase)))

theorem authorizationUsesAuthenticatedPredecessor (authorized : Step s (.authorizeWAL owner update) next) :
    s.walAnchor = some update.previousRecord := by
  cases authorized with
  | authorizeWAL _ _ _ _ _ parent => exact parent

theorem publishedCheckpointUsesPinnedAppliedView (authorized : Step s (.authorizeWAL owner update) next)
    (published : update.capture = some (.published index)) :
    ∃ checkpoint, s.checkpointView = .published checkpoint ∧ index = s.applied ∧
      checkpoint.snapshot.index = index ∧ update.records = [.snapshotMarker checkpoint] := by
  cases authorized with
  | authorizeWAL _ _ _ _ _ _ matched =>
    cases view : s.checkpointView with
    | free | fenced | fencedCommitted => simp [Runtime.authorizesCapture, view, published] at matched
    | published checkpoint =>
      simp [Runtime.authorizesCapture, view, published] at matched
      exact ⟨checkpoint, rfl, matched.2.1, matched.1.trans matched.2.1.symm, matched.2.2⟩

theorem pinPublishedViewMatchesRuntime (pinned : Step s (.pinPublishedView owner generation checkpoint) next) :
    owner = s.incarnation ∧ generation = s.walScope.generation ∧ checkpoint.snapshot.index = s.applied := by
  cases pinned with
  | pinPublishedView owner sameGeneration _ _ position => exact ⟨owner, sameGeneration, position⟩

theorem pinFencedViewMatchesRuntime (pinned : Step s (.pinFencedView owner generation entry checkpoint) next) :
    owner = s.incarnation ∧ generation = s.walScope.generation ∧
    entry.index = s.applied + 1 ∧ entry.index ≤ s.confirmedCommit ∧ checkpoint.snapshot.index = entry.index := by
  cases pinned with
  | pinFencedView owner sameGeneration _ _ _ fresh committed _ position =>
    exact ⟨owner, sameGeneration, fresh, committed, position⟩

theorem publishedCheckpointCannotRunAhead (published : update.capture = some (.published index))
    (ahead : s.applied < index) : ¬ Step s (.authorizeWAL owner update) next := by
  intro authorized
  obtain ⟨_, _, current, _, _⟩ := publishedCheckpointUsesPinnedAppliedView authorized published
  omega

theorem activeConfigurationFenceBlocksReadyApply (closed : s.checkpointView = .fenced entry checkpoint) :
    ¬ Step s (.applyReady owner entries) next := by
  intro applied
  cases applied with
  | applyReady _ _ _ permitted _ => simp [closed, CheckpointView.permitsApply] at permitted

theorem readyApplyRejectsConfiguration (member : entry ∈ entries) (configuration : isConfiguration entry) :
    ¬ Step s (.applyReady owner entries) next := by
  intro applied
  cases applied with
  | applyReady _ _ _ _ dataOnly => exact dataOnly entry member configuration

theorem fencedCheckpointUsesPinnedNextView (authorized : Step s (.authorizeWAL owner update) next)
    (view : s.checkpointView = .fenced entry checkpoint) :
    checkpoint.snapshot.index = s.applied + 1 ∧
      update.capture = some (.fencedConfiguration s.applied checkpoint.snapshot.configuration checkpoint.peerMetadata) ∧
      update.records = [.snapshotMarker checkpoint] := by
  cases authorized with
  | authorizeWAL _ _ _ _ _ _ matched =>
    have fenced : entry.index = s.applied + 1 ∧ checkpoint.snapshot.index = entry.index ∧
        update.capture = some (.fencedConfiguration s.applied checkpoint.snapshot.configuration checkpoint.peerMetadata) ∧
        update.records = [.snapshotMarker checkpoint] := by
      simpa [Runtime.authorizesCapture, view] using matched
    exact ⟨fenced.2.1.trans fenced.1, fenced.2.2⟩

theorem fencedApplyRequiresCommittedCheckpoint (published : Step s (.publishFencedApply entry) next) :
    ∃ checkpoint, s.checkpointView = .fencedCommitted entry checkpoint ∧
      next.applied = s.applied + 1 ∧ next.checkpointView = .free := by
  cases published with
  | publishFencedApply durable _ _ fresh => exact ⟨_, durable, fresh, rfl⟩

theorem unanchoredRuntimeCannotAuthorize (missing : s.walAnchor = none) :
    ¬ Step s (.authorizeWAL owner update) next := by
  intro authorized
  have anchor := authorizationUsesAuthenticatedPredecessor authorized
  rw [missing] at anchor
  cases anchor

theorem stepKeepsIncarnation (step : Step s event next) : next.incarnation = s.incarnation := by
  cases step <;> rfl

theorem stepDoesNotRewindApply (step : Step s event next) : s.applied ≤ next.applied := by
  cases step <;> simp_all

theorem followsAppend (index : Nat) (first rest : List Entry) :
    follows index (first ++ rest) ↔ follows index first ∧ follows (index + first.length) rest := by
  induction first generalizing index with
  | nil => simp [follows]
  | cons entry entries ih =>
    simp only [List.cons_append, follows, ih, List.length_cons]
    constructor
    · rintro ⟨position, front, back⟩
      exact ⟨⟨position, front⟩, by rwa [show index + (entries.length + 1) = entry.index + entries.length by omega]⟩
    · rintro ⟨⟨position, front⟩, back⟩
      exact ⟨position, front, by rwa [show entry.index + entries.length = index + (entries.length + 1) by omega]⟩

def Runtime.commitBound (s : Runtime) : Prop :=
  s.applied + s.authorized.length = s.confirmedCommit ∧ follows s.applied s.authorized

theorem stepKeepsCommitBound (bounded : s.commitBound) (step : Step s event next) :
    next.commitBound := by
  cases step with
  | confirmCommit owner verified contiguous throughCommit =>
    refine ⟨by simp only [List.length_append, ← Nat.add_assoc, bounded.1, throughCommit], ?_⟩
    exact (followsAppend _ _ _).2 ⟨bounded.2, bounded.1 ▸ contiguous⟩
  | applyReady owner fresh queued unfenced dataOnly =>
    obtain ⟨count, contiguous⟩ := bounded
    rw [queued, List.length_append] at count
    refine ⟨by simpa [Nat.add_assoc] using count, ?_⟩
    exact ((followsAppend _ _ _).1 (queued ▸ contiguous)).2
  | publishFencedApply _ _ queued fresh =>
    obtain ⟨count, contiguous⟩ := bounded
    rw [queued] at count contiguous
    exact ⟨by simp [List.length_cons, fresh] at count ⊢; omega, contiguous.2⟩
  | installBoundary | pinPublishedView | discardPublishedView | pinFencedView
  | authorizeWAL | finishWAL | issueStorage | storageReply => exact bounded

theorem activatedRunRespectsCommit (run : Reachable Step (activate old selected) live) :
    live.commitBound ∧ live.applied ≤ live.confirmedCommit := by
  have bounded := reachableInvariant Runtime.commitBound (by simp [Runtime.commitBound, activate, follows])
    stepKeepsCommitBound run
  exact ⟨bounded, bounded.1 ▸ Nat.le_add_right _ _⟩

theorem certificateCannotExtendPastCommit (tooLong : verifiedState.commit < s.confirmedCommit + entries.length) :
    ¬ Step s (.confirmCommit owner sequence verifiedState entries) next := by
  intro certified
  cases certified with
  | confirmCommit _ _ _ throughCommit => omega

theorem readyAppliesOnlyCertifiedPrefix (run : Reachable Step (activate old selected) live)
    (delivery : Step live (.applyReady owner entries) next) :
    (∃ remaining, live.authorized = entries ++ remaining) ∧ follows live.applied entries ∧
      next.applied ≤ live.confirmedCommit := by
  have bounded := (activatedRunRespectsCommit run).1
  cases delivery with
  | applyReady owner fresh queued unfenced dataOnly =>
    have frontier := stepKeepsCommitBound bounded (Step.applyReady owner fresh queued unfenced dataOnly)
    exact ⟨⟨_, queued⟩, ((followsAppend _ _ _).1 (queued ▸ bounded.2)).1,
      frontier.1 ▸ Nat.le_add_right _ _⟩

theorem readyCannotExceedCommit (run : Reachable Step (activate old selected) live)
    (beyond : live.confirmedCommit < live.applied + entries.length) :
    ¬ Step live (.applyReady owner entries) next := by
  intro delivery
  have bound := (readyAppliesOnlyCertifiedPrefix run delivery).2.2
  cases delivery
  exact (Nat.not_lt_of_ge bound) beyond

theorem noRetiredReadyOrStorageReply (run : Reachable Step (activate old selected) live) :
    (∀ {entries next}, ¬ Step live (.applyReady old.incarnation entries) next) ∧
    (∀ {sequence verifiedState entries next},
      ¬ Step live (.confirmCommit old.incarnation sequence verifiedState entries) next) ∧
    (∀ {request next}, ¬ Step live (.storageReply old.incarnation request) next) := by
  have owned := reachableInvariant (fun state => state.incarnation = old.incarnation + 1)
    rfl (fun equal moved => (stepKeepsIncarnation moved).trans equal) run
  refine ⟨?_, ?_, ?_⟩
  · intro entries next moved
    cases moved with
    | applyReady owner _ _ => omega
  · intro sequence verifiedState entries next moved
    cases moved with
    | confirmCommit owner _ _ _ => omega
  · intro request next moved
    cases moved with
    | storageReply owner _ => omega

theorem noReadyCanReplayRecoveredPrefix (run : Reachable Step (activate old selected) live)
    (replayed : first.index ≤ selected.fsm.applied) :
    ¬ Step live (.applyReady owner (first :: rest)) next := by
  have advanced := reachableInvariant (fun state => selected.fsm.applied ≤ state.applied)
    (Nat.le_refl _) (fun bound moved => Nat.le_trans bound (stepDoesNotRewindApply moved)) run
  intro moved
  cases moved with
  | applyReady _ fresh _ => omega

theorem acceptedStorageReplyConsumesRequest (step : Step s (.storageReply owner request) next) :
    next.pendingStorage = none ∧ ¬ Step next (.storageReply owner request) duplicate := by
  cases step with
  | storageReply =>
    refine ⟨rfl, ?_⟩
    intro repeated
    cases repeated with
    | storageReply _ pending => cases pending

def Runtime.pendingWasAllocated (s : Runtime) : Prop :=
  ∀ request, s.pendingStorage = some request → request < s.nextStorageRequest

theorem stepKeepsPendingAllocated (valid : s.pendingWasAllocated) (step : Step s event next) :
    next.pendingWasAllocated := by
  cases step <;> simp_all [Runtime.pendingWasAllocated]

def Runtime.requestRetired (s : Runtime) (request : Nat) : Prop :=
  request < s.nextStorageRequest ∧ s.pendingStorage ≠ some request

theorem stepKeepsRequestRetired (retired : s.requestRetired request) (step : Step s event next) :
    next.requestRetired request := by
  cases step <;> simp_all [Runtime.requestRetired] <;> omega

theorem storageReplyCannotBeConsumedTwice
    (before : Reachable Step (activate old selected) s)
    (consumed : Step s (.storageReply owner request) next)
    (after : Reachable Step next live) :
    ¬ Step live (.storageReply owner request) duplicate := by
  have allocated := reachableInvariant Runtime.pendingWasAllocated
    (by simp [Runtime.pendingWasAllocated, activate]) stepKeepsPendingAllocated before
  have retired : next.requestRetired request := by
    cases consumed with
    | storageReply _ pending => exact ⟨allocated request pending, by simp⟩
  have stillRetired := reachableInvariant (fun state => state.requestRetired request)
    retired stepKeepsRequestRetired after
  intro repeated
  cases repeated with
  | storageReply _ pending => exact stillRetired.2 pending

end NativeHandoff

namespace FixedHandoffInput

open SnapshotRecovery

-- Injected handoff input: snapshot at N=100, commit C=102, WAL end L=103.
private def snapshot : Snapshot := ⟨1, 2, 100, 7, [3, 4], [6], [8], [42]⟩
private def configurationEntry : Entry := ⟨101, 8, 2, [4, 5]⟩
private def dataEntry : Entry := ⟨102, 8, 1, [88]⟩
private def suffixEntry : Entry := ⟨103, 8, 0, [89]⟩
private def admitted : Admission := ⟨snapshot, ⟨8, 4, 102⟩, [configurationEntry, dataEntry], [suffixEntry]⟩
private def candidate : Image :=
  ⟨⟨2, 102, [4, 5]⟩, ⟨2, snapshot, admitted.hardState, admitted.committed, admitted.uncommitted, 10, 14⟩,
    ⟨2, snapshot, admitted.committed⟩, admitted⟩
private def oldBase : Snapshot := { snapshot with index := 50 }
private def old : Image :=
  ⟨⟨1, 50, [3, 4]⟩, ⟨1, oldBase, ⟨7, 3, 50⟩, [], [], 5, 6⟩, ⟨1, oldBase, []⟩,
    ⟨oldBase, ⟨7, 3, 50⟩, [], []⟩⟩

private theorem candidateValid : candidate.valid := by
  simp [candidate, Image.valid, Image.matchesAdmission, admitted, WAL.target, follows,
    snapshot, configurationEntry, dataEntry, suffixEntry]

example : Reachable SnapshotRecovery.Step (.live old) (.prepared old candidate) :=
  canPrepareAcrossGap (admitted := admitted) rfl rfl (by decide) (by decide) rfl candidateValid

private def oldRuntime : NativeHandoff.Runtime :=
  ⟨9, 50, 50, [], 0, none, ⟨old.wal.hardState, [], none, 0⟩, ⟨1, 2, 1, 1⟩, none, 0, .idle, .free⟩
private def runtime : NativeHandoff.Runtime := NativeHandoff.activate oldRuntime candidate

example : runtime.applied = 102 ∧ runtime.confirmedCommit = 102 ∧
    candidate.nativeView.configuration = [4, 5] ∧ candidate.wal.uncommitted = [suffixEntry] :=
  ⟨rfl, NativeHandoff.restoredCommitMatchesHardState candidateValid, rfl, rfl⟩

example : ¬ NativeHandoff.Step runtime (.applyReady 10 [suffixEntry]) next :=
  NativeHandoff.readyCannotExceedCommit (old := oldRuntime) (selected := candidate) .refl (by decide)

private def genesis : WALUpdate.CommitBoundary := ⟨⟨runtime.walScope, 0, 100⟩, runtime.wal⟩
private def anchored : NativeHandoff.Runtime := { runtime with walAnchor := some genesis.id, nextWAL := 1 }

private theorem installed : NativeHandoff.Step runtime (.installBoundary ⟨genesis, genesis⟩) anchored :=
  .installBoundary rfl rfl ⟨rfl, rfl, rfl⟩

private def differentSnapshot : Snapshot := { snapshot with body := [99] }
private def previousMarker : WALUpdate.Checkpoint := WALUpdate.Checkpoint.ofSelected candidate
private def incorrectMarker : WALUpdate.Checkpoint := { previousMarker with snapshot := differentSnapshot }
private def incorrectBoundary : WALUpdate.CommitBoundary :=
  { genesis with image := { genesis.image with checkpoint := some incorrectMarker } }

example : ¬ NativeHandoff.Step runtime (.installBoundary ⟨incorrectBoundary, incorrectBoundary⟩) next := by
  apply NativeHandoff.boundaryWithDifferentSnapshotCannotInstall
    (old := oldRuntime) (selected := candidate) (checkpoint := incorrectMarker) rfl
  intro same
  have bodies := congrArg Snapshot.body same
  simp [incorrectMarker, differentSnapshot, candidate, snapshot] at bodies

private def localSnapshot : Snapshot :=
  { snapshot with index := 102, term := 8, configuration := [4, 5], reference := [9], body := [70] }
private def localCheckpoint : WALUpdate.Checkpoint := ⟨localSnapshot, 102, 8, [4, 5], [72], 15, []⟩
private def capture : WALUpdate.SnapshotCapture := .published 102
private def newBase : WALUpdate.Image := WALUpdate.write runtime.wal (.snapshotMarker localCheckpoint)
private def checkpointUpdate : WALUpdate.Update :=
  ⟨runtime.wal, [.snapshotMarker localCheckpoint], newBase, runtime.walScope, 1, genesis.id, 101, some capture⟩
private def pinned : NativeHandoff.Runtime := { anchored with checkpointView := .published localCheckpoint }
private def pendingCheckpoint : NativeHandoff.Runtime := { pinned with walWork := .pending checkpointUpdate }
private def verifiedCheckpoint : NativeHandoff.Runtime :=
  { pendingCheckpoint with wal := newBase, walAnchor := some checkpointUpdate.recordID, nextWAL := 2
                           walWork := .verified ⟨10, 1, newBase⟩, checkpointView := .free }
private def checkpointCommitted : NativeHandoff.Runtime := { verifiedCheckpoint with walWork := .idle }

private theorem checkpointRun : Reachable NativeHandoff.Step runtime checkpointCommitted := by
  have pin : NativeHandoff.Step anchored (.pinPublishedView 10 2 localCheckpoint) pinned :=
    .pinPublishedView rfl rfl rfl rfl rfl
  have authorize : NativeHandoff.Step pinned (.authorizeWAL 10 checkpointUpdate) pendingCheckpoint :=
    .authorizeWAL rfl rfl rfl rfl rfl rfl ⟨rfl, rfl, rfl⟩
  have eligible : capture.ready runtime.wal localCheckpoint := by
    simp [WALUpdate.SnapshotCapture.ready, capture, localCheckpoint, localSnapshot, runtime, NativeHandoff.activate,
      WALUpdate.Image.ofSelected, candidate, admitted]
  have captured : WALUpdate.Step checkpointUpdate (.live runtime.wal) .captureFiles
      (.stagingFiles runtime.wal localCheckpoint ⟨false, false, false, false⟩) :=
    .captureFiles rfl rfl eligible
  have filesReady : Reachable (WALUpdate.Step checkpointUpdate) (.live runtime.wal)
      (.stagingFiles runtime.wal localCheckpoint ⟨true, true, true, true⟩) :=
    .tail (.tail (.tail (.tail (.tail .refl captured) .syncSnapshotFile) .syncFSMFile)
      (.syncSnapshotParent rfl)) (.syncFSMParent rfl)
  have prepared : WALUpdate.PreparedFrom checkpointUpdate runtime.wal (.writing runtime.wal []) :=
    ⟨_, filesReady, .prepareCheckpoint rfl rfl rfl rfl eligible⟩
  have written : WALUpdate.Step checkpointUpdate (.writing runtime.wal []) .append
      (.writing runtime.wal [.snapshotMarker localCheckpoint]) := .append rfl
  have synced : WALUpdate.Step checkpointUpdate (.writing runtime.wal [.snapshotMarker localCheckpoint])
      .syncAndVerify (.synced runtime.wal [.snapshotMarker localCheckpoint] newBase) :=
    .syncLive rfl rfl (by simp [WALUpdate.Image.checkpointMatches, checkpointUpdate, newBase, WALUpdate.write,
      localCheckpoint, localSnapshot, runtime, NativeHandoff.activate, WALUpdate.Image.ofSelected, candidate, admitted])
  have finish : NativeHandoff.Step pendingCheckpoint (.finishWAL 10 1 newBase) verifiedCheckpoint :=
    .finishWAL rfl rfl rfl rfl rfl rfl prepared (.tail (.tail .refl written) synced) .publish
  have consume : NativeHandoff.Step verifiedCheckpoint (.confirmCommit 10 1 newBase.hardState []) checkpointCommitted :=
    .confirmCommit (readback := newBase) rfl rfl trivial rfl
  exact .tail (.tail (.tail (.tail (.tail .refl installed) pin) authorize) finish) consume

private def advanceState : HardState := ⟨8, 4, 103⟩
private def readback : WALUpdate.Image := { newBase with hardState := advanceState, boundary := 16 }
-- Commit-only Ready after the local checkpoint, using the retained entry 103.
private def advance : WALUpdate.Update :=
  ⟨newBase, [.hardState advanceState], readback, runtime.walScope, 2, checkpointUpdate.recordID, 102, none⟩

private def pending : NativeHandoff.Runtime := { checkpointCommitted with walWork := .pending advance }
private def verified : NativeHandoff.Runtime :=
  { pending with wal := readback, walAnchor := some advance.recordID, nextWAL := 3
                 walWork := .verified ⟨10, 2, readback⟩ }

private theorem verifiedRun : Reachable NativeHandoff.Step runtime verified := by
  have authorize : NativeHandoff.Step checkpointCommitted (.authorizeWAL 10 advance) pending :=
    .authorizeWAL rfl rfl rfl rfl rfl rfl rfl
  have prepare : WALUpdate.PreparedFrom advance newBase (.writing newBase []) :=
    ⟨_, .refl, .prepare rfl rfl (by simp [advance])⟩
  have written : WALUpdate.Step advance (.writing newBase []) .append
      (.writing newBase [.hardState advanceState]) := .append rfl
  have synced : WALUpdate.Step advance (.writing newBase [.hardState advanceState]) .syncAndVerify
      (.synced newBase [.hardState advanceState] readback) :=
    .syncLive rfl rfl (by simp [WALUpdate.Image.checkpointMatches, advance, readback, newBase, WALUpdate.write,
      localCheckpoint, localSnapshot, advanceState, runtime, NativeHandoff.activate, WALUpdate.Image.ofSelected, candidate])
  have finish : NativeHandoff.Step pending (.finishWAL 10 2 readback) verified :=
    .finishWAL rfl rfl rfl rfl rfl rfl prepare (.tail (.tail .refl written) synced) .publish
  exact .tail (.tail checkpointRun authorize) finish

example : Reachable NativeHandoff.Step runtime verified ∧ verified.wal.checkpoint = some localCheckpoint :=
  ⟨verifiedRun, rfl⟩

example : ¬ NativeHandoff.Step verified (.confirmCommit 10 2 advanceState [{ suffixEntry with payload := [90] }]) next := by
  apply NativeHandoff.changedReadbackEntriesCannotConfirm verifiedRun
  intro replaced
  have payload := congrArg (List.map Entry.payload) replaced
  simp [verified, readback, WALUpdate.Image.committedAfter, pending, checkpointCommitted, verifiedCheckpoint,
    pendingCheckpoint, pinned, newBase, WALUpdate.write, anchored, runtime, NativeHandoff.activate, WALUpdate.Image.ofSelected,
    candidate, admitted, configurationEntry, dataEntry, suffixEntry, advanceState] at payload

private def confirmed : NativeHandoff.Runtime :=
  { verified with confirmedCommit := 103, authorized := [suffixEntry], walWork := .idle }

private theorem certify : NativeHandoff.Step verified (.confirmCommit 10 2 advanceState [suffixEntry]) confirmed :=
  .confirmCommit (s := verified) (readback := readback) (number := 2) rfl rfl
    (by simp [WALUpdate.Image.committedAfter, verified, readback, pending, checkpointCommitted, verifiedCheckpoint,
      pendingCheckpoint, pinned, newBase, WALUpdate.write, anchored, runtime, NativeHandoff.activate, WALUpdate.Image.ofSelected,
      candidate, admitted, configurationEntry, dataEntry, suffixEntry, advanceState, follows]) rfl

private def aheadSnapshot : Snapshot := { localSnapshot with index := 103, reference := [10], body := [74] }
private def aheadCheckpoint : WALUpdate.Checkpoint := ⟨aheadSnapshot, 103, 8, [4, 5], [76], 17, []⟩
private def aheadUpdate : WALUpdate.Update :=
  ⟨readback, [.snapshotMarker aheadCheckpoint], WALUpdate.write readback (.snapshotMarker aheadCheckpoint),
    runtime.walScope, 3, advance.recordID, 103, some (.published 103)⟩

-- The same WAL at commit 103 cannot authorize this snapshot while apply is 102.
example : ¬ NativeHandoff.Step confirmed (.authorizeWAL 10 aheadUpdate) next :=
  NativeHandoff.publishedCheckpointCannotRunAhead (index := 103) rfl (by decide)

example : ∃ next, Reachable NativeHandoff.Step runtime next ∧ next.applied = 103 := by
  have applyEntry : NativeHandoff.Step confirmed (.applyReady 10 [suffixEntry])
      { confirmed with applied := 103, authorized := [] } :=
    .applyReady rfl rfl rfl trivial (by simp [NativeHandoff.isConfiguration, suffixEntry])
  exact ⟨_, .tail (.tail verifiedRun certify) applyEntry, rfl⟩

end FixedHandoffInput

namespace Learner

structure Request where
  group : Nat
  lineage : Nat
  learner : Nat
  participation : Nat
  activation : Nat
  addedAt : Nat

structure Snapshot where
  group : Nat
  lineage : Nat
  learner : Nat
  participation : Nat
  index : Nat
  term : Nat

def Request.eligible (request : Request) (snapshot : Snapshot) : Prop :=
  snapshot.group = request.group ∧ snapshot.lineage = request.lineage ∧
  snapshot.learner = request.learner ∧ snapshot.participation = request.participation ∧
  max request.activation request.addedAt ≤ snapshot.index

structure Attempt where
  request : Request
  term : Nat
  snapshotIndex : Nat
  sequence : Nat

structure Receipt where
  request : Request
  snapshot : Snapshot
  localGeneration : Nat

inductive Job
  | pending (request : Request) (installed : Option Receipt)
  | completed (receipt : Receipt)
  | removed (request : Request)

inductive ReceiptStatus
  | none
  | received (receipt : Receipt)
  | verified (receipt : Receipt)

structure State where
  term : Nat
  isLeader : Bool
  job : Job
  nextSequence : Nat
  activeAttempt : Option Attempt
  receiptStatus : ReceiptStatus
  completionProposed : Option Receipt
  peerMatch : Nat

def State.pending (s : State) : Option Request :=
  match s.job with
  | .pending request _ => some request
  | _ => none

def State.member (s : State) : Option Request :=
  match s.job with
  | .pending request _ => some request
  | .completed receipt => some receipt.request
  | .removed _ => none

-- This is a bound backed by the learner's durable store, abstracting later appends.
def State.durableIndex (s : State) : Nat :=
  match s.job with
  | .pending _ (some receipt) | .completed receipt => receipt.snapshot.index
  | .pending _ none | .removed _ => 0

def State.matchesAttempt (s : State) (attempt : Attempt) : Prop :=
  s.isLeader = true ∧ s.term = attempt.term ∧ s.member = some attempt.request ∧
  s.activeAttempt = some attempt

def State.acceptsAppendReply (s : State) (request : Request) (term index : Nat) : Prop :=
  s.isLeader = true ∧ s.term = term ∧ s.member = some request ∧ index ≤ s.durableIndex

inductive Event
  | elect (term : Nat)
  | restart
  | dispatch (snapshot : Snapshot) (hasAppendPrefix : Bool)
  | progressLeftSnapshot
  | transportAck
  | report (attempt : Attempt) (success : Bool)
  | appendReply (request : Request) (term index : Nat)
  | heartbeat (request : Request) (commit : Nat)
  | install (receipt : Receipt)
  | deliverReceipt (term sender : Nat) (receipt : Receipt)
  | verifyReceipt (receipt : Receipt)
  | proposeCompletion (receipt : Receipt)
  | complete (receipt : Receipt)
  | replayCompletion (receipt : Receipt)
  | remove (request : Request)
  | reenroll (request : Request)

def Event.keepsRequest : Event → Prop
  | .complete _ | .remove _ | .reenroll _ => False
  | _ => True

inductive Step : State → Event → State → Prop
  | elect (advanced : s.term < term) :
      Step s (.elect term)
        { s with term, isLeader := true, activeAttempt := none, receiptStatus := .none, peerMatch := 0 }
  | restart :
      Step s .restart
        { s with isLeader := false, activeAttempt := none, receiptStatus := .none, peerMatch := 0 }
  -- The active attempt is set in the same transition as starting snapshot Progress.
  | dispatch (leader : s.isLeader = true) (pending : s.pending = some request)
      (idle : s.activeAttempt = none) (eligible : request.eligible snapshot) :
      Step s (.dispatch snapshot hasAppendPrefix)
        { s with nextSequence := s.nextSequence + 1
                 activeAttempt := some ⟨request, s.term, snapshot.index, s.nextSequence⟩ }
  | progressLeftSnapshot :
      Step s .progressLeftSnapshot { s with activeAttempt := none }
  | transportAck : Step s .transportAck s
  | reportCurrent (current : s.matchesAttempt attempt) :
      Step s (.report attempt success) { s with activeAttempt := none }
  | reportStale (stale : ¬ s.matchesAttempt attempt) :
      Step s (.report attempt success) s
  -- This is the check at dequeue, immediately before the native Step.
  | appendReply (current : s.acceptsAppendReply request term index) :
      Step s (.appendReply request term index) { s with peerMatch := max s.peerMatch index }
  | ignoreAppendReply (stale : ¬ s.acceptsAppendReply request term index) :
      Step s (.appendReply request term index) s
  | heartbeat (current : s.member = some request) (durable : commit ≤ s.durableIndex) :
      Step s (.heartbeat request commit) s
  -- The learner persists this record at the FSM/WAL generation commit.
  | durableInstall (waiting : s.job = .pending receipt.request none)
      (eligible : receipt.request.eligible receipt.snapshot) :
      Step s (.install receipt) { s with job := .pending receipt.request (some receipt) }
  -- The sender is the identity supplied by the authenticated transport.
  | deliverReceipt (leader : s.isLeader = true) (current : term = s.term)
      (authenticated : sender = receipt.request.learner) :
      Step s (.deliverReceipt term sender receipt) { s with receiptStatus := .received receipt }
  | verifyReceipt (leader : s.isLeader = true) (delivered : s.receiptStatus = .received receipt)
      (installed : s.job = .pending receipt.request (some receipt))
      (eligible : receipt.request.eligible receipt.snapshot) :
      Step s (.verifyReceipt receipt) { s with receiptStatus := .verified receipt }
  | proposeCompletion (leader : s.isLeader = true) (verified : s.receiptStatus = .verified receipt)
      (installed : s.job = .pending receipt.request (some receipt)) :
      Step s (.proposeCompletion receipt) { s with completionProposed := some receipt }
  -- An authorized proposal may commit after a term change.
  | complete (proposed : s.completionProposed = some receipt)
      (installed : s.job = .pending receipt.request (some receipt)) :
      Step s (.complete receipt)
        { s with job := .completed receipt, receiptStatus := .none, completionProposed := none }
  | replayCompletion (completed : s.job = .completed receipt) :
      Step s (.replayCompletion receipt) s
  | remove (member : s.pending = some request ∨ ∃ receipt, s.job = .completed receipt ∧ receipt.request = request) :
      Step s (.remove request)
        { s with job := .removed request, activeAttempt := none, receiptStatus := .none
                 completionProposed := none, peerMatch := 0 }
  | reenroll (removed : s.job = .removed previous) (sameSlot : request.learner = previous.learner)
      (sameGroup : request.group = previous.group) (sameLineage : request.lineage = previous.lineage)
      (newParticipation : previous.participation < request.participation)
      (laterAdd : previous.addedAt < request.addedAt) :
      Step s (.reenroll request)
        { s with job := .pending request none, activeAttempt := none, receiptStatus := .none
                 completionProposed := none, peerMatch := 0 }

theorem pendingSurvivesRetry (pending : s.pending = some request)
    (retry : event.keepsRequest) (step : Step s event next) :
    next.pending = some request := by
  cases step <;> simp_all [State.pending, Event.keepsRequest]

inductive RetryRun : State → State → Prop
  | refl : RetryRun s s
  | tail : RetryRun s prior → event.keepsRequest → Step prior event next →
      RetryRun s next

theorem pendingSurvivesLeaderChanges (run : RetryRun s final)
    (pending : s.pending = some request) : final.pending = some request := by
  induction run with
  | refl => exact pending
  | tail _ retry step ih => exact pendingSurvivesRetry ih retry step

theorem canDispatchAfterRetries (run : RetryRun s final)
    (pending : s.pending = some request) (eligible : request.eligible snapshot)
    (leader : final.isLeader = true) (idle : final.activeAttempt = none)
    (prefixAvailable : Bool) :
    ∃ next, Step final (.dispatch snapshot prefixAvailable) next :=
  ⟨_, .dispatch leader (pendingSurvivesLeaderChanges run pending) idle eligible⟩

theorem staleReportCannotChangeProgress (report : Step s (.report attempt success) next)
    (stale : ¬ s.matchesAttempt attempt) : next = s := by
  cases report with
  | reportCurrent current => exact (stale current).elim
  | reportStale => rfl

theorem staleAppendReplyCannotChangeProgress (reply : Step s (.appendReply request term index) next)
    (stale : ¬ s.acceptsAppendReply request term index) : next = s := by
  cases reply with
  | appendReply current => exact (stale current).elim
  | ignoreAppendReply => rfl

theorem oldParticipationCannotAdvanceMatch (reply : Step s (.appendReply previous term index) next)
    (member : s.member = some current) (different : previous.participation ≠ current.participation) :
    next = s := by
  apply staleAppendReplyCannotChangeProgress reply
  intro accepted
  exact different (congrArg Request.participation (Option.some.inj (accepted.2.2.1.symm.trans member)))

theorem appendReplyKeepsDurableMatch (bounded : s.peerMatch ≤ s.durableIndex)
    (step : Step s event next) : next.peerMatch ≤ next.durableIndex := by
  cases step <;> simp_all [State.durableIndex, State.acceptsAppendReply, Nat.max_le]

theorem waitingMatchCannotAdvance (run : Reachable Step initial waiting)
    (bounded : initial.peerMatch ≤ initial.durableIndex) (empty : waiting.job = .pending request none) :
    waiting.peerMatch = 0 := by
  have stillBounded := reachableInvariant (fun state => state.peerMatch ≤ state.durableIndex)
    bounded appendReplyKeepsDurableMatch run
  simpa [State.durableIndex, empty] using stillBounded

theorem waitingCannotAcceptCommittedHeartbeat (waiting : s.job = .pending current none)
    (positive : 0 < commit) : ¬ Step s (.heartbeat request commit) next := by
  intro stepped
  cases stepped with
  | heartbeat _ durable =>
    have zero : s.durableIndex = 0 := by simp [State.durableIndex, waiting]
    omega

theorem completionKeepsCurrentReport (completed : Step s (.complete receipt) next)
    (current : s.matchesAttempt attempt) :
    next.activeAttempt = s.activeAttempt ∧ ∃ cleared,
      Step next (.report attempt success) cleared ∧ cleared.activeAttempt = none := by
  cases completed with
  | complete _ installed =>
    refine ⟨rfl, _, .reportCurrent ?_, rfl⟩
    simpa [State.matchesAttempt, State.member, installed] using current

theorem repeatedCompletionIsNoOp (step : Step s (.replayCompletion receipt) next) :
    next = s := by
  cases step
  rfl

theorem reportForOtherAttemptCannotChangeProgress
    (report : Step s (.report previous success) next)
    (active : s.activeAttempt = some current) (different : previous ≠ current) :
    next = s := by
  apply staleReportCannotChangeProgress report
  intro matched
  exact different (Option.some.inj (matched.2.2.2.symm.trans active))

theorem stepDoesNotRewindAttemptSequence (step : Step s event next) :
    s.nextSequence ≤ next.nextSequence := by
  cases step <;> simp

theorem retryUsesNewAttemptSequence
    (first : Step s (.dispatch snapshot prefixAvailable) sent)
    (between : Reachable Step sent retry)
    (second : Step retry (.dispatch snapshot' prefixAvailable') resent) :
    ∃ previous current, sent.activeAttempt = some previous ∧
      resent.activeAttempt = some current ∧ previous.sequence < current.sequence := by
  have advanced := reachableInvariant (fun state => sent.nextSequence ≤ state.nextSequence)
    (Nat.le_refl _) (fun bound moved => Nat.le_trans bound (stepDoesNotRewindAttemptSequence moved)) between
  cases first
  cases second
  exact ⟨_, _, rfl, rfl, Nat.lt_of_succ_le advanced⟩

theorem verificationRequiresDeliveredReceipt (step : Step s (.verifyReceipt receipt) next) :
    s.receiptStatus = .received receipt := by
  cases step with
  | verifyReceipt _ delivered _ _ => exact delivered

theorem completionRequiresMatchingDurableInstall (step : Step s (.complete receipt) next) :
    s.job = .pending receipt.request (some receipt) := by
  cases step with
  | complete _ installed => exact installed

theorem receiptForOtherInstallCannotVerify
    (installed : s.job = .pending request (some actual)) (different : receipt ≠ actual) :
    ¬ Step s (.verifyReceipt receipt) next := by
  intro verified
  cases verified with
  | verifyReceipt _ _ claimed _ =>
    exact different (Option.some.inj (Job.pending.inj (claimed.symm.trans installed)).2)

def State.withoutVerificationOf (s : State) (receipt : Receipt) : Prop :=
  s.receiptStatus ≠ .verified receipt ∧ s.completionProposed ≠ some receipt

def WithoutVerification (receipt : Receipt) (s : State) (event : Event) (next : State) : Prop :=
  Step s event next ∧ event ≠ .verifyReceipt receipt

theorem skipVerificationKeepsCompletionBlocked
    (initial : s.withoutVerificationOf receipt)
    (step : WithoutVerification receipt s event next) :
    next.withoutVerificationOf receipt := by
  obtain ⟨moved, noVerification⟩ := step
  cases moved <;> simp_all [State.withoutVerificationOf]

theorem cannotCompleteWithoutReceiptVerification
    (initial : s.withoutVerificationOf receipt)
    (run : Reachable (WithoutVerification receipt) s final) :
    ¬ Step final (.complete receipt) next := by
  have blocked := reachableInvariant (fun state => state.withoutVerificationOf receipt)
    initial skipVerificationKeepsCompletionBlocked run
  intro finished
  cases finished with
  | complete proposed _ => exact blocked.2 proposed

theorem leaderChangeCanReplayReceipt (election : Step s (.elect term) elected)
    (installed : s.job = .pending receipt.request (some receipt))
    (eligible : receipt.request.eligible receipt.snapshot) :
    ∃ final, Reachable Step elected final ∧ final.job = .completed receipt := by
  cases election
  exact ⟨_, .tail (.tail (.tail (.tail .refl (.deliverReceipt rfl rfl rfl))
    (.verifyReceipt rfl rfl installed eligible)) (.proposeCompletion rfl rfl installed))
    (.complete rfl installed), rfl⟩

theorem obsoleteParticipationCannotComplete (pending : s.pending = some request)
    (different : receipt.request.participation ≠ request.participation)
    (step : Step s (.complete receipt) next) : False := by
  have installed := completionRequiresMatchingDurableInstall step
  have same : receipt.request = request := by simpa [State.pending, installed] using pending
  exact different (congrArg Request.participation same)

end Learner
end MVCCMigrationSafety
