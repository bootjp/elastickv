import Std

/-!
# Local Raft owner snapshot (#1535)

Logical protocol for the optional raftengine.OwnerSnapshotCapturer method
`CaptureOwnerSnapshot() (Snapshot, error)`, with KV wrapping the store-owned
handle on the synchronous, file-backed owner. Public Snapshot, BackedTSO, async
apply, received-snapshot durability and the wire format are outside this system.

Assumptions to discharge in Go: the serialized owner pins an immutable Pebble
view and table format between entries together with the KV header, cutover and
ConfState for the owner's Raft index. Manifest.index is that Raft index.
Manifest.metadata is opaque pinned Pebble metadata: a no-op or configuration
entry can advance the former without changing the latter. Capturing a value
below denotes taking that handle, not enumerating
or copying a DB. The worker reads the immutable view. The engine retains the
unique request identity across dequeue. Tickets and the monotone serial are
logical names (e.g. pointer identity plus a retired bit in Go). Presenting
an obsolete request to the worker is allowed. Mutex acquisition, single ownership,
stop admission and worker join linearize at the transitions below.

On disk, the addressed file is protected against external replacement/deletion,
rename is atomic, successful syncs are truthful, and recovery validates the
complete file/token pair. Cut equality models a matching payload and metadata,
not collision resistance of CRC32C. A file's Cut is a logical provenance label:
ConfState goes into Raft metadata and the token identifies the indexed CRC'd
file. This representation adds no fields to the file or token.
Raft recovery selects a whole old or new
SaveSnap record. The WAL suffix above the release floor is retained. The map
tracks recovery-relevant complete files, not temp names or orphan cleanup.
Disk.raft is the local publication record; receivedIndex abstracts the external
restore path's index check. Disk.applied is a lower bound established by the
local snapshot bump; it is independent of metadata inside an older pin.
An error after an ambiguous SaveSnap can keep either record. Recovery observes
a process crash at any boundary; it does not resume the old worker.

As in RaftWALMetadata, one data batch installs rows and metadata atomically,
and successful sync precedes ACK. Here successful apply+sync is one foreground
transition; the earlier visibility and ambiguous batch-sync cases belong to
that model. syncWAL advances the durable extent of the fixed committed Raft
log independently of FSM sync and ACK. It counts durable entry bytes, not a
separately fsynced commit-only HardState. It omits unstable/uncommitted tails.
Recovery can read every entry above the
release floor through this extent. An ACK identifies its entry, hence all
operations of its atomic batch. A prefix represents their effects under
deterministic replay, including overwrites and deletes. This is not machine
extraction or a proof of arbitrary Go, OS,
whole distributed transactions, fairness, physical resource release on error,
or performance.

The Write transitions follow writeFSMSnapshotPayload/writeFSMSnapshotFile in
fsm_snapshot_file.go. The dirSync, closePin and bump boundaries follow
persistLocalSnapshot and persistLocalSnapshotPayloadLocked in engine.go.
The save/create/compact/release transitions follow persistCapturedLocalSnapshot
and publishLocalSnapshot in wal_store.go and the subsequent disk-phase purge.
etcd Storage.SaveSnap writes the .snap file then WAL.SaveSnapshot; startup's
loadPersistedSnapshot selects LoadNewestAvailable among ValidSnapshotEntries.
An orphan .snap alone therefore cannot choose the new recovery prefix.
purgeOldWALFiles skips segments whose locks ReleaseLockTo has retained.

For the foreground path, Engine.drainReady calls persistReady before
applyAndDispatchReady. WAL.Save requires sync for new entries. A later
commit-only Ready can refer to entries already on disk. Under the default
synchronous Pebble mode, the indexed batch commits before publishNormalApply
resolves the proposal. These are lower-layer contracts of the local model.
-/
namespace OwnedSnapshot

structure Manifest where
  index : Nat
  metadata : Nat
  header : Nat
  confState : Nat
  cutover : Nat
  tableFormat : Nat
  deriving DecidableEq, Inhabited

structure Cut where
  manifest : Manifest
  rows : List Nat
  deriving DecidableEq, Inhabited

abbrev Cut.index (c : Cut) := c.manifest.index

structure Pin where
  ticket : Nat
  dbGeneration : Nat
  cut : Cut
  deriving DecidableEq

inductive Seal | crc | flushed | synced | closed | renamed
  deriving DecidableEq

inductive Buffer
  | temp
  | manifest (m : Manifest)
  | bytes (stage : Seal) (image : Cut)
  deriving DecidableEq

/-- WriteTo can sample the metadata and rows on opposite sides of a foreground apply. -/
inductive Write (p : Pin) : Buffer → Buffer → Prop
  | metadata : Write p .temp (.manifest p.cut.manifest)
  | rowsCRC : Write p (.manifest m) (.bytes .crc ⟨m, p.cut.rows⟩)
  | flush : Write p (.bytes .crc c) (.bytes .flushed c)
  | syncFile : Write p (.bytes .flushed c) (.bytes .synced c)
  | closeFile : Write p (.bytes .synced c) (.bytes .closed c)
  | rename : Write p (.bytes .closed c) (.bytes .renamed c)

def Buffer.matches (p : Pin) : Buffer → Prop
  | .temp => True
  | .manifest m => m = p.cut.manifest
  | .bytes _ c => c = p.cut

theorem write_preserves_cut (h : Write p b b') (ok : b.matches p) : b'.matches p := by
  cases h <;> simp_all [Buffer.matches]

structure Disk where
  file : Nat → Option Cut
  raft : Cut
  memory : Cut
  applied : Nat
  floor : Nat

def Disk.install (d : Disk) (c : Cut) : Disk :=
  { d with file := fun i => if i = c.index then some c else d.file i }

def Disk.bump (d : Disk) (c : Cut) : Disk := { d with applied := max d.applied c.index }
def Disk.save (d : Disk) (c : Cut) : Disk := { d with raft := c }
def Disk.publish (d : Disk) (c : Cut) : Disk := { d with memory := c }
def Disk.release (d : Disk) (c : Cut) : Disk := { d with floor := c.index }

structure Disk.Safe (d : Disk) : Prop where
  raftFile : d.file d.raft.index = some d.raft
  memoryFile : d.file d.memory.index = some d.memory
  retained : d.floor ≤ d.memory.index
  ordered : d.memory.index ≤ d.raft.index
  synced : d.raft.index ≤ d.applied

section
variable {d : Disk} {c : Cut}

theorem Disk.install_safe (h : d.Safe) (fresh : d.raft.index < c.index) :
    (d.install c).Safe := by
  have older := Nat.lt_of_le_of_lt h.ordered fresh
  exact ⟨by simpa [Disk.install, Nat.ne_of_lt fresh] using h.raftFile,
    by simpa [Disk.install, Nat.ne_of_lt older] using h.memoryFile,
    h.retained, h.ordered, h.synced⟩

theorem Disk.bump_safe (h : d.Safe) : (d.bump c).Safe :=
  { h with synced := Nat.le_trans h.synced (Nat.le_max_left ..) }

theorem Disk.save_safe (h : d.Safe) (fresh : d.raft.index < c.index)
    (file : d.file c.index = some c) (bumped : c.index ≤ d.applied) : (d.save c).Safe :=
  ⟨file, h.memoryFile, h.retained, Nat.le_trans h.ordered (Nat.le_of_lt fresh), bumped⟩

theorem Disk.publish_safe (h : d.Safe) (saved : d.raft = c) : (d.publish c).Safe := by
  subst c
  exact ⟨h.raftFile, h.raftFile, Nat.le_trans h.retained h.ordered, Nat.le_refl _, h.synced⟩

end

inductive Reason | restore | shutdown
  deriving DecidableEq
inductive Place | queued | dequeued
  deriving DecidableEq
inductive Publication | pinClosed | bumped | saving | saved | created | compacted
  deriving DecidableEq
inductive Phase
  | idle
  | pending (place : Place) (p : Pin)
  | worker (p : Pin) (b : Buffer)
  | exported (p : Pin)
  | publishing (p : Pin) (stage : Publication)
  | retired (reason : Reason) (p : Pin)
  | exclusive (reason : Reason)
  | swapped
  | closeError
  | ioError
  | storeClosed
  deriving DecidableEq

inductive Lock | free | worker | restore | shutdown
  deriving DecidableEq

def Phase.lock : Phase → Lock
  | .worker .. | .exported _ | .publishing .. => .worker
  | .retired .restore _ | .exclusive .restore | .swapped => .restore
  | .retired .shutdown _ | .exclusive .shutdown => .shutdown
  | _ => .free

def Phase.foreground : Phase → Bool
  | .idle | .pending .. | .worker .. | .exported _ | .publishing .. => true
  | _ => false

/-- A callback may still hold the dequeued request after retirement. Compare
its identity with the engine slot under snapshotMu before using the handle. -/
def Phase.claimable : Phase → Option Nat
  | .pending .dequeued p => some p.ticket
  | _ => none

structure Tx where
  currentDB : Cut
  pendingAck : Option Nat
  lastAck : Option Nat

structure State where
  disk : Disk
  tx : Tx
  generation : Nat
  serial : Nat
  issued : Nat
  attempts : Nat
  released : Nat
  stopping : Bool
  receivedIndex : Nat
  walEnd : Nat
  acked : List Nat

def State.pin (s : State) : Pin := ⟨s.serial + 1, s.generation, s.tx.currentDB⟩
def State.issue (s : State) : State :=
  { s with issued := s.issued + 1, serial := s.serial + 1 }
def State.invalidate (s : State) : State := { s with serial := s.serial + 1 }
def State.closeOK (s : State) : State :=
  { s with attempts := s.attempts + 1, released := s.released + 1 }
def State.closeFailed (s : State) : State := { s with attempts := s.attempts + 1 }
def State.withDisk (s : State) (d : Disk) : State := { s with disk := d }

inductive Event
  | capture (p : Pin) | dequeue | claim (ticket : Nat) | skipStale (ticket : Nat)
  | write (ticket : Nat) | dirSync (ticket : Nat)
  | closePin | closeError | bump | beginSave | save (ticket : Nat) | create (ticket : Nat)
  | compact | release (ticket : Nat) | abort | saveError
  | stop | retire (reason : Reason) | enter (reason : Reason)
  | swap | restoreOK | restoreError | closeStore | syncWAL (through : Nat)
  | applyBatch (next : Cut) | nonData (next : Cut) | ack (index : Nat)
  deriving DecidableEq

/-- The stop flag is set before join. Entry for shutdown denotes join returning:
an already claimed worker must leave its critical section first. A dequeued but
unclaimed request remains addressable in the pending slot. -/
def mayEnter (s : State) : Reason → Prop
  | .restore => s.stopping = false
  | .shutdown => s.stopping = true

inductive Step : Phase → State → Event → Phase → State → Prop
  | capture (running : s.stopping = false) :
      Step .idle s (.capture s.pin) (.pending .queued s.pin) s.issue
  | dequeue : Step (.pending .queued p) s .dequeue (.pending .dequeued p) s
  | claim (running : s.stopping = false) (fresh : s.disk.memory.index < p.cut.index)
      (received : s.receivedIndex < p.cut.index) :
      Step (.pending .dequeued p) s (.claim p.ticket) (.worker p .temp) s
  | skipStale (available : q.lock = .free) (running : q.foreground = true)
      (obsolete : q.claimable ≠ some ticket) : Step q s (.skipStale ticket) q s
  | write (h : Write p b b') : Step (.worker p b) s (.write p.ticket) (.worker p b') s
  | dirSync : Step (.worker p (.bytes .renamed c)) s (.dirSync p.ticket)
      (.exported p) (s.withDisk (s.disk.install c))
  | closePin : Step (.exported p) s .closePin (.publishing p .pinClosed) s.closeOK
  | bump : Step (.publishing p .pinClosed) s .bump (.publishing p .bumped)
      (s.withDisk (s.disk.bump p.cut))
  | beginSave : Step (.publishing p .bumped) s .beginSave (.publishing p .saving) s
  | save : Step (.publishing p .saving) s (.save p.ticket) (.publishing p .saved)
      (s.withDisk (s.disk.save p.cut))
  | create : Step (.publishing p .saved) s (.create p.ticket) (.publishing p .created)
      (s.withDisk (s.disk.publish p.cut))
  | compact : Step (.publishing p .created) s .compact (.publishing p .compacted) s
  -- Release authorizes the subsequent best-effort WAL purge of this prefix.
  | release : Step (.publishing p .compacted) s (.release p.ticket) .idle
      (s.withDisk (s.disk.release p.cut))
  | stop : Step q s .stop q { s with stopping := true }
  | retire (enter : mayEnter s reason) : Step (.pending place p) s (.retire reason)
      (.retired reason p) s.invalidate
  | enter (allowed : mayEnter s reason) : Step .idle s (.enter reason) (.exclusive reason) s
  | joinAfterIOError (stopped : s.stopping = true) :
      Step .ioError s (.enter .shutdown) (.exclusive .shutdown) s
  | drain : Step (.retired reason p) s .closePin (.exclusive reason) s.closeOK
  | swap (replacement : Cut) : Step (.exclusive .restore) s .swap .swapped
      { s with generation := s.generation + 1,
               tx := { s.tx with currentDB := replacement, pendingAck := none } }
  | restoreOK : Step .swapped s .restoreOK .idle
      { s with receivedIndex := s.tx.currentDB.index }
  -- Permit subsequent work even on this error to test invalidation independently
  -- of any terminal admission fence. Neither failure advances the Raft index.
  | restoreErrorEarly : Step (.exclusive .restore) s .restoreError .idle s
  | restoreErrorLate : Step .swapped s .restoreError .idle s
  | closeStore : Step (.exclusive .shutdown) s .closeStore .storeClosed s
  -- A stale/preparation/stream error still consumes the pin. An unsuccessful
  -- Close records an attempt only and is terminal for resource-sensitive work.
  | discard : Step (.pending place p) s .abort .idle s.closeOK
  | writeError : Step (.worker p b) s .abort .ioError s.closeOK
  | pendingCloseError : Step (.pending place p) s .closeError .closeError s.closeFailed
  | workerCloseError : Step (.worker p b) s .closeError .closeError s.closeFailed
  | exportCloseError : Step (.exported p) s .closeError .closeError s.closeFailed
  | drainCloseError : Step (.retired reason p) s .closeError .closeError s.closeFailed
  | persistError : Step (.publishing p stage) s .abort .ioError s
  | saveErrorOld : Step (.publishing p .saving) s .saveError .ioError s
  | saveErrorNew : Step (.publishing p .saving) s .saveError .ioError
      (s.withDisk (s.disk.save p.cut))
  | syncWAL (through : Nat) (openOwner : q.foreground = true) : Step q s (.syncWAL through) q
      { s with walEnd := max s.walEnd through }
  | applyBatch (openDB : q.foreground = true) (running : s.stopping = false)
      (ready : s.tx.pendingAck = none) (fresh : s.tx.currentDB.index < next.index)
      (persisted : next.index ≤ s.walEnd) :
      Step q s (.applyBatch next) q { s with tx := ⟨next, some next.index, s.tx.lastAck⟩ }
  | nonData (openDB : q.foreground = true) (running : s.stopping = false)
      (ready : s.tx.pendingAck = none) (fresh : s.tx.currentDB.index < next.index)
      (persisted : next.index ≤ s.walEnd) (rows : next.rows = s.tx.currentDB.rows)
      (metadata : next.manifest.metadata = s.tx.currentDB.manifest.metadata) :
      Step q s (.nonData next) q { s with tx := { s.tx with currentDB := next } }
  | ack (openDB : q.foreground = true) (synced : s.tx.pendingAck = some i) :
      Step q s (.ack i) q { s with
        tx := { s.tx with pendingAck := none, lastAck := some i }, acked := i :: s.acked }

def Phase.owed : Phase → Nat
  | .pending .. | .worker .. | .exported _ | .retired .. => 1
  | _ => 0

def Phase.errors : Phase → Nat
  | .closeError => 1
  | _ => 0

def Phase.identity (serial gen : Nat) : Phase → Prop
  | .pending _ p | .worker p _ | .exported p | .publishing p _ =>
    p.ticket = serial ∧ p.dbGeneration = gen
  | .retired _ p => p.ticket < serial ∧ p.dbGeneration = gen
  | _ => True

def Lifetime (q : Phase) (s : State) : Prop :=
  s.issued = s.attempts + q.owed ∧ s.attempts = s.released + q.errors ∧
    q.identity s.serial s.generation

theorem lifetime_step (h : Step q s e q' s') (ok : Lifetime q s) : Lifetime q' s' := by
  cases h <;>
    simp_all [Lifetime, Phase.owed, Phase.errors, Phase.identity, State.issue, State.pin,
      State.invalidate, State.closeOK, State.closeFailed, State.withDisk, Nat.add_assoc]

/-- The pre-SaveSnap candidate must be newer than *both* published indices.
Only a completed candidate needs a durable file; old metadata stays usable
while a temp is being written or a newer final file has no Raft record yet. -/
def Pipeline (q : Phase) (d : Disk) : Prop :=
  match q with
  | .worker p b => d.raft.index < p.cut.index ∧ b.matches p
  | .exported p | .publishing p .pinClosed =>
      d.raft.index < p.cut.index ∧ d.file p.cut.index = some p.cut
  | .publishing p .bumped | .publishing p .saving =>
      d.raft.index < p.cut.index ∧ d.file p.cut.index = some p.cut ∧ p.cut.index ≤ d.applied
  | .publishing p .saved => d.raft = p.cut
  | .publishing p .created | .publishing p .compacted => d.raft = p.cut ∧ d.memory = p.cut
  | .ioError | .closeError | .exclusive .shutdown | .storeClosed => True
  | _ => d.memory = d.raft

theorem pipeline_step (h : Step q s e q' s') (ok : Pipeline q s.disk) :
    Pipeline q' s'.disk := by
  cases h <;> simp_all [Pipeline, State.issue, State.invalidate, State.closeOK,
    State.withDisk, Disk.install, Disk.bump, Disk.save,
    Disk.publish, Disk.release, Buffer.matches, Nat.le_max_right]
  case write w => exact write_preserves_cut w ok.2
  case drain => cases ‹Reason› <;> trivial
  case enter => cases ‹Reason› <;> trivial

theorem disk_step (h : Step q s e q' s') (ok : Pipeline q s.disk) (safe : s.disk.Safe) :
    s'.disk.Safe := by
  cases h <;> first | exact safe | skip
  case dirSync =>
    obtain ⟨fresh, same⟩ := ok
    change _ = _ at same
    exact Disk.install_safe safe (same.symm ▸ fresh)
  case bump => exact Disk.bump_safe safe
  case save => exact Disk.save_safe safe ok.1 ok.2.1 ok.2.2
  case create => exact Disk.publish_safe safe ok
  case release p =>
    exact { safe with retained := by change p.cut.index ≤ s.disk.memory.index; simp [ok.2] }
  case saveErrorNew => exact Disk.save_safe safe ok.1 ok.2.1 ok.2.2

def initial (base : Cut) : State :=
  { disk := ⟨fun i => if i = base.index then some base else none,
      base, base, base.index, base.index⟩
    tx := ⟨base, none, none⟩
    generation := 0, serial := 0, issued := 0, attempts := 0, released := 0
    stopping := false, receivedIndex := base.index, walEnd := base.index, acked := [] }

inductive Reachable : Phase → State → Prop
  | boot (base : Cut) : Reachable .idle (initial base)
  | step : Reachable q s → Step q s e q' s' → Reachable q' s'

structure Invariant (q : Phase) (s : State) : Prop where
  lifetime : Lifetime q s
  pipeline : Pipeline q s.disk
  storage : s.disk.Safe
  ackIndex : ∀ i, s.tx.pendingAck = some i → s.tx.currentDB.index = i

theorem invariant_step (h : Step q s e q' s') (ok : Invariant q s) : Invariant q' s' := by
  refine ⟨lifetime_step h ok.lifetime, pipeline_step h ok.pipeline,
    disk_step h ok.pipeline ok.storage, ?_⟩
  have old := ok.ackIndex
  cases h <;> first | exact old | simp
  case nonData ready _ _ _ _ => simp [ready]

theorem reachable_safe (r : Reachable q s) : Invariant q s := by
  induction r with
  | boot base =>
    refine ⟨by simp [Lifetime, Phase.owed, Phase.errors, Phase.identity, initial],
      rfl, ⟨?_, ?_, ?_, ?_, ?_⟩, ?_⟩ <;> simp [initial]
  | step _ h ih => exact invariant_step h ih

/-- Snoc traces allow induction at the publication boundary. -/
inductive Run : Phase → State → List Event → Phase → State → Prop
  | nil : Run q s [] q s
  | snoc : Run q s es r t → Step r t e q' s' → Run q s (es ++ [e]) q' s'

theorem Run.reachable (run : Run q s es q' s') (start : Reachable q s) : Reachable q' s' := by
  induction run with
  | nil => exact start
  | snoc _ h ih => exact .step ih h

def Phase.job : Phase → Option Pin
  | .pending _ p | .worker p _ | .exported p | .publishing p _ | .retired _ p => some p
  | _ => none

theorem job_origin_step (h : Step q s e q' s') (job : q'.job = some p) :
    e = .capture p ∨ q.job = some p := by
  cases h <;> simp_all [Phase.job]

theorem job_origin (run : Run .idle start es q s) (job : q.job = some p) :
    Event.capture p ∈ es := by
  generalize initialPhase : Phase.idle = first at run
  induction run with
  | nil => simp [← initialPhase, Phase.job] at job
  | snoc _ h ih =>
    rcases job_origin_step h job with new | old
    · simp [new]
    · exact List.mem_append_left _ (ih old)

theorem capture_is_one_cut (h : Step q s (.capture p) q' s') :
    p.cut = s.tx.currentDB ∧ p.dbGeneration = s.generation ∧ s'.disk = s.disk ∧
    s'.tx = s.tx ∧ q' = .pending .queued p := by cases h; exact ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem durable_export_is_original_capture
    (run : Run .idle (initial base) es (.worker p (.bytes .renamed image)) s) :
    image = p.cut ∧ Event.capture p ∈ es := by
  have ok := (reachable_safe (run.reachable (.boot base))).pipeline
  exact ⟨ok.2, job_origin run rfl⟩

theorem batch_during_export (running : s.stopping = false) (ready : s.tx.pendingAck = none)
    (later : s.tx.currentDB.index < next.index) (persisted : next.index ≤ s.walEnd) :
    Step (.worker p b) s (.applyBatch next) (.worker p b)
      { s with tx := ⟨next, some next.index, s.tx.lastAck⟩ } :=
  .applyBatch rfl running ready later persisted

def Event.appliedCut : Event → Option Cut
  | .applyBatch c | .nonData c => some c
  | _ => none

theorem snapshot_preserves_transaction (h : Step q s e q' s')
    (apply : e.appliedCut = none) (ack : ∀ i, e ≠ .ack i) (swap : e ≠ .swap) : s'.tx = s.tx := by
  cases h <;> first | rfl | simp_all [Event.appliedCut]

theorem ack_is_synced_batch (r : Reachable q s) (h : Step q s (.ack i) q' s') :
    s.tx.pendingAck = some s.tx.currentDB.index ∧
    s'.tx.lastAck = some s.tx.currentDB.index ∧ s'.tx.currentDB = s.tx.currentDB := by
  cases h with
  | ack _ synced => simp [(reachable_safe r).ackIndex _ synced, synced]

theorem single_inflight (r : Reachable q s) :
    s.attempts ≤ s.issued ∧ s.issued ≤ s.attempts + 1 := by
  have count := (reachable_safe r).lifetime.1
  cases q <;> simp [Phase.owed] at count <;> omega

/-- Includes the possibly unreleased physical handle after an unsuccessful Close. -/
theorem at_most_one_unreleased_pin (r : Reachable q s) :
    s.released ≤ s.issued ∧ s.issued ≤ s.released + 1 := by
  obtain ⟨issued, attempts, _⟩ := (reachable_safe r).lifetime
  cases q <;> simp [Phase.owed, Phase.errors] at issued attempts <;> omega

theorem export_has_live_db {id : Nat} (r : Reachable q s) (h : Step q s (.write id) q' s') :
    ∃ p b, q = .worker p b ∧ p.ticket = id ∧ p.dbGeneration = s.generation ∧
      q.lock = .worker ∧ q'.lock = .worker := by
  cases h
  exact ⟨_, _, rfl, rfl, (reachable_safe r).lifetime.2.2.2, rfl, rfl⟩

theorem db_swap_requires_exclusion (r : Reachable q s) (h : Step q s .swap q' s') :
    q.lock = .restore ∧ q.owed = 0 ∧ s.issued = s.released ∧ s'.generation = s.generation + 1 := by
  cases h
  have ok := (reachable_safe r).lifetime
  simp [Lifetime, Phase.owed, Phase.errors, Phase.identity] at ok
  exact ⟨rfl, rfl, ok.1.trans ok.2, rfl⟩

theorem store_close_requires_join_and_drain (r : Reachable q s) (h : Step q s .closeStore q' s') :
    q = .exclusive .shutdown ∧ q.owed = 0 ∧ s.issued = s.attempts ∧ s.attempts = s.released := by
  cases h
  have ok := (reachable_safe r).lifetime
  simpa [Lifetime, Phase.owed, Phase.errors, Phase.identity] using ok

theorem worker_excludes_swap_and_store_close (locked : q.lock = .worker) :
    ¬ Step q s .swap q' s' ∧ ¬ Step q s .closeStore q' s' := by
  constructor <;> intro h <;> cases h <;> contradiction

/-- The same successful shutdown sequence drains either channel position. -/
theorem shutdown_drains_pending (s : State) (place : Place) (p : Pin) :
    ∃ final, Run (.pending place p) s [.stop, .retire .shutdown, .closePin, .closeStore]
        .storeClosed final ∧ final.attempts = s.attempts + 1 ∧ final.released = s.released + 1 := by
  exact ⟨_, .snoc (.snoc (.snoc (.snoc .nil .stop) (.retire (reason := .shutdown) rfl))
    .drain) .closeStore, rfl, rfl⟩

theorem stop_persists (h : Step q s e q' s') (stopping : s.stopping = true) :
    s'.stopping = true := by cases h <;> first | rfl | exact stopping

theorem no_new_capture_after_stop (run : Run q s es q' s') (stopping : s.stopping = true) :
    ¬ Step q' s' (.capture p) q'' s'' := by
  have stopped : s'.stopping = true := by
    induction run with
    | nil => exact stopping
    | snoc _ h ih => exact stop_persists h ih
  intro h
  cases h
  simp_all

theorem serial_monotone (h : Step q s e q' s') : s.serial ≤ s'.serial := by
  cases h <;> first | exact Nat.le_refl _ | exact Nat.le_succ _

theorem Run.serial_monotone (run : Run q s es q' s') : s.serial ≤ s'.serial := by
  induction run with
  | nil => exact Nat.le_refl _
  | snoc _ h ih => exact Nat.le_trans ih (OwnedSnapshot.serial_monotone h)

def Event.workerTicket : Event → Option Nat
  | .claim id | .write id | .dirSync id | .save id | .create id | .release id => some id
  | _ => none

theorem worker_ticket_current {id : Nat} (r : Reachable q s) (h : Step q s e q' s')
    (work : e.workerTicket = some id) : id = s.serial := by
  have identity := (reachable_safe r).lifetime.2.2
  cases h <;> simp_all [Event.workerTicket, Phase.identity]

theorem retired_never_exports_or_publishes (r : Reachable (.retired reason p) s)
    (run : Run (.retired reason p) s es q t) (h : Step q t e q' t') :
    e.workerTicket ≠ some p.ticket := by
  intro work
  have stale : p.ticket < s.serial := (reachable_safe r).lifetime.2.2.1
  have now := worker_ticket_current (run.reachable r) h work
  have monotone := run.serial_monotone
  omega

theorem late_dequeue_skips (r : Reachable (.retired reason p) s)
    (run : Run (.retired reason p) s es q t) (free : q.lock = .free)
    (openDB : q.foreground = true) : Step q t (.skipStale p.ticket) q t := by
  apply Step.skipStale free openDB
  have identity := (reachable_safe (run.reachable r)).lifetime.2.2
  have stale : p.ticket < t.serial :=
    Nat.lt_of_lt_of_le (reachable_safe r).lifetime.2.2.1 run.serial_monotone
  cases q <;> simp_all [Phase.claimable]
  case pending place next =>
    cases place <;> simp_all [Phase.identity] <;> omega

/-- The DB may already have been replaced when restore reports its error.
The old token is disabled even though neither snapshot index advanced. -/
theorem failed_restore_invalidates (r : Reachable (.pending place p) s)
    (running : s.stopping = false) (replacement : Cut) :
    ∃ t, Run (.pending place p) s [.retire .restore, .closePin, .swap, .restoreError] .idle t ∧
      t.disk.raft = s.disk.raft ∧ t.receivedIndex = s.receivedIndex ∧
      ∀ {es q u e q' u'}, Run .idle t es q u → Step q u e q' u' → e.workerTicket ≠ some p.ticket := by
  have retire : Step (.pending place p) s (.retire .restore) (.retired .restore p) s.invalidate :=
    .retire running
  have tail := Run.snoc (.snoc (.snoc .nil (Step.drain (s := s.invalidate) (p := p)
    (reason := .restore))) (.swap replacement)) .restoreErrorLate
  refine ⟨_, .snoc (.snoc (.snoc (.snoc .nil retire) .drain) (.swap replacement)) .restoreErrorLate,
    rfl, rfl, ?_⟩
  intro es q u e q' u' later h work
  have stale : p.ticket < s.invalidate.serial := (reachable_safe (.step r retire)).lifetime.2.2.1
  have now := worker_ticket_current (later.reachable (tail.reachable (.step r retire))) h work
  have bound := later.serial_monotone
  change s.invalidate.serial ≤ u.serial at bound
  omega

theorem close_error_fails_closed (r : Reachable .closeError s)
    (run : Run .closeError s es q t) :
    q = .closeError ∧ t.issued = t.attempts ∧ t.attempts = t.released + 1 := by
  have terminal : q = .closeError := by
    generalize eqn : Phase.closeError = start at run
    induction run with
    | nil => rfl
    | snoc _ step ih =>
      subst start
      rw [ih] at step
      cases step <;> trivial
  subst q
  have ok := (reachable_safe (run.reachable r)).lifetime
  simpa [Lifetime, Phase.owed, Phase.errors, Phase.identity] using ok

/-- A retired handle is still owed a Close, but cannot be claimed for reading. -/
def Phase.closeTicket : Phase → Option Nat
  | .pending _ p | .worker p _ | .exported p | .retired _ p => some p.ticket
  | _ => none

def Event.attemptsClose : Event → Bool
  | .closePin | .closeError | .abort => true
  | _ => false

def CloseAttempt (q : Phase) (e : Event) (ticket : Nat) : Prop :=
  q.closeTicket = some ticket ∧ e.attemptsClose = true

def Discharged (ticket : Nat) (q : Phase) (s : State) : Prop :=
  ticket ≤ s.serial ∧ q.closeTicket ≠ some ticket

theorem close_consumes_ticket (r : Reachable q s) (h : Step q s e q' s')
    (closed : CloseAttempt q e ticket) :
    s'.attempts = s.attempts + 1 ∧ Discharged ticket q' s' := by
  have identity := (reachable_safe r).lifetime.2.2
  cases h <;> simp_all [CloseAttempt, Phase.closeTicket, Event.attemptsClose, Discharged,
    Phase.identity, State.closeOK, State.closeFailed]
  all_goals exact closed ▸ Nat.le_of_lt (reachable_safe r).lifetime.2.2.1

theorem discharged_step (h : Step q s e q' s') (old : Discharged ticket q s) :
    Discharged ticket q' s' := by
  obtain ⟨bound, absent⟩ := old
  refine ⟨Nat.le_trans bound (serial_monotone h), ?_⟩
  cases h <;> simp_all [Phase.closeTicket, State.pin] <;> omega

theorem no_second_close_attempt (r : Reachable q s) (h : Step q s e q' s')
    (closed : CloseAttempt q e ticket) (later : Run q' s' es q'' s'') :
    ∀ e', ¬ CloseAttempt q'' e' ticket := by
  have spent := (close_consumes_ticket r h closed).2
  have final : Discharged ticket q'' s'' := by
    induction later with
    | nil => exact spent
    | snoc _ step ih => exact discharged_step step ih
  exact fun _ again => final.2 again.1

theorem obligation_carried_or_attempted (h : Step q s e q' s')
    (held : q.closeTicket = some ticket) : q'.closeTicket = some ticket ∨ CloseAttempt q e ticket := by
  cases h <;> simp_all [Phase.closeTicket, CloseAttempt, Event.attemptsClose]

/-- Locate the consuming step in the trace, including its actual prefix and
suffix. In combination with no_second_close_attempt this gives exactly one
attempt for each outstanding ticket on every shutdown reaching storeClosed. -/
theorem run_carries_or_closes (run : Run q s es q' s') (held : q.closeTicket = some ticket) :
    q'.closeTicket = some ticket ∨
    ∃ pre e post a u b v, es = pre ++ e :: post ∧ Run q s pre a u ∧
      Step a u e b v ∧ CloseAttempt a e ticket ∧ Run b v post q' s' := by
  induction run with
  | nil => exact Or.inl held
  | snoc prior step ih =>
    rcases ih with still | ⟨pre, e, post, a, u, b, v, eqn, left, h, closed, right⟩
    · rcases obligation_carried_or_attempted step still with next | closed
      · exact Or.inl next
      · exact Or.inr ⟨_, _, [], _, _, _, _, rfl, prior, step, closed, .nil⟩
    · exact Or.inr ⟨pre, e, _, a, u, b, v, by simp [eqn], left, h, closed, .snoc right step⟩

theorem shutdown_closes_each_pending_pin (r : Reachable (.pending place p) s)
    (run : Run (.pending place p) s es .storeClosed final) :
    ∃ pre e post a u b v, es = pre ++ e :: post ∧ Run (.pending place p) s pre a u ∧
      Step a u e b v ∧ CloseAttempt a e p.ticket ∧ v.released = u.released + 1 ∧
      Run b v post .storeClosed final := by
  rcases run_carries_or_closes run (ticket := p.ticket) rfl with impossible |
    ⟨pre, e, post, a, u, b, v, eqn, left, step, attempt, right⟩
  · contradiction
  refine ⟨pre, e, post, a, u, b, v, eqn, left, step, attempt, ?_, right⟩
  have success : b ≠ .closeError := by
    rintro rfl
    exact Phase.noConfusion (close_error_fails_closed (.step (left.reachable r) step) right).1
  cases step <;> first | rfl | simp_all [CloseAttempt, Event.attemptsClose, Phase.closeTicket]

theorem publication_requires_durable_pair {id : Nat} (r : Reachable q s) (h : Step q s (.create id) q' s') :
    s'.disk.memory = s.disk.raft ∧ s.disk.file s'.disk.memory.index = some s'.disk.memory ∧
      s'.disk.memory.index ≤ s.disk.applied := by
  cases h
  have same := (reachable_safe r).pipeline
  have safe := (reachable_safe r).storage
  exact ⟨same.symm, same ▸ safe.raftFile, same ▸ safe.synced⟩

theorem reclaim_requires_publication {id : Nat} (r : Reachable q s) (h : Step q s (.release id) q' s') :
    s'.disk.floor = s.disk.memory.index ∧ s.disk.memory = s.disk.raft ∧
      s.disk.file s'.disk.floor = some s.disk.raft := by
  cases h
  obtain ⟨saved, created⟩ := (reachable_safe r).pipeline
  have safe := (reachable_safe r).storage
  exact ⟨congrArg Cut.index created.symm, created.trans saved.symm,
    by simpa [State.withDisk, Disk.release, ← saved] using safe.raftFile⟩

/-- A crash can observe the old record anywhere, or the complete new record
while SaveSnap is in progress. The recovered WAL suffix starts above floor. -/
inductive Recover : Phase → State → Cut → Prop
  | recorded : Recover q s s.disk.raft
  | duringSave : Recover (.publishing p .saving) s p.cut

theorem crash_requires_complete_file_and_wal (r : Reachable q s) (crash : Recover q s c) :
    s.disk.file c.index = some c ∧ s.disk.floor ≤ c.index ∧ c.index ≤ s.disk.applied := by
  have safe := (reachable_safe r).storage
  have retained := Nat.le_trans safe.retained safe.ordered
  cases crash with
  | recorded => exact ⟨safe.raftFile, retained, safe.synced⟩
  | duringSave =>
    obtain ⟨fresh, file, bumped⟩ := (reachable_safe r).pipeline
    exact ⟨file, Nat.le_trans retained (Nat.le_of_lt fresh), bumped⟩

theorem crash_during_export_uses_old (h : Recover (.worker p b) s c) :
    c = s.disk.raft := by cases h; rfl

theorem crash_outside_save_uses_recorded (h : Recover q s c)
    (outside : ∀ p, q ≠ .publishing p .saving) : c = s.disk.raft := by
  cases h with
  | recorded => rfl
  | duringSave => exact False.elim (outside _ rfl)

theorem crash_during_save_choices :
    Recover (.publishing p .saving) s c ↔ c = s.disk.raft ∨ c = p.cut := by
  constructor
  · intro h
    cases h <;> simp
  · rintro (rfl | rfl)
    · exact .recorded
    · exact .duringSave

/-- WAL persistence is independent of ACK. Only a successfully applied batch
creates a pending receipt, and only its ACK extends the history. -/
structure WALBounds (s : State) : Prop where
  pending : ∀ i, s.tx.pendingAck = some i → i ≤ s.walEnd
  history : ∀ i ∈ s.acked, i ≤ s.walEnd

theorem wal_bounds_step (h : Step q s e q' s') (ok : WALBounds s) : WALBounds s' := by
  cases h <;> first | exact ⟨ok.pending, ok.history⟩ | skip
  case syncWAL =>
    exact ⟨fun i hi => Nat.le_trans (ok.pending i hi) (Nat.le_max_left ..),
      fun i hi => Nat.le_trans (ok.history i hi) (Nat.le_max_left ..)⟩
  case applyBatch persisted => exact ⟨by simpa using persisted, ok.history⟩
  case swap => exact ⟨by simp, ok.history⟩
  case ack synced =>
    refine ⟨by simp, ?_⟩
    intro i hi
    rcases List.mem_cons.mp hi with rfl | old
    · exact ok.pending _ synced
    · exact ok.history _ old

theorem reachable_wal_bounds (r : Reachable q s) : WALBounds s := by
  induction r with
  | boot base => constructor <;> simp [initial]
  | step _ h ih => exact wal_bounds_step h ih

theorem ack_history_step (h : Step q s e q' s') :
    i ∈ s'.acked ↔ i ∈ s.acked ∨ e = .ack i := by
  cases h <;> simp [State.issue, State.closeOK, State.closeFailed, State.invalidate,
    State.withDisk, or_comm, eq_comm]

theorem Run.ack_history (run : Run q s es q' s') :
    i ∈ s'.acked ↔ i ∈ s.acked ∨ Event.ack i ∈ es := by
  induction run with
  | nil => simp
  | snoc _ h ih => rw [ack_history_step h, ih]; simp [or_assoc, eq_comm]

/-- The foreground supplies the logical meaning of a cut. No worker, file,
ACK or recovery property is a premise of a foreground or publication step. -/
def LocalEvent (valid : Cut → Prop) (e : Event) : Prop :=
  e ≠ .swap ∧ ∀ c, e.appliedCut = some c → valid c

structure PrefixState (valid : Cut → Prop) (q : Phase) (s : State) : Prop where
  current : valid s.tx.currentDB
  recorded : valid s.disk.raft
  job : ∀ p, q.job = some p → valid p.cut

theorem prefix_state_step (h : Step q s e q' s') (event : LocalEvent valid e)
    (ok : PrefixState valid q s) : PrefixState valid q' s' := by
  refine ⟨?_, ?_, ?_⟩
  · cases h <;> first | exact ok.current | exact event.2 _ rfl | exact (event.1 rfl).elim
  · cases h <;> first | exact ok.recorded | exact ok.job _ rfl
  · intro p job
    rcases job_origin_step h job with rfl | old
    · rw [(capture_is_one_cut h).1]
      exact ok.current
    · exact ok.job _ old

theorem Run.prefix_state (run : Run q s es q' s') (start : PrefixState valid q s)
    (events : ∀ e ∈ es, LocalEvent valid e) : PrefixState valid q' s' := by
  induction run with
  | nil => exact start
  | snoc _ h ih =>
    exact prefix_state_step h (events _ (by simp))
      (ih (fun e he => events e (List.mem_append_left _ he)))

/-- Every entry after the recovered snapshot up to this ACK is still on disk.
The range matters: the ACK's own entry alone need not suffice for replay. -/
def AckCovered (s : State) (c : Cut) (i : Nat) : Prop :=
  i ≤ c.index ∨ (c.index < i ∧
    ∀ j, c.index < j → j ≤ i → s.disk.floor < j ∧ j ≤ s.walEnd)

/-- D, for every crash boundary of a finite local trace. The selected file
is an actual replay prefix. Each successful batch is in that prefix or the
entire suffix needed to replay through its index is retained and durable.
Recover includes both choices during SaveSnap and Step includes both error
outcomes. The proof does not require a subsequent successful publication.
`decode` projects the logical FSM state; `replay i` is deterministic replay
of the fixed committed history through i. Physical file layouts or DB metadata
need not themselves be deterministic functions of i. -/
theorem local_crash_covers_all_acks (decode : Cut → α) (replay : Nat → α)
    (run : Run .idle (initial base) es q s) (boot : decode base = replay base.index)
    (events : ∀ e ∈ es, LocalEvent (fun x => decode x = replay x.index) e)
    (crash : Recover q s c) :
    s.disk.file c.index = some c ∧ decode c = replay c.index ∧
      ∀ i, Event.ack i ∈ es → AckCovered s c i := by
  have r := run.reachable (.boot base)
  obtain ⟨file, floor, _⟩ := crash_requires_complete_file_and_wal r crash
  have prefixes := run.prefix_state ⟨boot, boot, by simp [Phase.job]⟩ events
  refine ⟨file, ?_, ?_⟩
  · cases crash <;> first | exact prefixes.recorded | exact prefixes.job _ rfl
  · intro i hi
    have member := run.ack_history.mpr (Or.inr hi)
    by_cases before : i ≤ c.index
    · exact Or.inl before
    · exact Or.inr ⟨Nat.lt_of_not_ge before, fun _ lower upper =>
        ⟨Nat.lt_of_le_of_lt floor lower, Nat.le_trans upper ((reachable_wal_bounds r).history i member)⟩⟩

/-- A successful trace reads rows after another batch has changed the live DB.
Start with a complete snapshot at 0, then apply 1, capture, and apply 2 between
the metadata and row reads. Check the actual file, ACK and release floor. -/
private def sample (i : Nat) : Cut :=
  ⟨⟨i, i, i + 20, i + 30, i + 40, i + 50⟩, [i, i + 1]⟩

/-- A configuration entry can be captured at index 2 with the rows and
Pebble metadata from index 1. Only the first entry has a data receipt. -/
theorem capture_after_non_data :
    ∃ es p s, Run .idle (initial (sample 0)) es (.pending .queued p) s ∧
      p.cut.index = 2 ∧ p.cut.manifest.metadata = 1 ∧
      p.cut.rows = (sample 1).rows ∧ s.acked = [1] := by
  let config := { sample 1 with manifest := { (sample 1).manifest with index := 2, confState := 32 } }
  have wal := (Run.nil (q := .idle) (s := initial (sample 0))).snoc (.syncWAL 2 rfl)
  have batch := wal.snoc (.applyBatch (next := sample 1) rfl rfl rfl (by decide) (by decide))
  have ack := batch.snoc (.ack rfl rfl)
  have next := ack.snoc (.nonData (next := config) rfl rfl rfl (by decide) (by decide) rfl rfl)
  exact ⟨_, _, _, next.snoc (.capture rfl), rfl, rfl, rfl, rfl⟩

theorem overlapping_export_completes :
    ∃ es t, Run .idle (initial (sample 0)) es .idle t ∧
      t.tx.currentDB = sample 2 ∧ t.tx.lastAck = some 2 ∧
      t.disk.file 1 = some (sample 1) ∧ t.disk.raft = sample 1 ∧
      t.disk.memory = sample 1 ∧ t.disk.floor = 1 ∧ t.attempts = 1 ∧ t.released = 1 := by
  have start := Run.nil (q := .idle) (s := initial (sample 0))
  have wal := start.snoc (.syncWAL 2 rfl)
  have a := wal.snoc (Step.applyBatch (next := sample 1) rfl rfl rfl (by decide) (by decide))
  have b := a.snoc (Step.ack rfl rfl)
  have c := (b.snoc (.capture rfl)).snoc .dequeue
  have w := c.snoc (.claim rfl (by decide) (by decide))
  have m := w.snoc (.write .metadata)
  have f := m.snoc (.applyBatch (next := sample 2) rfl rfl rfl (by decide) (by decide))
  have rows := (f.snoc (.ack rfl rfl)).snoc (.write .rowsCRC)
  have fs := ((rows.snoc (.write .flush)).snoc (.write .syncFile)).snoc (.write .closeFile)
  have file := (fs.snoc (.write .rename)).snoc .dirSync
  have record := (((file.snoc .closePin).snoc .bump).snoc .beginSave).snoc .save
  exact ⟨_, _, ((record.snoc .create).snoc .compact).snoc .release,
    rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

namespace NegativeControls

/-- Mutate only the release order: after a real WAL sync, apply and ACK,
reclaim through 1 while the recoverable record still selects 0. -/
theorem premature_release_loses_ack :
    ∃ es s, Run .idle (initial (sample 0)) es .idle s ∧ 1 ∈ s.acked ∧
      let broken := s.withDisk (s.disk.release (sample 1))
      Recover .idle broken (sample 0) ∧ ¬ AckCovered broken (sample 0) 1 := by
  have wal := (Run.nil (q := .idle) (s := initial (sample 0))).snoc (.syncWAL 1 rfl)
  have batch := wal.snoc (.applyBatch (next := sample 1) rfl rfl rfl (by decide) (by decide))
  refine ⟨_, _, batch.snoc (.ack rfl rfl), by decide, .recorded, ?_⟩
  rintro (before | ⟨_, suffix⟩)
  · exact (by decide : ¬ 1 ≤ (sample 0).index) before
  · exact Nat.lt_irrefl 1 (suffix 1 (by decide) (by decide)).1

/-- Old design: dequeue removes the only discoverable reference. Failed
restore can replace the DB and retain the prior MemoryStorage index. -/
structure Legacy where
  queued : Option Pin
  dequeued : Option Pin
  generation : Nat
  raftIndex : Nat
  storeClosed : Bool
  closeAttempts : Nat

def dequeue (s : Legacy) : Legacy := { s with queued := none, dequeued := s.queued }
def failAfterSwap (s : Legacy) : Legacy := { s with generation := s.generation + 1 }
def indexOnly (s : Legacy) (p : Pin) : Bool := decide (s.raftIndex < p.cut.index)
def stopWithoutDrain (s : Legacy) : Legacy := { s with storeClosed := true }

private def pin : Pin := ⟨1, 0, sample 1⟩
private def buffered : Legacy := ⟨some pin, none, 0, 0, false, 0⟩

theorem index_only_accepts_closed_generation :
    let t := failAfterSwap (dequeue buffered)
    t.queued = none ∧ t.dequeued = some pin ∧ t.raftIndex = buffered.raftIndex ∧
      indexOnly t pin = true ∧ pin.dbGeneration ≠ t.generation := by decide

theorem stop_without_drain_leaks :
    let t := stopWithoutDrain buffered
    t.storeClosed = true ∧ t.queued = some pin ∧ t.closeAttempts = 0 := by decide

theorem live_rows_mix_two_cuts :
    let mixed : Cut := ⟨(sample 1).manifest, (sample 2).rows⟩
    mixed ≠ sample 1 ∧ mixed ≠ sample 2 := by decide

end NegativeControls

namespace Scratch

/-! Refinement for the SST branch of ownedPebbleSnapshot.WriteTo, under the
file-backed synchronous Raft owner. The scratch directory is fresh and private
to this worker. Each successful Finish flushes and closes the writable. Until
power loss the two opens of that closed file see its complete bytes. These are
Go/filesystem contracts. In particular, writeFileTo checks length only.

`files` lists the bytes inspected for each manifest entry in rotation order.
We retain the whole hash input as a proof witness. The Go manifest stores a
digest and size. `decodeRows` specifies the logical rows of an ordered SST
bundle at the captured format. Successful completion of the pinned iteration
must supply all of those rows, including for a zero-file export. -/
abbrev Bytes := List UInt8
abbrev Files := List Bytes
/-- Decode a complete bundle using only its table format and bytes. -/
abbrev Decoder := Nat → Files → Option (List Nat)

inductive ScratchFiles
  | absent
  | building (files : Files)
  | writing (files : Files) (pending : Bytes)
  | closed (files : Files) (bytes : Bytes)
  | copying (inspected copied remaining : Files)
  | buildError
  | streamError
  | spent (files : Files)

/-- Local steps hold the worker pin. There is one writable at a time. Closing
freezes its contents, inspection appends its bytes, and the streaming reader
consumes these immutable files in manifest order. There is no physical scratch
Sync premise. A finite prefix may stop before any successful return. -/
inductive Work (decodeRows : Decoder) (p : Pin) : ScratchFiles → ScratchFiles → Prop
  | beginBuild : Work decodeRows p .absent (.building [])
  | create : Work decodeRows p (.building fs) (.writing fs [])
  | write (chunk : Bytes) : Work decodeRows p (.writing fs buf) (.writing fs (buf ++ chunk))
  | finish : Work decodeRows p (.writing fs buf) (.closed fs buf)
  | inspect : Work decodeRows p (.closed fs buf) (.building (fs ++ [buf]))
  | beginCopy (complete : decodeRows p.cut.manifest.tableFormat fs = some p.cut.rows) :
      Work decodeRows p (.building fs) (.copying fs [] fs)
  | read : Work decodeRows p (.copying fs copied (bytes :: rest))
      (.copying fs (copied ++ [bytes]) rest)
  | createError : Work decodeRows p (.building fs) .buildError
  | writableError : Work decodeRows p (.writing fs buf) .buildError
  | inspectError : Work decodeRows p (.closed fs buf) .buildError
  | copyError : Work decodeRows p (.copying fs copied rest) .streamError

def ScratchFiles.Coherent (decodeRows : Decoder) (p : Pin) : ScratchFiles → Prop
  | .copying fs copied rest =>
      fs = copied ++ rest ∧ decodeRows p.cut.manifest.tableFormat fs = some p.cut.rows
  | _ => True

theorem Work.coherent (h : Work dec p x y) (prior : x.Coherent dec p) : y.Coherent dec p := by
  cases h <;> simp_all [ScratchFiles.Coherent, List.append_assoc]
  case read => exact prior.1 ▸ prior.2

structure Machine where
  phase : Phase
  state : State
  scratch : ScratchFiles

def Machine.Coherent (m : Machine) (dec : Decoder) : Prop :=
  match m.phase with
  | .worker p _ => m.scratch.Coherent dec p
  | _ => True

/-- All non-write protocol transitions retain their original guards. A
foreground transition can run between any two reads. Leaving a phase drops
the worker's scratch reference, including on abort with a leftover orphan. -/
inductive Move (dec : Decoder) : Machine → Option Event → Machine → Prop
  | protocol (h : Step q s e q' s') (other : ∀ id, e ≠ .write id) :
      Move dec ⟨q, s, x⟩ (some e) ⟨q', s', if q = q' then x else .absent⟩
  | metadata : Move dec ⟨.worker p .temp, s, .absent⟩ (some (.write p.ticket))
      ⟨.worker p (.manifest p.cut.manifest), s, .absent⟩
  | work (h : Work dec p x y) : Move dec ⟨.worker p (.manifest p.cut.manifest), s, x⟩ none
      ⟨.worker p (.manifest p.cut.manifest), s, y⟩
  | serialize (payload : dec p.cut.manifest.tableFormat copied = some rows) :
      Move dec ⟨.worker p (.manifest p.cut.manifest), s, .copying fs copied []⟩
        (some (.write p.ticket))
        ⟨.worker p (.bytes .crc ⟨p.cut.manifest, rows⟩), s, .spent fs⟩
  -- Before bundle.WriteTo, a build error permits the existing same-pin native
  -- payload under the captured header. A partial stream has no such edge.
  | nativeFallback : Move dec ⟨.worker p (.manifest p.cut.manifest), s, .buildError⟩
      (some (.write p.ticket)) ⟨.worker p (.bytes .crc p.cut), s, .absent⟩
  | remove : Move dec ⟨.worker p (.bytes .crc c), s, .spent fs⟩ none
      ⟨.worker p (.bytes .crc c), s, .absent⟩
  -- Only the four outer-file steps start at a Buffer.bytes. Cleanup is
  -- best effort and cannot prevent or authorize the outer durability steps.
  | outer (h : Write p (.bytes stage c) b) :
      Move dec ⟨.worker p (.bytes stage c), s, x⟩ (some (.write p.ticket)) ⟨.worker p b, s, .absent⟩

private theorem absent_coherent (q : Phase) : (Machine.mk q s .absent).Coherent dec := by
  cases q <;> trivial

theorem Move.coherent (h : Move dec m e n) (prior : m.Coherent dec) : n.Coherent dec := by
  cases h with
  | protocol =>
    split
    · subst_vars
      exact prior
    · exact absent_coherent _
  | work h => exact h.coherent prior
  | metadata | serialize | nativeFallback | remove | outer => trivial

/-- At the serialization boundary the independently accumulated read inputs
are identical and the emitted rows are the captured rows. Digest collisions
and equal lengths are immaterial to this argument. -/
theorem complete_copy {dec : Decoder} (ok : (ScratchFiles.copying fs copied []).Coherent dec p)
    (payload : dec p.cut.manifest.tableFormat copied = some rows) : fs = copied ∧ rows = p.cut.rows := by
  obtain ⟨same, complete⟩ := ok
  simp only [List.append_nil] at same
  exact ⟨same, Option.some.inj (payload.symm.trans (same ▸ complete))⟩

theorem Move.project (h : Move dec m e n) (ok : m.Coherent dec) :
    match e with
    | none => m.phase = n.phase ∧ m.state = n.state
    | some event => Step m.phase m.state event n.phase n.state := by
  cases h with
  | work | remove => exact ⟨rfl, rfl⟩
  | protocol step _ => exact step
  | metadata => exact .write .metadata
  | serialize payload =>
    obtain ⟨_, rfl⟩ := complete_copy ok payload
    exact .write .rowsCRC
  | nativeFallback => exact .write .rowsCRC
  | outer h => exact .write h

theorem local_observations (h : Move dec m none n) (c : Cut) (i : Nat) :
    n.state.disk = m.state.disk ∧ (Recover n.phase n.state c ↔ Recover m.phase m.state c) ∧
    (AckCovered n.state c i ↔ AckCovered m.state c i) := by
  cases h <;> exact ⟨rfl, Iff.rfl, Iff.rfl⟩

/-- A finite concrete execution logs only its observable events. Local steps
are still present in the derivation, including failed and incomplete builds. -/
inductive Trace (dec : Decoder) : Machine → List Event → Machine → Prop
  | nil : Trace dec m [] m
  | snoc : Trace dec m es n → Move dec n e t → Trace dec m (es ++ e.toList) t

theorem Trace.refines (h : Trace dec m es n) (start : m.Coherent dec) :
    Run m.phase m.state es n.phase n.state ∧ n.Coherent dec := by
  induction h with
  | nil => exact ⟨.nil, start⟩
  | snoc earlier move ih =>
    obtain ⟨run, ok⟩ := ih
    refine ⟨?_, move.coherent ok⟩
    have proj := move.project ok
    cases ‹Option Event› with
    | none => simpa [← proj.1, ← proj.2] using run
    | some event => exact run.snoc proj

/-- Rotation witness: hash each finished SST before creating the next. Both
files are later copied into one payload. At removal the outer flush and both
durability barriers are still outstanding. -/
theorem two_file_export (p : Pin) (s : State) (first second : Bytes)
    (complete : dec p.cut.manifest.tableFormat [first, second] = some p.cut.rows) :
    Trace dec ⟨.worker p .temp, s, .absent⟩ [.write p.ticket, .write p.ticket]
      ⟨.worker p (.bytes .crc p.cut), s, .absent⟩ := by
  have start := Trace.nil (dec := dec) (m := ⟨.worker p .temp, s, .absent⟩)
  have build := (start.snoc .metadata).snoc (.work .beginBuild)
  have a := (build.snoc (.work .create)).snoc (.work (.write first))
  have inspected := (a.snoc (.work .finish)).snoc (.work .inspect)
  have b := (inspected.snoc (.work .create)).snoc (.work (.write second))
  have bundle := (b.snoc (.work .finish)).snoc (.work .inspect)
  have stream := bundle.snoc (.work (.beginCopy complete))
  have copied := (stream.snoc (.work .read)).snoc (.work .read)
  exact (copied.snoc (.serialize complete)).snoc .remove

/-- After a partial bundle write fails, neither the SST success edge nor the
native fallback is available. The protocol can still record the pin close or
close failure, or crash at this prefix. -/
theorem stream_error_blocks_write (ticket : Nat) :
    ¬ Move dec ⟨.worker p (.manifest p.cut.manifest), s, .streamError⟩ (some (.write ticket)) n := by
  intro move
  cases move with
  | protocol _ other => exact other ticket rfl

/-- Power loss discards every scratch byte. This is a crash observation only:
the old worker never resumes. Retain the crash site for Recover.duringSave. -/
def powerLoss (m : Machine) : Machine := { m with scratch := .absent }

theorem powerLoss_observations (m : Machine) (c : Cut) (i : Nat) :
    (powerLoss m).scratch = .absent ∧ (powerLoss m).state.disk = m.state.disk ∧
    (Recover (powerLoss m).phase (powerLoss m).state c ↔ Recover m.phase m.state c) ∧
    (AckCovered (powerLoss m).state c i ↔ AckCovered m.state c i) :=
  ⟨rfl, rfl, Iff.rfl, Iff.rfl⟩

theorem scratch_crash_covers_all_acks (decode : Cut → α) (replay : Nat → α)
    (h : Trace dec ⟨.idle, initial base, .absent⟩ es m)
    (boot : decode base = replay base.index)
    (localOnly : ∀ e ∈ es, e ≠ .swap)
    (foreground : ∀ e ∈ es, ∀ c, e.appliedCut = some c → decode c = replay c.index)
    (crash : Recover (powerLoss m).phase (powerLoss m).state c) :
    m.state.disk.file c.index = some c ∧ decode c = replay c.index ∧
      ∀ i, Event.ack i ∈ es → AckCovered m.state c i :=
  local_crash_covers_all_acks decode replay (h.refines trivial).1 boot
    (fun e he => ⟨localOnly e he, foreground e he⟩) crash

#print axioms scratch_crash_covers_all_acks

end Scratch

#print axioms reachable_safe
#print axioms local_crash_covers_all_acks
#print axioms NegativeControls.premature_release_loses_ack

end OwnedSnapshot
