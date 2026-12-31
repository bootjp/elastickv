import Std

/-!
The independent scanner reads all retained segments. The incremental
writer remembers two accumulators plus the active segment's name and
logical end. This refinement holds for arbitrary deterministic folds,
without any assumption that digests are injective.

The input stream describes exactly the logical bytes written at each
offset on a healthy medium. Each segment name has a native sequence and
a starting index. A cut opens a new name with its full encoded preamble.
Preallocation, disk corruption and persistence ordering lie outside this
model. Recompute the initial cache after a change of retained base.
-/
namespace WALSegmentFold

structure Name where
  sequence : Nat
  firstIndex : Nat
  deriving DecidableEq, Repr

abbrev Bytes := List UInt8

structure File where
  name : Name
  bytes : Bytes
  deriving DecidableEq, Repr

structure Image where
  closed : List File
  active : File
  deriving DecidableEq, Repr

inductive Output
  | write (file : Name) (offset : Nat) (data : Bytes)
  | cut (file : Name) (offset : Nat) (next : Name) (preamble : Bytes)
  deriving DecidableEq, Repr

-- Specification of the retained files. The full reader never sees an
-- observer cursor or any intermediate digest.
def writeFile (file : Image) : Output → Option Image
  | .write name pos data =>
    if name = file.active.name ∧ pos = file.active.bytes.length then
      some { file with active := ⟨name, file.active.bytes ++ data⟩ }
    else none
  | .cut name pos next preamble =>
    if name = file.active.name ∧ pos = file.active.bytes.length ∧
        next.sequence = name.sequence + 1 ∧ preamble ≠ [] then
      some ⟨file.closed ++ [file.active], ⟨next, preamble⟩⟩
    else none

structure Folds (A B : Type) where
  start : A
  empty : B
  byte : B → UInt8 → B
  segment : A → Name → Nat → B → A

structure Cursor (A B : Type) where
  prior : A
  name : Name
  offset : Nat
  current : B

variable {A B : Type} (f : Folds A B)

def scanOne (prior : A) (file : File) : A :=
  f.segment prior file.name file.bytes.length (file.bytes.foldl f.byte f.empty)

def readAll (i : Image) : A :=
  (i.closed ++ [i.active]).foldl (scanOne f) f.start

def scanCursor (i : Image) : Cursor A B :=
  ⟨i.closed.foldl (scanOne f) f.start, i.active.name, i.active.bytes.length,
    i.active.bytes.foldl f.byte f.empty⟩

def finish (c : Cursor A B) : A :=
  f.segment c.prior c.name c.offset c.current

-- Only the event and the fixed set of state fields above are available.
def observe (c : Cursor A B) : Output → Option (Cursor A B)
  | .write name pos data =>
    if name = c.name ∧ pos = c.offset then
      some { c with offset := c.offset + data.length, current := data.foldl f.byte c.current }
    else none
  | .cut name pos next preamble =>
    if name = c.name ∧ pos = c.offset ∧
        next.sequence = name.sequence + 1 ∧ preamble ≠ [] then
      some ⟨finish f c, next, preamble.length, preamble.foldl f.byte f.empty⟩
    else none

theorem finalize_full_scan (i : Image) : finish f (scanCursor f i) = readAll f i := by
  simp [scanCursor, finish, readAll, List.foldl_append, scanOne]

theorem observe_matches_scan (i : Image) (event : Output) :
    observe f (scanCursor f i) event = (writeFile i event).map (scanCursor f) := by
  cases event with
  | write name pos data =>
    by_cases same : name = i.active.name
    · subst name
      by_cases offset : pos = i.active.bytes.length <;>
        simp [observe, scanCursor, writeFile, offset, List.foldl_append]
    · simp [observe, scanCursor, writeFile, same]
  | cut name pos next preamble =>
    by_cases ok : name = i.active.name ∧ pos = i.active.bytes.length ∧
      next.sequence = name.sequence + 1 ∧ preamble ≠ []
    · rcases ok with ⟨rfl, rfl, seq, nonempty⟩
      simp [observe, writeFile, scanCursor, seq, nonempty, finish, List.foldl_append, scanOne]
    · simp [observe, scanCursor, writeFile, ok]

def process {S : Type} (step : S → Output → Option S) (s : S) : List Output → Option S
  | [] => some s
  | event :: rest => (step s event).bind (fun next => process step next rest)

theorem cursor_refinement (events : List Output) (i : Image) :
    process (observe f) (scanCursor f i) events =
      (process writeFile i events).map (scanCursor f) := by
  induction events generalizing i with
  | nil => rfl
  | cons event rest ih =>
    simp only [process, observe_matches_scan]
    cases writeFile i event with
    | none => rfl
    | some next => exact ih next

-- Includes rejected writes, arbitrary chunking, repeated cuts and repeated
-- first indices. No segment reads occur in observe or finish.
theorem receipt_matches_full_scan (events : List Output) (i : Image) :
    (process (observe f) (scanCursor f i) events).map (finish f) =
      (process writeFile i events).map (readAll f) := by
  rw [cursor_refinement]
  cases process writeFile i events with
  | none => rfl
  | some image => exact congrArg some (finalize_full_scan f image)

theorem offset_mismatch_rejected {pos : Nat} (c : Cursor A B) (bytes : Bytes)
    (wrong : pos ≠ c.offset) :
    observe f c (.write c.name pos bytes) = none := by
  simp [observe, wrong]

theorem rolled_segment_uses_preamble (c : Cursor A B) (next : Name) (bytes : Bytes)
    (seq : next.sequence = c.name.sequence + 1) (nonempty : bytes ≠ []) :
    observe f c (.cut c.name c.offset next bytes) =
      some ⟨finish f c, next, bytes.length, bytes.foldl f.byte f.empty⟩ := by
  simp [observe, seq, nonempty]

#print axioms receipt_matches_full_scan

end WALSegmentFold
