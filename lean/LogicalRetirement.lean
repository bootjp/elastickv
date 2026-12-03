import Std

/-! Safety obligations for the proposed retirement protocol, not a proof of
the current physical-only Go cleanup. Physical histories may differ. -/
namespace LogicalRetirement

structure Row where
  version : Nat
  value : Nat
  deriving DecidableEq, Repr

def visibleRows (ceiling : Nat) (rows : List Row) : List Row :=
  rows.filter (fun row => ceiling < row.version)

def visible (ceiling : Nat) (rows : List Row) : Option Row :=
  (visibleRows ceiling rows).head?

def reclaim (rows selected : List Row) : List Row :=
  rows.filter (fun row => row ∉ selected)

-- Physical collection can remove any subset of retired rows. In particular,
-- two replicas need not select the same rows or have the same deletion count.
theorem reclaim_preserves_visible_rows (rows selected : List Row) (ceiling : Nat)
    (retired : ∀ row ∈ selected, row.version ≤ ceiling) :
    visibleRows ceiling (reclaim rows selected) = visibleRows ceiling rows := by
  induction rows with
  | nil => rfl
  | cons row tail ih =>
    by_cases selectedRow : row ∈ selected
    · have hidden : ¬ ceiling < row.version := Nat.not_lt_of_ge (retired row selectedRow)
      simpa [visibleRows, reclaim, selectedRow, hidden] using ih
    · by_cases live : ceiling < row.version
      · simpa [visibleRows, reclaim, selectedRow, live] using congrArg (List.cons row) ih
      · simpa [visibleRows, reclaim, selectedRow, live] using ih

theorem reclaim_preserves_visible (rows selected : List Row) (ceiling : Nat)
    (retired : ∀ row ∈ selected, row.version ≤ ceiling) :
    visible ceiling (reclaim rows selected) = visible ceiling rows := by
  simp only [visible, reclaim_preserves_visible_rows rows selected ceiling retired]

theorem retired_rows_are_absent (rows : List Row) (ceiling : Nat)
    (bounded : ∀ row ∈ rows, row.version ≤ ceiling) : visibleRows ceiling rows = [] := by
  induction rows with
  | nil => rfl
  | cons row tail ih =>
    have hidden : ¬ ceiling < row.version := Nat.not_lt_of_ge (bounded row (by simp))
    have rest : ∀ r ∈ tail, r.version ≤ ceiling := fun r hr => bounded r (by simp [hr])
    simpa [visibleRows, hidden] using ih rest

-- Replicating the retirement ceiling makes the visible result independent of
-- which older rows local compaction happened to retain before retirement.
theorem retired_replicas_agree (left right : List Row) (ceiling : Nat)
    (leftBound : ∀ row ∈ left, row.version ≤ ceiling)
    (rightBound : ∀ row ∈ right, row.version ≤ ceiling) :
    visible ceiling left = visible ceiling right := by
  simp [visible, retired_rows_are_absent left ceiling leftBound,
        retired_rows_are_absent right ceiling rightBound]

-- The ceiling does not hide a newer generation's write.
theorem newer_write_is_visible (rows : List Row) (ceiling : Nat) (row : Row)
    (fresh : ceiling < row.version) : visible ceiling (row :: rows) = some row := by
  simp [visible, visibleRows, fresh]

private def head : Row := ⟨20, 2⟩
private def old : Row := ⟨10, 1⟩

-- Negative control: deleting the common head alone resurrects a predecessor
-- only on the replica that retained it.
example : ([head, old] : List Row).head? = [head].head? ∧
    (reclaim [head, old] [head]).head? ≠ (reclaim [head] [head]).head? := by decide

-- Logical retirement precedes any physical page. Both replicas already agree
-- while one has reclaimed nothing and the other has reclaimed every row.
example : visible 20 [head, old] = none ∧ visible 20 (reclaim [head] [head]) = none := by
  decide

example : visible 20 (reclaim [⟨30, 3⟩, head, old] [head]) = some ⟨30, 3⟩ := by decide

end LogicalRetirement
