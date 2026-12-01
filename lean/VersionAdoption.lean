import Std

namespace VersionAdoption

structure Row where
  timestamp : Nat
  value : Nat
  expiry : Nat
  epoch : Nat
  deriving DecidableEq, Repr

def retained (ceiling retiredEpoch : Nat) (row : Row) : Prop :=
  ceiling < row.timestamp ∨ retiredEpoch < row.epoch

instance (ceiling retiredEpoch : Nat) (row : Row) : Decidable (retained ceiling retiredEpoch row) :=
  inferInstanceAs (Decidable (_ ∨ _))

def visible (ceiling retiredEpoch : Nat) (rows : List Row) : List Row :=
  rows.filter (fun row => retained ceiling retiredEpoch row)

def reclaim (rows selected : List Row) : List Row :=
  rows.filter (fun row => row ∉ selected)

theorem old_gc_preserves_returned_rows (rows selected : List Row) (ceiling retiredEpoch : Nat)
    (onlyRetired : ∀ row ∈ selected, row.timestamp ≤ ceiling ∧ row.epoch ≤ retiredEpoch) :
    visible ceiling retiredEpoch (reclaim rows selected) = visible ceiling retiredEpoch rows := by
  induction rows with
  | nil => rfl
  | cons row tail ih =>
    by_cases selectedRow : row ∈ selected
    · have bounds := onlyRetired row selectedRow
      have hidden : ¬ retained ceiling retiredEpoch row := by
        simp only [retained, not_or]
        exact ⟨Nat.not_lt_of_ge bounds.1, Nat.not_lt_of_ge bounds.2⟩
      simpa [visible, reclaim, selectedRow, hidden] using ih
    · by_cases live : retained ceiling retiredEpoch row
      · simpa [visible, reclaim, selectedRow, live] using congrArg (List.cons row) ih
      · simpa [visible, reclaim, selectedRow, live] using ih

def adopt (row : Row) (epoch : Nat) : Row := { row with epoch := epoch }

theorem adoption_preserves_timestamp_and_ttl (row : Row) (epoch : Nat) :
    (adopt row epoch).timestamp = row.timestamp ∧
    (adopt row epoch).value = row.value ∧ (adopt row epoch).expiry = row.expiry := by
  simp [adopt]

theorem authorized_return_is_visible (row : Row) (ceiling retiredEpoch epoch : Nat)
    (newEpoch : retiredEpoch < epoch) : retained ceiling retiredEpoch (adopt row epoch) := by
  exact Or.inr newEpoch

theorem later_retirement_hides_return (row : Row) (ceiling retiredEpoch : Nat)
    (oldTimestamp : row.timestamp ≤ ceiling) (oldEpoch : row.epoch ≤ retiredEpoch) :
    ¬ retained ceiling retiredEpoch row := by
  simp only [retained, not_or]
  exact ⟨Nat.not_lt_of_ge oldTimestamp, Nat.not_lt_of_ge oldEpoch⟩

private def returned : Row := ⟨10, 7, 1000, 3⟩

-- An old timestamp-only collector would physically erase this new generation.
example : visible 20 2 [returned] = [returned] ∧ reclaim [returned] [returned] = [] := by decide

example : visible 20 4 [returned] = [] := by decide

end VersionAdoption
