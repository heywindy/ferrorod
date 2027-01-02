import Joins
/-! Rows that stand divided by some columns: equal values are in the same part. Who needs them divided by these columns and more has that already, so nobody sends them again, and
the groups come in the line of the parts that are there and not in that of new ones. -/
namespace Divided
open Core Order Joins

variable {α κ δ : Type}

/-- Rows that agree in `key` are in the same part. -/
def by_ (key : α → κ) (part : α → Nat) : Prop := ∀ x y, key x = key y → part x = part y

/-- Divided by less is divided by more: rows that agree in all keys agree in some of them. -/
theorem coarser_is_enough (key : α → κ) (more : α → δ) (part : α → Nat) (says : ∀ x y, more x = more y → key x = key y) (h : by_ key part) : by_ more part :=
  fun x y e => h x y (says x y e)

/-- The other way round it is not so: divided by two columns, equal values of the first can lie apart. -/
theorem finer_is_not : ∃ (part : Nat × Nat → Nat), by_ (fun r => r) part ∧ ¬ by_ Prod.fst part :=
  ⟨Prod.snd, fun _ _ e => congrArg Prod.snd e, fun h => absurd (h (0, 0) (0, 1) rfl) (by decide)⟩

/-- An inner join has equal keys on both sides, so what divides by the one divides by the other. -/
theorem either_key {β : Type} (l : α → κ) (r : β → κ) (home : κ → Nat) (pairs : List (α × β)) (met : ∀ p ∈ pairs, l p.1 = r p.2) :
    ∀ p ∈ pairs, home (l p.1) = home (r p.2) := fun p m => by rw [met p m]

/-- Where a row of a side that stays has no match, the key of the other side is NULL wherever the row is: that key divides nothing. -/
theorem outer_key_is_not : ∃ (part : Nat → Nat) (far : Nat → Option Nat), by_ (fun r => r) part ∧ ¬ by_ far part :=
  ⟨id, fun _ => none, fun _ _ e => e, fun h => absurd (h 0 1 rfl) (by decide)⟩

/-- To send rows once more by the same key changes nothing when one task has all of them, but by another key it shows: this is what went wrong. -/
theorem sent_again_same (home : α → Nat) (rows : List α) : sorted home (sorted home rows) = sorted home rows :=
  List.mergeSort_of_pairwise ((sorted_up home rows).imp fun c => by simpa using c)

theorem sent_again_shows : ∃ (home other : Nat → Nat) (rows : List Nat), sorted other (sorted home rows) ≠ sorted home rows :=
  ⟨fun n => n, fun n => 9 - n, [1, 2], by simp [sorted]⟩

/-- Rows of one key that all came from one task stay in line when the rows are sent once more, whichever task is read first. Those of different keys do not (`sent_again_shows`). -/
theorem sent_again_keeps_a_key (mine : α → Bool) (before after : List α) (one : after.filter mine = []) : (before ++ after).filter mine = (after ++ before).filter mine := by
  simp [List.filter_append, one]

end Divided
