import Order
/-! How Spark works out a join, and what that says of the order of its rows and of the partitions in which they lie.

It takes the sides for so many bytes. A side that is small enough is sent to where the other one is. Else both are sent by the key, and then it weighs them again. We know a size
only from below and from above, so a side is known only where every size between the two gives the same one. -/
namespace Joins
open Core Order

variable {α β γ : Type}

/-! Which side is sent. -/

inductive Side | left | right
deriving DecidableEq

/-- Of two that are small enough the smaller one goes, and the right one where they are equal. `none`: neither goes. -/
def sent (bound l r : Nat) : Option Side :=
  if r ≤ bound ∧ (r ≤ l ∨ bound < l) then some .right else if l ≤ bound then some .left else none

/-- What can be said when the left side has between `ll` and `lh` bytes, and the right one between `rl` and `rh`. `none`: nothing. -/
def sure (bound ll lh rl rh : Nat) : Option (Option Side) :=
  if rh ≤ bound ∧ rh ≤ ll then some (some .right)
  else if lh ≤ bound ∧ lh < rl then some (some .left)
  else if bound < ll ∧ bound < rl then some none
  else none

/-- It is right for every size in between. -/
theorem sure_is_right {bound ll lh rl rh l r : Nat} {s : Option Side} (h : sure bound ll lh rl rh = some s) (h1 : ll ≤ l) (h2 : l ≤ lh) (h3 : rl ≤ r) (h4 : r ≤ rh) :
    sent bound l r = s := by
  unfold sure at h; unfold sent
  split at h
  · cases h; rw [ite_eq_left (by omega)]
  · split at h
    · cases h; rw [ite_eq_right (by omega), ite_eq_left (by omega)]
    · split at h
      · cases h; rw [ite_eq_right (by omega), ite_eq_right (by omega)]
      · cases h

/-- And where it says nothing, two of these sizes give different sides: no more can be known. -/
theorem unsure_is_open {bound ll lh rl rh : Nat} (hl : ll ≤ lh) (hr : rl ≤ rh) (h : sure bound ll lh rl rh = none) :
    ∃ l r l' r', ll ≤ l ∧ l ≤ lh ∧ rl ≤ r ∧ r ≤ rh ∧ ll ≤ l' ∧ l' ≤ lh ∧ rl ≤ r' ∧ r' ≤ rh ∧ sent bound l r ≠ sent bound l' r' := by
  unfold sure at h
  split at h
  · cases h
  · rename_i a
    split at h
    · cases h
    · rename_i b
      split at h
      · cases h
      · rename_i c
        refine ⟨ll, rh, lh, rl, by omega, by omega, by omega, by omega, by omega, by omega, by omega, by omega, ?_⟩
        unfold sent
        repeat' split
        all_goals first
          | (simp; done)
          | (exfalso; omega)

/-! The order. -/

/-- The rows of a join where `stay` stays and the other side was sent: they come as those of `stay` do, and the matches of one from the last to the first. -/
def streamed (found : α → List β) (stay : List α) : List (α × β) := stay.flatMap fun a => (found a).reverse.map (a, ·)

/-- A row that finds one match at most takes it, in whatever order these were. -/
theorem one_match (found other : α → List β) (stay : List α) (few : ∀ a ∈ stay, (found a).length ≤ 1) (same : ∀ a ∈ stay, (found a).Perm (other a)) :
    streamed found stay = streamed other stay := by
  unfold streamed
  induction stay with
  | nil => rfl
  | cons a rest ih =>
    have p := same a (by simp)
    have l := few a (by simp)
    have e : found a = other a := by
      cases f : found a with
      | nil => rw [f] at p; exact (List.nil_perm.mp p).symm
      | cons x xs =>
        have : xs = [] := by rw [f] at l; simp at l; exact l
        subst this; rw [f] at p; exact List.singleton_perm.mp p
    simp only [List.flatMap_cons, e]
    rw [ih (fun b m => few b (List.mem_cons_of_mem _ m)) (fun b m => same b (List.mem_cons_of_mem _ m))]

/-- Where both ways give the same rows one after the other, it does not show which one was taken. -/
theorem either_way (left : Bool) (x y : List (α × β)) (h : x = y) : (if left then x else y) = x := by cases left <;> simp [h]

/-- A join where the left side stays has its rows by their place there, and one where the right side stays by their place there. If the pairs rise on both sides, the two are one
list. So it is where both tables have their keys once and in the same order. -/
theorem rises_on_both (left right : γ → Nat) (pairs : List γ) (l : pairs.Pairwise fun a b => left a < left b) (r : pairs.Pairwise fun a b => right a < right b) :
    sorted left pairs = sorted right pairs := by
  have kept (rank : γ → Nat) (h : pairs.Pairwise fun a b => rank a < rank b) : sorted rank pairs = pairs :=
    List.mergeSort_of_pairwise (h.imp fun c => by simpa using Nat.le_of_lt c)
  rw [kept left l, kept right r]

/-! Both sides were sent by the key, one turned out to be small and goes to the other. This one is read by where it was sent from: each of its partitions is one task again, but
its rows stand by where they were to go. -/

def localRead (home : α → Nat) (t : Placed α) : Placed α := t.map (sorted home)

/-- No row leaves its partition. -/
theorem local_stays (home : α → Nat) (t : Placed α) (k : Nat) (h : k < t.length) : ((localRead home t)[k]'(by simpa [localRead] using h)).Perm t[k] := by
  simp only [localRead, List.getElem_map]; exact sorted_perm home _

theorem sorted_same (rank : α → Nat) (c : Nat) (rows : List α) (h : ∀ r ∈ rows, rank r = c) : sorted rank rows = rows := by
  have k := class_kept rank c rows
  rwa [List.filter_eq_self.mpr fun r m => by simpa using h r ((sorted_perm rank rows).mem_iff.mp m), List.filter_eq_self.mpr fun r m => by simpa using h r m] at k

/-- With a single partition to go to nothing moves: so it is with `spark.sql.shuffle.partitions` = 1. -/
theorem local_of_one (home : α → Nat) (c : Nat) (t : Placed α) (h : ∀ p ∈ t, ∀ r ∈ p, home r = c) : localRead home t = t := by
  unfold localRead
  conv => rhs; rw [← List.map_id t]
  exact List.map_congr_left fun p m => by simpa using sorted_same home c p (h p m)

/-! Rows that lie in one partition. Where Spark knows that from the plan nobody sends them. Where they only happen to, as rows that a program handed over, they are sent. -/

def brought (planned : Bool) (home : α → Nat) (read : Nat → Nat) (pieces : Nat) (rows : List α) : Placed α := if planned then [rows] else shuffled home read pieces [rows]

/-- It shows, even if one task reads all parts. -/
theorem planned_shows : ∃ (home : Nat → Nat) (rows : List Nat), brought true home (fun _ => 0) 1 rows ≠ brought false home (fun _ => 0) 1 rows :=
  ⟨fun r => 9 - r, [1, 2], by simp [brought, shuffled, sorted]⟩

/-! LIMIT over an outer join. -/

theorem many_enough (f : α → List β) (rows : List α) (some : ∀ a ∈ rows, f a ≠ []) : rows.length ≤ (rows.flatMap f).length := by
  induction rows with
  | nil => simp
  | cons a rest ih =>
    have := ih fun b m => some b (List.mem_cons_of_mem _ m)
    have : 0 < (f a).length := List.length_pos_iff.mpr (some a (by simp))
    simp only [List.flatMap_cons, List.length_append, List.length_cons]; omega

/-- Every row of the side that stays gives one at least, so that its first `n` rows are enough for the first `n` of the join. -/
theorem fed_enough (f : α → List β) (n : Nat) (rows : List α) (some : ∀ a ∈ rows, f a ≠ []) : ((rows.take n).flatMap f).take n = (rows.flatMap f).take n := by
  by_cases h : rows.length ≤ n
  · rw [List.take_of_length_le h]
  · have e : rows.flatMap f = (rows.take n).flatMap f ++ (rows.drop n).flatMap f := by rw [← List.flatMap_append, List.take_append_drop]
    have l : n ≤ ((rows.take n).flatMap f).length := by
      have := many_enough f (rows.take n) fun a m => some a (List.mem_of_mem_take m)
      rw [List.length_take] at this; omega
    rw [e, List.take_append_of_le_length l]

/-- But when they are sent in between, others come first than without: a LIMIT may not be taken from the rows of the whole join. -/
theorem fed_shows : ∃ (home : Nat → Nat) (rows : List Nat), (sorted home (rows.take 1)).take 1 ≠ (sorted home rows).take 1 :=
  ⟨fun r => 9 - r, [1, 2], by simp [sorted]⟩

/-! An outer join whose rows without a match are all sent away later. `far`: the rows of the other side that a row meets. -/

theorem kept_then_gone (far : α → List β) (keep : α × Option β → Bool) (sends : ∀ a, keep (a, none) = false) (rows : List α) :
    (rows.flatMap fun a => if (far a).isEmpty then [(a, none)] else (far a).map fun b => (a, some b)).filter keep =
      (rows.flatMap fun a => (far a).map fun b => (a, some b)).filter keep := by
  induction rows with
  | nil => rfl
  | cons a rest ih =>
    simp only [List.flatMap_cons, List.filter_append, ih]
    congr 1
    cases h : far a with
    | nil => simp [sends]
    | cons b more => simp

/-- With a condition that such a row meets it is not so. -/
theorem kept_shows : ∃ (far : Nat → List Nat) (keep : Nat × Option Nat → Bool) (rows : List Nat),
    (rows.flatMap fun a => if (far a).isEmpty then [(a, none)] else (far a).map fun b => (a, some b)).filter keep ≠
      (rows.flatMap fun a => (far a).map fun b => (a, some b)).filter keep := ⟨fun _ => [], fun _ => true, [0], by simp⟩

/-! An outer join that nobody needs. Who takes the rows one after the other, and for whom a row that comes once more at once says nothing new (`first`, `last`, `max`, sets), gets the
same of the side that stays, in the order of that side. So it is the same as leaving the join out only where the rows stand as they stood: with another order `first` tells. -/

theorem taken_again (step : β → α → β) (same : ∀ b a, step (step b a) a = step b a) (b : β) (a : α) (n : Nat) : (List.replicate n a).foldl step (step b a) = step b a := by
  induction n with
  | zero => rfl
  | succ n ih => simp [List.replicate_succ, same, ih]

theorem left_out (step : β → α → β) (same : ∀ b a, step (step b a) a = step b a) (more : α → Nat) (b : β) (rows : List α) :
    (rows.flatMap fun a => List.replicate (more a + 1) a).foldl step b = rows.foldl step b := by
  induction rows generalizing b with
  | nil => rfl
  | cons a rest ih =>
    have h : (List.replicate (more a + 1) a).foldl step b = step b a := by rw [List.replicate_succ, List.foldl_cons, taken_again step same]
    rw [List.flatMap_cons, List.foldl_append, h, ih, List.foldl_cons]

/-- A count does see it. -/
theorem counted_shows : ∃ (more : Nat → Nat) (rows : List Nat), (rows.flatMap fun a => List.replicate (more a + 1) a).length ≠ rows.length := ⟨fun _ => 1, [0], by simp⟩

/-- DISTINCT below such an aggregate is there for nobody, and Spark leaves it out. The rows then stand as they stood, and not as the exchange of DISTINCT sends them: `first` tells. -/
theorem step_shows : ∃ (home : Nat → Nat) (rows : List Nat), (sorted home rows).head? ≠ rows.head? := ⟨fun r => 9 - r, [1, 2], by simp [sorted]⟩

end Joins
