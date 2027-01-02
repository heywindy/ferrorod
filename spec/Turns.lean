/-! In which order Spark asks the conditions of a filter, what it adds to them by itself, how far down each of them goes, and when a file is not read (src/engine/turns.blood,
`sides_fail` in src/engine/holds.blood). It shows only when a condition fails for a row, as `6 / v > 1` does for `v = 0`: then it is open whether anybody asks that row at all.

What is proved is what follows from the order. That Spark has this order is recorded and not proved: `tests/joins.py` has questions for it. Recorded are
* that a filter asks one condition after the other as they are written, and that a row goes with the first that is not true (`inTurn`);
* that a filter over rows which are part of the question is worked out while Spark plans, and there NULL does not end it (`inOneGo`);
* that `c IS NOT NULL` is asked right before the first condition that reads `c`, or last, wherever it is written (`valuesWhereNeeded`);
* that a condition goes below a window when it reads only what that has in PARTITION BY, below a GROUP BY when it reads only keys, and never below a LIMIT;
* that Spark adds to a side of a join what its key has to meet on the other side, and that the key has a value, behind what was written;
* that `k IS NOT NULL` in a view and what is asked from above are one filter, so there it waits as well (`value_waits`);
* that windows which nobody reads are left out after what was written has gone down, and before what is added does. -/
namespace Turns

/-- What a condition says of a row: `unknown` is NULL. -/
inductive Says | yes | no | unknown | fails
deriving DecidableEq, Repr

inductive Row | kept | gone | fails
deriving DecidableEq, Repr

/-- A filter that runs: the first condition that is not true ends it. -/
def inTurn : List Says → Row
  | [] => .kept
  | .yes :: rest => inTurn rest
  | .fails :: _ => .fails
  | _ :: _ => .gone

/-- A filter that is worked out while Spark plans, as SQL says it: only `false` ends it. -/
def inOneGo : List Says → Row
  | [] => .kept
  | .yes :: rest => inOneGo rest
  | .no :: _ => .gone
  | .fails :: _ => .fails
  | .unknown :: rest => match inOneGo rest with
    | .fails => .fails
    | _ => .gone

/-- Both keep the same rows. -/
theorem kept_alike (l : List Says) : inTurn l = .kept ↔ inOneGo l = .kept := by
  induction l with
  | nil => simp [inTurn, inOneGo]
  | cons s rest ih =>
    cases s with
    | yes => simpa [inTurn, inOneGo] using ih
    | unknown => simp only [inTurn, inOneGo]; cases inOneGo rest <;> simp
    | no => simp [inTurn, inOneGo]
    | fails => simp [inTurn, inOneGo]

theorem kept_iff (l : List Says) : inTurn l = .kept ↔ ∀ s ∈ l, s = .yes := by
  induction l with
  | nil => simp [inTurn]
  | cons s rest ih => cases s <;> simp [inTurn, ih]

/-- Which rows are kept does not depend on the order at all. So it is enough to get the errors right. -/
theorem kept_in_any_order {l k : List Says} (h : ∀ s, s ∈ l ↔ s ∈ k) : inTurn l = .kept ↔ inTurn k = .kept := by
  rw [kept_iff, kept_iff]; constructor <;> intro a s hs
  · exact a s ((h s).2 hs)
  · exact a s ((h s).1 hs)

/-- A filter that runs fails less often than one that is worked out beforehand. -/
theorem fails_less (l : List Says) (h : inTurn l = .fails) : inOneGo l = .fails := by
  induction l with
  | nil => simp [inTurn] at h
  | cons s rest ih => cases s <;> simp_all [inTurn, inOneGo]

/-- `k < 3 AND 6 / v > 1` for a row without a key and with `v = 0`: it goes, and over VALUES it fails. -/
theorem null_ends_it : inTurn [.unknown, .fails] = .gone ∧ inOneGo [.unknown, .fails] = .fails := ⟨rfl, rfl⟩
/-- Written the other way around it fails in both. So the order is a part of the answer. -/
theorem order_shows : inTurn [.fails, .no] = .fails ∧ inTurn [.no, .fails] = .gone := ⟨rfl, rfl⟩

/-- A condition of a filter: the columns that it reads, and whether it only asks for a value. -/
structure Asked where
  reads : List Nat
  value : Bool
deriving DecidableEq, Repr

/-- The conditions as they are asked: one that asks for a value waits until somebody reads its column, or for the end. -/
def valuesWhereNeeded (l : List Asked) : List Asked :=
  let waits := l.filter (·.value)
  let line := (l.filter (!·.value)).foldl (fun out e => out ++ (waits.filter fun w => w.reads.any e.reads.contains && !out.contains w) ++ [e]) []
  line ++ waits.filter (!line.contains ·)

/-- `k IS NOT NULL AND 6 / v > 1`: the key does not save the row. `k IS NOT NULL AND k + v >= 0 AND 6 / v > 1`: here it does. -/
theorem value_waits : valuesWhereNeeded [⟨[0], true⟩, ⟨[1], false⟩] = [⟨[1], false⟩, ⟨[0], true⟩] ∧
    valuesWhereNeeded [⟨[0], true⟩, ⟨[0, 1], false⟩, ⟨[1], false⟩] = [⟨[0], true⟩, ⟨[0, 1], false⟩, ⟨[1], false⟩] := by decide

section down
variable {R K V : Type} [DecidableEq K]

/-- A window: each row with what is made of all rows that have its key. -/
def window (key : R → K) (make : List R → V) (rows : List R) : List (R × V) := rows.map fun r => (r, make (rows.filter fun s => key s = key r))

/-- What is asked of the key alone may be asked before the window as well. -/
theorem goes_below (key : R → K) (make : List R → V) (p : K → Bool) (rows : List R) :
    (window key make rows).filter (fun x => p (key x.1)) = window key make (rows.filter fun r => p (key r)) := by
  unfold window
  rw [List.filter_map]
  apply List.map_congr_left
  intro r hr
  have hp : p (key r) = true := by simpa using (List.mem_filter.1 hr).2
  congr 2
  rw [List.filter_filter]
  apply List.filter_congr
  intro s _
  by_cases h : key s = key r <;> simp [h, hp]

/-- What fails above the window is asked only of the rows that are left below it: none of these, and nothing fails. -/
theorem saved_below (key : R → K) (make : List R → V) (p : K → Bool) (bad : R → Bool) (rows : List R) (h : ∀ r ∈ rows, bad r = true → p (key r) = false) :
    ((window key make (rows.filter fun r => p (key r))).any fun x => bad x.1) = false := by
  simp only [window, List.any_eq_false, List.mem_map, List.mem_filter]
  rintro _ ⟨r, ⟨hr, hp⟩, rfl⟩ hb
  rw [h r hr hb] at hp
  exact absurd hp (by decide)

/-- A file that keeps no row is not read, and whatever stands above is asked of nothing. -/
theorem not_read (key : R → K) (make : List R → V) (p : K → Bool) (bad : R → Bool) (rows : List R) (h : rows.filter (fun r => p (key r)) = []) :
    ((window key make (rows.filter fun r => p (key r))).any fun x => bad x.1) = false := by rw [h]; rfl
end down

/-- It has to be the key: of another column the window would count other rows. -/
theorem only_the_key : ∃ (p : Nat × Nat → Bool) (rows : List (Nat × Nat)),
    (window Prod.fst List.length rows).filter (fun x => p x.1) ≠ window Prod.fst List.length (rows.filter p) :=
  ⟨fun r => r.2 == 1, [(1, 1), (1, 2)], by decide⟩

/-- A LIMIT lets nothing pass. -/
theorem limit_stays : ∃ (p : Nat → Bool) (rows : List Nat), (rows.take 1).filter p ≠ (rows.filter p).take 1 := ⟨(· == 2), [1, 2], by decide⟩

/-- A condition that stops above a step does not keep the file from being read: none of the rows is left in the end, and one of them fails all the same. -/
theorem stopped_is_read : ∃ (p bad : Nat → Bool) (rows : List Nat), (rows.take 1).filter p = [] ∧ (rows.take 1).any bad = true := ⟨fun _ => false, (· == 1), [1], by decide⟩

/-- How many of the steps a condition passes, the highest first. A step lets it pass when its keys are all that it reads. -/
def depth (steps : List (List Nat)) (reads : List Nat) : Nat := (steps.takeWhile fun keys => reads.all keys.contains).length

/-- Who reads less goes at least as far. So what is asked for the value of a key gets as far as anything that reads the key. -/
theorem less_goes_further (steps : List (List Nat)) (a b : List Nat) (h : ∀ i ∈ a, i ∈ b) : depth steps b ≤ depth steps a := by
  unfold depth
  induction steps with
  | nil => simp
  | cons keys rest ih =>
    simp only [List.takeWhile_cons]
    by_cases hb : (b.all keys.contains) = true
    · have ha : (a.all keys.contains) = true := by rw [List.all_eq_true] at *; exact fun i hi => hb i (h i hi)
      simp only [ha, hb, ite_true, List.length_cons]; omega
    · simp [hb]

/-- `k < 3` and `6 / v > 1` over a window by `k`: the key is asked below. By `v` above one by `k` it is the other way around. -/
theorem by_each_window : depth [[0]] [0] = 1 ∧ depth [[0]] [1] = 0 ∧ depth [[1], [0]] [0] = 0 ∧ depth [[1], [0]] [1] = 1 := by decide

/-- LEFT JOIN: every left row, with NULL where nothing meets it. -/
def outer {L R : Type} (on : L → R → Bool) (ls : List L) (rs : List R) : List (L × Option R) :=
  ls.flatMap fun l => if (rs.filter (on l)).isEmpty then [(l, none)] else (rs.filter (on l)).map fun r => (l, some r)
def inner {L R : Type} (on : L → R → Bool) (ls : List L) (rs : List R) : List (L × Option R) := ls.flatMap fun l => (rs.filter (on l)).map fun r => (l, some r)

/-- When a reader has no use for NULL there, the join is an inner one. Then what ON says of the left side is asked of each left row, and may fail for one that an outer join would have kept unasked. -/
theorem becomes_inner {L R : Type} (on : L → R → Bool) (ls : List L) (rs : List R) (p : Option R → Bool) (h : p none = false) :
    (outer on ls rs).filter (fun x => p x.2) = (inner on ls rs).filter (fun x => p x.2) := by
  unfold outer inner
  induction ls with
  | nil => rfl
  | cons l rest ih =>
    simp only [List.flatMap_cons, List.filter_append, ih]
    congr 1
    cases e : rs.filter (on l) with
    | nil => simp [h]
    | cons r more => simp

/-- Where one side has one row at most no row meets two, so a join of which nobody reads that side gives back each left row once. Spark leaves it out then, and what ON says is asked of no row. -/
theorem one_row_left_out {L R : Type} (on : L → R → Bool) (ls : List L) (rs : List R) (h : rs.length ≤ 1) : (outer on ls rs).map Prod.fst = ls := by
  unfold outer
  induction ls with
  | nil => rfl
  | cons l rest ih =>
    simp only [List.flatMap_cons, List.map_append, ih]
    have few : (rs.filter (on l)).length ≤ 1 := Nat.le_trans (List.length_filter_le _ _) h
    cases e : rs.filter (on l) with
    | nil => simp
    | cons r more => rw [e] at few; cases more with
      | nil => simp
      | cons _ _ => simp at few

/-- `x JOIN y ON x.v = y.v` with a condition on `x.v`: it says the same of `y.v`, and asked there too no pair is lost. But now it can fail for a row of `y` that meets nobody. -/
theorem asked_of_both {V : Type} [DecidableEq V] (p : V → Bool) (xs ys : List V) :
    (inner (fun x y => x == y) (xs.filter p) (ys.filter p)) = inner (fun x y => x == y) (xs.filter p) ys := by
  unfold inner
  induction xs with
  | nil => rfl
  | cons x rest ih =>
    by_cases hp : p x = true
    · simp only [List.filter_cons, hp, ite_true, List.flatMap_cons, ih]
      congr 2
      rw [List.filter_filter]
      apply List.filter_congr
      intro y _
      by_cases h : x = y
      · subst h; simp [hp]
      · simp [h]
    · simpa [List.filter_cons, hp] using ih

/-- A step with the columns that come through it, and those on which a condition passes. -/
structure Step where
  through : List Nat
  keys : List Nat

/-- How far down a condition goes, where a step that it is not above is not counted. -/
def depthOf : List Step → List Nat → Nat
  | [], _ => 0
  | s :: rest, reads =>
    if reads.all s.through.contains then (if reads.all s.keys.contains then depthOf rest reads + 1 else 0) else depthOf rest reads

/-- A step without columns says nothing to a condition that reads one. -/
theorem depth_without (steps : List Step) (i : Nat) (reads : List Nat) :
    depthOf (steps.filter fun s => !s.through.isEmpty) (i :: reads) = depthOf steps (i :: reads) := by
  induction steps with
  | nil => rfl
  | cons s rest ih =>
    by_cases h : s.through.isEmpty = true
    · have e : s.through = [] := List.isEmpty_iff.mp h
      have no : (i :: reads).all s.through.contains = false := by rw [e]; simp
      rw [List.filter_cons_of_neg (by simp [h]), ih, depthOf.eq_2, no]; simp
    · rw [List.filter_cons_of_pos (by simp [h]), depthOf.eq_2, depthOf.eq_2, ih]

/-- What a condition does to a row: it says true, or not, or fails. -/
inductive Said | yes | no | fails
  deriving DecidableEq

/-- Whether a list of rows gets through conditions asked one after the other without a failure. -/
def goesWell {R : Type} (conds : List (R → Said)) (r : R) : Bool :=
  match conds with
  | [] => true
  | c :: rest => match c r with | .yes => goesWell rest r | .no => true | .fails => false

/-- A condition that spans a join waits for those of each side. If one of these sends a row away and none before it fails, the row never gets to what spans the join, whatever that would say of it. -/
theorem what_spans_waits {R : Type} (sides : List (R → Said)) (spans : R → Said) (r : R)
    (well : ∀ c ∈ sides, c r ≠ .fails) (gone : ∃ c ∈ sides, c r = .no) : goesWell (sides ++ [spans]) r = true := by
  induction sides with
  | nil => simp at gone
  | cons c rest ih =>
    have here := well c (by simp)
    cases e : c r with
    | fails => exact absurd e here
    | no => simp [goesWell, e]
    | yes =>
      simp only [List.cons_append, goesWell, e]
      apply ih (fun d hd => well d (by simp [hd]))
      obtain ⟨d, hd, no⟩ := gone
      rcases List.mem_cons.mp hd with h | h
      · subst h; rw [e] at no; cases no
      · exact ⟨d, h, no⟩

end Turns
