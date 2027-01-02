import Open
/-! Marks when a step decides which rows there are. A table is `fixed` (the same rows for every choice, cells may have marks) or `loose`
(the rows themselves depend on the choice: the mark of the whole table). `run c` is what a run with the choices `c` sees. -/
namespace Open

inductive Table (C α : Type) where
  | fixed (rows : List (Cell C α))
  | loose (rows : C → List α)

def Table.run (c : C) : Table C α → List α
  | .fixed rows => rows.map fun x => x.of c
  | .loose rows => rows c

def Table.Honest : Table C α → Prop
  | .fixed rows => ∀ x ∈ rows, x.Honest
  | .loose _ => True

/-- The cells stay cells when no condition has a mark; one mark in a condition makes the whole table loose.
`sees` may be finer than the mark of the row: a condition on a clean column of a row with other marks. -/
def Table.filter (p : Cell C α → Cell C Bool) (q : α → Bool) (c₀ : C) : Table C α → Table C α
  | .fixed rows => if rows.all (fun x => !(p x).mark) then .fixed (rows.filter fun x => (p x).of c₀)
                   else .loose fun c => (rows.map fun x => x.of c).filter q
  | .loose rows => .loose fun c => (rows c).filter q

/-- Every run sees what filtering that run's rows gives. -/
theorem filter_right (p : Cell C α → Cell C Bool) (q : α → Bool) (c₀ : C)
    (means : ∀ x c, (p x).of c = q (x.of c)) (t : Table C α) (honest : ∀ rows, t = .fixed rows → ∀ x ∈ rows, (p x).Honest) (c : C) :
    (t.filter p q c₀).run c = (t.run c).filter q := by
  cases t with
  | loose rows => rfl
  | fixed rows =>
    simp only [Table.filter]
    by_cases clean : rows.all (fun x => !(p x).mark) = true
    · rw [ite_eq_left clean]
      show (rows.filter fun x => (p x).of c₀).map (fun x => x.of c) = (rows.map fun x => x.of c).filter q
      rw [List.filter_map]
      congr 1
      apply List.filter_congr
      intro x h
      have m : (p x).mark = false := by simpa using List.all_eq_true.mp clean x h
      show (p x).of c₀ = q (x.of c)
      rw [honest rows rfl x h m c₀ c, means]
    · rw [ite_eq_right clean]; rfl

theorem filter_honest (p : Cell C α → Cell C Bool) (q : α → Bool) (c₀ : C) (t : Table C α) (h : t.Honest) : (t.filter p q c₀).Honest := by
  cases t with
  | loose rows => trivial
  | fixed rows =>
    simp only [Table.filter]
    split
    · intro x hx; exact h x (List.mem_filter.mp hx).1
    · trivial

/-- A join is a filter of all pairs, so it needs no law of its own: only that pairs are honest. -/
def pairs (a : List (Cell C α)) (b : List (Cell C β)) : List (Cell C (α × β)) := a.flatMap fun x => b.map fun y => both Prod.mk x y

theorem pairs_honest {a : List (Cell C α)} {b : List (Cell C β)} (ha : ∀ x ∈ a, x.Honest) (hb : ∀ y ∈ b, y.Honest) : ∀ z ∈ pairs a b, z.Honest := by
  intro z hz
  obtain ⟨x, hx, hz⟩ := List.mem_flatMap.mp hz
  obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hz
  exact both_honest _ (ha x hx) (hb y hy)

/-- What a test asks of a table: `count` sees no cell, so a fixed table settles it, whatever marks are in it. That is a blind spot, proved. -/
theorem count_is_blind (rows : List (Cell C α)) (c d : C) : ((Table.fixed rows).run c).length = ((Table.fixed rows).run d).length := by
  simp [Table.run]

/-- What a test reads without meeting a mark is the same for every choice: no replacement there can make it fail. -/
theorem unseen (rows : List (Cell C α)) (read : α → β) (see : Cell C α → Cell C β) (means : ∀ x c, (see x).of c = read (x.of c))
    (honest : ∀ x ∈ rows, (see x).Honest) (clean : ∀ x ∈ rows, (see x).mark = false) (c d : C) :
    ((Table.fixed rows).run c).map read = ((Table.fixed rows).run d).map read := by
  simp only [Table.run, List.map_map]
  apply List.map_congr_left
  intro x h
  show read (x.of c) = read (x.of d)
  rw [← means, ← means]; exact honest x h (clean x h) c d

/-- Why marking only the cells that are left is wrong: a condition with a mark, and two choices that leave different rows. -/
theorem cells_are_not_enough : ∃ rows : List (Cell Bool Nat), ∃ c d, (rows.map fun x => x.of c).filter (· > 0) ≠ (rows.map fun x => x.of d).filter (· > 0) :=
  ⟨[⟨fun c => if c then 1 else 0, true⟩], true, false, by decide⟩
end Open
