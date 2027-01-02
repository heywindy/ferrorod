/-! Where a join, a side of it, an item or a file is left out, and what has to hold for that (`goes_unasked`, `without_the_unmade`, `only_named` and `reads.once` in src/engine/run.blood,
`is_spared_by`, `left_when_empty` and `is_skipped` in src/engine/holds.blood).

For each there is what makes it right, and a case in which somebody above still needs what is gone. "Above" is all of it: the select list, WHERE, the ON and USING of every later join, and what a
query inside reads of the row around it. `tests/upper.py` asks such cases. That the reads which are handed down hold all of that is not proved here. -/
namespace Taken
variable {L R K O : Type}

/-- The rows of a LEFT JOIN. -/
def outer (on : L → R → Bool) (ls : List L) (rs : List R) : List (L × Option R) :=
  ls.flatMap fun l => if (rs.filter (on l)).isEmpty then [(l, none)] else (rs.filter (on l)).map fun r => (l, some r)

/-- The same with an ON that is never true: what is left when nobody asks it. -/
theorem unasked (ls : List L) (rs : List R) : outer (fun _ _ => false) ls rs = ls.map fun l => (l, none) := by
  have none_met : rs.filter (fun _ => false) = [] := by simp
  simp only [outer, none_met, List.isEmpty_nil, ite_true]
  induction ls with
  | nil => rfl
  | cons l rest ih => simp [ih]

/-- Who reads only the left side, and counts no row twice, sees no difference. -/
theorem left_out_once (on : L → R → Bool) (ls : List L) (rs : List R) (above : L × Option R → O) (unread : ∀ l r s, above (l, r) = above (l, s)) (x : O) :
    x ∈ (outer on ls rs).map above ↔ x ∈ (outer (fun _ _ => false) ls rs).map above := by
  rw [unasked]
  simp only [outer, List.mem_map, List.mem_flatMap]
  constructor
  · rintro ⟨p, ⟨l, hl, hp⟩, rfl⟩
    refine ⟨(l, none), ⟨l, hl, rfl⟩, ?_⟩
    split at hp
    · simp at hp; subst hp; rfl
    · simp only [List.mem_map] at hp; obtain ⟨r, _, rfl⟩ := hp; exact unread l none (some r)
  · rintro ⟨_, ⟨l, hl, rfl⟩, rfl⟩
    by_cases e : (rs.filter (on l)).isEmpty
    · exact ⟨(l, none), ⟨l, hl, by rw [ite_eq_left e]; simp⟩, rfl⟩
    · cases h : rs.filter (on l) with
      | nil => simp [h] at e
      | cons r rest => exact ⟨(l, some r), ⟨l, hl, by rw [ite_eq_right e, h]; simp⟩, unread l (some r) none⟩

/-- Where no row has two matches, as with groups that are joined by their key, the count is the same too. -/
theorem left_out_grouped (on : L → R → Bool) (ls : List L) (rs : List R) (above : L × Option R → O) (unread : ∀ l r s, above (l, r) = above (l, s)) (one : ∀ l, (rs.filter (on l)).length ≤ 1) :
    (outer on ls rs).map above = (outer (fun _ _ => false) ls rs).map above := by
  rw [unasked]
  induction ls with
  | nil => rfl
  | cons l rest ih =>
    simp only [outer, List.flatMap_cons, List.map_append, List.map_cons] at *
    rw [ih]
    cases h : rs.filter (on l) with
    | nil => simp
    | cons r more =>
      have few := one l
      rw [h] at few
      have : more = [] := by cases more with | nil => rfl | cons _ _ => simp at few
      subst this
      simp [unread l (some r) none]

/-- A later ON that reads the other side is a reader: without the join its rows are gone, though the select list names the left side only. -/
theorem later_on_reads : ∃ (on : Nat → Nat → Bool) (ls rs : List Nat) (later : Nat × Option Nat → Bool),
    ((outer on ls rs).filter later).map Prod.fst ≠ ((outer (fun _ _ => false) ls rs).filter later).map Prod.fst :=
  ⟨fun l r => l == r, [1], [1], fun p => p.2 == some 1, by decide⟩

/-- Who counts rows needs them where a row has two matches. -/
theorem count_reads : ∃ (on : Nat → Nat → Bool) (ls rs : List Nat), (outer on ls rs).length ≠ (outer (fun _ _ => false) ls rs).length := ⟨fun _ _ => true, [1], [1, 2], by decide⟩

/-! A side without rows. -/

def inner (on : L → R → Bool) (ls : List L) (rs : List R) : List (L × R) := ls.flatMap fun l => (rs.filter (on l)).map fun r => (l, r)
def semi (on : L → R → Bool) (ls : List L) (rs : List R) : List L := ls.filter fun l => rs.any (on l)
def anti (on : L → R → Bool) (ls : List L) (rs : List R) : List L := ls.filter fun l => !rs.any (on l)

/-- Nothing of the other side is needed. A RIGHT JOIN is `outer` with its sides changed. -/
theorem inner_right_empty (on : L → R → Bool) (ls : List L) : inner on ls [] = [] := by simp [inner]
theorem inner_left_empty (on : L → R → Bool) (rs : List R) : inner on [] rs = [] := rfl
theorem semi_right_empty (on : L → R → Bool) (ls : List L) : semi on ls [] = [] := by simp [semi]
theorem semi_left_empty (on : L → R → Bool) (rs : List R) : semi on [] rs = [] := rfl
theorem anti_left_empty (on : L → R → Bool) (rs : List R) : anti on [] rs = [] := rfl
theorem outer_left_empty (on : L → R → Bool) (rs : List R) : outer on [] rs = [] := rfl

/-- These keep the rows of the left side when the right one has none. -/
theorem outer_right_empty_keeps (on : L → R → Bool) (ls : List L) : (outer on ls []).map Prod.fst = ls := by
  induction ls with
  | nil => rfl
  | cons l rest ih => simp only [outer, List.filter_nil, List.isEmpty_nil, ite_true, List.flatMap_cons, List.map_append, List.map_cons, List.map_nil] at *; rw [ih]; rfl
theorem anti_right_empty_keeps (on : L → R → Bool) (ls : List L) : anti on ls [] = ls := by simp [anti]

/-- A file is not read: every row of the one side has a key that meets `said`, and none of the other. -/
theorem no_key_meets (on : L → R → Bool) (left : L → K) (right : R → K) (equal : ∀ l r, on l r = true → left l = right r) (said : K → Bool) (ls : List L) (rs : List R)
    (all : ∀ r ∈ rs, said (right r) = true) (none_ : ∀ l ∈ ls, said (left l) = false) : inner on ls rs = [] := by
  simp only [inner, List.flatMap_eq_nil_iff, List.map_eq_nil_iff, List.filter_eq_nil_iff]
  intro l hl r hr met
  have a := all r hr
  rw [← equal l r met, none_ l hl] at a
  cases a

/-! An item that nobody asks for. -/

/-- It may go where it gives one cell for a row. -/
theorem cell_goes (rows : List L) (a : L → O) (b : L → R) : (rows.map fun r => (a r, b r)).map Prod.fst = rows.map a := by simp

/-- One that makes rows, as `explode` does, may not. -/
theorem made_rows_stay : ∃ (rows : List Nat) (b : Nat → List Nat), (rows.flatMap fun r => (b r).map fun x => (r, x)).map Prod.fst ≠ rows := ⟨[1], fun _ => [1, 2], by decide⟩

/-- Nor the last aggregate of a query without GROUP BY, unless the query is told to make one row all the same. -/
theorem last_aggregate_stays : ∃ rows : List Nat, [(1, rows.length)].map Prod.fst ≠ rows.map fun _ => 1 := ⟨[], by decide⟩

end Taken
