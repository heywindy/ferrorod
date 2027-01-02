/-! Lists whose order is open, through functions. Two lists are alike when one is the other in some order, also inside (`Alike`).
A function KEEPS the mark when alike lists give alike lists, and CLEARS it when they give the same value. -/
namespace OpenLists

/-- Alike lists of lists: the outer order is open, and the order inside each. -/
inductive Alike : List (List α) → List (List α) → Prop where
  | nil : Alike [] []
  | cons {a b : List α} {x y} : a.Perm b → Alike x y → Alike (a :: x) (b :: y)
  | swap (a b x) : Alike (a :: b :: x) (b :: a :: x)
  | trans {x y z} : Alike x y → Alike y z → Alike x z

-- KEEP
theorem flatten_keeps {x y : List (List α)} (h : Alike x y) : x.flatten.Perm y.flatten := by
  induction h with
  | nil => exact .refl _
  | cons p _ ih => simpa using p.append ih
  | swap a b x =>
    simp only [List.flatten_cons, ← List.append_assoc]
    exact List.perm_append_comm.append_right _
  | trans _ _ p q => exact p.trans q
theorem filter_keeps (p : α → Bool) {x y : List α} (h : x.Perm y) : (x.filter p).Perm (y.filter p) := h.filter p
theorem transform_keeps (f : α → β) {x y : List α} (h : x.Perm y) : (x.map f).Perm (y.map f) := h.map f
theorem concat_keeps {x y v w : List α} (h : x.Perm y) (k : v.Perm w) : (x ++ v).Perm (y ++ w) := h.append k
theorem compact_keeps {x y : List (Option α)} (h : x.Perm y) : (x.filter Option.isSome).Perm (y.filter Option.isSome) := h.filter _
theorem remove_keeps [BEq α] (a : α) {x y : List α} (h : x.Perm y) : (x.filter (! · == a)).Perm (y.filter (! · == a)) := h.filter _
theorem reverse_keeps {x y : List α} (h : x.Perm y) : x.reverse.Perm y.reverse :=
  (List.reverse_perm x).trans (h.trans (List.reverse_perm y).symm)
theorem append_keeps (a : α) {x y : List α} (h : x.Perm y) : (x ++ [a]).Perm (y ++ [a]) := h.append_right _
theorem prepend_keeps (a : α) {x y : List α} (h : x.Perm y) : (a :: x).Perm (a :: y) := h.cons a
/-- Each value once, when equal means the same (the bits of a number). -/
theorem distinct_keeps [DecidableEq α] {x y : List α} (h : x.Perm y) {v w : List α} (nv : v.Nodup) (nw : w.Nodup)
    (iv : ∀ a, a ∈ v ↔ a ∈ x) (iw : ∀ a, a ∈ w ↔ a ∈ y) : v.Perm w := by
  rw [List.perm_iff_count]
  intro a
  rw [nv.count, nw.count]
  simp only [iv, iw, h.mem_iff]
/-- A list of open lists, and one that a lambda makes of an open list for each item: open inside, and not outside. -/
theorem lists_inside (f g : α → List β) (h : ∀ a, (f a).Perm (g a)) : ∀ x : List α, Alike (x.map f) (x.map g)
  | [] => .nil
  | a :: x => .cons (h a) (lists_inside f g h x)

-- CLEAR
theorem size_clears {x y : List α} (h : x.Perm y) : x.length = y.length := h.length_eq
theorem contains_clears [BEq α] (a : α) {x y : List α} (h : x.Perm y) : x.any (· == a) = y.any (· == a) := by
  rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
  exact ⟨fun ⟨e, m, q⟩ => ⟨e, h.mem_iff.mp m, q⟩, fun ⟨e, m, q⟩ => ⟨e, h.mem_iff.mpr m, q⟩⟩
theorem exists_clears (p : α → Bool) {x y : List α} (h : x.Perm y) : x.any p = y.any p := by
  rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
  exact ⟨fun ⟨e, m, q⟩ => ⟨e, h.mem_iff.mp m, q⟩, fun ⟨e, m, q⟩ => ⟨e, h.mem_iff.mpr m, q⟩⟩
theorem forall_clears (p : α → Bool) {x y : List α} (h : x.Perm y) : x.all p = y.all p := by
  rw [Bool.eq_iff_iff, List.all_eq_true, List.all_eq_true]
  exact ⟨fun f e m => f e (h.mem_iff.mpr m), fun f e m => f e (h.mem_iff.mp m)⟩
theorem overlap_clears [BEq α] {x y v w : List α} (h : x.Perm y) (k : v.Perm w) :
    x.any (fun a => v.any (· == a)) = y.any (fun a => w.any (· == a)) := by
  rw [exists_clears _ h]; congr 1; funext a; exact contains_clears a k
/-- What belongs to a key in a map, when no key is there twice. -/
theorem entry_clears [DecidableEq κ] (k : κ) {x y : List (κ × ν)} (h : x.Perm y) (once : ∀ p ∈ x, ∀ q ∈ x, p.1 = q.1 → p = q) :
    x.find? (·.1 == k) = y.find? (·.1 == k) := by
  cases e : x.find? (·.1 == k) with
  | none =>
    symm; rw [List.find?_eq_none] at e ⊢
    exact fun p m => e p (h.mem_iff.mpr m)
  | some p =>
    have pk := List.find?_some e
    have pm := List.mem_of_find?_eq_some e
    cases f : y.find? (·.1 == k) with
    | none => rw [List.find?_eq_none] at f; exact absurd pk (f p (h.mem_iff.mp pm))
    | some q =>
      have qk := List.find?_some f
      have qm := h.mem_iff.mpr (List.mem_of_find?_eq_some f)
      rw [beq_iff_eq] at pk qk
      rw [once p pm q qm (pk.trans qk.symm)]
/-- Sorting clears only when values that compare as equal ARE equal (`anti`): not for 0.0 and -0.0, nor for every comparator of the user. -/
theorem sort_clears (le : α → α → Bool) (tr : ∀ a b c, le a b → le b c → le a c) (tot : ∀ a b, (le a b || le b a) = true)
    (anti : ∀ a b, le a b → le b a → a = b) {x y : List α} (h : x.Perm y) : x.mergeSort le = y.mergeSort le := by
  apply List.Perm.eq_of_pairwise (le := fun a b => le a b = true)
  · intro a b _ _ p q; exact anti a b p q
  · exact List.pairwise_mergeSort tr tot x
  · exact List.pairwise_mergeSort tr tot y
  · exact (List.mergeSort_perm x le).trans (h.trans (List.mergeSort_perm y le).symm)

/-- Of two different items in such a list the comparison does not say of both that they come first. -/
theorem apart_in {le : α → α → Bool} : ∀ {l : List α}, l.Pairwise (fun a b => le b a = false) → ∀ a ∈ l, ∀ b ∈ l, le a b → le b a → a = b
  | [], _ => fun _ m => absurd m (List.not_mem_nil)
  | c :: l, h => by
    rw [List.pairwise_cons] at h
    intro a ma b mb p q
    rcases List.mem_cons.mp ma with e | ma <;> rcases List.mem_cons.mp mb with f | mb
    · rw [e, f]
    · rw [e] at p q; rw [h.1 b mb] at q; exact absurd q (by decide)
    · rw [f] at p q; rw [h.1 a ma] at p; exact absurd p (by decide)
    · exact apart_in h.2 a ma b mb p q
/-- A comparison of the user clears as soon as it tells all items apart that there are: then the sorted list is the same for every order (`TOLD_APART`). -/
theorem apart_clears (le : α → α → Bool) (tr : ∀ a b c, le a b → le b c → le a c) (tot : ∀ a b, (le a b || le b a) = true)
    {x y : List α} (h : x.Perm y) (apart : (x.mergeSort le).Pairwise (fun a b => le b a = false)) : x.mergeSort le = y.mergeSort le := by
  apply List.Perm.eq_of_pairwise (le := fun a b => le a b = true)
  · intro a b ma mb p q
    have mb' : b ∈ x.mergeSort le := ((List.mergeSort_perm x le).trans (h.trans (List.mergeSort_perm y le).symm)).mem_iff.mpr mb
    exact apart_in apart a ma b mb' p q
  · exact List.pairwise_mergeSort tr tot x
  · exact List.pairwise_mergeSort tr tot y
  · exact (List.mergeSort_perm x le).trans (h.trans (List.mergeSort_perm y le).symm)
/-- `aggregate` that adds something of each item to a whole number. -/
theorem sum_clears (g : α → Int) (z : Int) {x y : List α} (h : x.Perm y) : x.foldl (fun a i => a + g i) z = y.foldl (fun a i => a + g i) z :=
  h.foldl_eq' (fun a _ b _ s => by omega) z
theorem total_same {x y : List Int} (h : x.Perm y) : x.sum = y.sum := by
  induction h with
  | nil => rfl
  | cons a _ ih => simp [ih]
  | swap a b l => simp; omega
  | trans _ _ h k => exact h.trans k
/-- No sum on the way, in whichever order, is above the one of the numbers above zero or below the one of those below it: with room for both none overflows. -/
theorem room_in_every_order (z : Int) (x y rest : List Int) (h : x.Perm (y ++ rest)) :
    z + (x.filter (· < 0)).sum ≤ z + y.sum ∧ z + y.sum ≤ z + (x.filter (0 < ·)).sum := by
  have up : ∀ l : List Int, l.sum ≤ (l.filter (0 < ·)).sum ∧ 0 ≤ (l.filter (0 < ·)).sum := by
    intro l; induction l with
    | nil => simp
    | cons a l ih => by_cases p : 0 < a <;> simp [p] <;> omega
  have down : ∀ l : List Int, (l.filter (· < 0)).sum ≤ l.sum ∧ (l.filter (· < 0)).sum ≤ 0 := by
    intro l; induction l with
    | nil => simp
    | cons a l ih => by_cases p : a < 0 <;> simp [p] <;> omega
  have high : (x.filter (0 < ·)).sum = (y.filter (0 < ·)).sum + (rest.filter (0 < ·)).sum := by
    rw [total_same (h.filter _), List.filter_append, List.sum_append]
  have low : (x.filter (· < 0)).sum = (y.filter (· < 0)).sum + (rest.filter (· < 0)).sum := by
    rw [total_same (h.filter _), List.filter_append, List.sum_append]
  have := up y; have := up rest; have := down y; have := down rest
  omega

-- NEITHER: what reads places, and what is stopped early by a value while another has an error
theorem place_sees : ∃ x y : List Nat, x.Perm y ∧ x[0]? ≠ y[0]? := ⟨[1, 2], [2, 1], .swap 2 1 [], by decide⟩
theorem place_in_lambda_sees : ∃ x y : List Nat, x.Perm y ∧ ¬ (x.mapIdx fun i a => i * a).Perm (y.mapIdx fun i a => i * a) :=
  ⟨[1, 2], [2, 1], .swap 2 1 [], by decide⟩
/-- `exists` with a lambda that can fail: none = error. It stops at the first true. -/
def existsOr (p : α → Option Bool) : List α → Option Bool
  | [] => some false
  | a :: x => match p a with | none => none | some true => some true | some false => existsOr p x
theorem error_sees : ∃ (p : Nat → Option Bool) (x y : List Nat), x.Perm y ∧ existsOr p x ≠ existsOr p y :=
  ⟨fun n => if n = 0 then none else some true, [0, 1], [1, 0], .swap 1 0 [], by decide⟩
/-- `array_distinct` keeps the first of those that compare as equal: with two forms of one value the order shows. -/
theorem distinct_sees : ∃ (eq : Nat × Nat → Nat × Nat → Bool) (x y : List (Nat × Nat)), x.Perm y ∧ ¬ (x.eraseDupsBy eq).Perm (y.eraseDupsBy eq) :=
  ⟨fun a b => a.1 == b.1, [(0, 0), (0, 1)], [(0, 1), (0, 0)], .swap _ _ _, by decide⟩
end OpenLists
