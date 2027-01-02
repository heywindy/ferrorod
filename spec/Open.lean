/-! What Spark leaves open, and who can see it.

A run makes choices where Spark promises nothing: which of equal rows comes first, how rows without an order stand. `C` is all of them together.
A value is a function of the choices. A mark says "this may depend on them". The law: no mark, no dependence. So a run without a mark at its end
is a proof for that data, and not luck; and every difference that shuffling finds lies under a mark. -/
namespace Open

structure Cell (C α : Type) where
  of : C → α
  mark : Bool

/-- Without a mark the value is the same whatever is chosen. -/
def Cell.Honest (x : Cell C α) : Prop := x.mark = false → ∀ c d, x.of c = x.of d

def fact (a : α) : Cell C α := ⟨fun _ => a, false⟩
def map (f : α → β) (x : Cell C α) : Cell C β := ⟨fun c => f (x.of c), x.mark⟩
def both (f : α → β → γ) (x : Cell C α) (y : Cell C β) : Cell C γ := ⟨fun c => f (x.of c) (y.of c), x.mark || y.mark⟩

theorem fact_honest (a : α) : (fact a : Cell C α).Honest := fun _ _ _ => rfl

theorem map_honest (f : α → β) {x : Cell C α} (h : x.Honest) : (map f x).Honest :=
  fun m c d => congrArg f (h m c d)

theorem both_honest (f : α → β → γ) {x : Cell C α} {y : Cell C β} (hx : x.Honest) (hy : y.Honest) : (both f x y).Honest := by
  intro m c d
  have m' : (x.mark || y.mark) = false := m
  rw [Bool.or_eq_false_iff] at m'
  show f (x.of c) (y.of c) = f (x.of d) (y.of d)
  rw [hx m'.1 c d, hy m'.2 c d]

/-- Rows in an open order: every choice gives the same rows, each time in some order. -/
def Rows (C α : Type) := { r : C → List α // ∀ c d, (r c).Perm (r d) }

/-- What does not look at the order (sum of whole numbers, count, max, sort_array, a set asked for its size) needs no mark. -/
theorem blind_is_settled (r : Rows C α) (f : List α → β) (blind : ∀ a b : List α, a.Perm b → f a = f b) :
    (⟨fun c => f (r.1 c), false⟩ : Cell C β).Honest := fun _ c d => blind _ _ (r.2 c d)

/-- The first of equal rows, or any pick: no mark when all rows that may be picked agree in what is read. -/
theorem agreeing_is_settled (r : Rows C α) (read : α → β) (pick : C → α) (v : β) (there : ∀ c, pick c ∈ r.1 c)
    (c₀ : C) (agree : ∀ a ∈ r.1 c₀, read a = v) : (⟨fun c => read (pick c), false⟩ : Cell C β).Honest := by
  intro _ c d
  have at_ (e : C) : read (pick e) = v := agree _ ((r.2 e c₀).mem_iff.mp (there e))
  show read (pick c) = read (pick d)
  rw [at_ c, at_ d]

/-- All rows equal: no order can be seen at all. -/
theorem copies_are_settled (r : Rows C α) (a : α) (c₀ : C) (same : ∀ x ∈ r.1 c₀, x = a) : ∀ c d, r.1 c = r.1 d := by
  have all (e : C) : r.1 e = List.replicate (r.1 c₀).length a := by
    rw [List.eq_replicate_iff]
    exact ⟨(r.2 e c₀).length_eq, fun x h => same x ((r.2 e c₀).mem_iff.mp h)⟩
  intro c d; rw [all c, all d]

/-- How far from 0 the parts of a sum can get. -/
def size : List Int → Nat
  | [] => 0
  | x :: l => x.natAbs + size l

theorem size_perm {a b : List Int} (p : a.Perm b) : size a = size b := by
  induction p with
  | nil => rfl
  | cons x _ ih => simp [size, ih]
  | swap x y l => simp [size]; omega
  | trans _ _ h g => exact h.trans g

theorem sum_perm {a b : List Int} (p : a.Perm b) : a.sum = b.sum := by
  induction p with
  | nil => rfl
  | cons x _ ih => simp [ih]
  | swap x y l => simp only [List.sum_cons]; omega
  | trans _ _ h g => exact h.trans g

theorem sum_from (round : Int → Int) (most : Nat) (exact : ∀ n : Int, n.natAbs ≤ most → round n = n) :
    ∀ (l : List Int) (s : Int), s.natAbs + size l ≤ most → l.foldl (fun s x => round (s + x)) s = s + l.sum := by
  intro l
  induction l with
  | nil => intro s _; simp
  | cons x l ih =>
    intro s h
    have h' : s.natAbs + (x.natAbs + size l) ≤ most := h
    have step : round (s + x) = s + x := exact _ (by omega)
    rw [List.foldl_cons, step, ih (s + x) (by omega), List.sum_cons]
    omega

/-- A sum of DOUBLE rounds after each step. Counted in one unit of which all numbers are multiples, nothing is rounded while all of them together stay below
the most that a DOUBLE holds exactly: so each order gives the same last digits (`exact_sums`). -/
theorem exact_sum_is_settled (round : Int → Int) (most : Nat) (exact : ∀ n : Int, n.natAbs ≤ most → round n = n) {a b : List Int}
    (p : a.Perm b) (h : size a ≤ most) : a.foldl (fun s x => round (s + x)) 0 = b.foldl (fun s x => round (s + x)) 0 := by
  rw [sum_from round most exact a 0 (by simpa using h), sum_from round most exact b 0 (by simpa [size_perm p] using h), sum_perm p]

/-- What shuffling finds always lies under a mark. So the two close in from both sides: the mark never misses, the shuffle never accuses wrongly. -/
theorem witness_has_mark {x : Cell C α} (h : x.Honest) {c d : C} (differ : x.of c ≠ x.of d) : x.mark = true := by
  cases m : x.mark with
  | true => rfl
  | false => exact absurd (h m c d) differ

/-- Shuffling alone proves nothing: for any seeds that were tried there is a value that they all agree on and another choice changes. -/
theorem seeds_prove_nothing (tried : List Nat) : ∃ x : Nat → Bool, (∀ c ∈ tried, x c = false) ∧ ∃ d, x d = true := by
  refine ⟨fun c => decide (c = tried.sum + 1), ?_, tried.sum + 1, by simp⟩
  intro c h
  have le : c ≤ tried.sum := by
    induction tried with
    | nil => cases h
    | cons a t ih =>
      rw [List.sum_cons]
      cases h with
      | head => omega
      | tail _ h => have := ih h; omega
  simp; omega

/-! A window over rows of which some have equal keys. Another order changes places among these only. -/

/-- The rows before and behind them stand where they stood: a row_number() there is known, and so is a lag() that looks there. -/
theorem place_is_settled (a b : List α) {t u : List α} (h : t.Perm u) (i : Nat) (out : i < a.length ∨ a.length + t.length ≤ i) :
    (a ++ t ++ b)[i]? = (a ++ u ++ b)[i]? := by
  have n := h.length_eq
  rcases out with l | r
  · rw [List.append_assoc, List.append_assoc, List.getElem?_append_left l, List.getElem?_append_left l]
  · rw [List.getElem?_append_right (by simpa using r), List.getElem?_append_right (by simpa [← n] using r)]
    simp [n]

/-- A number that is open between two bounds: a comparison with `x` says one thing where it says so of both ends. Rows with equal keys share the numbers from the first to the last of them. -/
theorem range_is_known (n : C → Int) (least most x : Int) (lo : ∀ c, least ≤ n c) (hi : ∀ c, n c ≤ most) :
    ((x < least ∨ most < x) → ∀ c, ¬ n c = x) ∧ (most < x → ∀ c, n c < x) ∧ (x ≤ least → ∀ c, ¬ n c < x) ∧ (most ≤ x → ∀ c, n c ≤ x) ∧ (x < least → ∀ c, ¬ n c ≤ x) := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> intro h c <;> have := lo c <;> have := hi c <;> omega

/-- A row that is alone in its group by some of the keys is alone by all of them, whatever the others are: so a window over its group sees that row only, also where a key hangs on
the choices. -/
theorem alone_by_more (sure : α → κ) (open_ : C → α → γ) (rows : List α) (x : α) (c : C) [DecidableEq κ] [DecidableEq γ]
    (alone : rows.filter (fun y => decide (sure y = sure x)) = [x]) :
    rows.filter (fun y => decide (open_ c y = open_ c x) && decide (sure y = sure x)) = [x] := by
  rw [← List.filter_filter, alone]
  simp

/-- Among them it is not. -/
theorem place_is_open : ∃ (t u : List Nat), t.Perm u ∧ t[0]? ≠ u[0]? := ⟨[1, 2], [2, 1], .swap 2 1 [], by decide⟩

/-- A partition without such rows gives what it gives, whatever the others do. -/
theorem part_is_settled (f : List α → β) (parts : C → Nat → List α) (k : Nat) (same : ∀ c d, parts c k = parts d k) :
    (⟨fun c => f (parts c k), false⟩ : Cell C β).Honest := fun _ c d => congrArg f (same c d)

/-- AND with FALSE on either side is FALSE, and OR with TRUE is TRUE, whatever the open side is: no mark is needed. -/
theorem ended_by_either (ends : Bool) (op : Bool → Bool → Bool) (l : ∀ b, op ends b = ends) (r : ∀ b, op b ends = ends) (x : C → Bool) :
    (⟨fun c => op (x c) ends, false⟩ : Cell C Bool).Honest ∧ (⟨fun c => op ends (x c), false⟩ : Cell C Bool).Honest :=
  ⟨fun _ c d => by simp [r], fun _ c d => by simp [l]⟩

end Open
#print axioms Open.both_honest
#print axioms Open.blind_is_settled
#print axioms Open.agreeing_is_settled
#print axioms Open.copies_are_settled
#print axioms Open.exact_sum_is_settled
#print axioms Open.witness_has_mark
#print axioms Open.seeds_prove_nothing
