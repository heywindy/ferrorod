/-! Pairing the rows of two tables (python/rows.py), for what is said when `assertDataFrameEqual` fails.

Rows that agree in all exact cells are in one bucket. In order of a cell with a tolerance the partners of an expected row lie side by side (`side_by_side`), so
each expected row has a stretch `low .. high` of places. NaN is a partner of everyone and stands behind, from `numbers` on. Served in the order in which the
stretches end, each with the first free partner, no pairing has more rows (`no_more`). More rows than they have partners are a proof that there is no full
pairing (`too_few`).

To pair both tables in order of the number would be enough only while the relative tolerance is at most 1 (`in_order`, `not_in_order`).

Assumed: the distance of two doubles does not shrink when one of them moves away, which is so since rounding keeps the order. `in_order` is about whole
numbers, and doubles may miss it in the last digit. Nothing rests on it. -/
namespace Rows

/-- Spark's rule, with the tolerance of the expected value: whatever that is, the actual values that it takes lie side by side. -/
def near (tolerance : Int → Int) (a e : Int) : Prop := (a - e).natAbs ≤ tolerance e

theorem side_by_side (t : Int → Int) (e a b c : Int) (ab : a ≤ b) (bc : b ≤ c) (ha : near t a e) (hc : near t c e) : near t b e := by
  unfold near at *; omega

structure Stretch where
  low : Nat
  high : Nat

/-- The places of the partners. From `numbers` on are the NaN. -/
def fits (numbers : Nat) (r : Stretch) (p : Nat) : Bool := (r.low ≤ p && p < r.high) || numbers ≤ p

/-- How many get a partner when each in turn takes the first free one. -/
def served (numbers : Nat) : List Stretch → List Nat → Nat
  | [], _ => 0
  | r :: rows, free => match (free.filter (fits numbers r)).min? with
    | none => served numbers rows free
    | some p => served numbers rows (free.filter (· ≠ p)) + 1

/-- Some rows with partners of their own. -/
inductive Paired (numbers : Nat) (free : List Nat) : List Stretch → List Nat → Prop
  | nil : Paired numbers free [] []
  | cons {r rows p ps} : p ∈ free → fits numbers r p = true → p ∉ ps → Paired numbers free rows ps → Paired numbers free (r :: rows) (p :: ps)

/-- Who had `p` takes `q`, if he can. -/
theorem exchanged {m free rows ps} (p q : Nat) (h : Paired m free rows ps) (hq : q ∈ free) (away : q ∉ ps) (ne : q ≠ p)
    (can : ∀ r ∈ rows, fits m r p = true → fits m r q = true) :
    ∃ qs, Paired m (free.filter (· ≠ p)) rows qs ∧ ∀ x ∈ qs, x = q ∨ x ∈ ps ∧ x ≠ p := by
  induction h with
  | nil => exact ⟨[], .nil, by simp⟩
  | @cons r rows x xs hx fx nx rest ih =>
    simp only [List.mem_cons, not_or] at away
    by_cases e : x = p
    · subst e
      -- Nobody else has it.
      have same : ∀ {rows' ys}, Paired m free rows' ys → x ∉ ys → Paired m (free.filter (· ≠ x)) rows' ys := by
        intro rows' ys h
        induction h with
        | nil => intro _; exact .nil
        | cons a b c _ ih => intro n; simp only [List.mem_cons, not_or] at n; exact .cons (by simp [a, Ne.symm n.1]) b c (ih n.2)
      refine ⟨q :: xs, .cons (by simp [hq, ne]) (can r (by simp) fx) away.2 (same rest nx), ?_⟩
      intro y hy
      rcases List.mem_cons.1 hy with h | h
      · exact .inl h
      · exact .inr ⟨by simp [h], fun e => nx (e ▸ h)⟩
    · obtain ⟨qs, hp, from_⟩ := ih away.2 fun r hr => can r (by simp [hr])
      refine ⟨x :: qs, .cons (by simp [hx, e]) fx ?_ hp, ?_⟩
      · intro hx'
        rcases from_ x hx' with h | h
        · exact away.1 h.symm
        · exact nx h.1
      · intro y hy
        rcases List.mem_cons.1 hy with h | h
        · exact .inr ⟨by simp [h], h ▸ e⟩
        · rcases from_ y h with h | h
          · exact .inl h
          · exact .inr ⟨by simp [h.1], h.2⟩

/-- Without `p` at most one row less has a partner. -/
theorem without {m free rows ps} (p : Nat) (h : Paired m free rows ps) :
    ∃ some_ qs, some_.Sublist rows ∧ rows.length ≤ some_.length + 1 ∧ Paired m (free.filter (· ≠ p)) some_ qs ∧ (∀ x ∈ qs, x ∈ ps) ∧ (p ∉ ps → some_ = rows) := by
  induction h with
  | nil => exact ⟨[], [], .refl _, by simp, .nil, by simp, by simp⟩
  | @cons r rows x xs hx fx nx rest ih =>
    obtain ⟨some_, qs, sub, long, hp, from_, all⟩ := ih
    by_cases e : x = p
    · subst e
      refine ⟨some_, qs, sub.cons _, ?_, hp, fun y hy => by simp [from_ y hy], fun n => absurd (by simp) n⟩
      rw [all nx]; simp
    · refine ⟨r :: some_, x :: qs, sub.cons_cons _, by simp only [List.length_cons]; omega, .cons (by simp [hx, e]) fx (fun h => nx (from_ x h)) hp, ?_, ?_⟩
      · intro y hy
        rcases List.mem_cons.1 hy with h | h
        · simp [h]
        · simp [from_ y h]
      · intro n; simp only [List.mem_cons, not_or] at n; rw [all n.2]

/-- No pairing of any of the rows has more of them than are served. -/
theorem no_more (m : Nat) (rows : List Stretch) (order : rows.Pairwise (·.high ≤ ·.high)) (inside : ∀ r ∈ rows, r.high ≤ m) :
    ∀ (free : List Nat) (some_ : List Stretch) (ps : List Nat), some_.Sublist rows → Paired m free some_ ps → some_.length ≤ served m rows free := by
  induction rows with
  | nil => intro free some_ ps sub _; simp [List.sublist_nil.1 sub]
  | cons r rows ih =>
    intro free some_ ps sub h
    have later := List.pairwise_cons.1 order
    have ih := ih later.2 fun x hx => inside x (by simp [hx])
    unfold served
    split
    · next none_ =>
      -- Nobody is free for `r`, so he is not among them.
      have no : ∀ p ∈ free, fits m r p ≠ true := by
        intro p hp f
        have : p ∈ free.filter (fits m r) := by simp [hp, f]
        rw [List.min?_eq_none_iff.1 none_] at this; simp at this
      cases sub with
      | cons _ sub => exact ih free some_ ps sub h
      | cons_cons _ sub => cases h with | cons a b _ _ => exact absurd b (no _ a)
    · next p found =>
      have least := List.min?_eq_some_iff.1 found
      have hp := List.mem_filter.1 least.1
      have small : ∀ q ∈ free, fits m r q = true → p ≤ q := fun q a b => least.2 q (List.mem_filter.2 ⟨a, b⟩)
      cases sub with
      | cons _ sub =>
        obtain ⟨fewer, qs, sub', long, hp', _, _⟩ := without p h
        have := ih _ fewer qs (sub'.trans sub) hp'
        omega
      | @cons_cons rest _ _ sub =>
        cases h with
        | @cons _ _ q qs a b c hrest =>
          have : rest.length ≤ served m rows (free.filter (· ≠ p)) := by
            by_cases e : q = p
            · subst e
              obtain ⟨fewer, qs', _, _, hp', _, all⟩ := without q hrest
              rw [all c] at hp'
              exact ih _ _ _ sub hp'
            · have le := small q a b
              obtain ⟨qs', hp', _⟩ := exchanged p q hrest a c e (by
                intro x hx fx
                have ends := later.1 x (sub.subset hx)
                have high := inside r (by simp)
                simp only [fits, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at fx b ⊢
                omega)
              exact ih _ _ _ sub hp'
          simp only [List.length_cons]; omega

/-- A set of Hall: where all partners of some rows are in a shorter list, these have no partners of their own. -/
theorem too_few {m free rows ps} (met : List Nat) (h : Paired m free rows ps) (all : ∀ r ∈ rows, ∀ p ∈ free, fits m r p = true → p ∈ met) : rows.length ≤ met.length := by
  induction h generalizing met with
  | nil => simp
  | @cons r rows p ps hp fp np rest ih =>
    have here := all r (by simp) p hp fp
    have others : ∀ {rows' qs}, Paired m free rows' qs → p ∉ qs → Paired m (free.filter (· ≠ p)) rows' qs := by
      intro rows' qs h
      induction h with
      | nil => intro _; exact .nil
      | cons a b c _ ih => intro n; simp only [List.mem_cons, not_or] at n; exact .cons (by simp [a, Ne.symm n.1]) b c (ih n.2)
    clear ih
    have count : ∀ {rows' qs}, Paired m free rows' qs → rows'.length = qs.length ∧ qs.Nodup ∧ ∀ q ∈ qs, ∃ r ∈ rows', q ∈ free ∧ fits m r q = true := by
      intro rows' qs h
      induction h with
      | nil => simp
      | @cons r' _ q' _ a b c _ ih =>
        refine ⟨by simp [ih.1], List.nodup_cons.2 ⟨c, ih.2.1⟩, ?_⟩
        intro q hq
        rcases List.mem_cons.1 hq with e | e
        · exact ⟨r', by simp, e ▸ a, e ▸ b⟩
        · obtain ⟨x, hx, y⟩ := ih.2.2 q e; exact ⟨x, by simp [hx], y⟩
    have pigeon : ∀ (qs met : List Nat), qs.Nodup → (∀ q ∈ qs, q ∈ met) → qs.length ≤ met.length := by
      intro qs
      induction qs with
      | nil => simp
      | cons q qs ih =>
        intro met n sub
        have n := List.nodup_cons.1 n
        have := ih (met.erase q) n.2 fun x hx => (List.mem_erase_of_ne fun (e : x = q) => n.1 (e ▸ hx)).2 (sub x (by simp [hx]))
        have len := List.length_erase_of_mem (sub q (by simp))
        have := List.length_pos_of_mem (sub q (by simp))
        simp only [List.length_cons]; omega
    have c := count (.cons hp fp np rest)
    rw [c.1]
    exact pigeon _ met c.2.1 fun q hq => by obtain ⟨x, hx, a, b⟩ := c.2.2 q hq; exact all x hx q a b

/-- Both ends of what an expected value takes move with it while the relative tolerance `n / d` is at most 1. So two pairs that cross can be put in order. -/
theorem in_order (n d c : Int) (n0 : 0 ≤ n) (nd : n ≤ d) (e f a b : Int) (ef : e ≤ f) (ab : a ≤ b)
    (h : d * (b - e).natAbs ≤ c + n * e.natAbs) (k : d * (a - f).natAbs ≤ c + n * f.natAbs) :
    d * (a - e).natAbs ≤ c + n * e.natAbs ∧ d * (b - f).natAbs ≤ c + n * f.natAbs := by
  have d0 : 0 ≤ d := by omega
  have up : ∀ x y : Int, x ≤ y → n * (x.natAbs - y.natAbs) ≤ d * (y - x) ∧ n * (y.natAbs - x.natAbs) ≤ d * (y - x) := by
    intro x y xy
    have one : n * (y - x) ≤ d * (y - x) := Int.mul_le_mul_of_nonneg_right nd (by omega)
    exact ⟨Int.le_trans (Int.mul_le_mul_of_nonneg_left (by omega) n0) one, Int.le_trans (Int.mul_le_mul_of_nonneg_left (by omega) n0) one⟩
  have grows : ∀ x y : Int, x ≤ y → d * x ≤ d * y := fun x y h => Int.mul_le_mul_of_nonneg_left h d0
  have both : ∀ x y : Int, d * (x - y).natAbs = d * x - d * y ∨ d * (x - y).natAbs = d * y - d * x := by
    intro x y
    rcases Int.natAbs_eq (x - y) with h | h
    · exact .inl (by rw [← h, Int.mul_sub])
    · exact .inr (by rw [show ((x - y).natAbs : Int) = y - x by omega, Int.mul_sub])
  have least : ∀ x y : Int, d * x - d * y ≤ d * (x - y).natAbs ∧ d * y - d * x ≤ d * (x - y).natAbs := by
    intro x y
    rw [← Int.mul_sub, ← Int.mul_sub]
    exact ⟨grows _ _ (by omega), grows _ _ (by omega)⟩
  have u := up e f ef
  rw [Int.mul_sub, Int.mul_sub, Int.mul_sub] at u
  have g := grows a b ab
  have h1 := least b e; have k1 := least a f
  rcases both a e with p | p <;> rcases both b f with q | q <;> rw [p, q] <;> omega

/-- With a relative tolerance of 2 that is wrong: -3 and -1 are expected, 1 and 3 are there. In order the second pair is none, and crossed both are. -/
theorem not_in_order : let near (a e : Int) := (a - e).natAbs ≤ 2 * e.natAbs
    near 1 (-3) ∧ ¬ near 3 (-1) ∧ near 3 (-3) ∧ near 1 (-1) := by decide

end Rows
