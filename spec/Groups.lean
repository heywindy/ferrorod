import Core
/-! GROUP BY: one way for every size (B), rows with an address (C), and a model that runs (D). -/
namespace Groups
open Core

/-- An aggregate. `absent`: a partition without rows of a key must not show. That is all that is asked; `join` need not be associative. -/
structure Agg (α β γ : Type) where
  zero : β
  step : β → α → β
  join : β → β → β
  done : β → γ
  absent : ∀ s, join s zero = s

variable {α β γ κ : Type} [DecidableEq κ]

/-- What the answer is, said as plainly as can be: only the rows of the key, where they are, as Spark folds them. The referee runs this. -/
def answer (A : Agg α β γ) (key : α → κ) (t : Placed α) (k : κ) : γ :=
  A.done (spark A.step A.join A.zero (t.map (·.filter fun r => key r = k)))

/-- The engine: one state for each key. -/
def put (m : κ → β) (k : κ) (s : β) : κ → β := fun x => if x = k then s else m x
def take (A : Agg α β γ) (key : α → κ) (m : κ → β) (r : α) : κ → β := put m (key r) (A.step (m (key r)) r)

/-- The states of the keys do not touch each other. -/
theorem keys_apart (A : Agg α β γ) (key : α → κ) (rows : List α) (m : κ → β) (k : κ) :
    rows.foldl (take A key) m k = (rows.filter fun r => key r = k).foldl A.step (m k) := by
  induction rows generalizing m with
  | nil => rfl
  | cons r rs ih =>
    simp only [List.foldl_cons, ih, List.filter_cons]
    by_cases h : key r = k
    · subst h; simp [take, put]
    · have h' : ¬ k = key r := fun e => h e.symm
      simp [take, put, h, h']

/-- B. The one way: each partition is cut into pieces in any way, the states go from piece to piece, and the partitions are joined in turn. -/
def engine (A : Agg α β γ) (key : α → κ) (cut : List (List (List α))) (k : κ) : γ :=
  A.done ((cut.map (handed (take A key) fun _ => A.zero)).foldl (fun m n => fun x => A.join (m x) (n x)) (fun _ => A.zero) k)

omit [DecidableEq κ] in
theorem joined_apart (A : Agg α β γ) (l : List (κ → β)) (m : κ → β) (k : κ) :
    l.foldl (fun m n => fun x => A.join (m x) (n x)) m k = (l.map (· k)).foldl A.join (m k) := by
  induction l generalizing m with
  | nil => rfl
  | cons n l ih => simp [ih]

theorem one_way (A : Agg α β γ) (key : α → κ) (cut : List (List (List α))) (k : κ) :
    engine A key cut k = answer A key (cut.map List.flatten) k := by
  simp [engine, answer, spark, joined_apart, List.map_map, Function.comp_def, any_cut, keys_apart]

/-- A small table is a large one with one piece: size is never seen. -/
theorem size_is_never_seen (A : Agg α β γ) (key : α → κ) (a b : List (List (List α))) (same : a.map List.flatten = b.map List.flatten) :
    engine A key a = engine A key b := by
  funext k; rw [one_way, one_way, same]

/-- Cores: each takes the keys of one hash and leaves the other rows. It needs nothing of `step` and `join`, so DOUBLE may be shared out too. -/
theorem shared_out (A : Agg α β γ) (key : α → κ) (hash : κ → Nat) (t : Placed α) (k : κ) :
    answer A key (t.map (·.filter fun r => hash (key r) = hash k)) k = answer A key t k := by
  simp only [answer, List.map_map, Function.comp_def, by_hash key hash k]

/-- A partition that has no row of the key may be there or not, wherever it is. -/
theorem absent_shows_nowhere (A : Agg α β γ) (key : α → κ) (k : κ) (a b : Placed α) (p : List α) (none : ∀ r ∈ p, key r ≠ k) :
    answer A key (a ++ p :: b) k = answer A key (a ++ b) k := by
  have e : p.filter (fun r => key r = k) = [] := by simpa [List.filter_eq_nil_iff] using none
  simp [answer, spark, List.map_append, List.foldl_append, e, A.absent]

/-! C. A row carries its address: its partition, and its place there. -/

abbrev Address := Nat × Nat

def numbered (p i : Nat) : List α → List (Address × α)
  | [] => []
  | r :: rs => ((p, i), r) :: numbered p (i + 1) rs

def addressed (p : Nat) : Placed α → List (Address × α)
  | [] => []
  | rs :: t => numbered p 0 rs ++ addressed (p + 1) t

/-- Back to partitions: `n` of them, from `p` on. -/
def placed (p n : Nat) (rows : List (Address × α)) : Placed α :=
  (List.range' p n).map fun q => (rows.filter fun r => r.1.1 = q).map (·.2)

theorem numbered_rows (p i : Nat) (rs : List α) : (numbered p i rs).map (·.2) = rs := by
  induction rs generalizing i with
  | nil => rfl
  | cons r rs ih => simp [numbered, ih]

theorem numbered_in (p i : Nat) (rs : List α) : ∀ r ∈ numbered p i rs, r.1.1 = p ∧ i ≤ r.1.2 := by
  induction rs generalizing i with
  | nil => simp [numbered]
  | cons a rs ih =>
    intro r h; simp only [numbered, List.mem_cons] at h
    rcases h with h | h
    · subst h; simp
    · have := ih (i + 1) r h; omega

theorem addressed_in (p : Nat) (t : Placed α) : ∀ r ∈ addressed p t, p ≤ r.1.1 := by
  induction t generalizing p with
  | nil => simp [addressed]
  | cons rs t ih =>
    intro r h; simp only [addressed, List.mem_append] at h
    rcases h with h | h
    · have := numbered_in p 0 rs r h; omega
    · have := ih (p + 1) r h; omega

/-- Nothing is lost: with addresses the partitions can be had back at any time. Compare `forgetting_is_final`. -/
theorem addresses_keep (p : Nat) (t : Placed α) : placed p t.length (addressed p t) = t := by
  induction t generalizing p with
  | nil => rfl
  | cons rs t ih =>
    have mine : (numbered p 0 rs).filter (fun r => r.1.1 = p) = numbered p 0 rs := by
      rw [List.filter_eq_self]; intro r h; simpa using (numbered_in p 0 rs r h).1
    have others : (addressed (p + 1) t).filter (fun r => r.1.1 = p) = [] := by
      rw [List.filter_eq_nil_iff]; intro r h; have := addressed_in (p + 1) t r h; simp; omega
    have tail : placed (p + 1) t.length (numbered p 0 rs ++ addressed (p + 1) t) = placed (p + 1) t.length (addressed (p + 1) t) := by
      unfold placed; apply List.map_congr_left; intro q hq
      have hq := List.mem_range'_1.mp hq
      have : (numbered p 0 rs).filter (fun r => r.1.1 = q) = [] := by
        rw [List.filter_eq_nil_iff]; intro r h; have := (numbered_in p 0 rs r h).1; simp; omega
      simp [this]
    have head : ((numbered p 0 rs ++ addressed (p + 1) t).filter (fun r => r.1.1 = p)).map (·.2) = rs := by
      rw [List.filter_append, mine, others, List.append_nil, numbered_rows]
    show placed p (t.length + 1) (numbered p 0 rs ++ addressed (p + 1) t) = rs :: t
    unfold placed; rw [List.range'_succ, List.map_cons, head]
    exact congrArg _ (tail.trans (ih (p + 1)))

/-- A filter need not know about partitions: the addresses stay with the rows. So ids and sums of DOUBLE after a filter are right. -/
theorem filter_keeps (keep : α → Bool) (p n : Nat) (rows : List (Address × α)) :
    placed p n (rows.filter fun r => keep r.2) = (placed p n rows).map (·.filter keep) := by
  simp only [placed, List.map_map, List.filter_filter, Function.comp_def, List.filter_map]
  apply List.map_congr_left; intro q _
  congr 1; apply List.filter_congr; intro r _; simp [Bool.and_comm]

/-- The same for a step that makes a row out of a row. -/
theorem map_keeps (f : α → δ) (p n : Nat) (rows : List (Address × α)) :
    placed p n (rows.map fun r => (r.1, f r.2)) = (placed p n rows).map (·.map f) := by
  simp [placed, List.filter_map, Function.comp_def]

def before (a b : Address) : Prop := a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 < b.2)

theorem numbered_in_turn (p i : Nat) (rs : List α) : (numbered p i rs).Pairwise fun a b => before a.1 b.1 := by
  induction rs generalizing i with
  | nil => simp [numbered]
  | cons r rs ih =>
    simp only [numbered, List.pairwise_cons]
    refine ⟨fun b h => ?_, ih (i + 1)⟩
    have := numbered_in p (i + 1) rs b h; right; constructor <;> simp <;> omega

theorem addressed_in_turn (p : Nat) (t : Placed α) : (addressed p t).Pairwise fun a b => before a.1 b.1 := by
  induction t generalizing p with
  | nil => simp [addressed]
  | cons rs t ih =>
    simp only [addressed, List.pairwise_append]
    refine ⟨numbered_in_turn p 0 rs, ih (p + 1), fun a ha b hb => ?_⟩
    have := numbered_in p 0 rs a ha; have := addressed_in (p + 1) t b hb; left; omega

theorem before_irrefl (a : Address) : ¬ before a a := by unfold before; omega
theorem before_antisymm {a b : Address} (h : before a b) (g : before b a) : False := by unfold before at *; omega

/-- Workers may finish in any order: two lists with the same rows that both stand in the order of the addresses are one list. -/
theorem order_is_in_the_address (a b : List (Address × α)) (same : a.Perm b)
    (ha : a.Pairwise fun x y => before x.1 y.1) (hb : b.Pairwise fun x y => before x.1 y.1) : a = b := by
  induction a generalizing b with
  | nil => exact (List.nil_perm.mp same).symm
  | cons x xs ih =>
    cases b with
    | nil => exact absurd (List.perm_nil.mp same) (by simp)
    | cons y ys =>
      have hxy : x = y := by
        have hx : x ∈ y :: ys := same.subset (List.mem_cons_self ..)
        have hy : y ∈ x :: xs := same.symm.subset (List.mem_cons_self ..)
        rcases List.mem_cons.mp hx with h | h
        · exact h
        · rcases List.mem_cons.mp hy with g | g
          · exact g.symm
          · exact (before_antisymm ((List.pairwise_cons.mp ha).1 y g) ((List.pairwise_cons.mp hb).1 x h)).elim
      subst hxy
      rw [ih ys (List.perm_cons x |>.mp same) (List.pairwise_cons.mp ha).2 (List.pairwise_cons.mp hb).2]

/-- B and C together: filtered, shuffled and put in order again, the rows still give Spark's answer. -/
theorem whole_law (A : Agg α β γ) (key : α → κ) (keep : α → Bool) (t : Placed α) (rows : List (Address × α))
    (same : rows.Perm ((addressed 0 t).filter fun r => keep r.2)) (inturn : rows.Pairwise fun a b => before a.1 b.1)
    (cut : List (List (List α))) (cuts : cut.map List.flatten = placed 0 t.length rows) (k : κ) :
    engine A key cut k = answer A key (t.map (·.filter keep)) k := by
  have e := order_is_in_the_address _ _ same inturn ((addressed_in_turn 0 t).sublist List.filter_sublist)
  rw [one_way, cuts, e, filter_keeps, addresses_keep]

/-! D. The aggregates themselves, as they run. A sum has seen nothing, or has a value; the error of an overflow stays. -/

inductive Sum (ν : Type) where
  | nothing | value (v : ν) | error
deriving Repr, DecidableEq

def Sum.plus (add : ν → ν → Option ν) : Sum ν → Sum ν → Sum ν
  | .error, _ => .error
  | s, .nothing => s
  | .nothing, s => s
  | .value _, .error => .error
  | .value a, .value b => match add a b with | some c => .value c | none => .error

/-- `start`: what the first value is added to. It shows for DOUBLE, where 0.0 + -0.0 is 0.0. -/
def sumOf (start : ν) (add : ν → ν → Option ν) (read : α → Option ν) : Agg α (Sum ν) (Sum ν) where
  zero := .nothing
  step s r := match read r with
    | none => s
    | some v => match s with
      | .nothing => Sum.plus add (.value start) (.value v)
      | s => Sum.plus add s (.value v)
  join := Sum.plus add
  done s := s
  absent s := by cases s <;> rfl

def countOf (counts : α → Bool) : Agg α Nat Nat where
  zero := 0
  step s r := if counts r then s + 1 else s
  join := (· + ·)
  done s := s
  absent _ := rfl

/-- `count` does not care about partitions: pieces may be counted side by side. -/
theorem count_side_by_side (counts : α → Bool) (t : Placed α) :
    spark (countOf counts).step (countOf counts).join 0 t = t.flatten.foldl (countOf counts).step 0 := by
  apply side_by_side <;> intros <;> simp [countOf] <;> first | omega | (split <;> omega)

/-- A number has to lie between two bounds: those of BIGINT, or so many digits of a DECIMAL. -/
def fits (lo hi a b : Int) : Option Int := if lo ≤ a + b ∧ a + b ≤ hi then some (a + b) else none

def long : Int → Int → Option Int := fits (-9223372036854775808) 9223372036854775807

/-- A sum of BIGINT does care: whether it overflows depends on where the partitions are. -/
theorem overflow_sees_partitions :
    answer (sumOf 0 long (some : Int → Option Int)) (fun _ => ()) [[9223372036854775807], [1, -1]] () = .value 9223372036854775807 ∧
    answer (sumOf 0 long (some : Int → Option Int)) (fun _ => ()) [[9223372036854775807, 1, -1]] () = .error := by decide

/-! DECIMAL. Its state holds `most` at the most (38 digits), but Spark does not always look. With keys and a hash table of fixed width it looks
after each row, as for BIGINT: `sumOf 0 (fits (-most) most)`. Without keys, or beside an aggregate whose state has no fixed width, it looks
only when a partition sends its state, and at the end. -/

def exact (a b : Int) : Option Int := some (a + b)

def sent (most : Int) : Sum Int → Sum Int
  | .value v => if -most ≤ v ∧ v ≤ most then .value v else .error
  | s => s

def whenSent (most : Int) (read : α → Option Int) : Agg α (Sum Int) (Sum Int) where
  zero := .nothing
  step := (sumOf 0 exact read).step
  join s t := Sum.plus exact s (sent most t)
  done := sent most
  absent s := by cases s <;> rfl

/-- The same rows: an overflow with keys, and a sum without. -/
theorem looking_shows :
    answer (sumOf 0 (fits (-9) 9) (some : Int → Option Int)) (fun _ => ()) [[9, 1, -1]] () = .error ∧
    answer (whenSent 9 (some : Int → Option Int)) (fun _ => ()) [[9, 1, -1]] () = .value 9 := by decide

/-! When nothing can go wrong. `up` and `down` add the positive and the negative numbers by themselves. While these fit, no order, no cut and no
partition can lead out of the bounds, so the sum is the plain one, and that may be made in pieces. The code keeps these two numbers as its state. -/

def up (read : α → Option Int) : List α → Int
  | [] => 0
  | r :: rs => max ((read r).getD 0) 0 + up read rs
def down (read : α → Option Int) : List α → Int
  | [] => 0
  | r :: rs => min ((read r).getD 0) 0 + down read rs

theorem up_pos (read : α → Option Int) (rs : List α) : 0 ≤ up read rs := by induction rs <;> simp only [up] <;> omega
theorem down_neg (read : α → Option Int) (rs : List α) : down read rs ≤ 0 := by induction rs <;> simp only [down] <;> omega
theorem up_append (read : α → Option Int) (a b : List α) : up read (a ++ b) = up read a + up read b := by
  induction a <;> simp_all only [List.nil_append, List.cons_append, up] <;> omega
theorem down_append (read : α → Option Int) (a b : List α) : down read (a ++ b) = down read a + down read b := by
  induction a <;> simp_all only [List.nil_append, List.cons_append, down] <;> omega

def Sum.num : Sum Int → Int | .value v => v | _ => 0
theorem num_nothing : Sum.num .nothing = 0 := rfl
theorem num_value (v : Int) : Sum.num (.value v) = v := rfl

/-- Rows in turn, from a state that is no error: the bounds are not met, and the state stays between what `down` and `up` allow. -/
theorem rows_sure (lo hi : Int) (read : α → Option Int) (rs : List α) (s : Sum Int) (ok : s ≠ .error)
    (l : lo ≤ s.num + down read rs) (h : s.num + up read rs ≤ hi) :
    rs.foldl (sumOf 0 (fits lo hi) read).step s = rs.foldl (sumOf 0 exact read).step s ∧
    rs.foldl (sumOf 0 exact read).step s ≠ .error ∧
    s.num + down read rs ≤ (rs.foldl (sumOf 0 exact read).step s).num ∧ (rs.foldl (sumOf 0 exact read).step s).num ≤ s.num + up read rs := by
  induction rs generalizing s with
  | nil => simp [ok, up, down]
  | cons r rs ih =>
    have u := up_pos read rs; have d := down_neg read rs
    simp only [up, down] at l h
    have e : (sumOf 0 (fits lo hi) read).step s r = (sumOf 0 exact read).step s r ∧ (sumOf 0 exact read).step s r ≠ .error ∧
        ((sumOf 0 exact read).step s r).num = s.num + (read r).getD 0 := by
      cases hr : read r with
      | none => simp [sumOf, hr, ok]
      | some v =>
        simp only [hr, Option.getD_some] at l h
        cases s with
        | error => exact absurd rfl ok
        | nothing =>
          rw [num_nothing] at l h
          have c : lo ≤ 0 + v ∧ 0 + v ≤ hi := by omega
          simp only [sumOf, hr, Sum.plus, fits, exact, ite_eq_left c]; simp [Sum.num]
        | value x =>
          rw [num_value] at l h
          have c : lo ≤ x + v ∧ x + v ≤ hi := by omega
          simp only [sumOf, hr, Sum.plus, fits, exact, ite_eq_left c]; simp [Sum.num]
    have := ih ((sumOf 0 exact read).step s r) e.2.1 (by rw [e.2.2]; omega) (by rw [e.2.2]; omega)
    simp only [List.foldl_cons, e.1, up, down]
    rw [e.2.2] at this
    refine ⟨this.1, this.2.1, ?_, ?_⟩ <;> omega

/-- Partitions in turn. `join` is either of the two that Spark has. -/
theorem joins_sure (lo hi : Int) (read : α → Option Int) (join : Sum Int → Sum Int → Sum Int)
    (good : ∀ s t, s ≠ .error → t ≠ .error → lo ≤ s.num + t.num → s.num + t.num ≤ hi → lo ≤ t.num → t.num ≤ hi → join s t = Sum.plus exact s t)
    (t : Placed α) (s : Sum Int) (ok : s ≠ .error)
    (l : lo ≤ s.num + down read t.flatten) (h : s.num + up read t.flatten ≤ hi) (l' : lo ≤ down read t.flatten) (h' : up read t.flatten ≤ hi) :
    (t.map (·.foldl (sumOf 0 (fits lo hi) read).step .nothing)).foldl join s =
    (t.map (·.foldl (sumOf 0 exact read).step .nothing)).foldl (Sum.plus exact) s ∧
    (t.map (·.foldl (sumOf 0 exact read).step .nothing)).foldl (Sum.plus exact) s ≠ .error ∧
    s.num + down read t.flatten ≤ ((t.map (·.foldl (sumOf 0 exact read).step .nothing)).foldl (Sum.plus exact) s).num ∧
    ((t.map (·.foldl (sumOf 0 exact read).step .nothing)).foldl (Sum.plus exact) s).num ≤ s.num + up read t.flatten := by
  induction t generalizing s with
  | nil => simp [ok, up, down]
  | cons p t ih =>
    have u := up_pos read t.flatten; have d := down_neg read t.flatten
    have u' := up_pos read p; have d' := down_neg read p
    simp only [List.flatten_cons, up_append, down_append] at *
    have r := rows_sure lo hi read p .nothing (by simp) (by rw [num_nothing]; omega) (by rw [num_nothing]; omega)
    simp only [num_nothing, Int.zero_add] at r
    obtain ⟨r1, r2, r3, r4⟩ := r
    simp only [List.map_cons, List.foldl_cons, r1]
    generalize hq : p.foldl (sumOf 0 exact read).step .nothing = q at *
    have g := good s q ok r2 (by omega) (by omega) (by omega) (by omega)
    have n : (Sum.plus exact s q) ≠ .error ∧ (Sum.plus exact s q).num = s.num + q.num := by
      cases s <;> cases q <;> first | exact absurd rfl ok | exact absurd rfl r2 | simp [Sum.plus, exact, Sum.num]
    rw [g]
    have := ih (Sum.plus exact s q) n.1 (by rw [n.2]; omega) (by rw [n.2]; omega) (by omega) (by omega)
    rw [n.2] at this
    refine ⟨this.1, this.2.1, ?_, ?_⟩ <;> omega

theorem exact_assoc (a b c : Sum Int) : Sum.plus exact (Sum.plus exact a b) c = Sum.plus exact a (Sum.plus exact b c) := by
  cases a <;> cases b <;> cases c <;> simp [Sum.plus, exact, Int.add_assoc]

/-- The plain sum may be made in any pieces. -/
theorem exact_side_by_side (read : α → Option Int) (t : Placed α) :
    spark (sumOf 0 exact read).step (sumOf 0 exact read).join .nothing t = t.flatten.foldl (sumOf 0 exact read).step .nothing := by
  apply side_by_side
  · intro s; cases s <;> rfl
  · exact exact_assoc
  · intro s r
    cases hr : read r <;> cases s <;> simp [sumOf, hr, Sum.plus, exact]

/-- BIGINT, and DECIMAL that is looked at after each row: where the two sums fit, pieces at the same time give Spark's answer. -/
theorem sure_side_by_side (lo hi : Int) (read : α → Option Int) (t : Placed α) (l : lo ≤ down read t.flatten) (h : up read t.flatten ≤ hi) :
    spark (sumOf 0 (fits lo hi) read).step (sumOf 0 (fits lo hi) read).join .nothing t = t.flatten.foldl (sumOf 0 exact read).step .nothing := by
  rw [← exact_side_by_side]
  refine (joins_sure lo hi read _ ?_ t .nothing (by simp) (by simpa [Sum.num] using l) (by simpa [Sum.num] using h) l h).1
  intro s t hs ht a b _ _
  cases s <;> cases t <;> simp_all [sumOf, Sum.plus, exact, fits, Sum.num]

/-- DECIMAL that is looked at only when it is sent: the same. -/
theorem sent_side_by_side (most : Int) (read : α → Option Int) (t : Placed α) (l : -most ≤ down read t.flatten) (h : up read t.flatten ≤ most) :
    (whenSent most read).done (spark (whenSent most read).step (whenSent most read).join .nothing t) = t.flatten.foldl (sumOf 0 exact read).step .nothing := by
  have j : ∀ s t : Sum Int, s ≠ .error → t ≠ .error → -most ≤ s.num + t.num → s.num + t.num ≤ most → -most ≤ t.num → t.num ≤ most →
      (whenSent most read).join s t = Sum.plus exact s t := by
    intro s t hs ht _ _ a b
    cases s <;> cases t <;> simp_all [whenSent, sent, Sum.plus, exact, Sum.num]
  have J := joins_sure (-most) most read _ j t .nothing (by simp) (by simpa [Sum.num] using l) (by simpa [Sum.num] using h) l h
  have rows : t.map (·.foldl (sumOf 0 (fits (-most) most) read).step .nothing) = t.map (·.foldl (whenSent most read).step .nothing) := by
    apply List.map_congr_left; intro p hp
    have some : ∀ t : Placed α, p ∈ t → down read t.flatten ≤ down read p ∧ up read p ≤ up read t.flatten := by
      intro t hp
      obtain ⟨a, b, e⟩ := List.append_of_mem hp
      subst e
      have := up_pos read a.flatten; have := up_pos read b.flatten; have := down_neg read a.flatten; have := down_neg read b.flatten
      simp only [List.flatten_append, List.flatten_cons, up_append, down_append]; omega
    have := some t hp
    exact (rows_sure (-most) most read p .nothing (by simp) (by rw [num_nothing]; omega) (by rw [num_nothing]; omega)).1
  rw [rows] at J
  rw [← exact_side_by_side]
  show sent most _ = _
  unfold spark
  have e : (whenSent most read).zero = .nothing := rfl
  rw [J.1]
  obtain ⟨-, n, a, b⟩ := J
  simp only [num_nothing, Int.zero_add] at a b
  show sent most (List.foldl (Sum.plus exact) .nothing _) = List.foldl (Sum.plus exact) .nothing _
  revert n a b
  generalize List.foldl (Sum.plus exact) Sum.nothing _ = q
  intro n a b
  cases q <;> simp_all [sent, Sum.num] <;> omega

/-! Without ANSI a BIGINT goes around at the end of its range, and never fails. -/

def around (x : Int) : Int := (x + 9223372036854775808) % 18446744073709551616 - 9223372036854775808
def wraps (a b : Int) : Option Int := some (around (a + b))

/-- So its pieces may always be put together. -/
theorem wraps_side_by_side (read : α → Option Int) (t : Placed α) :
    spark (sumOf 0 wraps read).step (sumOf 0 wraps read).join .nothing t = t.flatten.foldl (sumOf 0 wraps read).step .nothing := by
  apply side_by_side
  · intro s; cases s <;> rfl
  case one =>
    intro s r
    cases hr : read r <;> cases s <;> simp [sumOf, hr, Sum.plus, wraps, around] <;> omega
  · intro a b c; cases a <;> cases b <;> cases c <;> simp [sumOf, Sum.plus, wraps, around] <;> omega

/-! Smallest and largest. Of equal ones, as 0.0 and -0.0, the first stays. -/

def better (less : ν → ν → Bool) : Option ν → Option ν → Option ν
  | none, b => b
  | a, none => a
  | some a, some b => if less a b then some b else some a

def bestOf (less : ν → ν → Bool) (read : α → Option ν) : Agg α (Option ν) (Option ν) where
  zero := none
  step s a := better less s (read a)
  join := better less
  done s := s
  absent := by intro s; cases s <;> rfl

/-- Pieces side by side will do, if `less` orders the values so that being no better than another is handed on. Nothing else is asked, so equal
values may differ in what they are. NULL is no value, and NaN is one that is larger than all others. -/
theorem best_side_by_side (less : ν → ν → Bool) (read : α → Option ν) (t : Placed α)
    (trans : ∀ a b c, less a b = true → less b c = true → less a c = true)
    (rest : ∀ a b c, less a b = false → less b c = false → less a c = false) :
    spark (bestOf less read).step (bestOf less read).join (bestOf less read).zero t = t.flatten.foldl (bestOf less read).step (bestOf less read).zero := by
  apply side_by_side
  · intro x; cases x <;> rfl
  · intro x y z
    cases x with
    | none => rfl
    | some a => cases y with
      | none => cases z <;> rfl
      | some b => cases z with
        | none => cases ab : less a b <;> simp [bestOf, better, ab]
        | some c =>
          have t := trans a b c; have r := rest a b c
          cases ab : less a b <;> cases bc : less b c <;> cases ac : less a c <;> simp_all [bestOf, better]
  · intro s a; simp only [bestOf]; cases read a <;> rfl

end Groups
