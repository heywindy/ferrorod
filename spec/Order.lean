import Groups
/-! Where rows are after each operator, and in which order equal ones come. A table is its partitions, one after the other (`Placed`), and the
address of a row is its place in that line. What Spark chooses by itself, such as the bounds of a sort and which pieces of a shuffle it reads
together, is an argument here: where an answer does not depend on it, that is a theorem, and where it does, nobody can know the order. -/
namespace Order
open Core

variable {α κ : Type}

/-- A stable sort by a number. -/
def sorted (rank : α → Nat) (rows : List α) : List α := rows.mergeSort fun a b => decide (rank a ≤ rank b)

/-- A shuffle. `home`: to which part a row goes. `read`: with which others Spark reads that part. Each partition sends its rows by their part, and
they come partition after partition. -/
def shuffled (home : α → Nat) (read : Nat → Nat) (pieces : Nat) (t : Placed α) : Placed α :=
  (List.range pieces).map fun j => (t.map (sorted home)).flatten.filter fun r => read (home r) = j

/-- ORDER BY. -/
def ordered (rank home : α → Nat) (read : Nat → Nat) (pieces : Nat) (t : Placed α) : Placed α := (shuffled home read pieces t).map (sorted rank)

/-- LIMIT without an order: each partition gives its first rows, and the first of these are taken. -/
def limited (n : Nat) (t : Placed α) : List α := (t.map (·.take n)).flatten.take n

/-- A step that makes of each row some rows, where it is: a filter, a projection, explode, and a join whose other side was sent around. -/
def stepped (f : α → List β) (t : Placed α) : Placed β := t.map (·.flatMap f)

theorem class_kept (rank : α → Nat) (c : Nat) (rows : List α) :
    (sorted rank rows).filter (fun r => rank r = c) = rows.filter fun r => rank r = c := by
  have sub : (rows.filter fun r => rank r = c).Sublist (sorted rank rows) := by
    apply List.sublist_mergeSort
    · intro a b d; simp only [decide_eq_true_eq]; omega
    · intro a b; simp only [Bool.or_eq_true, decide_eq_true_eq]; omega
    · rw [List.pairwise_filter]; apply List.pairwise_of_forall; intro a b ha hb; simp_all
    · exact List.filter_sublist
  have again := sub.filter fun r => decide (rank r = c)
  rw [List.filter_filter] at again; simp only [Bool.and_self] at again
  exact (again.eq_of_length (((List.mergeSort_perm rows _).filter _).length_eq).symm).symm

theorem sorted_perm (rank : α → Nat) (rows : List α) : (sorted rank rows).Perm rows := List.mergeSort_perm rows _

theorem sorted_up (rank : α → Nat) (rows : List α) : (sorted rank rows).Pairwise fun a b => rank a ≤ rank b := by
  have := List.pairwise_mergeSort (le := fun a b : α => decide (rank a ≤ rank b))
    (by intro a b c; simp only [decide_eq_true_eq]; omega) (by intro a b; simp only [Bool.or_eq_true, decide_eq_true_eq]; omega) rows
  exact this.imp (by simp)

/-- By the key, and equal ones by where they were. -/
def Then (rank pos : α → Nat) (a b : α) : Prop := rank a < rank b ∨ (rank a = rank b ∧ pos a < pos b)

theorem sorted_then (rank pos : α → Nat) (rows : List α) (h : rows.Pairwise fun a b => rank a = rank b → pos a < pos b) :
    (sorted rank rows).Pairwise (Then rank pos) := by
  rw [List.pairwise_iff_forall_sublist] at *
  intro a b s
  have up := (List.pairwise_iff_forall_sublist.mp (sorted_up rank rows)) s
  by_cases e : rank a = rank b
  · refine .inr ⟨e, ?_⟩
    have f := s.filter fun r => decide (rank r = rank b)
    rw [class_kept] at f
    simp only [e, decide_true, List.filter_cons_of_pos, List.filter_nil] at f
    exact h (f.trans List.filter_sublist) e
  · exact .inl (by omega)

/-- An order without equals leaves no choice. -/
theorem one_line (rank pos : α → Nat) (a b : List α) (same : a.Perm b) (ha : a.Pairwise (Then rank pos)) (hb : b.Pairwise (Then rank pos)) : a = b := by
  apply same.eq_of_pairwise _ ha hb
  intro x y _ _ h g; unfold Then at *; omega

/-- A task that reads several partitions and sorts them has the rows of each partition as a task of its own would have them. So what is kept by cache(), whose last exchange Spark does not read
together, is the same line, divided by where the rows were sent. -/
theorem apart_after (rank pos : α → Nat) (p : α → Bool) (rows : List α) (line : rows.Pairwise fun a b => pos a < pos b) :
    (sorted rank rows).filter p = sorted rank (rows.filter p) := by
  have kept : (rows.filter p).Pairwise fun a b => pos a < pos b := line.filter p
  exact one_line rank pos _ _ (((sorted_perm rank rows).filter p).trans (sorted_perm rank _).symm)
    ((sorted_then rank pos rows (line.imp (by intro a b h _; exact h))).filter p) (sorted_then rank pos _ (kept.imp (by intro a b h _; exact h)))

theorem parts_perm (f : α → Nat) (rows : List α) (n : Nat) (h : ∀ r ∈ rows, f r < n) :
    ((List.range n).map fun j => rows.filter fun r => f r = j).flatten.Perm rows := by
  induction n generalizing rows with
  | zero => cases rows with | nil => simp | cons r _ => exact absurd (h r (by simp)) (by omega)
  | succ n ih =>
    have low := ih (rows.filter fun r => decide (f r < n)) (by intro r hr; simpa using (List.mem_filter.mp hr).2)
    have same : ((List.range n).map fun j => (rows.filter fun r => decide (f r < n)).filter fun r => decide (f r = j))
        = (List.range n).map fun j => rows.filter fun r => decide (f r = j) := by
      apply List.map_congr_left; intro j hj; rw [List.filter_filter]; apply List.filter_congr; intro r _
      have := List.mem_range.mp hj; by_cases e : f r = j <;> simp [e, this]
    rw [same] at low
    rw [List.range_succ, List.map_append, List.flatten_append]
    have high : (rows.filter fun r => decide (f r = n)) = rows.filter fun r => !decide (f r < n) := by
      apply List.filter_congr; intro r hr; have := h r hr; simp only [← decide_not]; congr 1; simp only [eq_iff_iff]; omega
    simp only [List.map_cons, List.map_nil, List.flatten_cons, List.flatten_nil, List.append_nil, high]
    exact (low.append_right _).trans (List.filter_append_perm _ rows)

/-- What comes to a piece: equal keys have one home, so they stand as they stood. -/
theorem arrival (rank home pos : α → Nat) (t : Placed α) (one : ∀ a b, rank a = rank b → home a = home b) (line : t.flatten.Pairwise fun a b => pos a < pos b) :
    (t.map (sorted home)).flatten.Pairwise fun a b => rank a = rank b → pos a < pos b := by
  rw [List.pairwise_flatten] at *
  refine ⟨?_, ?_⟩
  · intro l hl; obtain ⟨p, hp, rfl⟩ := List.mem_map.mp hl
    refine (sorted_then home pos p ((line.1 p hp).imp (by intro a b h _; exact h))).imp ?_
    intro a b h e; have := one a b e; unfold Then at h; omega
  · rw [List.pairwise_map]
    refine line.2.imp ?_
    intro p q h a ha b hb _
    exact h a ((sorted_perm home p).mem_iff.mp ha) b ((sorted_perm home q).mem_iff.mp hb)

/-- ORDER BY where no row is moved on the way: by the key, and equal rows by their address. The bounds of the ranges, which Spark finds from a
part of the rows, and which ranges it reads together do not show. So the order is known for every size. -/
theorem order_law (rank home pos : α → Nat) (read : Nat → Nat) (pieces : Nat) (t : Placed α) (line : t.flatten.Pairwise fun a b => pos a < pos b)
    (one : ∀ a b, rank a = rank b → home a = home b) (rising : ∀ a b, home a < home b → rank a < rank b)
    (together : ∀ i j, i ≤ j → read i ≤ read j) (all : ∀ r, read (home r) < pieces) :
    (ordered rank home read pieces t).flatten = sorted rank t.flatten := by
  apply one_line rank pos
  · refine .trans ?_ (sorted_perm rank _).symm
    have perm : ∀ l : Placed α, ((l.map (sorted rank)).flatten).Perm l.flatten := by
      intro l; induction l with | nil => simp | cons p l ih => simpa using (sorted_perm rank p).append ih
    refine (perm _).trans ((parts_perm (fun r => read (home r)) _ pieces fun r _ => all r).trans ?_)
    induction t with | nil => simp | cons p t ih => simpa using (sorted_perm home p).append (ih (by simp only [List.flatten_cons, List.pairwise_append] at line; exact line.2.1))
  · unfold ordered shuffled
    rw [List.pairwise_flatten]
    refine ⟨?_, ?_⟩
    · intro l hl; simp only [List.map_map, List.mem_map, List.mem_range, Function.comp] at hl; obtain ⟨j, _, rfl⟩ := hl
      exact sorted_then rank pos _ ((arrival rank home pos t one line).sublist List.filter_sublist)
    · rw [List.map_map, List.pairwise_map]
      refine List.pairwise_lt_range.imp ?_
      intro i j lt a ha b hb
      have ha := (List.mem_filter.mp ((sorted_perm rank _).mem_iff.mp ha)).2
      have hb := (List.mem_filter.mp ((sorted_perm rank _).mem_iff.mp hb)).2
      simp only [decide_eq_true_eq] at ha hb
      refine .inl (rising a b ?_)
      apply Nat.lt_of_not_le; intro h; have := together _ _ h; omega
  · exact sorted_then rank pos _ (line.imp (by intro a b h _; exact h))

/-- After any shuffle the rows of one key stand as they stood, however it was read. So `first`, `row_number` and a list of a key are known for
every size, as long as nobody moves rows afterwards. -/
theorem key_law [DecidableEq κ] (key : α → κ) (home : α → Nat) (read : Nat → Nat) (pieces : Nat) (t : Placed α) (k : κ)
    (one : ∀ a b, key a = key b → home a = home b) (all : ∀ r, read (home r) < pieces) :
    (shuffled home read pieces t).flatten.filter (fun r => key r = k) = t.flatten.filter fun r => key r = k := by
  by_cases any : ∃ r, key r = k
  · obtain ⟨r, hr⟩ := any
    have at_home : ∀ x, key x = k → home x = home r := fun x h => one x r (h.trans hr.symm)
    have part : ∀ p : List α, (sorted home p).filter (fun x => key x = k) = p.filter fun x => key x = k := by
      intro p
      have f : ∀ l : List α, l.filter (fun x => decide (key x = k)) = (l.filter fun x => decide (home x = home r)).filter fun x => decide (key x = k) := by
        intro l; rw [List.filter_filter]; apply List.filter_congr; intro x _
        by_cases h : key x = k
        · simp [h, at_home x h]
        · simp [h]
      rw [f, class_kept, ← f]
    have whole : (t.map (sorted home)).flatten.filter (fun x => decide (key x = k)) = t.flatten.filter fun x => decide (key x = k) := by
      induction t with | nil => rfl | cons p t ih => simp only [List.map_cons, List.flatten_cons, List.filter_append, part, ih]
    have pieces_of : ∀ js : List Nat, js.Nodup → (js.map fun j => (t.map (sorted home)).flatten.filter fun r => decide (read (home r) = j)).flatten.filter (fun x => decide (key x = k))
        = if read (home r) ∈ js then t.flatten.filter (fun x => decide (key x = k)) else [] := by
      intro js nd
      induction js with
      | nil => simp
      | cons j js ih =>
        have nd' := List.nodup_cons.mp nd
        simp only [List.map_cons, List.flatten_cons, List.filter_append, ih nd'.2]
        have here : ((t.map (sorted home)).flatten.filter fun r => decide (read (home r) = j)).filter (fun x => decide (key x = k))
            = if read (home r) = j then t.flatten.filter (fun x => decide (key x = k)) else [] := by
          rw [← whole, List.filter_filter]
          by_cases h : read (home r) = j
          · simp only [h, ite_true]; apply List.filter_congr; intro x _
            by_cases g : key x = k
            · simp [g, at_home x g, h]
            · simp [g]
          · simp only [h, ite_false]; rw [List.filter_eq_nil_iff]; intro x _
            by_cases g : key x = k
            · simp [g, at_home x g, h]
            · simp [g]
        rw [here]
        by_cases h : read (home r) = j
        · have : read (home r) ∉ js := by rw [h]; exact nd'.1
          simp [h, h ▸ this]
        · simp [h]
    unfold shuffled
    rw [pieces_of _ List.nodup_range]; simp [all r]
  · have none : ∀ l : List α, l.filter (fun r => decide (key r = k)) = [] := by
      intro l; rw [List.filter_eq_nil_iff]; intro x _; simp only [decide_eq_true_eq]; exact fun h => any ⟨x, h⟩
    rw [none, none]

/-- LIMIT takes the first of the line, wherever the partitions are. -/
theorem limit_law (n : Nat) (t : Placed α) : limited n t = t.flatten.take n := by
  unfold limited
  induction t generalizing n with
  | nil => rfl
  | cons p t ih =>
    have more : ∀ (k : Nat) (u : Placed α), k ≤ n → (u.map (·.take n)).flatten.take k = u.flatten.take k := by
      intro k u
      induction u generalizing k with
      | nil => simp
      | cons q u iu =>
        intro le
        simp only [List.map_cons, List.flatten_cons, List.take_append, List.take_take, Nat.min_eq_left le, List.length_take]
        congr 1
        by_cases h : n ≤ q.length
        · have a : k - min n q.length = 0 := by omega
          have b : k - q.length = 0 := by omega
          simp [a, b]
        · have a : min n q.length = q.length := by omega
          rw [a]; exact iu (k - q.length) (by omega)
    exact more n (p :: t) (Nat.le_refl n)

/-- A step that works where the rows are keeps the line. -/
theorem step_law (f : α → List β) (t : Placed α) : (stepped f t).flatten = t.flatten.flatMap f := by
  unfold stepped; induction t with | nil => rfl | cons p t ih => simp [ih]

/-! Which pieces one task reads together. Spark looks at how many bytes were sent: up to a bound that the settings give, one task reads everything. Above
it Spark cuts by the sizes of its compressed blocks, which nobody can work out without having them. -/

/-- What is known of it. `apart`: each piece has a task of its own, as the settings say. -/
inductive Reading | together | apart | unknown deriving DecidableEq

/-- What Spark does. `cut`: how it divides the pieces when there is too much. `adaptive`: whether it puts pieces together at all. -/
def truly (adaptive : Bool) (pieces sent bound : Nat) (cut : Nat → Nat) : Nat → Nat :=
  if pieces ≤ 1 then fun _ => 0 else if adaptive then (if sent ≤ bound then fun _ => 0 else cut) else id

/-- What is said of it, from a count of bytes of our own. -/
def told (adaptive : Bool) (pieces counted bound : Nat) : Reading :=
  if pieces ≤ 1 then .together else if adaptive then (if counted ≤ bound then .together else .unknown) else .apart

/-- The safe side is to count too much: whatever is said is true then, and too much only makes `unknown` of what could be known. -/
theorem told_is_true (adaptive : Bool) (pieces sent counted bound : Nat) (cut : Nat → Nat) (enough : sent ≤ counted) :
    (told adaptive pieces counted bound = .together → truly adaptive pieces sent bound cut = fun _ => 0) ∧
    (told adaptive pieces counted bound = .apart → truly adaptive pieces sent bound cut = id) := by
  unfold told truly
  by_cases p : pieces ≤ 1
  · simp [p]
  · by_cases a : adaptive = true
    · by_cases c : counted ≤ bound
      · have : sent ≤ bound := by omega
        simp [p, a, c, this]
      · simp [p, a, c]
    · simp [p, a]

/-- Counting too little is a guess: then it can be said that one task reads everything while two do. -/
theorem too_little_lies : ∃ (pieces sent counted bound : Nat) (cut : Nat → Nat), counted < sent ∧
    told true pieces counted bound = .together ∧ truly true pieces sent bound cut ≠ fun _ => 0 :=
  ⟨2, 2, 1, 1, id, by decide, by decide, fun h => absurd (congrFun h 1) (by simp [truly])⟩

/-- With one piece, or without adaptive execution, it is known at every size. -/
theorem settled_by_settings (adaptive : Bool) (pieces counted bound : Nat) (h : pieces ≤ 1 ∨ adaptive = false) : told adaptive pieces counted bound ≠ .unknown := by
  unfold told; rcases h with h | h
  · simp [h]
  · by_cases p : pieces ≤ 1 <;> simp [p, h]


/-! What is said of an order. There are three answers, so that a plan for which nobody wrote a rule is not taken for one that Spark leaves open. -/

/-- `known`: it is the order of Spark. `left r`: the rule `r` says that Spark leaves it open. `unknown g`: there is no rule for the plan `g`. -/
inductive Stands (R G : Type) | known | left (rule : R) | unknown (gap : G)

/-- Of two steps. A rule is stronger than a gap. -/
def Stands.and : Stands R G → Stands R G → Stands R G
  | .left r, _ => .left r
  | _, .left r => .left r
  | .unknown g, _ => .unknown g
  | _, b => b

/-- Of a whole plan. -/
def Stands.all (steps : List (Stands R G)) : Stands R G := steps.foldr Stands.and .known

/-- Whether a reader that sees the order is refused. `strict`: FERROROD_TIES_FAIL, and the run that looks for what the report tells. -/
def refused (strict : Bool) : Stands R G → Bool
  | .known => false
  | .left _ => true
  | .unknown _ => strict

/-- A refusal follows only from a rule, and one of the steps of the plan names it. -/
theorem refused_by_a_rule (steps : List (Stands R G)) (h : refused false (Stands.all steps) = true) : ∃ r, Stands.left r ∈ steps := by
  induction steps with
  | nil => simp [Stands.all, refused] at h
  | cons a rest ih =>
    have tail : refused false (Stands.all rest) = true → ∃ r, Stands.left r ∈ a :: rest := fun g => (ih g).imp fun r m => List.mem_cons_of_mem _ m
    cases a with
    | left r => exact ⟨r, by simp⟩
    | known => apply tail; cases e : Stands.all rest <;> simp_all [Stands.all, Stands.and, refused]
    | unknown g => apply tail; cases e : Stands.all rest <;> simp_all [Stands.all, Stands.and, refused]

/-- And what has no rule is never silent: where the strict run refuses nothing, every step is known. -/
theorem silent_is_known (steps : List (Stands R G)) (h : refused true (Stands.all steps) = false) : ∀ s ∈ steps, s = .known := by
  induction steps with
  | nil => simp
  | cons a rest ih =>
    cases a with
    | left r => simp [Stands.all, Stands.and, refused] at h
    | known =>
      have := ih (by cases e : Stands.all rest <;> simp_all [Stands.all, Stands.and, refused])
      simpa using this
    | unknown g => cases e : Stands.all rest <;> simp_all [Stands.all, Stands.and, refused]

/-! Windows over windows. Spark works out the one with fewer keys first where it can (its rule TransposeWindow), and the other one sorts again. -/

/-- The upper window goes below the lower one. -/
def sinks [DecidableEq κ] (upper lower : List κ) : Bool := upper.length < lower.length && upper.all (lower.contains ·)

/-- Two windows never change places for ever. -/
theorem sinks_once [DecidableEq κ] (a b : List κ) (h : sinks a b = true) : sinks b a = false := by
  simp only [sinks, Bool.and_eq_true, decide_eq_true_eq] at *
  have : ¬ b.length < a.length := by omega
  simp [this]

/-- It shows which is first: a window by `k` after one by `(k, s)` finds the rows of a `k` in the order of `s`, and before it as they came. -/
theorem turn_shows : ∃ (k s : Nat → Nat) (rows : List Nat), sorted k (sorted (fun r => 10 * k r + s r) rows) ≠ sorted k rows :=
  ⟨fun _ => 0, fun r => 9 - r, [1, 2], by simp [sorted]⟩

end Order
