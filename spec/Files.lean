/-! In which partitions Spark 4.0.1 reads files, and in which order. It cuts each file that can be cut into pieces of `most` bytes, puts the
pieces in order of size, the largest first, and fills partition after partition. Files of one size stay as the folder lists them, which is up to
the disk: so the listing is an argument here, and what does not depend on it is a theorem. -/
namespace Files

/-- The settings: spark.sql.files.maxPartitionBytes, openCostInBytes, maxPartitionNum, and the least number of partitions that is wanted:
minPartitionNum, or else leafNodeDefaultParallelism, or else the number of cores. -/
structure Ways where
  most : Nat
  opening : Nat
  wanted : Nat
  limit : Option Nat := none

variable {α : Type}

/-- A file, where the piece begins, and how long it is. -/
abbrev Piece (α : Type) := α × Nat × Nat
def size (p : Piece α) : Nat := p.2.2

/-- Every byte of every file, and what it costs to open it. Empty files are not there. -/
def total (w : Ways) (sizes : List Nat) : Nat := (sizes.map (· + w.opening)).sum
def largest (w : Ways) (sizes : List Nat) : Nat := min w.most (max w.opening (total w sizes / w.wanted))

/-- The pieces of a file of `left` bytes more, from `start` on. -/
def cut (most start left : Nat) : List (Nat × Nat) :=
  if _h : most = 0 ∨ left ≤ most then (if left = 0 then [] else [(start, left)]) else (start, most) :: cut most (start + most) (left - most)
termination_by left
decreasing_by omega

/-- Fills partitions. `now`: the pieces of the one that is open, and `full` how much it holds. -/
def fill (most opening : Nat) (size : β → Nat) : List β → List β → Nat → List (List β)
  | [], now, _ => if now.isEmpty then [] else [now]
  | p :: ps, now, full =>
    if full + size p > most then (if now.isEmpty then [] else [now]) ++ fill most opening size ps [p] (size p + opening)
    else fill most opening size ps (now ++ [p]) (full + size p + opening)

def down (ps : List (Piece α)) : List (Piece α) := ps.mergeSort fun a b => decide (size b ≤ size a)

def pieces (w : Ways) (whole : Bool) (files : List (α × Nat)) : List (Piece α) :=
  let there := files.filter fun f => f.2 ≠ 0
  there.flatMap fun f => (if whole then [(0, f.2)] else cut (largest w (there.map (·.2))) 0 f.2).map fun c => (f.1, c)

/-- Spark cannot cut in pieces of nothing: with no cost to open a file and fewer bytes than partitions wanted it says "step cannot be 0". -/
def fails (w : Ways) (whole : Bool) (files : List (α × Nat)) : Bool :=
  let sizes := (files.filter fun f => f.2 ≠ 0).map (·.2)
  !whole && !sizes.isEmpty && largest w sizes == 0

/-- The partitions. `whole`: files that cannot be cut, as those in gzip. `files`: as the folder lists them. -/
def plan (w : Ways) (whole : Bool) (files : List (α × Nat)) : List (List (Piece α)) :=
  let most := largest w ((files.filter fun f => f.2 ≠ 0).map (·.2))
  let line := down (pieces w whole files)
  let parts := fill most w.opening size line [] 0
  match w.limit with
  | none => parts
  | some n => if parts.length ≤ n then parts else
      fill (max most ((((line.map size).map (· + w.opening)).sum + n - 1) / n)) w.opening size line [] 0

/-- No piece is lost, and none moves: read one partition after the other they are the pieces in order of size. -/
theorem fill_all (most opening : Nat) (size : β → Nat) (ps now : List β) (full : Nat) : (fill most opening size ps now full).flatten = now ++ ps := by
  induction ps generalizing now full with
  | nil => unfold fill; cases now <;> simp
  | cons p ps ih => unfold fill; split <;> cases now <;> simp [ih]

theorem fill_sizes (most opening : Nat) (size : β → Nat) (ps now : List β) (full : Nat) :
    (fill most opening size ps now full).map (·.map size) = fill most opening id (ps.map size) (now.map size) full := by
  induction ps generalizing now full with
  | nil => cases now <;> simp [fill]
  | cons p ps ih =>
    simp only [List.map_cons, fill, id]
    split
    · cases now <;> simp [ih]
    · rw [ih]; simp

theorem down_falls (ps : List (Piece α)) : (down ps).Pairwise fun a b => size b ≤ size a := by
  have := List.pairwise_mergeSort (le := fun a b : Piece α => decide (size b ≤ size a))
    (by intro a b c; simp only [decide_eq_true_eq]; omega) (by intro a b; simp only [Bool.or_eq_true, decide_eq_true_eq]; omega) ps
  exact this.imp (by simp)

theorem down_sizes (a b : List (Piece α)) (h : a.Perm b) : (down a).map size = (down b).map size := by
  have p : ((down a).map size).Perm ((down b).map size) :=
    (((List.mergeSort_perm a _).trans h).trans (List.mergeSort_perm b _).symm).map size
  refine p.eq_of_pairwise (le := fun x y => y ≤ x) (fun x y _ _ h g => Nat.le_antisymm g h) ?_ ?_
  · rw [List.pairwise_map]; exact down_falls a
  · rw [List.pairwise_map]; exact down_falls b

theorem total_perm (w : Ways) (a b : List Nat) (h : a.Perm b) : total w a = total w b := (h.map _).sum_nat
theorem largest_perm (w : Ways) (a b : List Nat) (h : a.Perm b) : largest w a = largest w b := by unfold largest; rw [total_perm w a b h]

theorem pieces_perm (w : Ways) (whole : Bool) (a b : List (α × Nat)) (h : a.Perm b) : (pieces w whole a).Perm (pieces w whole b) := by
  unfold pieces
  simp only [largest_perm w _ _ ((h.filter fun f => decide (f.2 ≠ 0)).map (·.2))]
  exact (h.filter _).flatMap_right _

/-- However the folder lists the files: how many partitions there are, and how long the pieces in each are. -/
theorem shape_law (w : Ways) (whole : Bool) (a b : List (α × Nat)) (h : a.Perm b) :
    (plan w whole a).map (·.map size) = (plan w whole b).map (·.map size) := by
  have s := down_sizes _ _ (pieces_perm w whole a b h)
  have l := largest_perm w _ _ ((h.filter fun f => decide (f.2 ≠ 0)).map (·.2))
  have same : ∀ m, (fill m w.opening size (down (pieces w whole a)) [] 0).map (·.map size) = (fill m w.opening size (down (pieces w whole b)) [] 0).map (·.map size) := by
    intro m; rw [fill_sizes, fill_sizes, s]
  unfold plan
  cases w.limit with
  | none => simp only [l]; exact same _
  | some n =>
    have count := congrArg List.length (same (largest w ((b.filter fun f => decide (f.2 ≠ 0)).map (·.2))))
    simp only [List.length_map] at count
    simp only [l, s, count]
    split <;> exact same _

/-- Where no two pieces have one size the whole plan is known, whatever the folder says. -/
theorem apart_law (w : Ways) (whole : Bool) (a b : List (α × Nat)) (h : a.Perm b)
    (apart : ∀ x ∈ pieces w whole a, ∀ y ∈ pieces w whole a, size x = size y → x = y) : plan w whole a = plan w whole b := by
  have p := pieces_perm w whole a b h
  have line : down (pieces w whole a) = down (pieces w whole b) := by
    have q : (down (pieces w whole a)).Perm (down (pieces w whole b)) := ((List.mergeSort_perm _ _).trans p).trans (List.mergeSort_perm _ _).symm
    refine q.eq_of_pairwise (le := fun x y => size y ≤ size x) ?_ (down_falls _) (down_falls _)
    intro x y hx hy le ge
    exact apart x ((List.mergeSort_perm _ _).mem_iff.mp hx) y (p.mem_iff.mpr ((List.mergeSort_perm _ _).mem_iff.mp hy)) (Nat.le_antisymm ge le)
  unfold plan
  simp only [line, largest_perm w _ _ ((h.filter fun f => decide (f.2 ≠ 0)).map (·.2))]

/-- One file that is no larger than it costs to open one is one partition, whatever else its size is: so a file that we wrote reads as the one that
Spark would have written. -/
theorem one_law (w : Ways) (whole : Bool) (f : α) (n : Nat) (there : n ≠ 0) (small : n ≤ w.opening) (room : n ≤ w.most) (limit : w.limit ≠ some 0) :
    plan w whole [(f, n)] = [[(f, 0, n)]] := by
  have fits : n ≤ largest w [n] := by unfold largest; omega
  have one : pieces w whole [(f, n)] = [(f, 0, n)] := by
    unfold pieces
    cases whole
    · simp only [List.filter, there, ne_eq, not_false_eq_true, decide_true, List.flatMap_cons, List.flatMap_nil, List.map_cons, List.map_nil]
      unfold cut; simp [fits, there]
    · simp [there]
  have parts : ∀ m, n ≤ m → fill m w.opening size (down [(f, 0, n)]) [] 0 = [[(f, 0, n)]] := by
    intro m h; simp [down, fill, size, Nat.not_lt.mpr h]
  unfold plan
  simp only [one]
  have k : ([(f, n)].filter fun g => decide (g.2 ≠ 0)).map (·.2) = [n] := by simp [there]
  rw [k]
  cases e : w.limit with
  | none => exact parts _ fits
  | some l =>
    have : 1 ≤ l := by cases l with | zero => exact absurd e limit | succ l => omega
    simp [parts _ fits, this]

theorem cut_falls (most start left : Nat) : (cut most start left).Pairwise (fun a b => b.2 ≤ a.2) ∧ ∀ c ∈ cut most start left, most = 0 ∨ c.2 ≤ most := by
  induction left using Nat.strongRecOn generalizing start with
  | ind left ih =>
    unfold cut
    split
    · split
      · simp
      · simp; omega
    · have h := ih (left - most) (by omega) (start + most)
      refine ⟨List.pairwise_cons.mpr ⟨fun c m => ?_, h.1⟩, fun c m => ?_⟩
      · have := h.2 c m; simp only; omega
      · rcases List.mem_cons.mp m with e | m
        · subst e; exact .inr (Nat.le_refl _)
        · exact h.2 c m

/-- One file is read from its begin to its end, one partition after the other, however it is cut. So a table of one file has its rows in the order in which they
were written. -/
theorem one_file_in_line (w : Ways) (whole : Bool) (f : α) (n : Nat) : (plan w whole [(f, n)]).flatten = pieces w whole [(f, n)] := by
  have line : down (pieces w whole [(f, n)]) = pieces w whole [(f, n)] := by
    unfold down
    apply List.mergeSort_of_pairwise
    unfold pieces
    by_cases z : n = 0
    · simp [z]
    · cases whole
      · simp only [List.filter, z, ne_eq, not_false_eq_true, decide_true, List.flatMap_cons, List.flatMap_nil, List.append_nil, List.pairwise_map]
        exact (cut_falls _ _ _).1.imp (by intro a b h; exact decide_eq_true h)
      · simp [z]
  unfold plan
  simp only [line]
  cases w.limit with
  | none => simp [fill_all]
  | some l => simp only; split <;> simp [fill_all]

/-- Two files of one size: the listing decides which comes first, so nobody can know it from the files. -/
theorem equal_sizes_show : ∃ (w : Ways) (a b : List (Nat × Nat)), a.Perm b ∧ plan w true a ≠ plan w true b :=
  ⟨⟨100, 4, 10, none⟩, [(1, 5), (2, 5)], [(2, 5), (1, 5)], List.Perm.swap _ _ _, by
    simp [plan, pieces, largest, total, down, size, fill]⟩

/-- Files that hold the same rows may come in any order: what is read is the same. -/
theorem same_rows_hide (a b : List (List α)) (h : a.Perm b) (same : ∀ x ∈ a, ∀ y ∈ a, x = y) : a = b := by
  cases a with
  | nil => exact (List.Perm.nil_eq h)
  | cons x xs =>
    have all : ∀ y ∈ x :: xs, y = x := fun y hy => same y hy x List.mem_cons_self
    have left := List.eq_replicate_of_mem all
    have right := List.eq_replicate_of_mem fun y hy => all y (h.mem_iff.mpr hy)
    rw [left, right, h.length_eq]

/-! How the rows of `createDataFrame` come to partitions. Python packs `each` rows into a piece, which is what one partition would get but not more than 1024, and Spark
deals the pieces out evenly: partition i ends with piece (i + 1) * pieces / k. -/
def each (n k : Nat) : Nat := max 1 (min (n / k) 1024)
def handedUpTo (n k i : Nat) : Nat := min n (i * ((n + each n k - 1) / each n k) / k * each n k)
def handed (n k : Nat) : List Nat := (List.range k).map fun i => handedUpTo n k (i + 1) - handedUpTo n k i

theorem handed_rises (n k i : Nat) : handedUpTo n k i ≤ handedUpTo n k (i + 1) := by
  unfold handedUpTo
  have h : i * ((n + each n k - 1) / each n k) / k ≤ (i + 1) * ((n + each n k - 1) / each n k) / k := Nat.div_le_div_right (Nat.mul_le_mul_right _ (Nat.le_succ i))
  have := Nat.mul_le_mul_right (each n k) h
  omega

/-- Every row is in one partition. -/
theorem handed_all (n k : Nat) (cores : 0 < k) : (handed n k).sum = n := by
  have up : ∀ m, ((List.range m).map fun i => handedUpTo n k (i + 1) - handedUpTo n k i).sum = handedUpTo n k m := by
    intro m
    induction m with
    | zero => simp [handedUpTo]
    | succ m ih => rw [List.range_succ, List.map_append, List.sum_append, ih]; have := handed_rises n k m; simp; omega
  unfold handed
  rw [up k]
  unfold handedUpTo
  rw [Nat.mul_div_cancel_left _ cores]
  have pos : 0 < each n k := by unfold each; omega
  have d := Nat.div_add_mod (n + each n k - 1) (each n k)
  have m := Nat.mod_lt (n + each n k - 1) pos
  have c := Nat.mul_comm (each n k) ((n + each n k - 1) / each n k)
  omega

example : handed 24 10 = [2, 2, 2, 2, 4, 2, 2, 2, 2, 4] := by decide
example : handed 5 10 = [0, 1, 0, 1, 0, 1, 0, 1, 0, 1] := by decide

end Files
