/-! What is read, and by whom, goes down through every step and every query inside of an expression (`Reads` in src/engine/cells.blood, `Table.as_read` and `load` in src/engine/run.blood).

Spark leaves out a window that nobody reads, and then the rows stand as they would without it. Two things have to be known for that. The first is which columns of a row are read. A query
inside of an expression looks for a name in its own tables first, and only what is not there is read of the row around it. The second is how the rows stand without the window: each
window sorts them, and equal rows stay as they stood, so what lies below shows through the ties of what lies above. -/
namespace Reads
variable {N V : Type} [DecidableEq N]

/-- `sub cols rows what fold`: a query over `rows`, which have the columns `cols`. -/
inductive Ex (N V : Type) where
  | name (n : N)
  | value (v : V)
  | both (f : V → V → V) (a b : Ex N V)
  | sub (cols : List N) (rows : List (N → V)) (what : Ex N V) (fold : List V → V)

def found (cols : List N) (row around : N → V) : N → V := fun n => if n ∈ cols then row n else around n

def worked (row : N → V) : Ex N V → V
  | .name n => row n
  | .value v => v
  | .both f a b => f (worked row a) (worked row b)
  | .sub cols rows what fold => fold (rows.map fun r => worked (found cols r row) what)

/-- What is read of the row. -/
def reads : Ex N V → List N
  | .name n => [n]
  | .value _ => []
  | .both _ a b => reads a ++ reads b
  | .sub cols _ what _ => (reads what).filter fun n => decide (n ∉ cols)

/-- Two rows that are the same in what is read give the same. So a column that is not in `reads` may be missing, also where a query inside has one of that name. -/
theorem only_what_is_read (e : Ex N V) (a b : N → V) (same : ∀ n ∈ reads e, a n = b n) : worked a e = worked b e := by
  induction e generalizing a b with
  | name n => exact same n (by simp [reads])
  | value v => rfl
  | both f x y hx hy =>
    simp only [worked]
    rw [hx a b fun n h => same n (by simp [reads, h]), hy a b fun n h => same n (by simp [reads, h])]
  | sub cols rows what fold ih =>
    simp only [worked]
    congr 1
    apply List.map_congr_left
    intro r _
    apply ih
    intro n h
    unfold found
    by_cases c : n ∈ cols
    · simp [c]
    · simp only [c, ite_false]; exact same n (by simp [reads, h, c])

/-- A name that is found inside is not read outside, though it stands there: who takes each name for a column of the row reads too much. -/
theorem a_name_is_not_a_reading : ∃ e : Ex Nat Nat, reads e = [] ∧ ∃ cols rows fold, e = .sub cols rows (.name 0) fold :=
  ⟨.sub [0] [] (.name 0) fun _ => 0, by simp [reads], [0], [], fun _ => 0, rfl⟩

/-- What somebody takes of a query that is called `c`: all of it, as `c.*` does, or a column by its name. -/
inductive Taken (N : Type) where
  | star
  | one (n : N)

/-- What he gets: of a star each column of the query, of a name the one that is called so. -/
def given (cols : List N) (row : N → V) : Taken N → List V
  | .star => cols.map row
  | .one n => [row n]

/-- What has to be asked inside of the query, where nobody knows that it is called `c` (`Reads.past_alias`). -/
def asked_inside (cols : List N) : Taken N → List N
  | .star => cols
  | .one n => [n]

omit [DecidableEq N] in
/-- Two rows that are the same in what is asked inside give him the same. -/
theorem past_the_alias (cols : List N) (t : Taken N) (a b : N → V) (same : ∀ n ∈ asked_inside cols t, a n = b n) : given cols a t = given cols b t := by
  cases t with
  | star => exact List.map_congr_left same
  | one n => simp [given, same n (by simp [asked_inside])]

omit [DecidableEq N] in
/-- And less does not do: a star whose column `n` is not asked inside gives something else as soon as `n` is another one. So a star that is not understood inside must not count as nothing. -/
theorem a_star_needs_each (cols : List N) (n : N) (there : n ∈ cols) (a b : N → V) (other : a n ≠ b n) : given cols a .star ≠ given cols b .star := by
  intro h
  exact other (List.map_inj_left.mp h n there)

variable {α : Type}

/-- Which of two rows comes first after these windows, the lowest first: each by its rank, and equal ones as they stood. -/
def stands : List (α → Nat) → (α → α → Prop) → α → α → Prop
  | [], p => p
  | r :: rest, p => stands rest fun a b => r a < r b ∨ r a = r b ∧ p a b

/-- Windows above one that tells all rows apart, or that one itself, do not see what was below it: it may have been left out. -/
theorem told_apart_hides (r : α → Nat) (apart : ∀ a b, r a = r b → a = b) (rest : List (α → Nat)) (p q : α → α → Prop) (never : ∀ a, ¬ p a a ∧ ¬ q a a) :
    stands (r :: rest) p = stands (r :: rest) q := by
  have one : (fun a b => r a < r b ∨ r a = r b ∧ p a b) = fun a b => r a < r b ∨ r a = r b ∧ q a b := by
    funext a b
    apply propext
    constructor
    · rintro (h | ⟨h, k⟩)
      · exact .inl h
      · have e := apart a b h; subst e; exact absurd k (never a).1
    · rintro (h | ⟨h, k⟩)
      · exact .inl h
      · have e := apart a b h; subst e; exact absurd k (never a).2
  simp only [stands, one]

/-- Leaving out the last windows gives the rows as those below left them, so a line that was noted there is right. -/
theorem noted_below_is_right (low high : List (α → Nat)) (p : α → α → Prop) : stands (low ++ high) p = stands high (stands low p) := by
  induction low generalizing p with
  | nil => rfl
  | cons r rest ih => simp only [List.cons_append, stands]; exact ih _

/-- With a tie above, and with the window itself the last, leaving it out shows. So rows that stand by a window that is not read have no order that is known. -/
theorem left_out_shows : ∃ (low top : Nat → Nat) (p : Nat → Nat → Prop), stands [low, top] p 0 1 ∧ ¬ stands [low] p 0 1 :=
  ⟨fun a => 1 - a, fun a => a, fun a b => a < b, by simp [stands], by simp [stands]⟩

theorem tie_shows_below : ∃ (low top : Nat → Nat) (p : Nat → Nat → Prop), stands [low, top] p 1 0 ∧ ¬ stands [top] p 1 0 :=
  ⟨fun a => 1 - a, fun _ => 0, fun a b => a < b, by simp [stands], by simp [stands]⟩

/-- Where a row goes that is sent by a partition `by`, and where the last of these windows has it: a window over a part of what the last one was divided by finds the rows where they are. -/
def sent {K T : Type} (hash : K → T) (by_ : α → K) (a : α) : T := hash (by_ a)

/-- Windows of one partition have each row in the same task, whichever of them is left out. -/
theorem same_partition_same_tasks {K T : Type} (hash : K → T) (low top : α → K) (one : low = top) : sent hash low = sent hash top := by rw [one]

/-- With two partitions it shows which one sent the rows, also where the last window tells all rows apart. -/
theorem another_partition_shows : ∃ (hash : Nat → Nat) (low top : Nat → Nat), (∀ a b, top a = top b → a = b) ∧ sent hash low ≠ sent hash top :=
  ⟨id, fun _ => 0, id, fun _ _ h => h, fun h => absurd (congrFun h 1) (by simp [sent])⟩

/-- A window that may go: the columns `of` that it gives, and where each row stood below it. -/
structure Above where
  of : List Nat
  line : Nat → Nat

/-- The rows as they stand for who reads these columns (`Table.as_read`): a window goes while nobody reads what it gives, and then the next one below is looked at. -/
def without {R : Type} (read : Nat → Bool) : List Above → (Nat → R) → Nat → R
  | [], rows => rows
  | u :: rest, rows => if u.of.any read then rows else without read rest (rows ∘ u.line)

/-- Who leaves out a window leaves out the next one below too, when that gives nothing that this one does not give: one note says what both said (`Unread.at_once`). -/
theorem left_at_once {R : Type} (read : Nat → Bool) (u v : Above) (rest : List Above) (rows : Nat → R) (inside : ∀ c ∈ v.of, c ∈ u.of) :
    without read (u :: v :: rest) rows = without read (⟨u.of, u.line ∘ v.line⟩ :: rest) rows := by
  unfold without
  by_cases h : u.of.any read
  · simp [h]
  · have g : ¬ v.of.any read := by
      intro hv
      obtain ⟨c, hc, hr⟩ := List.any_eq_true.mp hv
      exact h (List.any_eq_true.mpr ⟨c, inside c hc, hr⟩)
    simp only [h, without, g]
    rfl

/-! A step that makes equal rows one, as DISTINCT does, goes where its columns hold a key of the rows below (`left_by_key` in src/engine/keyed.blood). Then what only it read is read by nobody. -/

/-- No two rows have one key, and the columns of the step tell the key: no two are equal for the step, so it takes none away. -/
theorem key_takes_none {R C K : Type} (rows : List R) (columns : R → C) (key : C → K) (apart : rows.Pairwise fun a b => key (columns a) ≠ key (columns b)) : (rows.map columns).Nodup := by
  unfold List.Nodup
  rw [List.pairwise_map]
  exact apart.imp fun h same => h (by rw [same])

/-- Without the key among its columns it may take some. -/
theorem without_a_key_some_go : ∃ rows : List (Nat × Nat), (rows.map Prod.fst).Nodup ∧ ¬ (rows.map Prod.snd).Nodup := ⟨[(0, 5), (1, 5)], by decide, by decide⟩

/-- A step goes because the one below it left no two rows equal (`key_takes_none`). So that one has to stay: with both gone, equal rows are left. A step that is left out may not say of the rows below that equal ones do not matter. -/
theorem gone_keeps_all : ∃ rows : List Nat, rows.eraseDups.Nodup ∧ ¬ rows.Nodup := ⟨[0, 0], by decide, by decide⟩

/-- A join in which each row of the left side meets one of the right side at most, as it is asked for a key of that side: what was a key of the left side is one of the pairs. -/
theorem join_keeps_a_key {L R K J : Type} (pairs : List (L × R)) (key : L → K) (ask : L → J) (other : R → J) (distinct : pairs.Nodup)
    (left : ∀ p ∈ pairs, ∀ q ∈ pairs, key p.1 = key q.1 → p.1 = q.1) (right : ∀ p ∈ pairs, ∀ q ∈ pairs, other p.2 = other q.2 → p.2 = q.2) (meet : ∀ p ∈ pairs, ask p.1 = other p.2) :
    (pairs.map fun p => key p.1).Nodup := by
  unfold List.Nodup
  rw [List.pairwise_map]
  refine distinct.imp_of_mem fun {p q} hp hq apart same => apart ?_
  have l := left p hp q hq same
  exact Prod.ext l (right p hp q hq (by rw [← meet p hp, ← meet q hq, l]))

/-- A plan beside itself gives no other rows than alone, once equal ones are one. -/
theorem beside_itself {R : Type} (rows : List R) (x : R) : x ∈ rows ++ rows ↔ x ∈ rows := by simp

/-- EXCEPT of some of the same rows is a condition. NULL is no: such a row is not taken away, so what is unknown counts as false. -/
theorem except_is_a_condition {R : Type} (rows : List R) (c : R → Option Bool) (x : R) :
    (x ∈ rows ∧ ¬ (x ∈ rows.filter fun r => c r = some true)) ↔ x ∈ rows.filter fun r => !(c r).getD false := by
  simp only [List.mem_filter]
  cases h : c x with
  | none => simp
  | some b => cases b <;> simp

/-! What is not known, and what a plan shares with its parts. -/

/-- What is known of the names that count after a step. `all`: every one may count. -/
structure Known (N : Type) where
  all : Bool
  later : Option (List N)

/-- Who takes this for the names that count leaves the others out. -/
def Known.counts {N : Type} [DecidableEq N] (k : Known N) (n : N) : Bool := match k.later with | none => true | some l => l.contains n

/-- Where a name may count that the list does not have, a list says too little: so what is not known has no list, and then each name counts. -/
theorem unknown_is_no_list {N : Type} [DecidableEq N] (k : Known N) (safe : ∀ truth : N → Bool, ∀ n, truth n = true → k.counts n = true) : ∀ n, k.counts n = true :=
  fun n => safe (fun _ => true) n rfl

/-- An empty list is the worst of them: nothing counts. -/
theorem an_empty_list_says_nothing_counts {N : Type} [DecidableEq N] (n : N) : (Known.mk true (some ([] : List N))).counts n = false := rfl

/-- A plan: steps, and below them leaves. -/
inductive Plan (S L : Type) where
  | leaf (l : L)
  | one (s : S) (below : Plan S L)
  | two (s : S) (left right : Plan S L)

def Plan.leaves {S L : Type} : Plan S L → List L
  | .leaf l => [l]
  | .one _ b => b.leaves
  | .two _ a b => a.leaves ++ b.leaves

def Plan.parts {S L : Type} : Plan S L → List (Plan S L)
  | .leaf l => [.leaf l]
  | .one s b => .one s b :: b.parts
  | .two s a b => .two s a b :: (a.parts ++ b.parts)

/-- The leaves of a part are leaves of the whole. -/
theorem a_part_has_its_leaves {S L : Type} (p q : Plan S L) (part : q ∈ p.parts) : ∀ l ∈ q.leaves, l ∈ p.leaves := by
  induction p with
  | leaf l => simp only [Plan.parts, List.mem_singleton] at part; subst part; exact fun _ h => h
  | one s b ih =>
    simp only [Plan.parts, List.mem_cons] at part
    rcases part with rfl | h
    · exact fun _ h => h
    · exact ih h
  | two s a b iha ihb =>
    simp only [Plan.parts, List.mem_cons, List.mem_append] at part
    rcases part with rfl | h | h
    · exact fun _ h => h
    · exact fun l m => List.mem_append.mpr (.inl (iha h l m))
    · exact fun l m => List.mem_append.mpr (.inr (ihb h l m))

/-- No plan is without leaves, so a kept plan that shares none with this one is no part of it. -/
theorem no_leaf_no_part {S L : Type} (p q : Plan S L) (none_ : ∀ l ∈ q.leaves, l ∉ p.leaves) : q ∉ p.parts := by
  intro part
  have some_ : ∃ l, l ∈ q.leaves := by
    induction q with
    | leaf l => exact ⟨l, by simp [Plan.leaves]⟩
    | one s b ih =>
      clear ih none_ part
      induction b with
      | leaf l => exact ⟨l, by simp [Plan.leaves]⟩
      | one _ _ ih => exact ih
      | two _ _ _ ih _ => obtain ⟨l, h⟩ := ih; exact ⟨l, by simp [Plan.leaves] at h ⊢; exact .inl h⟩
    | two s a b iha ihb =>
      clear iha ihb none_ part
      induction a with
      | leaf l => exact ⟨l, by simp [Plan.leaves]⟩
      | one _ _ ih => exact ih
      | two _ _ _ ih _ => obtain ⟨l, h⟩ := ih; exact ⟨l, by simp [Plan.leaves] at h ⊢; rcases h with h | h <;> simp [h]⟩
  obtain ⟨l, h⟩ := some_
  exact none_ l h (a_part_has_its_leaves p q part l h)

/-- What is written down of the names in an expression: a name, and whether it stood behind a table of another side only. `Reads.without_those_of` takes a name away when all places
where it is said are such. Counting them for each name goes through the list once per name; two sets that are filled in one pass say the same. -/
def behind (said : List (N × Bool)) (n : N) : Nat := (said.filter fun x => x.1 = n).length
def away (said : List (N × Bool)) (n : N) : Nat := (said.filter fun x => decide (x.1 = n) && x.2).length

theorem told_in_one_pass (said : List (N × Bool)) (n : N) :
    (0 < behind said n ∧ behind said n = away said n) ↔ ((n, true) ∈ said ∧ (n, false) ∉ said) := by
  have least : ∀ l : List (N × Bool), away l n ≤ behind l n := by
    intro l
    induction l with
    | nil => simp [away, behind]
    | cons x l ih =>
      obtain ⟨m, f⟩ := x
      unfold away behind at ih ⊢
      by_cases h : m = n <;> cases f <;> simp only [List.filter_cons, h, decide_true, decide_false, Bool.and_true, Bool.and_false, ite_true, ite_false, List.length_cons, Bool.false_eq_true] <;> omega
  have same : ∀ l : List (N × Bool), behind l n = away l n ↔ (n, false) ∉ l := by
    intro l
    induction l with
    | nil => simp [away, behind]
    | cons x l ih =>
      obtain ⟨m, f⟩ := x
      have le := least l
      unfold away behind at ih le ⊢
      by_cases h : m = n
      · subst h
        cases f
        · simp only [List.filter_cons, decide_true, Bool.and_false, ite_true, ite_false, List.length_cons, Bool.false_eq_true, List.mem_cons, true_or, not_true, iff_false]; omega
        · simpa [List.filter_cons] using ih
      · have h' : n ≠ m := fun e => h e.symm
        simpa [List.filter_cons, h, h'] using ih
  rw [same]
  constructor
  · rintro ⟨some_, none_⟩
    obtain ⟨⟨m, f⟩, h⟩ := List.exists_mem_of_length_pos some_
    simp only [List.mem_filter, decide_eq_true_eq] at h
    obtain ⟨h, rfl⟩ := h
    cases f
    · exact absurd h none_
    · exact ⟨h, none_⟩
  · rintro ⟨h, none_⟩
    exact ⟨List.length_pos_of_mem (List.mem_filter.mpr ⟨h, by simp⟩), none_⟩

end Reads
