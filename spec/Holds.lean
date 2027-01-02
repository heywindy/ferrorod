/-! What a session holds, and what a question costs (src/connect/archive.blood, src/connect/roll.blood, src/connect/delta.blood, src/connect/listed.blood).

A session may hold thousands of views, tables and DataFrames. Two laws are kept:
what a question costs depends on what it reads, and what nobody can name any more is gone.

So a request takes out what it can reach by name or number, and works with these alone. Here is why the answer is the same (`reached`), why
the work is the same however much there is beside (`taken_alone`), why letting go of the rest shows nowhere (`swept`), that the names are found
in a text by one reading (`found_iff`), and why a version of a table that was only added to needs no rows of its own (`shared_chain`). -/
namespace Holds

/-- A view, table or function: what it reads, and how its answer is made from theirs. `α` is an answer. -/
structure View (α : Type) where
  reads : List Nat
  work : List (Option α) → Option α

/-- What there is, by name or number. -/
abbrev Session (α : Type) := Nat → Option (View α)

/-- The answer of a name. Views of Spark are nested at most so deep. -/
def answer {α} (s : Session α) : Nat → Nat → Option α
  | 0, _ => none
  | n + 1, x => match s x with
    | none => none
    | some v => v.work (v.reads.map (answer s n))

/-- With each view it has all that the view reads. -/
def Closed {α} (s : Session α) (c : Nat → Prop) : Prop := ∀ x, c x → ∀ v, s x = some v → ∀ y ∈ v.reads, c y

/-- Two sessions have the same there, and where one has nothing the other has nothing. -/
def Agree {α} (s t : Session α) (c : Nat → Prop) : Prop := ∀ x, c x → s x = t x

/-- What is taken out is enough: the answer is that of the whole session. -/
theorem reached {α} (s t : Session α) (c : Nat → Prop) (hc : Closed s c) (ha : Agree s t c) :
    ∀ n x, c x → answer s n x = answer t n x := by
  intro n
  induction n with
  | zero => intro x _; rfl
  | succ n ih =>
    intro x hx
    unfold answer
    rw [← ha x hx]
    cases h : s x with
    | none => rfl
    | some v =>
      show v.work _ = v.work _
      congr 1
      exact List.map_congr_left fun y hy => ih y (hc x hx v h y hy)

/-- Takes out what the names in `todo` need. `out`: what is out already. Each step is one name looked up. -/
def take {α} (s : Session α) : Nat → List Nat → List Nat → List Nat
  | 0, _, out => out
  | _ + 1, [], out => out
  | n + 1, x :: todo, out =>
    if x ∈ out then take s n todo out
    else match s x with
      | none => take s n todo out
      | some v => take s n (v.reads ++ todo) (x :: out)

/-- It looks at nothing but what can be reached: a session with nothing else makes it do the same, step by step. -/
theorem taken_alone {α} (s t : Session α) (c : Nat → Prop) (hc : Closed s c) (ha : Agree s t c) :
    ∀ n todo out, (∀ x ∈ todo, c x) → take s n todo out = take t n todo out := by
  intro n
  induction n with
  | zero => intros; rfl
  | succ n ih =>
    intro todo out h
    cases todo with
    | nil => rfl
    | cons x todo =>
      have hx : c x := h x (by simp)
      have ht : ∀ y ∈ todo, c y := fun y hy => h y (by simp [hy])
      unfold take
      rw [← ha x hx]
      split
      · exact ih _ _ ht
      · cases hs : s x with
        | none => exact ih _ _ ht
        | some v =>
          refine ih _ _ fun y hy => ?_
          rcases List.mem_append.mp hy with hy | hy
          · exact hc x hx v hs y hy
          · exact ht y hy

/-- A session that has let go of all but these. -/
def swept {α} (s : Session α) (keep : Nat → Bool) : Session α := fun x => if keep x then s x else none

/-- If what is kept has all that it reads, nobody who can still name something sees that the rest is gone. -/
theorem swept_same {α} (s : Session α) (keep : Nat → Bool) (hc : Closed s (fun x => keep x = true)) (n x : Nat) (hx : keep x = true) :
    answer (swept s keep) n x = answer s n x :=
  (reached s (swept s keep) _ hc (fun y hy => by simp [swept, hy]) n x hx).symm

/-! ## Names in a text -/

/-- The tree of names, read along a text from one place: what is left of each name that fits so far. `read`: what was read. -/
def walk (read : List Char) (left : List (List Char)) : List Char → List (List Char)
  | [] => if [] ∈ left then [read] else []
  | c :: rest =>
    (if [] ∈ left then [read] else []) ++
    walk (read ++ [c]) (left.filterMap fun n => match n with | [] => none | d :: m => if d = c then some m else none) rest

theorem walk_iff (text : List Char) : ∀ read left n, n ∈ walk read left text ↔ ∃ m ∈ left, m <+: text ∧ n = read ++ m := by
  induction text with
  | nil =>
    intro read left n
    unfold walk
    constructor
    · intro h
      split at h
      · next he => exact ⟨[], he, List.prefix_rfl, by simpa using h⟩
      · simp at h
    · rintro ⟨m, hm, hp, rfl⟩
      have : m = [] := List.prefix_nil.mp hp
      subst this
      simp [hm]
  | cons c rest ih =>
    intro read left n
    unfold walk
    rw [List.mem_append, ih]
    constructor
    · rintro (h | ⟨m, hm, hp, rfl⟩)
      · split at h
        · next he => exact ⟨[], he, List.nil_prefix, by simpa using h⟩
        · simp at h
      · obtain ⟨k, hk, hf⟩ := List.mem_filterMap.mp hm
        cases k with
        | nil => simp at hf
        | cons d k =>
          simp only at hf
          split at hf
          · next hd =>
            injection hf with hf
            subst hd hf
            exact ⟨_, hk, (List.cons_prefix_cons).mpr ⟨rfl, hp⟩, by simp⟩
          · simp at hf
    · rintro ⟨m, hm, hp, rfl⟩
      cases m with
      | nil => left; simp [hm]
      | cons d m =>
        obtain ⟨hd, hq⟩ := List.cons_prefix_cons.mp hp
        subst hd
        exact .inr ⟨m, List.mem_filterMap.mpr ⟨_, hm, by simp⟩, hq, by simp⟩

/-- What is found at one place of a text are the names that stand there, all of them and no other. -/
theorem found_iff (names : List (List Char)) (text n : List Char) : n ∈ walk [] names text ↔ n ∈ names ∧ n <+: text := by
  rw [walk_iff]
  constructor
  · rintro ⟨m, hm, hp, rfl⟩; exact ⟨hm, hp⟩
  · rintro ⟨hn, hp⟩; exact ⟨n, hn, hp, rfl⟩

/-! ## Versions of a table of Delta -/

/-- Rows that were added stand behind the others, so the version before is the first rows of the next one. -/
theorem shared {β} (rows more : List β) : (rows ++ more).take rows.length = rows := by simp

/-- The same over many versions: the count of an old version is enough, whichever later one it is taken from. -/
theorem shared_chain {β} (last : List β) (old next : Nat) (h : old ≤ next) : (last.take next).take old = last.take old := by
  rw [List.take_take, Nat.min_eq_left h]

/-! ## What was pickled for functions

A view that calls a function has the number of its body, and so has the view that is the function. `cost` counts what a question reads: a number for each name, and a body for each function that runs. -/

/-- What a question reads: one number for each of `names`, and the bodies of those that it runs. -/
def cost (size : Nat → Nat) (names runs : List Nat) : Nat := names.length + (runs.map size).sum

/-- A question that runs nothing costs the same whatever the sizes are. -/
theorem bodies_rest (size size' : Nat → Nat) (names : List Nat) : cost size names [] = cost size' names [] := rfl

/-- The sizes of bodies that do not run show nowhere. -/
theorem bodies (size size' : Nat → Nat) (names runs : List Nat) (h : ∀ n ∈ runs, size n = size' n) : cost size names runs = cost size' names runs := by
  have : runs.map size = runs.map size' := List.map_congr_left h
  simp [cost, this]

/-- Views that had a name before are needed by a new view only through the DataFrames in its plan. With those of others left out it answers the same, and however
often a name was given again, it holds no more than these DataFrames mean. -/
theorem past_only {α} (meant : Nat → α → Bool) (ids : List Nat) (past : List α) (i : Nat) (h : i ∈ ids) :
    (past.filter (fun v => ids.any (meant · v))).filter (meant i) = past.filter (meant i) := by
  rw [List.filter_filter]
  apply List.filter_congr
  intro v _
  cases hv : meant i v with
  | false => simp
  | true => simp; exact ⟨i, h, hv⟩

/-! ## What a view keeps

A view that is named again stays for those who need it. Who needs it is who opens it: not who has its name somewhere in his text, as a column, in a string or in a comment.
Otherwise each round of a program that makes the same views again hangs one more behind the last one. -/

/-- How many older views stay behind a name after so many rounds. `opens`: whether the new one reads the old one. -/
def behind (opens : Bool) : Nat → Nat
  | 0 => 0
  | n + 1 => if opens then behind opens n + 1 else 0

/-- A view that does not read the one before keeps none, however often it is made. -/
theorem no_chain (n : Nat) : behind false n = 0 := by cases n <;> rfl

/-- One that does is a longer plan each time, and has all of them. -/
theorem true_chain (n : Nat) : behind true n = n := by
  induction n with
  | zero => rfl
  | succ n ih => simp [behind, ih]

/-- What is opened may be told too large, as when nobody knows it, but never too small: with more the answer is the same (`reached`). Here: if `c` has all
that is read, so has each `d` that has more and is closed. -/
theorem more_is_right {α} (s t : Session α) (c d : Nat → Prop) (hd : Closed s d) (hcd : ∀ x, c x → d x) (ha : Agree s t d) (n x : Nat) (hx : c x) :
    answer s n x = answer t n x := reached s t d hd ha n x (hcd x hx)

/-! ## Files of the session

Large tables rest in files. A file goes when no view has cells in it. -/

/-- It is enough to look at the files that a request has laid and at those that a view has left. If all files were needed before, what these leave is what
looking at all of them would leave. -/
theorem tidied (files laid left : List Nat) (before after : Nat → Bool) (h : ∀ f ∈ files, before f = true)
    (hl : ∀ f ∈ files, before f = true → after f = false → f ∈ left) :
    (files ++ laid).filter (fun f => !((laid ++ left).contains f && !after f)) = (files ++ laid).filter after := by
  apply List.filter_congr
  intro f hf
  cases ha : after f with
  | true => simp
  | false =>
    have : f ∈ laid ∨ f ∈ left := by
      rcases List.mem_append.mp hf with hf | hf
      · exact .inr (hl f hf (h f hf) ha)
      · exact .inl hf
    simpa [Classical.or_iff_not_imp_left] using this

/-! ## What a request takes of the system

After a request a process has as many threads, open files and helpers as before it, apart from what has a name. Helpers stay for a while, and somebody has to
wait for the end of it: one thread for all runs (`send_home` in python/worker.py). -/

/-- What happens to the thread that waits: a run ends, or nobody came for long enough. -/
inductive Event | ended | rested

/-- How many threads wait. -/
def waiting : Nat → List Event → Nat
  | n, [] => n
  | n, .ended :: rest => waiting (if n = 0 then 1 else n) rest
  | n, .rested :: rest => waiting (n - 1) rest

/-- There is never more than one, whatever the number of runs. -/
theorem one_waits (es : List Event) : ∀ n, n ≤ 1 → waiting n es ≤ 1 := by
  induction es with
  | nil => intro n h; exact h
  | cons e es ih =>
    intro n h
    cases e with
    | ended => apply ih; split <;> omega
    | rested => apply ih; omega

/-- With one for each run there are as many as runs, until the first of them goes. -/
def waiting_each : Nat → List Event → Nat
  | n, [] => n
  | n, .ended :: rest => waiting_each (n + 1) rest
  | n, .rested :: rest => waiting_each (n - 1) rest

theorem each_waits (runs : Nat) : ∀ n, waiting_each n (List.replicate runs .ended) = n + runs := by
  induction runs with
  | zero => intro n; rfl
  | succ k ih => intro n; simp [List.replicate_succ, waiting_each, ih]; omega

/-! ## Lists of files

A DataFrame, a view, a table and cache() keep lists of files. Each list counts who has it, and goes when nobody has. -/

/-- Who keeps which lists: a list for each keeper. It holds twice in src/connect/listed.blood: DataFrames and views keep readers, and readers keep lists of files. -/
abbrev Keepers := List (List Nat)

/-- How many have this list. -/
def kept (ks : Keepers) (n : Nat) : Nat := (ks.map (List.count n)).sum

/-- A list goes exactly when nobody has it. -/
theorem free_iff (ks : Keepers) (n : Nat) : kept ks n = 0 ↔ ∀ k ∈ ks, n ∉ k := by
  induction ks with
  | nil => simp [kept]
  | cons k ks ih =>
    have h : kept (k :: ks) n = k.count n + kept ks n := by simp [kept]
    rw [h, Nat.add_eq_zero_iff, ih]
    simp [List.count_eq_zero]

/-- When a keeper has other lists from now on, adding these and taking away those keeps every count right, without a look at the others. -/
theorem counted (before after : Keepers) (old new : List Nat) (n : Nat) :
    kept (before ++ new :: after) n = kept (before ++ old :: after) n + new.count n - old.count n := by
  simp [kept]
  omega

/-! ## Rows that a program gave (src/connect/given.blood)

Nobody says when the last name of such rows goes: a plan, a view and cache() have names. So now and then all of them are searched, and what has no name goes.
Here is when, and why neither the searches nor the rows that wait for one cost more than what is there anyway. -/

/-- `held`: bytes of rows. `most`: the most that had a name at the end of a search. `last`: how many bytes the last search read. `before`: all searches before it together. `came`: all rows that ever came. -/
structure Rows where
  held : Nat
  most : Nat
  last : Nat
  before : Nat
  came : Nat

/-- `b` bytes come. If these would take more room than there ever had to be, by more than the last search read, all names are searched first: `live` bytes have one, and the search reads `r`. -/
def Rows.arrive (s : Rows) (b live r : Nat) : Rows :=
  if s.held + b > s.most + s.last then ⟨live + b, max s.most live, r, s.before + s.last, s.came + b⟩
  else ⟨s.held + b, s.most, s.last, s.before, s.came + b⟩

def Rows.Paid (s : Rows) : Prop := s.before + s.held ≤ 2 * s.came + s.most

theorem paid_first : Rows.Paid ⟨0, 0, 0, 0, 0⟩ := by simp [Rows.Paid]

theorem paid_next (s : Rows) (b live r : Nat) (h : s.Paid) : (s.arrive b live r).Paid := by
  unfold Rows.Paid Rows.arrive at *
  split <;> simp only <;> omega

/-- All searches but the last read at most twice the bytes that came, and as much again as rows had a name at once. -/
theorem searches_paid (s : Rows) (h : s.Paid) : s.before ≤ 2 * s.came + s.most := by unfold Rows.Paid at h; omega

/-- Rows that nobody can name take no room that was not needed before, but for what one search reads: either all that is there has a name, or it fits into that. -/
theorem room (s : Rows) (b live r : Nat) :
    (s.arrive b live r).held = live + b ∨ (s.arrive b live r).held ≤ s.most + s.last := by
  unfold Rows.arrive
  split
  · exact Or.inl rfl
  · exact Or.inr (by simp only; omega)

/-! ## What a plan opens

A view needs the views that its plan opens. Where some query of the plan was not read, any name in its text may be one, its own too, and then each
view that takes a name needs the one before it, and all are kept. So the queries that were read are counted against those that the text has. -/

/-- Each query that was read stands in the plan at a place of its own. If they are as many as the plan has, none is left that nobody read. -/
theorem none_unread {α} (read there : List α) (own : read.Sublist there) (many : there.length ≤ read.length) : read = there :=
  own.eq_of_length_le many

/-- So what those open that were read is all that the plan opens. -/
theorem all_opened {α} (opens : α → List Nat) (read there : List α) (own : read.Sublist there) (many : there.length ≤ read.length) (x : Nat) :
    (∃ q ∈ there, x ∈ opens q) ↔ ∃ q ∈ read, x ∈ opens q := by
  rw [none_unread read there own many]

/-- The plan is looked through at the places where a query can stand. What is of a kind that is not known counts with all its bytes, so `count` is at least what is `there`.
Then as many read as counted are still all. A name, a comment or a row that says `from` is at no such place, and is not in `there`. -/
theorem counted_high {α} (read there : List α) (own : read.Sublist there) (count : Nat) (high : there.length ≤ count) (all : count ≤ read.length) : read = there :=
  none_unread read there own (Nat.le_trans high all)

end Holds
