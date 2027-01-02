/-! What a window settles. The order of a table may be open, as that of several files is, and still be known inside of the groups of a window: it puts the rows
of a group in one task and sorts them. So "open" is no word about a table, but about two of its rows.

`before` and `after` are two runs of Spark over the same rows, each a position for every row. They are the same inside (`Same`) when two rows of one `block`
with another `tie` follow each other alike in both. A window over `part` by `rank` is stable: rows with an equal rank that were in one task before stay as they stood; of
rows from several tasks nobody knows it. Afterwards `part` is the block, and two rows are told apart by their rank, or as they were before (`window_settles`).

A group that lies in one block, and whose rows are all told apart, is the same list in every run (`list_is_known`): for `collect_list`, `first`, `last` and the
next window alike. A condition leaves rows out, and an exchange keeps the order of what one task sent (`condition_keeps`, `exchange_keeps`). With a tie it is as open as it
was, for these rows only (`tie_shows`). -/
namespace Inside
variable {α : Type}

/-- Two runs agree about rows of one block that are told apart. -/
def Same (block tie p q : α → Nat) : Prop := ∀ a b, block a = block b → tie a ≠ tie b → (p a < p b ↔ q a < q b)

/-- Nothing is known of rows that have all one tie, as those of several files. -/
theorem open_at_first (p q : α → Nat) : Same (fun _ => 0) (fun _ => 0) p q := fun _ _ _ h => absurd rfl h

/-- What a run does in a window: by the rank, and equal ones of one task as they stood. `task` is where a row was; a block was never divided. -/
def Sorts (part rank task p p' : α → Nat) : Prop :=
  ∀ a b, part a = part b → (rank a < rank b → p' a < p' b) ∧ (rank a = rank b → task a = task b → p a < p b → p' a < p' b)

theorem window_settles (block tie part rank p q p' q' tie' : α → Nat) (taskp taskq : α → Nat)
    (known : Same block tie p q) (apart : ∀ a b, p a = p b → a = b) 
    (wholep : ∀ a b, block a = block b → taskp a = taskp b) (wholeq : ∀ a b, block a = block b → taskq a = taskq b)
    (hp : Sorts part rank taskp p p') (hq : Sorts part rank taskq q q')
    (finer : ∀ a b, part a = part b → tie' a ≠ tie' b → rank a ≠ rank b ∨ (block a = block b ∧ tie a ≠ tie b)) :
    Same part tie' p' q' := by
  have one : ∀ a b, part a = part b → tie' a ≠ tie' b → (p' a < p' b ∧ q' a < q' b) ∨ (p' b < p' a ∧ q' b < q' a) := by
    intro a b same differ
    by_cases r : rank a = rank b
    · rcases finer a b same differ with h | ⟨hb, ht⟩
      · exact absurd r h
      have ne : a ≠ b := by intro e; subst e; exact ht rfl
      rcases Nat.lt_trichotomy (p a) (p b) with lt | eq | gt
      · exact .inl ⟨(hp a b same).2 r (wholep a b hb) lt, (hq a b same).2 r (wholeq a b hb) ((known a b hb ht).mp lt)⟩
      · exact absurd (apart a b eq) ne
      · exact .inr ⟨(hp b a same.symm).2 r.symm (wholep b a hb.symm) gt, (hq b a same.symm).2 r.symm (wholeq b a hb.symm) ((known b a hb.symm (Ne.symm ht)).mp gt)⟩
    · rcases Nat.lt_or_gt_of_ne r with lt | gt
      · exact .inl ⟨(hp a b same).1 lt, (hq a b same).1 lt⟩
      · exact .inr ⟨(hp b a same.symm).1 gt, (hq b a same.symm).1 gt⟩
  intro a b same differ
  rcases one a b same differ with ⟨h, k⟩ | ⟨h, k⟩ <;> constructor <;> intro <;> omega

/-- A window that divides what was divided already sends nothing: every task sorts all it has, by the group and then the rank in it. So the block stays as large as it was. -/
theorem block_stays (block tie rank p q p' q' tie' : α → Nat) (known : Same block tie p q) (apart : ∀ a b, p a = p b → a = b)
    (hp : Sorts block rank block p p') (hq : Sorts block rank block q q')
    (finer : ∀ a b, block a = block b → tie' a ≠ tie' b → rank a ≠ rank b ∨ tie a ≠ tie b) : Same block tie' p' q' :=
  window_settles block tie block rank p q p' q' tie' block block known apart (fun _ _ h => h) (fun _ _ h => h) hp hq
    fun a b h d => (finer a b h d).imp id fun t => ⟨h, t⟩

/-- A task sorts all that it has, by the partition and then by the order in it (`rank` is both). So where it is known which rows one task has, these are the block, and rows of two
partitions are told apart as well. -/
theorem task_settles (block tie task rank p q p' q' tie' : α → Nat) (taskp taskq : α → Nat) (known : Same block tie p q) (apart : ∀ a b, p a = p b → a = b)
    (wholep : ∀ a b, block a = block b → taskp a = taskp b) (wholeq : ∀ a b, block a = block b → taskq a = taskq b)
    (hp : Sorts task rank taskp p p') (hq : Sorts task rank taskq q q')
    (finer : ∀ a b, task a = task b → tie' a ≠ tie' b → rank a ≠ rank b ∨ (block a = block b ∧ tie a ≠ tie b)) : Same task tie' p' q' :=
  window_settles block tie task rank p q p' q' tie' taskp taskq known apart wholep wholeq hp hq finer

/-- Whoever comes first in two runs has one tie, so it is enough for the first value that the rows of that tie agree. -/
theorem first_is_known {β : Type} (block tie p q : α → Nat) (see : α → β) (known : Same block tie p q) (x y : α) (one : block x = block y)
    (fx : p x ≤ p y) (fy : q y ≤ q x) (agree : tie x = tie y → see x = see y) (pinj : ∀ a b, p a = p b → a = b) : see x = see y := by
  by_cases t : tie x = tie y
  · exact agree t
  · by_cases e : p x = p y
    · rw [pinj x y e]
    · have := (known x y one t).mp (by omega); omega

/-- Fewer rows, and the same of each two that are left. -/
theorem condition_keeps (keep : α → Prop) (block tie p q : α → Nat) (h : Same block tie p q) :
    Same (fun a : {a // keep a} => block a) (fun a => tie a) (fun a => p a) (fun a => q a) := fun a b => h a b

/-- An exchange keeps rows in turn that one task sent to one place. -/
theorem exchange_keeps (block tie p q p' q' : α → Nat) (h : Same block tie p q)
    (hp : ∀ a b, block a = block b → (p' a < p' b ↔ p a < p b)) (hq : ∀ a b, block a = block b → (q' a < q' b ↔ q a < q b)) : Same block tie p' q' :=
  fun a b same differ => (hp a b same).trans ((h a b same differ).trans (hq a b same).symm)

/-- A join that the rows of one side pass through: to one task by the key, or nowhere, and there sorted by the key at most. Two rows of one block with one key stay in turn. -/
theorem join_keeps (block tie key p q p' q' : α → Nat) (taskp taskq : α → Nat) (known : Same block tie p q)
    (wholep : ∀ a b, block a = block b → taskp a = taskp b) (wholeq : ∀ a b, block a = block b → taskq a = taskq b)
    (hp : Sorts key (fun _ => 0) taskp p p') (hq : Sorts key (fun _ => 0) taskq q q')
    (apart : ∀ a b, p a = p b → a = b) :
    ∀ a b, block a = block b → key a = key b → tie a ≠ tie b → (p' a < p' b ↔ q' a < q' b) := by
  intro a b hb hk ht
  have ne : a ≠ b := by intro e; subst e; exact ht rfl
  rcases Nat.lt_trichotomy (p a) (p b) with lt | eq | gt
  · have l := (hp a b hk).2 rfl (wholep a b hb) lt
    have r := (hq a b hk).2 rfl (wholeq a b hb) ((known a b hb ht).mp lt)
    omega
  · exact absurd (apart a b eq) ne
  · have l := (hp b a hk.symm).2 rfl (wholep b a hb.symm) gt
    have r := (hq b a hk.symm).2 rfl (wholeq b a hb.symm) ((known b a hb.symm (Ne.symm ht)).mp gt)
    omega

/-- The rows of a group as two runs give them: one list, when the group is in one block and no two of its rows have one tie. -/
theorem list_is_known (block tie p q : α → Nat) (known : Same block tie p q) (x y : List α) (same : x.Perm y)
    (hx : x.Pairwise fun a b => p a < p b) (hy : y.Pairwise fun a b => q a < q b)
    (one : ∀ a ∈ x, ∀ b ∈ x, block a = block b) (told : ∀ a ∈ x, ∀ b ∈ x, tie a = tie b → a = b) : x = y := by
  have hy' : y.Pairwise fun a b => p a < p b := by
    refine hy.imp_of_mem ?_
    intro a b ha hb lt
    have ha := same.mem_iff.mpr ha
    have hb := same.mem_iff.mpr hb
    have ne : tie a ≠ tie b := by intro e; have := told a ha b hb e; subst this; omega
    exact (known a b (one a ha b hb) ne).mpr lt
  exact same.eq_of_pairwise (fun a b _ _ h k => by omega) hx hy'

/-- What only looks at the rows through `see` may have ties whose rows look the same. -/
theorem list_looks_known {β : Type} (see : α → β) (x y : List α) (h : x.map see = y.map see) (f : List β → β) : f (x.map see) = f (y.map see) := by rw [h]

/-- Two runs that differ only in which of the rows with one tie stands where: who sees of a row what is the same for its tie, and beside it what belongs to the place, sees the same. -/
theorem placed_is_known {β γ δ : Type} (tie : α → Nat) (x y : List α) (turned : x.map tie = y.map tie) (see : α → β) (even : ∀ a b, tie a = tie b → see a = see b)
    (number : Nat → γ) (f : β → γ → δ) : x.mapIdx (fun i a => f (see a) (number i)) = y.mapIdx (fun i a => f (see a) (number i)) := by
  have len : x.length = y.length := by simpa using congrArg List.length turned
  apply List.ext_getElem
  · simp [len]
  · intro i hx hy
    simp only [List.length_mapIdx] at hx hy
    have t : tie x[i] = tie y[i] := by
      have h : (x.map tie)[i]'(by simpa using hx) = (y.map tie)[i]'(by simpa using hy) := by simp only [turned]
      simpa using h
    simp [even _ _ t]

/-- With one tie for two rows both orders are possible. -/
theorem tie_shows : ∃ (p q : Nat → Nat) (x y : List Nat), Same (fun _ => 0) (fun _ => 0) p q ∧ x.Perm y ∧ (x.Pairwise fun a b => p a < p b) ∧ (y.Pairwise fun a b => q a < q b) ∧ x ≠ y :=
  ⟨fun a => a, fun a => 1 - a, [0, 1], [1, 0], open_at_first _ _, .swap 1 0 [], by decide, by decide, by decide⟩

/-- Rows of several blocks are not told apart by their ties: the tasks that had them may come in any turn. -/
theorem blocks_show : ∃ (block tie p q : Nat → Nat), Same block tie p q ∧ tie 0 ≠ tie 1 ∧ p 0 < p 1 ∧ ¬ q 0 < q 1 :=
  ⟨fun a => a, fun a => a, fun a => a, fun a => 1 - a, fun _ _ h k => absurd h k, by decide, by decide, by decide⟩

end Inside
#print axioms Inside.window_settles
#print axioms Inside.block_stays
#print axioms Inside.condition_keeps
#print axioms Inside.exchange_keeps
#print axioms Inside.list_is_known
#print axioms Inside.tie_shows
#print axioms Inside.blocks_show
