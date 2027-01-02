/-! The laws under the engine: what an answer may depend on, and what it may not.

A table is a list of partitions, as Spark has them, each a list of rows. A way to compute is a choice of cuts. -/
namespace Core

abbrev Placed (α : Type) := List (List α)

/-- What Spark does: each partition from the left, then the partitions from the left. Nothing is asked of `step` and `join`. -/
def spark (step : β → α → β) (join : β → β → β) (zero : β) (t : Placed α) : β :=
  (t.map (·.foldl step zero)).foldl join zero

/-- Pieces of one partition, one after the other, the state handed on. -/
def handed (step : β → α → β) (zero : β) (pieces : List (List α)) : β :=
  pieces.foldl (fun s p => p.foldl step s) zero

/-- 1. Handing the state on gives the same for every cut, also for sums of DOUBLE, where no order may change. -/
theorem any_cut (step : β → α → β) (zero : β) (pieces : List (List α)) :
    handed step zero pieces = pieces.flatten.foldl step zero := by
  unfold handed
  induction pieces generalizing zero with
  | nil => rfl
  | cons p ps ih => simp [List.foldl_append, ih]

/-- So whole tables, each partition cut in its own way, answer as Spark does. -/
theorem any_cuts (step : β → α → β) (join : β → β → β) (zero : β) (cut : List (List (List α))) :
    (cut.map (handed step zero)).foldl join zero = spark step join zero (cut.map List.flatten) := by
  have same : handed step zero = fun x : List (List α) => x.flatten.foldl step zero := funext (any_cut step zero)
  simp [spark, List.map_map, Function.comp_def, same]

/-- 2. Pieces side by side, put together afterwards, need an associative `join` with `zero` neutral on its right. Then any cut is right,
and it does not matter where the partitions are. -/
theorem side_by_side (step : β → α → β) (join : β → β → β) (zero : β)
    (right : ∀ x, join x zero = x) (assoc : ∀ x y z, join (join x y) z = join x (join y z))
    (one : ∀ s a, step s a = join s (step zero a)) (t : Placed α) :
    spark step join zero t = t.flatten.foldl step zero := by
  have from_any : ∀ (l : List α) s, l.foldl step s = join s (l.foldl step zero) := by
    intro l; induction l with
    | nil => intro s; simp [right]
    | cons a l ih => intro s; simp only [List.foldl_cons]; rw [ih (step s a), ih (step zero a), one s a, assoc]
  have go : ∀ (t : Placed α) s, (t.map (·.foldl step zero)).foldl join s = t.flatten.foldl step s := by
    intro t; induction t with
    | nil => intro s; rfl
    | cons p ps ih => intro s; simp only [List.map_cons, List.foldl_cons, List.flatten_cons, List.foldl_append]; rw [ih, from_any p s]
  exact go t zero

/-- 3. Who forgets the partitions cannot get them back: no function of the rows alone is right for every `step` and `join`. -/
theorem forgetting_is_final :
    ¬ ∃ f : List Nat → Nat, ∀ t : Placed Nat, f t.flatten = spark (fun s a => 2 * s + a) (fun x y => x + y) 0 t := by
  intro ⟨f, h⟩
  have a := h [[1, 1]]
  have b := h [[1], [1]]
  simp [spark] at a b
  omega

/-- 4. Division by hash: the rows of a key are all in its part, in their old order. So what is made from the rows of one key is the
same, in memory and through files, for every hash and every number of parts. -/
theorem by_hash [DecidableEq κ] (key : α → κ) (hash : κ → Nat) (k : κ) (rows : List α) :
    ((rows.filter fun r => hash (key r) = hash k).filter fun r => key r = k) = rows.filter fun r => key r = k := by
  rw [List.filter_filter]; congr 1; funext r
  by_cases h : key r = k <;> simp [h]

/-- But only when keys that count as equal have one hash. For -0.0 and 0.0 that has to be made so before. -/
theorem by_hash_same [DecidableEq κ] (key : α → κ) (norm : κ → κ) (hash : κ → Nat) (k : κ) (rows : List α) :
    ((rows.filter fun r => hash (norm (key r)) = hash (norm k)).filter fun r => norm (key r) = norm k)
      = rows.filter fun r => norm (key r) = norm k := by
  rw [List.filter_filter]; congr 1; funext r
  by_cases h : norm (key r) = norm k <;> simp [h]

/-- 5. Errors are values. A cell is a value, NULL, or an error with its class. -/
inductive Cell (V : Type) where
  | value (v : V) | null | error (class_ : String)

/-- An operation: its operands from the left; an error of an operand stays. -/
def apply (op : V → V → Cell V) : Cell V → Cell V → Cell V
  | .error e, _ => .error e
  | .null, _ => .null
  | .value _, .error e => .error e
  | .value _, .null => .null
  | .value a, .value b => op a b

/-- `try_…` of numbers: only the operation loses its error. -/
def tried (op : V → V → Cell V) (a b : V) : Cell V := match op a b with | .error _ => .null | c => c

theorem tried_keeps_errors_of_operands (op : V → V → Cell V) (e : String) (y : Cell V) :
    apply (tried op) (.error e) y = .error e := rfl

theorem tried_never_fails (op : V → V → Cell V) (a b : V) (e : String) : apply (tried op) (.value a) (.value b) ≠ .error e := by
  unfold apply tried; cases h : op a b <;> simp [h]

end Core
