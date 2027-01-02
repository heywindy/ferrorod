/-! Errors as values: for each form of expression, which operand is worked out first, when a later one is skipped, and whose errors it swallows.

A form is a `Way`: it asks for one operand after the other and goes on by what it gets. What it does not ask for it cannot know (`only_asked_counts`).
An error that it gets is its answer (`error_stays`), unless the form is declared to swallow it: that is the constructor `soft` and nothing else.
`forms` is the declared table. `main` answers questions from it, so that Spark can be asked the same and the answers compared. -/
namespace Errors

inductive Cell (V : Type) where
  | value (v : V) | null | error (class_ : String)
  deriving Repr, DecidableEq

/-- `ask i next`: works out operand `i`; `next none` when it is NULL. `soft i next instead`: the same, but an error of it is swallowed. -/
inductive Way (V : Type) where
  | done (c : Cell V)
  | ask (i : Nat) (next : Option V → Way V)
  | soft (i : Nat) (next : Option V → Way V) (instead : Way V)

variable {V : Type}

def Way.run (cells : Nat → Cell V) : Way V → Cell V
  | .done c => c
  | .ask i next => match cells i with
    | .value v => (next (some v)).run cells
    | .null => (next none).run cells
    | .error e => .error e
  | .soft i next instead => match cells i with
    | .value v => (next (some v)).run cells
    | .null => (next none).run cells
    | .error _ => instead.run cells

/-- The operands that are worked out, in this order. -/
def Way.asked (cells : Nat → Cell V) : Way V → List Nat
  | .done _ => []
  | .ask i next => i :: match cells i with
    | .value v => (next (some v)).asked cells
    | .null => (next none).asked cells
    | .error _ => []
  | .soft i next instead => i :: match cells i with
    | .value v => (next (some v)).asked cells
    | .null => (next none).asked cells
    | .error _ => instead.asked cells

/-- The form swallows nothing. -/
inductive Way.Strict : Way V → Prop where
  | done (c) : Strict (.done c)
  | ask (i next) : (∀ v, Strict (next v)) → Strict (.ask i next)

/-- 1. Only what is asked for counts. -/
theorem only_asked_counts (w : Way V) (a b : Nat → Cell V) (h : ∀ i ∈ w.asked a, a i = b i) : w.run a = w.run b := by
  induction w with
  | done c => rfl
  | ask i next ih =>
    have hi : a i = b i := h i (by simp [Way.asked])
    unfold Way.run; rw [← hi]
    cases ha : a i with
    | value v => exact ih _ (fun j hj => h j (by simp [Way.asked, ha, hj]))
    | null => exact ih _ (fun j hj => h j (by simp [Way.asked, ha, hj]))
    | error e => rfl
  | soft i next instead ih ih' =>
    have hi : a i = b i := h i (by simp [Way.asked])
    unfold Way.run; rw [← hi]
    cases ha : a i with
    | value v => exact ih _ (fun j hj => h j (by simp [Way.asked, ha, hj]))
    | null => exact ih _ (fun j hj => h j (by simp [Way.asked, ha, hj]))
    | error e => exact ih' (fun j hj => h j (by simp [Way.asked, ha, hj]))

/-- So a skipped operand never fails: whatever stands there, the answer is the same. -/
theorem skipped_never_fails (w : Way V) (a : Nat → Cell V) (i : Nat) (h : i ∉ w.asked a) (c : Cell V) :
    w.run (fun j => if j = i then c else a j) = w.run a := by
  symm; apply only_asked_counts
  intro j hj
  have : j ≠ i := fun e => h (e ▸ hj)
  simp [this]

/-- 2. An error of an operand that is asked for stays, when the form swallows nothing. So no two operands with errors are both asked. -/
theorem error_stays (w : Way V) (s : w.Strict) (a : Nat → Cell V) (i : Nat) (h : i ∈ w.asked a) (e : String) (he : a i = .error e) :
    w.run a = .error e := by
  induction s with
  | done c => simp [Way.asked] at h
  | ask j next _ ih =>
    unfold Way.run
    cases ha : a j with
    | error f =>
      have : i = j := by simpa [Way.asked, ha] using h
      subst this; rw [ha] at he; exact he
    | value v =>
      have hj : i ≠ j := fun x => by rw [x, ha] at he; cases he
      exact ih _ (by simpa [Way.asked, ha, hj] using h)
    | null =>
      have hj : i ≠ j := fun x => by rw [x, ha] at he; cases he
      exact ih _ (by simpa [Way.asked, ha, hj] using h)

/-- The errors that a form makes by itself. -/
inductive Way.Makes (e : String) : Way V → Prop where
  | done : Makes e (.done (.error e))
  | ask (i next v) : Makes e (next v) → Makes e (.ask i next)
  | soft (i next instead v) : Makes e (next v) → Makes e (.soft i next instead)
  | instead (i next instead) : Makes e instead → Makes e (.soft i next instead)

/-- 3. No error comes from nowhere: it is one of an operand that was asked for, or the form makes it. -/
theorem error_from_somewhere (w : Way V) (a : Nat → Cell V) (e : String) (h : w.run a = .error e) :
    (∃ i ∈ w.asked a, a i = .error e) ∨ w.Makes e := by
  induction w with
  | done c => right; simp only [Way.run] at h; subst h; exact .done
  | ask i next ih =>
    unfold Way.run at h
    cases ha : a i with
    | error f => left; rw [ha] at h; exact ⟨i, by simp [Way.asked], by rw [ha]; exact h⟩
    | value v => rw [ha] at h; rcases ih _ h with ⟨j, hj, hc⟩ | m
                 · exact .inl ⟨j, by simp [Way.asked, ha, hj], hc⟩
                 · exact .inr (.ask i next _ m)
    | null => rw [ha] at h; rcases ih _ h with ⟨j, hj, hc⟩ | m
              · exact .inl ⟨j, by simp [Way.asked, ha, hj], hc⟩
              · exact .inr (.ask i next _ m)
  | soft i next instead ih ih' =>
    unfold Way.run at h
    cases ha : a i with
    | error f => rw [ha] at h; rcases ih' h with ⟨j, hj, hc⟩ | m
                 · exact .inl ⟨j, by simp [Way.asked, ha, hj], hc⟩
                 · exact .inr (.instead i next instead m)
    | value v => rw [ha] at h; rcases ih _ h with ⟨j, hj, hc⟩ | m
                 · exact .inl ⟨j, by simp [Way.asked, ha, hj], hc⟩
                 · exact .inr (.soft i next instead _ m)
    | null => rw [ha] at h; rcases ih _ h with ⟨j, hj, hc⟩ | m
              · exact .inl ⟨j, by simp [Way.asked, ha, hj], hc⟩
              · exact .inr (.soft i next instead _ m)

/-- 4. The two kinds of `try_`. This one takes back only what the form makes by itself. -/
def Way.tried : Way V → Way V
  | .done (.error _) => .done .null
  | .done c => .done c
  | .ask i next => .ask i fun v => (next v).tried
  | .soft i next instead => .soft i (fun v => (next v).tried) instead.tried

/-- This one, `TryEval` of Spark, takes back every error, also those of its operands. -/
def Way.calmed : Way V → Way V
  | .done (.error _) => .done .null
  | .done c => .done c
  | .ask i next => .soft i (fun v => (next v).calmed) (.done .null)
  | .soft i next instead => .soft i (fun v => (next v).calmed) instead.calmed

theorem tried_is_strict (w : Way V) (s : w.Strict) : w.tried.Strict := by
  induction s with
  | done c => cases c <;> exact .done _
  | ask i next _ ih => exact .ask i _ ih

theorem tried_makes_nothing (w : Way V) (e : String) : ¬ w.tried.Makes e := by
  induction w with
  | done c => intro h; cases c <;> simp only [Way.tried] at h <;> cases h
  | ask i next ih => intro h; simp only [Way.tried] at h; cases h with | ask _ _ v m => exact ih v m
  | soft i next instead ih ih' => intro h; simp only [Way.tried] at h; cases h with | soft _ _ _ v m => exact ih v m | instead _ _ _ m => exact ih' m

/-- So what `tried` fails with is an error of an operand. -/
theorem tried_only_passes_on (w : Way V) (a : Nat → Cell V) (e : String) (h : w.tried.run a = .error e) : ∃ i ∈ w.tried.asked a, a i = .error e :=
  (error_from_somewhere _ a e h).resolve_right (tried_makes_nothing w e)

theorem calmed_never_fails (w : Way V) (a : Nat → Cell V) (e : String) : w.calmed.run a ≠ .error e := by
  induction w with
  | done c => cases c <;> simp [Way.calmed, Way.run]
  | ask i next ih => simp only [Way.calmed, Way.run]; cases a i with | value v => exact ih _ | null => exact ih _ | error f => simp
  | soft i next instead ih ih' => simp only [Way.calmed, Way.run]; cases a i with | value v => exact ih _ | null => exact ih _ | error f => exact ih'

/-- 5. A column that nobody reads. A step that keeps only the columns `read` of what a step below made gives the same whatever the others are, so
they are never worked out. It is a law of the answer; that Spark follows it everywhere is not: DISTINCT, a sort key, `explode` read what they have. -/
theorem unread_never_fails (made : List (String × Cell V)) (read : List String) (n : String) (c : Cell V) (h : n ∉ read) :
    ((made.map fun p => if p.1 = n then (n, c) else p).filter fun p => p.1 ∈ read) = made.filter fun p => p.1 ∈ read := by
  induction made with
  | nil => rfl
  | cons p ps ih =>
    by_cases hp : p.1 = n
    · have : p.1 ∉ read := hp ▸ h
      simp [hp, h, ih]
    · simp [hp, List.filter_cons, ih]

/-- 6. Aggregates: the rows from the left. An error stays, NULL is skipped; `enough` says when no later row is asked. -/
def fold (step : β → V → β) (enough : β → Bool) : β → List (Cell V) → Except String β
  | s, [] => .ok s
  | s, c :: cs => if enough s then .ok s else match c with
    | .error e => .error e
    | .null => fold step enough s cs
    | .value v => fold step enough (step s v) cs

/-- Without an end that comes early, an error in any row is the answer: the first one. -/
theorem fold_error_stays (step : β → V → β) (s : β) (before after : List (Cell V)) (e : String) (h : ∀ c ∈ before, ∀ f, c ≠ .error f) :
    fold step (fun _ => false) s (before ++ .error e :: after) = .error e := by
  induction before generalizing s with
  | nil => simp [fold]
  | cons c cs ih =>
    have hc := h c (by simp)
    have hs := fun s => ih s (fun d hd => h d (by simp [hd]))
    cases c with
    | error f => exact absurd rfl (hc f)
    | null => simpa [fold] using hs s
    | value v => simpa [fold] using hs (step s v)

/-- What is known is not asked again: no row after that can fail. -/
theorem fold_enough (step : β → V → β) (enough : β → Bool) (s : β) (cs : List (Cell V)) (h : enough s = true) : fold step enough s cs = .ok s := by
  cases cs <;> simp [fold, h]

/-! ## The table -/

inductive Val where
  | num (n : Int) | txt (s : String) | truth (b : Bool) | nan | list (l : List Int) | some_
  deriving Repr, DecidableEq, Inhabited

abbrev W := Way Val
def give (v : Val) : W := .done (.value v)
def fail (e : String) : W := .done (.error e)
def null : W := .done .null

/-! ### In which order operands are asked for

`Asks` and `listed` are those of src/functions/asks.blood, which the engine reads; tests/asks.py compares them. -/

inductive Asks where
  /-- From the left, up to the first NULL, which is the answer. -/
  | stops
  /-- All of them. A NULL is a value like others. -/
  | all
  /-- All of them, and only then a NULL is the answer. -/
  | every
  /-- First the divisor. After NULL the other side is not asked for, nor after 0 where that gives NULL. -/
  | divides
  /-- From the left, up to the first that is not NULL, which is the answer. -/
  | first
  /-- The first, and the second only if the first is NaN. -/
  | nan
  /-- The first is a number, and says which other one is the answer. -/
  | named

def listed : List (String × Asks) := [
  ("/", .divides), ("%", .divides), ("div", .divides), ("pmod", .divides),
  ("<=>", .all), ("array", .all), ("struct", .all), ("map", .all), ("concat_ws", .all), ("to_json", .all), ("isnan", .all), ("greatest", .all), ("least", .all),
  ("hash", .all), ("xxhash64", .all), ("format_string", .all), ("array_append", .all), ("array_prepend", .all), ("array_repeat", .all), ("array_insert", .all), ("mask", .all), ("raise_error", .all), ("assert", .all),
  ("parse_url", .every), ("coalesce", .first), ("nanvl", .nan), ("elt", .named)]

def asks_of (name : String) : Asks := (listed.lookup name).getD .stops

abbrev Env := Nat → Option Val
def Env.set (env : Env) (i : Nat) (v : Option Val) : Env := fun j => if j = i then v else env j

def stopping (op : Env → W) : List Nat → Env → W
  | [], env => op env
  | i :: is, env => .ask i fun | none => null | some v => stopping op is (env.set i (some v))

def asking (op : Env → W) : List Nat → Env → W
  | [], env => op env
  | i :: is, env => .ask i fun v => asking op is (env.set i v)

def unless_hole (is : List Nat) (op : Env → W) (env : Env) : W := if is.any (fun i => (env i).isNone) then null else op env

def dividing (soft : Bool) (op : Env → W) : W := .ask 1 fun
  | none => null
  | some d => if soft && d = .num 0 then null else .ask 0 fun | none => null | some v => op ((Env.set (fun _ => none) 1 (some d)).set 0 (some v))

/-- One operand that is the answer. -/
def just (i : Nat) : W := .ask i fun | none => null | some v => give v

/-- The first operand that is not NULL; those after it are skipped. -/
def first_of (n : Nat) : W := go (List.range n)
  where go : List Nat → W
    | [] => null
    | i :: is => .ask i fun | none => go is | some v => give v

/-- `n` operands; `soft`: where a division by 0 gives NULL; `op`: what is made of their values. -/
def Asks.way (a : Asks) (soft : Bool) (n : Nat) (op : Env → W) : W := match a with
  | .stops => stopping op (List.range n) fun _ => none
  | .all => asking op (List.range n) fun _ => none
  | .every => asking (unless_hole (List.range n) op) (List.range n) fun _ => none
  | .divides => dividing soft op
  | .first => first_of n
  | .nan => .ask 0 fun | none => null | some .nan => just 1 | some x => give x
  | .named => .ask 0 fun | none => null | some (.num k) => if 0 < k ∧ k < n then just k.toNat else op (Env.set (fun _ => none) 0 (some (.num k))) | some _ => null

/-! ### The law that keeps it fast

A way for whole columns works out all operands of all rows. As long as nothing fails, it may do so in any order: -/

def Clean (c : Nat → Cell Val) : Prop := ∀ i e, c i ≠ .error e
def Cell.known : Cell V → Option V | .value v => some v | _ => none

/-- What the operands `is` are when all of them have been asked for. -/
def after (c : Nat → Cell Val) (is : List Nat) (env : Env) : Env := fun j => if j ∈ is then (c j).known else env j

theorem after_set (c : Nat → Cell Val) (i : Nat) (is : List Nat) (env : Env) : after c is (env.set i (c i).known) = after c (i :: is) env := by
  funext j; by_cases h : j ∈ is <;> by_cases k : j = i <;> simp [after, Env.set, h, k]

theorem after_none (c : Nat → Cell Val) (env : Env) : after c [] env = env := by funext j; simp [after]

theorem run_ask (c : Nat → Cell V) (i : Nat) (next : Option V → Way V) (h : ∀ e, c i ≠ .error e) : (Way.ask i next).run c = (next (c i).known).run c := by
  cases hc : c i with
  | error e => exact absurd hc (h e)
  | null => simp [Way.run, hc, Cell.known]
  | value v => simp [Way.run, hc, Cell.known]

theorem stopping_clean (op : Env → W) (c : Nat → Cell Val) (h : Clean c) (is : List Nat) :
    ∀ env, (stopping op is env).run c = if is.any (fun i => (c i).known.isNone) then .null else (op (after c is env)).run c := by
  induction is with
  | nil => intro env; rw [after_none]; rfl
  | cons i is ih =>
    intro env; rw [← after_set, stopping, run_ask c i _ (h i)]
    cases hk : (c i).known with
    | none => simp [hk, null, Way.run]
    | some v => simp [ih, hk]

theorem asking_clean (op : Env → W) (c : Nat → Cell Val) (h : Clean c) (is : List Nat) :
    ∀ env, (asking op is env).run c = (op (after c is env)).run c := by
  induction is with
  | nil => intro env; rw [after_none]; rfl
  | cons i is ih => intro env; rw [← after_set, asking, run_ask c i _ (h i), ih]

/-- 7. Without errors the order of the operands does not show. -/
theorem order_is_free (op : Env → W) (c : Nat → Cell Val) (h : Clean c) (is js : List Nat) (same : ∀ i, i ∈ is ↔ i ∈ js) (env : Env) :
    (stopping op is env).run c = (stopping op js env).run c := by
  have ha : after c is env = after c js env := by funext j; simp [after, same]
  have hb : is.any (fun i => (c i).known.isNone) = js.any (fun i => (c i).known.isNone) := by
    rw [Bool.eq_iff_iff]; simp [List.any_eq_true, same]
  rw [stopping_clean op c h, stopping_clean op c h, ha, hb]

/-- 8. Nor does it show whether those after a NULL are skipped. -/
theorem skipping_is_free (op : Env → W) (c : Nat → Cell Val) (h : Clean c) (is : List Nat) (env : Env) :
    (asking (unless_hole is op) is env).run c = (stopping op is env).run c := by
  rw [asking_clean _ c h, stopping_clean op c h]; unfold unless_hole
  have : is.any (fun i => (after c is env i).isNone) = is.any (fun i => (c i).known.isNone) := by
    rw [Bool.eq_iff_iff]; simp only [List.any_eq_true]
    constructor <;> rintro ⟨i, hi, hn⟩ <;> exact ⟨i, hi, by simpa [after, hi] using hn⟩
  rw [this]; split <;> rfl

/-- 9. Nor that a division asks for the divisor first, as long as it gives NULL for 0 where it skips the other side. -/
theorem dividing_is_free (soft : Bool) (op : Env → W) (c : Nat → Cell Val) (h : Clean c)
    (zero : soft = true → ∀ env : Env, env 1 = some (.num 0) → (op env).run c = .null) :
    (dividing soft op).run c = (stopping op [0, 1] fun _ => none).run c := by
  have swap : ∀ a b : Val, (Env.set (fun _ => none) 1 (some b)).set 0 (some a) = (Env.set (fun _ => none) 0 (some a)).set 1 (some b) := by
    intro a b; funext j; simp only [Env.set]; split <;> split <;> simp_all
  unfold dividing stopping stopping stopping
  cases h1 : c 1 with
  | error e => exact absurd h1 (h 1 e)
  | null => cases h0 : c 0 with
    | error e => exact absurd h0 (h 0 e)
    | null => simp [Way.run, h0, h1]
    | value a => simp [Way.run, h0, h1]
  | value b => cases h0 : c 0 with
    | error e => exact absurd h0 (h 0 e)
    | null => simp only [Way.run, h0, h1]; split <;> simp [Way.run, h0, null]
    | value a =>
      simp only [Way.run, h0, h1]; split
      · next hz =>
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hz
        rw [zero hz.1 _ (by simp [Env.set, hz.2])]; rfl
      · simp only [Way.run, h0, swap]

/-- 10. So this is right: work with whole columns, whatever they do inside, and go by the table only when an operand or the answer has an error. The
whole columns have one duty: `strict`, they must say that there was an error. `whole` is what they give without one. -/
def both (whole : (Nat → Cell V) → Cell V) (failed : (Nat → Cell V) → Bool) (w : Way V) (c : Nat → Cell V) : Cell V := if failed c then w.run c else whole c

theorem both_are_one (whole : (Nat → Cell V) → Cell V) (failed : (Nat → Cell V) → Bool) (w : Way V)
    (strict : ∀ c, failed c = false → ∀ i e, c i ≠ .error e) (agree : ∀ c, (∀ i e, c i ≠ .error e) → whole c = w.run c) (c : Nat → Cell V) :
    both whole failed w c = w.run c := by
  unfold both; cases h : failed c with
  | true => rfl
  | false => exact agree c (strict c h)

/-! ### The forms -/

/-- All operands, from the left, up to the first NULL. -/
def strict (n : Nat) (op : List Val → W) : W := Asks.stops.way false n fun env => op ((List.range n).filterMap env)
/-- All operands, NULL or not. -/
def eager (n : Nat) (op : List (Option Val) → W) : W := Asks.all.way false n fun env => op ((List.range n).map env)
/-- What the table says for this name. -/
def called (name : String) (n : Nat) (op : List (Option Val) → W) (soft := false) : W := (asks_of name).way soft n fun env => op ((List.range n).map env)
def values (op : List Val → W) (l : List (Option Val)) : W := op (l.filterMap id)
def anything (_ : List (Option Val)) : W := give .some_

/-- A condition: NULL counts as false. -/
def on (i : Nat) (yes no : W) : W := .ask i fun | some (.truth true) => yes | _ => no

/-- AND and OR: `stop` on the left is the answer. After NULL the right one is still asked. -/
def joined (stop : Bool) (left right : Nat) : W := .ask left fun
  | some (.truth l) => if l = stop then give (.truth stop) else just right
  | _ => .ask right fun | some (.truth r) => if r = stop then give (.truth stop) else null | _ => null

/-- IN: items from the left until one is the same. A NULL on the left skips them all. -/
def among (items : List Nat) : W := .ask 0 fun | none => null | some x => go x false items
  where go (x : Val) (hole : Bool) : List Nat → W
    | [] => if hole then null else give (.truth false)
    | i :: is => .ask i fun | none => go x true is | some y => if x = y then give (.truth true) else go x hole is

def fits (n : Int) : Bool := -2147483648 ≤ n && n ≤ 2147483647
def arith (op : Int → Int → Int) : List Val → W
  | [.num x, .num y] => if fits (op x y) then give (.num (op x y)) else fail "ARITHMETIC_OVERFLOW"
  | _ => null
def quotient : List Val → W | [_, .num 0] => fail "DIVIDE_BY_ZERO" | _ => give .some_

def reads (bad : String → Option String) : W := strict 1 fun | [.txt s] => (match bad s with | some e => fail e | none => give .some_) | _ => give .some_
def only (good : List String) (e : String) (s : String) : Option String := if good.contains s then none else some e
/-- A function of one operand or more that needs them all. -/
def plain (n : Nat) : W := strict n fun _ => give .some_
/-- A function that also takes NULL. -/
def whole (n : Nat) : W := eager n fun _ => give .some_

def element (zero out : W) : W := strict 2 fun | [.list l, .num 0] => if l.length = 0 then out else zero | [.list l, .num n] => if n.natAbs ≤ l.length then give .some_ else out | _ => null

/-- What a lambda is asked for each element: `exists` and `forall` end as soon as they know. The lambda of the questions: operand 1 for 2, else `other`. -/
def until_ (stop : Bool) (other : Int → Bool) : W := .ask 0 fun
  | some (.list l) => go false l
  | _ => null
  where go (hole : Bool) : List Int → W
    | [] => if hole then null else give (.truth !stop)
    | 2 :: xs => .ask 1 fun | none => go true xs | some (.truth b) => if b = stop then give (.truth stop) else go hole xs | _ => go hole xs
    | x :: xs => if other x = stop then give (.truth stop) else go hole xs

/-- Lambdas that are asked for each element: for an empty list never. -/
def each (after : Option Val → W) (least : Nat := 1) : W := .ask 0 fun
  | some (.list l) => if l.length < least then give .some_ else .ask 1 after
  | _ => null

/-- What `spark.sql.ansi.enabled` changes: without it these forms give NULL where they would make an error. The errors of operands stay. -/
def strictly (ansi : Bool) (w : W) : W := if ansi then w else w.tried

/-- `ansi`: the setting. It changes only the errors that forms make by themselves, and with that what division asks for. -/
def forms (ansi : Bool) : List (String × W) := [
  ("+", if ansi then strict 2 (arith (· + ·)) else plain 2), ("-", if ansi then strict 2 (arith (· - ·)) else plain 2), ("*", if ansi then strict 2 (arith (· * ·)) else plain 2),
  ("/", divided "/"), ("%", divided "%"), ("div", divided "div"), ("pmod", divided "pmod"),
  ("minus", plain 1), ("abs", called "abs" 1 anything), ("times zero", plain 1), ("same in both", plain 1),
  ("=", called "=" 2 anything), ("<", called "<" 2 anything), ("<>", called "<>" 2 anything), ("<=>", called "<=>" 2 anything),
  ("and", joined false 0 1), ("or", joined true 0 1), ("not", plain 1), ("false and", give (.truth false)),
  ("and false", on 0 (give (.truth false)) (give (.truth false))), ("or true", on 0 (give (.truth true)) (give (.truth true))), ("if of equals", on 0 (give .some_) (give .some_)),
  ("case", on 0 (just 1) (just 2)), ("if", on 0 (just 1) (just 2)), ("case without else", on 0 (just 1) null), ("case of two", on 0 (give .some_) (on 1 (just 2) null)),
  ("case of a value", .ask 0 fun | none => give .some_ | some x => .ask 1 fun y => if y = some x then just 2 else give .some_),
  ("decode", .ask 0 fun x => .ask 1 fun y => if y = x then just 2 else give .some_),
  ("coalesce", called "coalesce" 3 anything), ("nvl", called "coalesce" 2 anything), ("ifnull", called "coalesce" 2 anything), ("nvl2", .ask 0 fun | none => just 2 | some _ => just 1),
  ("nullif", .ask 0 fun | none => null | some x => .ask 1 fun y => if y = some x then null else give x), ("nullifzero", strict 1 fun | [.num 0] => null | _ => give .some_), ("zeroifnull", whole 1),
  ("nanvl", called "nanvl" 2 anything),
  ("in", among [1, 2]), ("not in", among [1, 2]), ("in literals", plain 1),
  -- Two comparisons with AND: only a certain `false` skips the second.
  ("between", .ask 0 fun
    | some (.num x) => .ask 1 fun
      | some (.num a) => if x < a then give (.truth false) else .ask 2 fun | none => null | _ => give .some_
      | _ => .ask 2 fun | some (.num b) => if x > b then give (.truth false) else null | _ => null
    | _ => null),
  ("is null", whole 1), ("is not null", whole 1), ("isnan", called "isnan" 1 anything), ("is true", whole 1),
  ("cast int", strictly ansi (reads (only ["12"] "CAST_INVALID_INPUT"))), ("cast date", strictly ansi (reads (only ["2020-01-31"] "CAST_INVALID_INPUT"))), ("cast boolean", strictly ansi (reads (only ["0"] "CAST_INVALID_INPUT"))), ("cast string", plain 1),
  ("cast tinyint", strict 1 fun | [.num n] => if n ≤ 127 || !ansi then give .some_ else fail "CAST_OVERFLOW" | _ => null),
  ("try_cast int", (reads (only ["12"] "CAST_INVALID_INPUT")).tried), ("try_cast date", (reads (only ["2020-01-31"] "CAST_INVALID_INPUT")).tried),
  ("try_cast tinyint", (strict 1 fun | [.num n] => if n ≤ 127 then give .some_ else fail "CAST_OVERFLOW" | _ => null).tried),
  ("try_add", (strict 2 (arith (· + ·))).tried), ("try_subtract", (strict 2 (arith (· - ·))).tried), ("try_multiply", (strict 2 (arith (· * ·))).tried),
  ("try_divide", (called "/" 2 (values quotient) true).tried), ("try_mod", (called "%" 2 (values quotient) true).tried),
  ("element_at", element (fail "INVALID_INDEX_OF_ZERO") (own "INVALID_ARRAY_INDEX_IN_ELEMENT_AT")), ("try_element_at", element (fail "INVALID_INDEX_OF_ZERO") null),
  ("index", element (give .some_) (own "INVALID_ARRAY_INDEX")), ("key", strict 2 fun | [_, .txt "k"] => give .some_ | _ => null),
  ("to_number", reads (only ["12"] "INVALID_FORMAT.MISMATCH_INPUT")), ("try_to_number", (reads (only ["12"] "INVALID_FORMAT.MISMATCH_INPUT")).tried),
  ("to_timestamp", strictly ansi (reads (only ["2020-01-31"] "CAST_INVALID_INPUT"))), ("try_to_timestamp", (reads (only ["2020-01-31"] "CAST_INVALID_INPUT")).tried), ("to_date", strictly ansi (reads (only ["2020-01-31"] "CAST_INVALID_INPUT"))),
  ("to_binary", reads (only ["12"] "CONVERSION_INVALID_INPUT")), ("try_to_binary", (reads (only ["12"] "CONVERSION_INVALID_INPUT")).calmed),
  ("url_decode", reads (only ["12"] "CANNOT_DECODE_URL")), ("try_url_decode", (reads (only ["12"] "CANNOT_DECODE_URL")).tried),
  ("parse_json", reads (only ["12"] "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION")), ("try_parse_json", (reads (only ["12"] "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION")).tried),
  ("make_date", strict 3 fun | [_, .num 0, _] => own "DATETIME_FIELD_OUT_OF_BOUNDS" | _ => give .some_),
  ("try_make_timestamp", (strict 2 fun | [_, .num 0] => fail "DATETIME_FIELD_OUT_OF_BOUNDS" | _ => give .some_).tried),
  ("concat", called "concat" 2 anything), ("concat_ws", called "concat_ws" 2 anything), ("substr", called "substr" 3 anything), ("upper", called "upper" 1 anything), ("length", called "length" 1 anything), ("like", called "like" 2 anything), ("replace", plain 3), ("round", called "round" 1 anything), ("date_add", called "date_add" 2 anything),
  ("rlike", strict 2 fun | [_, .txt "("] => fail "INVALID_PARAMETER_VALUE.PATTERN" | _ => give .some_),
  ("array_contains", called "array_contains" 2 anything), ("power", called "power" 2 anything), ("&", called "&" 2 anything), ("shiftleft", called "shiftleft" 2 anything), ("sequence", called "sequence" 2 anything),
  ("greatest", called "greatest" 2 fun | [none, none] => null | _ => give .some_), ("least", called "least" 2 fun | [none, none] => null | _ => give .some_),
  ("array", called "array" 2 anything), ("struct", called "struct" 2 anything), ("hash", called "hash" 2 anything), ("format_string", called "format_string" 2 anything), ("size of an array", whole 2),
  ("field of a struct", eager 2 fun | none :: _ => null | _ => give .some_), ("item of an array", eager 2 fun | none :: _ => null | _ => give .some_),
  ("map", called "map" 2 fun | none :: _ => fail "NULL_MAP_KEY" | _ => give .some_),
  -- Only the operand that the number names is asked.
  ("elt", called "elt" 3 fun _ => own "INVALID_ARRAY_INDEX"),
  ("assert_true", .ask 0 fun | some (.truth true) => null | _ => fail "USER_RAISED_EXCEPTION '"),
  ("typeof", give .some_),
  ("transform", each fun _ => give .some_), ("filter", each fun _ => give .some_), ("size of transform", .ask 0 fun | some (.list []) => give .some_ | some _ => .ask 1 fun _ => give .some_ | none => if ansi then null else give .some_),
  ("array_sort", each (least := 2) fun | none => fail "COMPARATOR_RETURNS_NULL" | _ => give .some_),
  ("aggregate", strict 2 fun _ => give .some_), ("zip_with", called "zip_with" 2 anything),
  ("exists", until_ true (· = 1)), ("forall", until_ false (· ≠ 1))]
  where
    own (e : String) : W := if ansi then fail e else null
    divided (name : String) : W := strictly ansi (called name 2 (values quotient) !ansi)

/-- Forms that swallow errors of operands. All others of the table are strict (`others_are_strict`), so `error_stays` holds for them. -/
def soft_forms : List String := ["try_to_binary"]

theorem stopping_strict (op : Env → W) (h : ∀ env, (op env).Strict) (is : List Nat) : ∀ env, (stopping op is env).Strict := by
  induction is with
  | nil => exact h
  | cons i is ih => intro env; refine .ask _ _ fun v => ?_; cases v with | none => exact .done _ | some v => exact ih _

theorem asking_strict (op : Env → W) (h : ∀ env, (op env).Strict) (is : List Nat) : ∀ env, (asking op is env).Strict := by
  induction is with
  | nil => exact h
  | cons i is ih => intro env; exact .ask _ _ fun v => ih _

theorem first_of_go (is : List Nat) : (first_of.go is).Strict := by
  induction is with
  | nil => exact .done _
  | cons i is ih => refine .ask _ _ fun v => ?_; cases v with | none => exact ih | some v => exact .done _

theorem just_strict (i : Nat) : (just i).Strict := .ask _ _ fun v => by cases v <;> exact .done _

/-- Whatever a name is listed as, its operands' errors stay. -/
theorem way_strict (a : Asks) (soft : Bool) (n : Nat) (op : Env → W) (h : ∀ env, (op env).Strict) : (a.way soft n op).Strict := by
  cases a with
  | stops => exact stopping_strict op h _ _
  | all => exact asking_strict op h _ _
  | every => exact asking_strict _ (fun env => by unfold unless_hole; split; exact .done _; exact h _) _ _
  | divides =>
    refine .ask _ _ fun v => ?_; cases v with
    | none => exact .done _
    | some d => dsimp only; split; exact .done _; refine .ask _ _ fun v => ?_; cases v with | none => exact .done _ | some v => exact h _
  | first => exact first_of_go _
  | nan => refine .ask _ _ fun v => ?_; split; exact .done _; exact just_strict _; exact .done _
  | named => refine .ask _ _ fun v => ?_; split; exact .done _; (split; exact just_strict _; exact h _); exact .done _

theorem among_go (x : Val) (is : List Nat) : ∀ hole, (among.go x hole is).Strict := by
  induction is with
  | nil => intro hole; cases hole <;> exact .done _
  | cons i is ih =>
    intro hole; refine .ask _ _ fun v => ?_
    cases v with
    | none => exact ih _
    | some v => dsimp only; split; exact .done _; exact ih _

theorem until_go (stop : Bool) (other : Int → Bool) (l : List Int) : ∀ hole, (until_.go stop other hole l).Strict := by
  induction l with
  | nil => intro hole; cases hole <;> exact .done _
  | cons x xs ih =>
    intro hole; unfold until_.go; split
    · next h => cases h
    · next h => cases h; refine .ask _ _ fun v => ?_; split <;> first | exact ih _ | (split; exact .done _; exact ih _)
    · next h => cases h; split; exact .done _; exact ih _

theorem others_are_strict (ansi : Bool) : ∀ p ∈ forms ansi, p.1 ∉ soft_forms → p.2.Strict := by
  cases ansi <;> simp only [forms, forms.own, forms.divided, strictly, List.mem_cons, List.not_mem_nil, or_false, forall_eq_or_imp, forall_eq, ite_true, ite_false, Bool.false_eq_true, Bool.not_true, Bool.not_false] <;>
  repeat' (first
    | exact fun h => absurd (List.mem_cons_self (a := "try_to_binary") (l := [])) h
    | apply And.intro
    | intro _
    | exact .done _
    | exact first_of_go _
    | exact among_go _ _ _
    | exact until_go _ _ _ _
    | apply tried_is_strict
    | exact just_strict _
    | apply way_strict
    | unfold called | unfold strict | unfold eager | unfold values | unfold quotient | unfold anything | unfold plain | unfold whole | unfold reads | unfold element | unfold just | unfold on | unfold joined | unfold among | unfold first_of | unfold until_ | unfold each | unfold arith
    | dsimp only
    | split
    | refine .ask _ _ ?_)

/-- Where Spark's optimizer decides, so that the answer depends on the plan. These are no laws. `true`: Spark may skip an operand that the table asks for. -/
def by_plan : List (String × String) := [
  ("and false", "the optimizer sees the constant and drops the other side"), ("or true", "the same"), ("if of equals", "both branches are the same, so the condition is dropped"),
  ("case", "the condition is dropped when both branches are the same, here NULL"), ("if", "the same"), ("nvl2", "the same"),
  ("field of a struct", "the optimizer takes the field and drops the others"), ("item of an array", "the same"), ("key", "the same for `map(k, v)[x]` when the keys are constants"),
  ("power", "an operand that is a constant NULL makes the whole NULL"), ("concat", "generated code stops at NULL, and the interpreter asks for all"),
  ("rlike", "a constant pattern is read while the plan is made"), ("element_at", "on VALUES Spark reads NULL as an index of 0"), ("index", "the same")]

/-- Aggregates: those that end at the first row, so that a later error is not met. All others read every row that FILTER lets through, `count` too. -/
def ends_early : List String := ["first", "any_value"]

/-- Steps that read a column even if nobody above does. All others leave it out. -/
def reads_all : List String := ["DISTINCT", "GROUP BY", "ORDER BY", "a join condition", "explode"]

/-- What steps do in Spark 4.0.1 with an error in one row, where the plan decides. -/
def steps_by_plan : List (String × String) := [
  ("WHERE a AND b", "from the left: a row that `a` sends away is not asked for `b`"), ("two filters", "the lower one first"),
  ("filter over a projection", "it goes below, so the rows that it sends away are not worked out"),
  ("LIMIT", "only the rows that it takes are worked out"), ("ORDER BY with LIMIT", "all rows are worked out before the first ones are taken"),
  ("ORDER BY with LIMIT over a table of one row", "the sort is left out, and then only the row that LIMIT takes is worked out"),
  ("a filter or join above an aggregate without GROUP BY", "the aggregate is worked out first, so its error comes even if its row goes"),
  ("a cross join with an empty side", "the other side is worked out all the same"), ("cache() that is read in part", "what is kept is worked out as a whole, and again by the next who reads it if that fails"),
  ("a join", "a side that is sent to where the other one is, is worked out whole, also the rows that nobody meets; so are both when they are dealt out by the key"),
  ("a join that Spark knows an equality of", "what is asked of the key on one side is asked on the other as well, and NULL keys go, before the rest of a row is worked out"),
  ("a filter above a window or LIMIT", "all rows below were worked out, unless it only asks for keys that every window is partitioned by"),
  ("WHERE with IN (SELECT ..), or with EXISTS or a single value of a query that uses the row", "a join, so all other conditions are asked before, also those of a filter above"),
  ("ORDER BY with LIMIT over partitions that are in this order", "each makes only as many rows as LIMIT takes")]

def token : String → Cell Val
  | "null" => .null | "A" => .error "A" | "B" => .error "B"
  | "a" => .value (.num 6) | "b" => .value (.num 2) | "z" => .value (.num 0) | "big" => .value (.num 2147483647) | "1" => .value (.num 1)
  | "tt" => .value (.truth true) | "ff" => .value (.truth false) | "double('NaN')" => .value .nan
  | "s" => .value (.txt "12") | "w" => .value (.txt "x") | "day" => .value (.txt "2020-01-31") | "zero" => .value (.txt "0") | "url" => .value (.txt "%zz") | "'k'" => .value (.txt "k") | "'('" => .value (.txt "(")
  | "arr" => .value (.list [1, 2, 3]) | "array()" => .value (.list []) | "array(1)" => .value (.list [1]) | "array(3, 2)" => .value (.list [3, 2]) | "array(3)" => .value (.list [3])
  | _ => .value .some_

def said : Cell Val → String | .value _ => "value" | .null => "null" | .error e => "error " ++ e

end Errors

/-- One question a line: the form and its operands, with tabs between them. -/
partial def main : IO Unit := do
  let stdin ← IO.getStdin
  let rec loop : IO Unit := do
    let line ← stdin.getLine
    if line.isEmpty then return
    match (line.replace "\n" "").splitOn "\t" with
    | ansi :: form :: operands =>
      let cells := fun i => Errors.token (operands.getD i "null")
      match (Errors.forms (ansi == "true")).lookup form with
      | some w => IO.println (Errors.said (w.run cells))
      | none => IO.println "not in the table"
    | _ => IO.println ""
    loop
  loop
