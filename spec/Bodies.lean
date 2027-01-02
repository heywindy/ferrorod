/-! The queries of WITH (src/engine/withs.blood). Spark puts each in the place of its name, for what that reader reads. Here a query is asked for its rows, it fails where a body is not kept
for what is read of it, that body is worked out, kept, and the query is asked again. This is the same as putting in place, it ends, and each body is made once for the same columns.

`ask j r k`: the query reads the body `j` for the columns `r`, and goes on with the rows by `k`. Assumed: the same query over the same rows gives the same, so a body that draws and is read more
than once is not one of these, and is never asked for less. -/
namespace Bodies

inductive Query (R V : Type) where
  | done (v : V)
  | ask (j : Nat) (r : R) (k : V → Query R V)

variable {R V : Type}

/-- What a query gives when each name stands for what `means` says. -/
def given (means : Nat → R → V) : Query R V → V
  | .done v => v
  | .ask j r k => given means (k (means j r))

abbrev Kept (R V : Type) := Nat → R → Option V

inductive Answer (R V : Type) where
  | rows (v : V)
  | missing (j : Nat) (r : R)

/-- One try over what is kept. -/
def asked (kept : Kept R V) : Query R V → Answer R V
  | .done v => .rows v
  | .ask j r k => match kept j r with
    | some v => asked kept (k v)
    | none => .missing j r

/-- All that is kept is what the name means for these columns. -/
def Sound (means : Nat → R → V) (kept : Kept R V) : Prop := ∀ j r v, kept j r = some v → v = means j r

def put [DecidableEq R] (kept : Kept R V) (j : Nat) (r : R) (v : V) : Kept R V := fun i s => if i = j ∧ s = r then some v else kept i s

/-- How many of the readings on the way of this query are not kept. -/
def lacks (means : Nat → R → V) (kept : Kept R V) : Query R V → Nat
  | .done _ => 0
  | .ask j r k => (if (kept j r).isNone then 1 else 0) + lacks means kept (k (means j r))

/-- Rows that come are those of Spark, which puts the bodies in place. -/
theorem rows_are_right {means : Nat → R → V} {kept : Kept R V} (s : Sound means kept) (q : Query R V) (v : V) (h : asked kept q = .rows v) : v = given means q := by
  induction q with
  | done w => simp [asked] at h; simp [given, h]
  | ask j r k ih =>
    unfold asked at h
    split at h
    · next w e => rw [s j r w e] at h; exact ih _ h
    · simp at h

/-- What is worked out was not there: nothing is made twice. -/
theorem missing_is_new {kept : Kept R V} (q : Query R V) (j : Nat) (r : R) (h : asked kept q = .missing j r) : kept j r = none := by
  induction q with
  | done w => simp [asked] at h
  | ask i s k ih =>
    unfold asked at h
    split at h
    · exact ih _ h
    · next e => simp at h; rw [← h.1, ← h.2]; exact e

theorem put_is_sound [DecidableEq R] {means : Nat → R → V} {kept : Kept R V} (s : Sound means kept) (j : Nat) (r : R) : Sound means (put kept j r (means j r)) := by
  intro i t v h
  unfold put at h
  split at h
  · next e => simp at h; rw [← h, e.1, e.2]
  · exact s i t v h

theorem put_lacks_no_more [DecidableEq R] (means : Nat → R → V) (kept : Kept R V) (j : Nat) (r : R) (v : V) (q : Query R V) :
    lacks means (put kept j r v) q ≤ lacks means kept q := by
  induction q with
  | done w => simp [lacks]
  | ask i s k ih =>
    have := ih (means i s)
    have here : (if (put kept j r v i s).isNone then 1 else 0) ≤ (if (kept i s).isNone then 1 else 0) := by
      unfold put
      by_cases e : i = j ∧ s = r <;> simp [e]
    simp only [lacks]; omega

/-- Each new try lacks less than the one before. -/
theorem put_lacks_less [DecidableEq R] {means : Nat → R → V} {kept : Kept R V} (s : Sound means kept) (q : Query R V) (j : Nat) (r : R) (v : V)
    (h : asked kept q = .missing j r) : lacks means (put kept j r v) q < lacks means kept q := by
  induction q with
  | done w => simp [asked] at h
  | ask i t k ih =>
    unfold asked at h
    split at h
    · next w e =>
      rw [s i t w e] at h
      have less := ih _ h
      have here : (put kept j r v i t).isNone = false := by unfold put; split <;> simp [e]
      simp only [lacks, here, e]; simpa using less
    · next e =>
      simp at h
      have rest := put_lacks_no_more means kept j r v (k (means i t))
      have here : (put kept j r v i t).isNone = false := by simp [put, h.1, h.2]
      simp only [lacks, here, e]; simp; omega

/-- Tries again until the rows come, at most so often. -/
def tried [DecidableEq R] (means : Nat → R → V) (q : Query R V) : Nat → Kept R V → Option V
  | 0, _ => none
  | n + 1, kept => match asked kept q with
    | .rows v => some v
    | .missing j r => tried means q n (put kept j r (means j r))

/-- It ends, after one try more than bodies are missing, and with the rows that Spark has. -/
theorem ends_as_in_place [DecidableEq R] (means : Nat → R → V) (q : Query R V) (n : Nat) (kept : Kept R V) (s : Sound means kept) (h : lacks means kept q < n) :
    tried means q n kept = some (given means q) := by
  induction n generalizing kept with
  | zero => omega
  | succ n ih =>
    unfold tried
    split
    · next v e => rw [rows_are_right s q v e]
    · next j r e => exact ih _ (put_is_sound s j r) (by have := put_lacks_less s q j r (means j r) e; omega)

/-- A body sees only those before it, so what a name means is well said: two meanings that agree below `n` give the same to a query that reads only below `n`. -/
inductive Below (n : Nat) : Query R V → Prop where
  | done (v : V) : Below n (.done v)
  | ask (j : Nat) (r : R) (k : V → Query R V) : j < n → (∀ v, Below n (k v)) → Below n (.ask j r k)

theorem reads_only_before {n : Nat} {q : Query R V} (b : Below n q) (a c : Nat → R → V) (same : ∀ j, j < n → ∀ r, a j r = c j r) : given a q = given c q := by
  induction b with
  | done v => rfl
  | ask j r k lt _ ih => simp only [given]; rw [same j lt r]; exact ih _

/-- And what it lacks is always one before it, so working out a body asks for lower ones only. -/
theorem missing_is_before {n : Nat} {q : Query R V} (b : Below n q) (kept : Kept R V) (j : Nat) (r : R) (h : asked kept q = .missing j r) : j < n := by
  induction b with
  | done v => simp [asked] at h
  | ask i s k lt _ ih =>
    unfold asked at h
    split at h
    · exact ih _ h
    · simp at h; omega

end Bodies
