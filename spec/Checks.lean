/-! What tools/check.sh asks, and how much of it at a time.

A check starts parts until the cores are busy or the memory is full. What a part needs is measured while the check runs, on the computer that it runs on. It is assumed that
the next parts need on average what those before did, and that a part computes all the time or waits for a part of itself: so it needs one core at least, also
when it was measured on a computer where it had to wait for one. -/
namespace Checks

/-- How many parts at a time. `cores` and `need` in the same unit, as thousandths of a core; `room` and `holds` in bytes. -/
def jobs (cores need room holds : Nat) : Nat := max 1 (min (cores / need) (room / holds))

/-- More than one only when all of them have their cores and their memory: nobody waits for a core, and nothing is swapped out. -/
theorem all_fit (cores need room holds : Nat) (more : 1 < jobs cores need room holds) :
    jobs cores need room holds * need ≤ cores ∧ jobs cores need room holds * holds ≤ room := by
  have h : jobs cores need room holds = min (cores / need) (room / holds) := by unfold jobs at *; omega
  rw [h]
  exact ⟨Nat.le_trans (Nat.mul_le_mul_right _ (Nat.min_le_left ..)) (Nat.div_mul_le_self ..),
    Nat.le_trans (Nat.mul_le_mul_right _ (Nat.min_le_right ..)) (Nat.div_mul_le_self ..)⟩

/-- And one more would not fit. So no smaller number of them leaves the computer less to do, and no larger one is done sooner. -/
theorem one_more_waits (cores need room holds : Nat) (n : 0 < need) (m : 0 < holds) :
    cores < (jobs cores need room holds + 1) * need ∨ room < (jobs cores need room holds + 1) * holds := by
  have a : cores < (cores / need + 1) * need := by rw [Nat.mul_comm]; exact Nat.lt_mul_div_succ cores n
  have b : room < (room / holds + 1) * holds := by rw [Nat.mul_comm]; exact Nat.lt_mul_div_succ room m
  by_cases c : cores / need ≤ room / holds
  · left; exact Nat.lt_of_lt_of_le a (Nat.mul_le_mul_right _ (by unfold jobs; omega))
  · right; exact Nat.lt_of_lt_of_le b (Nat.mul_le_mul_right _ (by unfold jobs; omega))

/-- Parts that wait for their turn, and parts that run. -/
structure State where
  waiting : Nat
  running : Nat

/-- What tools/parts.py does next, when `n` may run: it starts one, or it waits until one has ended. `n` can be another one each time. -/
def step (n : Nat) (s : State) : State :=
  if 0 < s.waiting ∧ s.running < n then ⟨s.waiting - 1, s.running + 1⟩ else ⟨s.waiting, s.running - 1⟩

/-- It starts none above that number. -/
theorem never_more (n : Nat) (s : State) (h : s.running ≤ n) : (step n s).running ≤ n := by unfold step; split <;> simp <;> omega

/-- While something is left each step brings the end nearer, whatever was measured: no part is forgotten, and it ends. -/
theorem it_ends (n : Nat) (one : 0 < n) (s : State) (left : 0 < s.waiting + s.running) :
    2 * (step n s).waiting + (step n s).running < 2 * s.waiting + s.running := by unfold step; split <;> simp <;> omega

/-- `beyond` in src/engine/ways.blood: from `limit` rows on a step goes the way for many. -/
def beyond (limit rows : Nat) : Bool := decide (limit ≤ rows)
/-- `near` there: up to `limit` rows it goes a way that is only good for few. -/
def near (limit rows : Nat) : Bool := decide (rows ≤ limit)

/-- FERROROD_PATHS=large puts 1 in the place of every `beyond`, and 0 for every `near`. So no step sees how many rows there are: a table with many goes the way of one
with few, and is no other question. -/
theorem large_hides_size (a b : Nat) (la : 1 ≤ a) (lb : 1 ≤ b) : beyond 1 a = beyond 1 b ∧ near 0 a = near 0 b := by
  simp [beyond, near]; omega

/-- FERROROD_PATHS=small puts `never` for every `beyond`, and leaves every `near`. So size shows only between two tables with such a limit between them. -/
theorem small_hides_size (never limit a b : Nat) (ua : a < never) (ub : b < never) (none_between : a ≤ limit ↔ b ≤ limit) :
    beyond never a = beyond never b ∧ near limit a = near limit b := by
  simp [beyond, near, none_between]; omega

/-- As a large table it is cut into three pieces, however many rows there are. `n / 3 + 1` is the size of a piece. -/
theorem three_pieces (n : Nat) (h : 7 ≤ n) : (n + n / 3) / (n / 3 + 1) = 3 := by
  apply Nat.div_eq_of_lt_le <;> omega

/-- With FERROROD_TIES_FAIL an answer is the one without it, or a refusal: looking changes nothing (docs/ties.md), for which tests/suite is asked both ways and
tests/shuffle.py and tests/report.py with the report. So where the answer without it is right, the one with it is, and only the others are left to ask: those have to be refused. -/
theorem only_wrong_ones_are_left {Q A : Type} (plain : Q → A) (told : Q → Option A) (right : Q → A → Prop) (same : ∀ q a, told q = some a → a = plain q)
    (asked : ∀ q, ¬ right q (plain q) → told q = none) (q : Q) (a : A) (h : told q = some a) : right q a := by
  have e := same q a h
  apply Classical.byContradiction
  intro wrong
  rw [e] at wrong
  rw [asked q wrong] at h
  cases h

end Checks
#print axioms Checks.all_fit
#print axioms Checks.one_more_waits
#print axioms Checks.never_more
#print axioms Checks.it_ends
#print axioms Checks.large_hides_size
#print axioms Checks.small_hides_size
#print axioms Checks.three_pieces
#print axioms Checks.only_wrong_ones_are_left
