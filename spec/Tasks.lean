import Groups
/-! GROUP BY with an aggregate that collects, as `collect_list`. Spark keeps the states of a task in a map until it has met `limit` groups, 128 if nobody
says otherwise. If rows are left then, they are sorted by their keys and folded by themselves, and the states of before are joined behind them, packed as if
they had been sent. It does so once before the rows are exchanged and once after. So a group is not alone: what it answers depends on how many others
its task has met. Without the map, which a setting can forbid, all rows are sorted. -/
namespace Tasks
open Core

variable {α β γ κ ι : Type} [DecidableEq κ]

/-- What is asked of an aggregate here. `pack`: what a state is after it was sent. -/
structure Agg (α β γ : Type) where
  zero : β
  step : β → α → β
  join : β → β → β
  pack : β → β
  done : β → γ

/-- How Spark works: the limit, or none when it sorts at once; whether `k` is the key NULL of rows that are sorted by one number; the order of the
keys; to which part of the exchange a key goes; and which task takes it there. -/
structure Ways (κ : Type) where
  limit : Option Nat := some 128
  hole : κ → Bool := fun _ => false
  le : κ → κ → Bool
  part : κ → Nat
  side : κ → Nat := fun _ => 0

/-- The keys in the order in which they come. -/
def met (seen : List κ) : List κ → List κ
  | [] => seen
  | k :: ks => met (if k ∈ seen then seen else seen ++ [k]) ks

/-- How many rows go into the map. -/
def place (limit : Nat) (seen : List κ) : List κ → Nat
  | [] => 0
  | k :: ks => let now := if k ∈ seen then seen else seen ++ [k]; if limit ≤ now.length then 1 else 1 + place limit now ks
def Ways.place (w : Ways κ) (keys : List κ) : Nat := match w.limit with | none => 0 | some l => Tasks.place l [] keys

/-- Rows that are sorted by one number: the NULLs are brought to the front first, and each changes places with the first other row, which goes to the end. -/
def holes (hole : ι → Bool) (front others : List ι) : List ι → List ι
  | [] => front ++ others
  | r :: rs => if hole r then holes hole (front ++ [r]) (others.drop 1 ++ others.take 1) rs else holes hole front (others ++ [r]) rs

/-- Sorted, and equal ones stay as they came. -/
def into (le : ι → ι → Bool) (a : ι) : List ι → List ι
  | [] => [a]
  | b :: l => if le a b then a :: b :: l else b :: into le a l
def inLine (le : ι → ι → Bool) (l : List ι) : List ι := l.foldr (into le) []

/-- The state of the group `k` after a task over `rows`. -/
def task (w : Ways κ) (step : β → ι → β) (join : β → β → β) (pack : β → β) (zero : β) (key : ι → κ) (rows : List ι) (k : κ) : β :=
  let n := w.place (rows.map key)
  let early := (rows.take n).filter fun r => key r = k
  let late := (holes (fun r => w.hole (key r)) [] [] (rows.drop n)).filter fun r => key r = k
  if early = [] then late.foldl step zero else if rows.length ≤ n then early.foldl step zero else join (late.foldl step zero) (pack (early.foldl step zero))

/-- The order in which a task gives its groups on: as they came, or by the key when rows were sorted. Then by the part to which they go. -/
def sending (w : Ways κ) (keys : List κ) : List κ :=
  let own := met [] keys
  inLine (fun a b => w.part a ≤ w.part b) (if keys.length ≤ w.place keys then own else inLine w.le own)

/-- All that the partitions send. -/
def sent (w : Ways κ) (A : Agg α β γ) (key : α → κ) (t : Placed α) : List (κ × β) :=
  t.flatMap fun p => (sending w (p.map key)).map fun k => (k, A.pack (task w A.step A.join A.pack A.zero key p k))

/-- What comes out of the task that takes the key. -/
def taken (w : Ways κ) (A : Agg α β γ) (sent : List (κ × β)) (k : κ) : γ :=
  A.done (task w (fun s (x : κ × β) => A.join s x.2) A.join A.pack A.zero (·.1) (sent.filter fun x => w.side x.1 = w.side k) k)

def answer (w : Ways κ) (A : Agg α β γ) (key : α → κ) (t : Placed α) (k : κ) : γ := taken w A (sent w A key t) k

/-! Few groups: then it is the rule of `Groups.answer`, each partition by itself and then the partitions in turn. -/

theorem met_has (seen ks : List κ) (k : κ) : k ∈ met seen ks ↔ k ∈ seen ∨ k ∈ ks := by
  induction ks generalizing seen with
  | nil => simp [met]
  | cons a ks ih =>
    rw [met, ih]; by_cases h : a ∈ seen
    · simp only [h, ite_true, List.mem_cons]; constructor
      · rintro (x | x) <;> simp [x]
      · rintro (x | rfl | x) <;> simp_all
    · simp [h, or_assoc]

theorem met_once (seen ks : List κ) (once : seen.Nodup) : (met seen ks).Nodup := by
  induction ks generalizing seen with
  | nil => exact once
  | cons a ks ih =>
    rw [met]; apply ih; by_cases h : a ∈ seen
    · simpa [h] using once
    · simp only [h, ite_false]; rw [List.nodup_append]; refine ⟨once, by simp, ?_⟩
      intro x hx y hy e; simp at hy; subst hy; subst e; exact h hx

theorem no_more_than (l all : List κ) (once : l.Nodup) (among : ∀ k ∈ l, k ∈ all) : l.length ≤ all.length := by
  induction l generalizing all with
  | nil => simp
  | cons a l ih =>
    have ha := among a (by simp)
    have h := ih (all.erase a) once.of_cons (by
      intro k hk; have ne : k ≠ a := fun e => by subst e; exact (List.nodup_cons.1 once).1 hk
      exact (List.mem_erase_of_ne ne).2 (among k (by simp [hk])))
    have := List.length_erase_of_mem ha; have := List.length_pos_of_mem ha
    simp only [List.length_cons]; omega

/-- While fewer than `limit` keys are there, every row goes into the map. -/
theorem all_in_the_map (limit : Nat) (all seen ks : List κ) (few : all.length < limit) (once : seen.Nodup) (a : ∀ k ∈ seen, k ∈ all) (b : ∀ k ∈ ks, k ∈ all) :
    place limit seen ks = ks.length := by
  induction ks generalizing seen with
  | nil => rfl
  | cons k ks ih =>
    have now : (if k ∈ seen then seen else seen ++ [k]) = met seen [k] := rfl
    have o := met_once seen [k] once
    have i : ∀ x ∈ met seen [k], x ∈ all := by
      intro x hx; rcases (met_has seen [k] x).1 hx with h | h
      · exact a x h
      · simp at h; subst h; exact b x (by simp)
    have l := no_more_than _ all o i
    rw [place]; simp only [now]; rw [ite_eq_right (by omega), ih _ o i (fun x hx => b x (by simp [hx]))]; simp; omega

theorem task_of_few (w : Ways κ) (limit : Nat) (map : w.limit = some limit) (all : List κ) (few : all.length < limit) (step : β → ι → β) (join : β → β → β)
    (pack : β → β) (zero : β) (key : ι → κ) (rows : List ι) (k : κ) (among : ∀ r ∈ rows, key r ∈ all) :
    task w step join pack zero key rows k = (rows.filter fun r => key r = k).foldl step zero := by
  have n := all_in_the_map limit all [] (rows.map key) few (by simp) (by simp) (by simpa using among)
  simp only [task, Ways.place, map, n, List.length_map, List.take_length, List.drop_length, holes, Nat.le_refl, ite_true]
  split
  · rename_i h; rw [h]; rfl
  · rfl

theorem into_perm (le : ι → ι → Bool) (a : ι) (l : List ι) : (into le a l).Perm (a :: l) := by
  induction l with
  | nil => exact .refl _
  | cons b l ih => unfold into; split
                   · exact .refl _
                   · exact (ih.cons b).trans (.swap a b l)
theorem inLine_perm (le : ι → ι → Bool) (l : List ι) : (inLine le l).Perm l := by
  induction l with
  | nil => exact .refl _
  | cons a l ih => exact (into_perm le a _).trans (ih.cons a)
theorem holes_perm (hole : ι → Bool) (front others rows : List ι) : (holes hole front others rows).Perm (front ++ others ++ rows) := by
  induction rows generalizing front others with
  | nil => simp [holes]
  | cons r rs ih =>
    unfold holes; split
    · refine (ih _ _).trans ?_
      have turn : (others.drop 1 ++ others.take 1).Perm others := List.perm_append_comm.trans (by rw [List.take_append_drop])
      have : (front ++ [r] ++ (others.drop 1 ++ others.take 1)).Perm (front ++ others ++ [r]) := by
        rw [List.append_assoc, List.append_assoc]
        exact (List.perm_append_comm.trans (turn.append_right [r])).append_left front
      have := this.append_right rs
      simpa using this
    · refine (ih _ _).trans ?_; simp

theorem one_of_it (l : List κ) (once : l.Nodup) (k : κ) : l.filter (fun x => x = k) = if k ∈ l then [k] else [] := by
  induction l with
  | nil => rfl
  | cons a l ih =>
    have := List.nodup_cons.1 once
    by_cases h : a = k
    · subst h; simp [ih this.2, this.1]
    · have h' : ¬ k = a := fun e => h e.symm
      simp [h, h', ih this.2]

theorem sending_has (w : Ways κ) (keys : List κ) (k : κ) : k ∈ sending w keys ↔ k ∈ keys := by
  unfold sending; simp only [(inLine_perm _ _).mem_iff]; split <;> simp [(inLine_perm _ _).mem_iff, met_has]
theorem sending_once (w : Ways κ) (keys : List κ) : (sending w keys).Nodup := by
  have o := met_once [] keys (by simp)
  unfold sending; simp only [(inLine_perm _ _).nodup_iff]; split
  · exact o
  · rwa [(inLine_perm _ _).nodup_iff]

/-- Fewer than `limit` groups in all: no other group shows, and neither does the way in which they are sent, nor which task takes them. -/
theorem few_groups (w : Ways κ) (limit : Nat) (map : w.limit = some limit) (A : Agg α β γ) (key : α → κ) (t : Placed α) (k : κ)
    (all : List κ) (few : all.length < limit) (among : ∀ p ∈ t, ∀ r ∈ p, key r ∈ all) :
    answer w A key t k =
      A.done (((t.filter fun p => k ∈ p.map key).map fun p => A.pack ((p.filter fun r => key r = k).foldl A.step A.zero)).foldl A.join A.zero) := by
  unfold answer taken sent
  rw [task_of_few w limit map all few]
  · congr 1
    have here : ∀ l : List (κ × β), ((l.filter fun x => w.side x.1 = w.side k).filter fun x => x.1 = k) = l.filter fun x => x.1 = k := by
      intro l; rw [List.filter_filter]; congr 1; funext x; by_cases h : x.1 = k <;> simp [h]
    rw [here]
    have go : ∀ (t : Placed α) (s : β), (∀ p ∈ t, ∀ r ∈ p, key r ∈ all) →
        ((t.flatMap fun p => (sending w (p.map key)).map fun k => (k, A.pack (task w A.step A.join A.pack A.zero key p k))).filter fun x => x.1 = k).foldl
          (fun s (x : κ × β) => A.join s x.2) s =
        ((t.filter fun p => k ∈ p.map key).map fun p => A.pack ((p.filter fun r => key r = k).foldl A.step A.zero)).foldl A.join s := by
      intro t; induction t with
      | nil => intro s _; rfl
      | cons p t ih =>
        intro s h
        have f := task_of_few w limit map all few A.step A.join A.pack A.zero key p k (h p (by simp))
        have i := fun s => ih s fun q hq => h q (by simp [hq])
        have e : ((fun x : κ × β => decide (x.1 = k)) ∘ fun k => (k, A.pack (task w A.step A.join A.pack A.zero key p k))) = fun x => decide (x = k) := rfl
        rw [List.flatMap_cons, List.filter_append, List.foldl_append, i, List.filter_map, e, one_of_it _ (sending_once ..)]
        by_cases m : k ∈ p.map key
        · rw [ite_eq_left ((sending_has ..).2 m), List.filter_cons_of_pos (by simpa using m)]; simp [f]
        · rw [ite_eq_right fun x => m ((sending_has ..).1 x), List.filter_cons_of_neg (by simpa using m)]; simp
    exact go t A.zero among
  · intro x hx
    simp only [List.mem_filter, List.mem_flatMap, List.mem_map] at hx
    obtain ⟨⟨p, hp, k', hk, rfl⟩, -⟩ := hx
    obtain ⟨r, hr, e⟩ := List.mem_map.1 ((sending_has ..).1 hk)
    exact e ▸ among p hp r hr

/-- Where it does not matter which side of a join comes first, and sending changes nothing, no task shows, however many groups there are. So counts and
sums of whole numbers stay as they are beside an aggregate that collects. -/
theorem no_task_shows (w : Ways κ) (step : β → ι → β) (join : β → β → β) (zero : β) (key : ι → κ) (rows : List ι) (k : κ)
    (right : ∀ x, join x zero = x) (assoc : ∀ x y z, join (join x y) z = join x (join y z)) (comm : ∀ x y, join x y = join y x)
    (one : ∀ s a, step s a = join s (step zero a)) :
    task w step join id zero key rows k = (rows.filter fun r => key r = k).foldl step zero := by
  have from_any : ∀ (l : List ι) s, l.foldl step s = join s (l.foldl step zero) := by
    intro l; induction l with
    | nil => intro s; simp [right]
    | cons a l ih => intro s; simp only [List.foldl_cons]; rw [ih (step s a), ih (step zero a), one s a, assoc]
  have swap : ∀ s a b, step (step s a) b = step (step s b) a := by
    intro s a b; rw [one (step s a) b, one s a, one (step s b) a, one s b, assoc, assoc, comm (step zero a)]
  have any : ∀ {a b : List ι}, a.Perm b → ∀ s, a.foldl step s = b.foldl step s := by
    intro a b h; induction h with
    | nil => intro s; rfl
    | cons x _ ih => intro s; exact ih _
    | swap x y l => intro s; simp only [List.foldl_cons]; rw [swap]
    | trans _ _ i j => intro s; rw [i, j]
  unfold task; simp only
  generalize w.place (rows.map key) = n
  have e : (rows.filter fun r => key r = k) = ((rows.take n).filter fun r => key r = k) ++ ((rows.drop n).filter fun r => key r = k) := by
    rw [← List.filter_append, List.take_append_drop]
  have l : ((holes (fun r => w.hole (key r)) [] [] (rows.drop n)).filter fun r => key r = k).Perm ((rows.drop n).filter fun r => key r = k) := by
    simpa using (holes_perm (fun r => w.hole (key r)) [] [] (rows.drop n)).filter fun r => key r = k
  rw [e, any l]; split
  · rename_i h; rw [h]; rfl
  · split
    · rename_i h; rw [List.drop_eq_nil_of_le h]; simp
    · rw [List.foldl_append, from_any _ (List.foldl step zero (List.filter _ (rows.take n))), id, comm]

/-- A list of the values. -/
def listOf (read : α → ν) : Agg α (List ν) (List ν) where
  zero := []
  step s a := s ++ [read a]
  join := (· ++ ·)
  pack s := s
  done s := s

/-- The rows of a group do not say what its list is: a neighbour turns it. No way that looks at one group alone can be right. -/
theorem neighbours_show :
    answer { limit := some 2, le := (· ≤ ·), part := id } (listOf (·.2)) (·.1) [[((0 : Nat), 1), (0, 2)]] 0 = [1, 2] ∧
    answer { limit := some 2, le := (· ≤ ·), part := id } (listOf (·.2)) (·.1) [[((0 : Nat), 1), (1, 9), (0, 2)]] 0 = [2, 1] := by decide

/-- And rows whose key is NULL change the order of the others. -/
theorem nulls_show :
    answer { limit := none, le := (· ≤ ·), part := id } (listOf (·.2)) (·.1) [[((1 : Nat), 1), (1, 2), (0, 9)]] 1 = [1, 2] ∧
    answer { limit := none, hole := (· == 0), le := (· ≤ ·), part := id } (listOf (·.2)) (·.1) [[((1 : Nat), 1), (1, 2), (0, 9)]] 1 = [2, 1] := by decide

/-! The set of Scala. Its order is that of a table, whose size says how many values were there when it grew. -/

structure Table (ν : Type) where
  size : Nat := 16
  values : List ν := []

/-- By the place in the table, then by the hash, then as they came. -/
def Table.shown (place : Nat → ν → Nat) (hash : ν → Int) (t : Table ν) : List ν :=
  t.values |> inLine fun a b => place t.size a < place t.size b || place t.size a == place t.size b && hash a ≤ hash b

/-- It grows before it looks whether the value is there. -/
def Table.add [DecidableEq ν] (t : Table ν) (v : ν) : Table ν :=
  { size := if t.size * 3 ≤ (t.values.length + 1) * 4 then t.size * 2 else t.size, values := if v ∈ t.values then t.values else t.values ++ [v] }

/-- How large it is made for `n` values that come together. -/
def room (n : Nat) : Nat := Id.run do
  let mut size := 16
  for _ in [0:64] do if size < (n + 1) * 4 / 3 then size := size * 2
  return size

def setOf [DecidableEq ν] (place : Nat → ν → Nat) (hash : ν → Int) (read : α → Option ν) : Agg α (Table ν) (List ν) where
  zero := {}
  step t a := match read a with | none => t | some v => t.add v
  join s t := { size := max s.size (room t.values.length), values := (t.shown place hash).foldl (fun l v => if v ∈ l then l else l ++ [v]) s.values }
  pack t := (t.shown place hash).foldl Table.add {}
  done := Table.shown place hash

/-- Two aggregates of one query go through the same tasks. -/
def both (A : Agg α β γ) (B : Agg α δ ε) : Agg α (β × δ) (γ × ε) where
  zero := (A.zero, B.zero)
  step s a := (A.step s.1 a, B.step s.2 a)
  join s t := (A.join s.1 t.1, B.join s.2 t.2)
  pack s := (A.pack s.1, B.pack s.2)
  done s := (A.done s.1, B.done s.2)

end Tasks
