import Order
/-! Which answers the query fixes, and which it leaves to luck. A step may give its rows in every order that SQL allows, and who reads an order may meet each of them. A question is `Fixed` in the columns `N`
when all its answers have the same rows there, as often, and `Line` when they have them in the same order too. Each rule asks a step below in the columns that are read of it, and nothing else is a rule:
where none fits, the query counts as open. So these are the rules of `src/engine/fixed.blood`, with `looked.blood` for what one look at the rows shows and `failing.blood` for errors. The code is
not this model: it has to read the columns of an expression right, and what it calls a rule has to be one of these.

Assumed, and not proved: an expression is a function of the columns that it reads; what an aggregate does in parts and puts together is what it does over some order of the rows; values that compare as
equal are the same value (so no -0.0 beside 0.0); sums of whole numbers and DECIMAL are exact; within one condition
OR and CASE are asked from left to right. What fails is looked at by itself, under Errors: whether a row
fails is a fact of the data, and the code asks it of the rows. -/
namespace Fixed
open Order

variable {V : Type} [Inhabited V]

abbrev Row (V : Type) := Nat → V

/-- What is seen of a row by who reads the columns `N`. -/
def on (N : Nat → Bool) (r : Row V) : Row V := fun c => if N c then r c else default

/-- The same rows in these columns, in any order. -/
def Same (N : Nat → Bool) (a b : List (Row V)) : Prop := (a.map (on N)).Perm (b.map (on N))

inductive Plan (V : Type) where
  /-- A table. -/
  | rows (l : List (Row V))
  /-- A filter, a projection, explode: of each row some rows, where it is. -/
  | step (f : Row V → List (Row V)) (p : Plan V)
  /-- What SQL gives no order, as a query in FROM. -/
  | loose (p : Plan V)
  /-- ORDER BY. Equal ones come in any order. -/
  | sort (rank : Row V → Nat) (p : Plan V)
  /-- OFFSET and LIMIT. -/
  | cut (skip count : Nat) (p : Plan V)
  /-- Groups and windows: something is made of the rows in the order in which they happen to come. -/
  | seen (g : List (Row V) → List (Row V)) (p : Plan V)
  /-- Joins and set operations. -/
  | both (g : List (Row V) → List (Row V) → List (Row V)) (p q : Plan V)
  /-- A query in an expression: worked out for each row, which it may read. -/
  | ask (sub : Row V → Plan V) (h : Row V → List (Row V) → List (Row V)) (p : Plan V)

/-- `l` is the rows that `h` makes of each of the rows `a` with one of the answers of its own query. -/
inductive Asked (gives : Row V → List (Row V) → Prop) (h : Row V → List (Row V) → List (Row V)) : List (Row V) → List (Row V) → Prop where
  | nil : Asked gives h [] []
  | cons {r a t u} : gives r a → Asked gives h t u → Asked gives h (r :: t) (h r a ++ u)

/-- The answers that SQL allows. -/
def Gives : Plan V → List (Row V) → Prop
  | .rows l, o => o.Perm l
  | .step f p, o => ∃ l, Gives p l ∧ o = l.flatMap f
  | .loose p, o => ∃ l, Gives p l ∧ o.Perm l
  | .sort rank p, o => ∃ l, Gives p l ∧ o.Perm l ∧ o.Pairwise fun a b => rank a ≤ rank b
  | .cut s n p, o => ∃ l, Gives p l ∧ o = (l.drop s).take n
  | .seen g p, o => ∃ l m, Gives p l ∧ m.Perm l ∧ o.Perm (g m)
  | .both g p q, o => ∃ a b, Gives p a ∧ Gives q b ∧ o.Perm (g a b)
  | .ask sub h p, o => ∃ l, Gives p l ∧ Asked (fun r => Gives (sub r)) h l o

def Fixed (p : Plan V) (N : Nat → Bool) : Prop := ∀ a b, Gives p a → Gives p b → Same N a b
def Line (p : Plan V) (N : Nat → Bool) : Prop := ∀ a b, Gives p a → Gives p b → a.map (on N) = b.map (on N)

/-- Rows that agree in `K` agree in `N`: a key tells all columns, and the columns of ORDER BY tell those that are in it. -/
def TellsIn (K N : Nat → Bool) (l : List (Row V)) : Prop := ∀ a ∈ l, ∀ b ∈ l, on K a = on K b → on N a = on N b
def Tells (p : Plan V) (K N : Nat → Bool) : Prop := ∀ l, Gives p l → TellsIn K N l

/-- `f` reads no more than `R` of a row, as far as `N` of what it makes goes. -/
def Reads (R : Nat → Bool) (f : Row V → β) : Prop := ∀ r s, on R r = on R s → f r = f s

/-! ### What agrees -/

theorem on_sub {N M : Nat → Bool} (sub : ∀ c, N c = true → M c = true) {r s : Row V} (h : on M r = on M s) : on N r = on N s := by
  funext c; have := congrFun h c; unfold on at *
  by_cases n : N c = true
  · simp only [n, sub c n, ite_true] at *; exact this
  · simp [n]

theorem on_on {N M : Nat → Bool} (sub : ∀ c, N c = true → M c = true) (r : Row V) : on N (on M r) = on N r := by
  funext c; unfold on; by_cases n : N c = true <;> simp [n, sub]

theorem Same.sub {N M : Nat → Bool} (sub : ∀ c, N c = true → M c = true) {a b : List (Row V)} (h : Same M a b) : Same N a b := by
  have := h.map (on N); simp only [List.map_map] at this
  have e : (on N ∘ on M : Row V → Row V) = on N := funext (on_on sub)
  rwa [e] at this

theorem Same.symm {N : Nat → Bool} {a b : List (Row V)} (h : Same N a b) : Same N b a := List.Perm.symm h
theorem Same.trans {N : Nat → Bool} {a b c : List (Row V)} (h : Same N a b) (k : Same N b c) : Same N a c := List.Perm.trans h k
theorem same_of_perm {N : Nat → Bool} {a b : List (Row V)} (h : a.Perm b) : Same N a b := h.map _

/-- A rearranged image is the image of a rearrangement. -/
theorem lift (f : α → β) : ∀ {a : List α} {m : List β}, (a.map f).Perm m → ∃ b, a.Perm b ∧ b.map f = m := by
  intro a m h
  generalize e : a.map f = l at h
  induction h generalizing a with
  | nil => exact ⟨a, .refl _, e⟩
  | @cons x l₁ l₂ _ ih =>
    cases a with
    | nil => simp at e
    | cons y t =>
      simp only [List.map_cons, List.cons.injEq] at e
      have ⟨b, p, q⟩ := ih e.2
      exact ⟨y :: b, p.cons y, by simp [e.1, q]⟩
  | swap x y l =>
    match a, e with
    | u :: v :: t, e =>
      simp only [List.map_cons, List.cons.injEq] at e
      exact ⟨v :: u :: t, .swap v u t, by simp [e.1, e.2.1, e.2.2]⟩
  | trans _ _ ih₁ ih₂ =>
    have ⟨b, p, q⟩ := ih₁ e
    have ⟨c, p', q'⟩ := ih₂ q
    exact ⟨c, p.trans p', q'⟩

/-- Two lists that look the same place for place, through what makes rows of them that look the same. -/
theorem each {R N : Nat → Bool} {f g : Row V → List (Row V)} (h : ∀ r s, on R r = on R s → (f r).map (on N) = (g s).map (on N)) :
    ∀ {a b : List (Row V)}, a.map (on R) = b.map (on R) → (a.flatMap f).map (on N) = (b.flatMap g).map (on N)
  | [], [], _ => rfl
  | [], _ :: _, e => by simp at e
  | _ :: _, [], e => by simp at e
  | r :: a, s :: b, e => by
    simp only [List.map_cons, List.cons.injEq] at e
    simp only [List.flatMap_cons, List.map_append, h r s e.1, each h e.2]

theorem each_same {R N : Nat → Bool} {f g : Row V → List (Row V)} (h : ∀ r s, on R r = on R s → Same N (f r) (g s)) :
    ∀ {a b : List (Row V)}, a.map (on R) = b.map (on R) → Same N (a.flatMap f) (b.flatMap g)
  | [], [], _ => .refl _
  | [], _ :: _, e => by simp at e
  | _ :: _, [], e => by simp at e
  | r :: a, s :: b, e => by
    simp only [List.map_cons, List.cons.injEq] at e
    have := (h r s e.1).append (each_same h e.2)
    simpa only [Same, List.flatMap_cons, List.map_append] using this

theorem same_flatMap {R N : Nat → Bool} {f g : Row V → List (Row V)} (h : ∀ r s, on R r = on R s → Same N (f r) (g s))
    {a b : List (Row V)} (e : Same R a b) : Same N (a.flatMap f) (b.flatMap g) := by
  have ⟨m, p, q⟩ := lift (on R) e
  exact (same_of_perm (p.flatMap_right f)).trans (each_same h q)

theorem same_filter {R : Nat → Bool} {c d : Row V → Bool} (h : ∀ r s, on R r = on R s → c r = d s) {a b : List (Row V)} (e : Same R a b) :
    Same R (a.filter c) (b.filter d) := by
  have k := same_flatMap (R := R) (N := R) (f := fun r => if c r then [r] else []) (g := fun r => if d r then [r] else [])
    (by intro r s e; simp only [h r s e]; cases d s <;> simp [Same, e]) e
  have to (c : Row V → Bool) : ∀ l : List (Row V), l.flatMap (fun r => if c r then [r] else []) = l.filter c := by
    intro l; induction l with
    | nil => rfl
    | cons r t ih => by_cases x : c r = true <;> simp [List.flatMap_cons, x, ih]
  rwa [to, to] at k

/-! ### Rules for the rows -/

theorem Line.fixed {p : Plan V} {N} (h : Line p N) : Fixed p N := fun a b x y => by unfold Same; rw [h a b x y]

theorem fixed_sub {p : Plan V} {N M : Nat → Bool} (sub : ∀ c, N c = true → M c = true) (h : Fixed p M) : Fixed p N := fun a b x y => (h a b x y).sub sub

theorem fixed_rows (l : List (Row V)) (N) : Fixed (.rows l) N := fun _ _ x y => same_of_perm (List.Perm.trans x (List.Perm.symm y))

theorem fixed_step {p : Plan V} {R N : Nat → Bool} {f : Row V → List (Row V)} (reads : ∀ r s, on R r = on R s → (f r).map (on N) = (f s).map (on N))
    (h : Fixed p R) : Fixed (.step f p) N := by
  rintro _ _ ⟨a, x, rfl⟩ ⟨b, y, rfl⟩
  exact same_flatMap (fun r s e => by unfold Same; rw [reads r s e]) (h a b x y)

theorem fixed_loose {p : Plan V} {N} (h : Fixed p N) : Fixed (.loose p) N := by
  rintro _ _ ⟨a, x, p₁⟩ ⟨b, y, p₂⟩
  exact (same_of_perm p₁).trans ((h a b x y).trans (same_of_perm p₂.symm))

theorem fixed_sort {p : Plan V} {N} {rank : Row V → Nat} (h : Fixed p N) : Fixed (.sort rank p) N := by
  rintro _ _ ⟨a, x, p₁, _⟩ ⟨b, y, p₂, _⟩
  exact (same_of_perm p₁).trans ((h a b x y).trans (same_of_perm p₂.symm))

/-- What is made of the rows in any order is fixed when it comes out the same for all rows that look the same. It may count on what the rows below tell. -/
theorem fixed_seen {p : Plan V} {R N : Nat → Bool} {g : List (Row V) → List (Row V)} {K M : Nat → Bool} (told : Tells p K M)
    (blind : ∀ a b, TellsIn K M a → TellsIn K M b → Same R a b → Same N (g a) (g b)) (h : Fixed p R) : Fixed (.seen g p) N := by
  rintro o u ⟨a, m, x, p₁, q₁⟩ ⟨b, n, y, p₂, q₂⟩
  have t₁ : TellsIn K M m := fun r hr s hs => told a x r (p₁.mem_iff.mp hr) s (p₁.mem_iff.mp hs)
  have t₂ : TellsIn K M n := fun r hr s hs => told b y r (p₂.mem_iff.mp hr) s (p₂.mem_iff.mp hs)
  have e : Same R m n := (same_of_perm p₁).trans ((h a b x y).trans (same_of_perm p₂.symm))
  exact (same_of_perm q₁).trans ((blind m n t₁ t₂ e).trans (same_of_perm q₂.symm))

theorem fixed_both {p q : Plan V} {A B N : Nat → Bool} {g} (blind : ∀ a a' b b', Same A a a' → Same B b b' → Same N (g a b) (g a' b'))
    (hp : Fixed p A) (hq : Fixed q B) : Fixed (.both g p q) N := by
  rintro o u ⟨a, b, x, y, q₁⟩ ⟨a', b', x', y', q₂⟩
  exact (same_of_perm q₁).trans ((blind a a' b b' (hp a a' x x') (hq b b' y y')).trans (same_of_perm q₂.symm))

omit [Inhabited V] in
theorem asked_perm {gives : Row V → List (Row V) → Prop} {h} {a b : List (Row V)} (p : a.Perm b) : ∀ {o}, Asked gives h a o → ∃ u, Asked gives h b u ∧ o.Perm u := by
  induction p with
  | nil => intro o x; exact ⟨o, x, .refl _⟩
  | cons r _ ih =>
    intro o x; cases x with | cons g t => have ⟨u, y, q⟩ := ih t; exact ⟨_, .cons g y, q.append_left _⟩
  | swap r s l =>
    intro o x; cases x with | @cons _ a _ _ g t => cases t with | @cons _ b _ w g' t' =>
      refine ⟨_, .cons g' (.cons g t'), ?_⟩
      simp only [← List.append_assoc]; exact List.perm_append_comm.append_right _
  | trans _ _ ih₁ ih₂ => intro o x; have ⟨u, y, q⟩ := ih₁ x; have ⟨w, z, q'⟩ := ih₂ y; exact ⟨w, z, q.trans q'⟩

/-- A query in an expression: for each row it has one answer, as far as `S` of it is read, and what it reads of the row is asked of the rows too. `h` is then the same for rows that look the same. -/
theorem fixed_ask {p : Plan V} {R S N : Nat → Bool} {sub : Row V → Plan V} {h}
    (one : ∀ r s, on R r = on R s → ∀ a b, Gives (sub r) a → Gives (sub s) b → Same S a b)
    (blind : ∀ r s a b, on R r = on R s → Same S a b → Same N (h r a) (h s b)) (hp : Fixed p R) : Fixed (.ask sub h p) N := by
  rintro o u ⟨a, x, ka⟩ ⟨b, y, kb⟩
  have ⟨m, pm, e⟩ := lift (on R) (hp a b x y)
  have ⟨w, km, q⟩ := asked_perm pm ka
  refine (same_of_perm q).trans ?_
  clear q ka pm hp x y a o
  induction km generalizing b u with
  | nil => cases b with | nil => cases kb; exact .refl _ | cons => simp at e
  | @cons r c t v g _ ih =>
    cases b with
    | nil => simp at e
    | cons s b =>
      simp only [List.map_cons, List.cons.injEq] at e
      cases kb with | @cons _ d _ z g' k' =>
        have := (blind r s c d e.1 (one r s e.1 c d g g')).append (ih z b k' e.2)
        simpa only [Same, List.map_append] using this

/-! ### Rules for the order -/

theorem line_step {p : Plan V} {R N : Nat → Bool} {f : Row V → List (Row V)} (reads : ∀ r s, on R r = on R s → (f r).map (on N) = (f s).map (on N))
    (h : Line p R) : Line (.step f p) N := by
  rintro _ _ ⟨a, x, rfl⟩ ⟨b, y, rfl⟩
  exact each reads (h a b x y)

theorem line_cut {p : Plan V} {N} (s n : Nat) (h : Line p N) : Line (.cut s n p) N := by
  rintro _ _ ⟨a, x, rfl⟩ ⟨b, y, rfl⟩
  rw [List.map_take, List.map_drop, h a b x y, ← List.map_drop, ← List.map_take]

theorem line_sub {p : Plan V} {N M : Nat → Bool} (sub : ∀ c, N c = true → M c = true) (h : Line p M) : Line p N := by
  intro a b x y
  have := congrArg (List.map (on N)) (h a b x y); simp only [List.map_map] at this
  have e : (on N ∘ on M : Row V → Row V) = on N := funext (on_on sub)
  rwa [e] at this

/-- Lists that hold the same and are in order look the same when equal ones look the same. -/
theorem sorted_same {M N : Nat → Bool} {rank : Row V → Nat} (sub : ∀ c, N c = true → M c = true) (reads : Reads M rank) {a b : List (Row V)}
    (told : ∀ r ∈ a, ∀ s ∈ a, rank r = rank s → on N r = on N s) (e : Same M a b)
    (ua : a.Pairwise fun r s => rank r ≤ rank s) (ub : b.Pairwise fun r s => rank r ≤ rank s) : a.map (on N) = b.map (on N) := by
  have ⟨m, p, q⟩ := lift (on M) e
  have like : ∀ s ∈ b, ∃ r ∈ a, on M r = on M s := by
    intro s hs
    have : on M s ∈ m.map (on M) := by rw [q]; exact List.mem_map_of_mem hs
    have ⟨r, hr, e⟩ := List.mem_map.mp this
    exact ⟨r, p.mem_iff.mpr hr, e⟩
  let see : Row V → Nat × Row V := fun r => (rank r, on N r)
  have through : ∀ l : List (Row V), (l.map (on M)).map see = l.map see := by
    intro l; rw [List.map_map]; apply List.map_congr_left; intro r _
    have : rank (on M r) = rank r := reads _ _ (on_on (fun _ h => h) r)
    simp only [Function.comp, see, this, on_on sub]
  have ps : (a.map see).Perm (b.map see) := by have := List.Perm.map see e; rwa [through, through] at this
  have same : a.map see = b.map see := by
    refine ps.eq_of_pairwise (le := fun x y => x.1 ≤ y.1) ?_ (List.pairwise_map.mpr ua) (List.pairwise_map.mpr ub)
    intro x y hx hy l g
    have ⟨r, hr, ex⟩ := List.mem_map.mp hx
    have ⟨s, hs, ey⟩ := List.mem_map.mp hy
    have ⟨t, ht, et⟩ := like s hs
    have rt : rank t = rank s := reads _ _ et
    have eq : rank r = rank t := by subst ex ey; simp only [see] at l g; omega
    have := told r hr t ht eq
    subst ex ey; simp only [see, Prod.mk.injEq]; exact ⟨by omega, this.trans (on_sub sub et)⟩
  have := congrArg (List.map Prod.snd) same
  simpa only [List.map_map, Function.comp_def, see] using this

/-- ORDER BY fixes the line when rows with equal keys look the same: the keys tell all that is read. -/
theorem line_sort {p : Plan V} {M N : Nat → Bool} {rank : Row V → Nat} (sub : ∀ c, N c = true → M c = true) (reads : Reads M rank)
    (told : ∀ l, Gives p l → ∀ r ∈ l, ∀ s ∈ l, rank r = rank s → on N r = on N s) (h : Fixed p M) : Line (.sort rank p) N := by
  rintro o u ⟨a, x, p₁, ua⟩ ⟨b, y, p₂, ub⟩
  exact sorted_same sub reads (fun r hr s hs => told a x r (p₁.mem_iff.mp hr) s (p₁.mem_iff.mp hs))
    ((same_of_perm p₁).trans ((h a b x y).trans (same_of_perm p₂.symm))) ua ub

/-- The keys tell what the columns in them tell, where equal ranks are equal values there. -/
theorem told_by_keys {p : Plan V} {K N : Nat → Bool} {rank : Row V → Nat} (keys : ∀ r s, rank r = rank s → on K r = on K s) (t : Tells p K N) :
    ∀ l, Gives p l → ∀ r ∈ l, ∀ s ∈ l, rank r = rank s → on N r = on N s := fun l x r hr s hs e => t l x r hr s hs (keys r s e)

/-- A question with no more than one row has no order to speak of. -/
theorem line_one {p : Plan V} {N} (one : ∀ l, Gives p l → l.length ≤ 1) (h : Fixed p N) : Line p N := by
  intro a b x y
  have e := h a b x y; have la := one a x; have lb := one b y
  match a, b, la, lb with
  | [], [], _, _ => rfl
  | [], _ :: _, _, _ => have := List.Perm.length_eq e; simp at this
  | _ :: _, [], _, _ => have := List.Perm.length_eq e; simp at this
  | [r], [s], _, _ => simpa [Same] using e

/-! ### What tells what -/

theorem tells_self (p : Plan V) {K N : Nat → Bool} (sub : ∀ c, N c = true → K c = true) : Tells p K N := fun _ _ _ _ _ _ e => on_sub sub e

/-- What `K` tells may help to tell more. -/
theorem tells_on {p : Plan V} {K M N : Nat → Bool} (a : Tells p K M) (b : Tells p (fun c => K c || M c) N) : Tells p K N := by
  intro l x r hr s hs e
  refine b l x r hr s hs ?_
  have m := a l x r hr s hs e
  funext c; have i := congrFun e c; have j := congrFun m c; unfold on at *
  by_cases k : K c = true
  · simpa [k] using i
  · by_cases n : M c = true
    · simpa [k, n] using j
    · simp [k, n]

theorem tells_more {p : Plan V} {K K' N : Nat → Bool} (sub : ∀ c, K c = true → K' c = true) (h : Tells p K N) : Tells p K' N :=
  fun l x r hr s hs e => h l x r hr s hs (on_sub sub e)

/-- A step that keeps these columns, as a filter and a projection of them do, and of which each row comes from one that is there. -/
theorem tells_step {p : Plan V} {K N K' N' : Nat → Bool} {f : Row V → List (Row V)} (keys : ∀ r s, ∀ x ∈ f r, ∀ y ∈ f s, on K' x = on K' y → on K r = on K s)
    (made : ∀ r s, on N r = on N s → ∀ x ∈ f r, ∀ y ∈ f s, on K' x = on K' y → on N' x = on N' y) (h : Tells p K N) : Tells (.step f p) K' N' := by
  rintro _ ⟨a, x, rfl⟩ u hu v hv e
  have ⟨r, hr, mr⟩ := List.mem_flatMap.mp hu
  have ⟨s, hs, ms⟩ := List.mem_flatMap.mp hv
  exact made r s (h a x r hr s hs (keys r s u mr v ms e)) u mr v ms e

/-- `WHERE c = 1`: all rows that are left agree in `c`. -/
theorem tells_where {p : Plan V} {K N : Nat → Bool} {c : Row V → Bool} (agree : ∀ r s, c r = true → c s = true → on K r = on K s → on N r = on N s) :
    Tells (.step (fun r => if c r then [r] else []) p) K N := by
  rintro _ ⟨a, _, rfl⟩ u hu v hv e
  have ⟨r, _, mr⟩ := List.mem_flatMap.mp hu
  have ⟨s, _, ms⟩ := List.mem_flatMap.mp hv
  by_cases cr : c r = true <;> by_cases cs : c s = true <;> simp [cr, cs] at mr ms
  subst mr ms; exact agree _ _ cr cs e

theorem tells_loose {p : Plan V} {K N} (h : Tells p K N) : Tells (.loose p) K N := by
  rintro o ⟨a, x, q⟩ r hr s hs; exact h a x r (q.mem_iff.mp hr) s (q.mem_iff.mp hs)
theorem tells_sort {p : Plan V} {K N} {rank : Row V → Nat} (h : Tells p K N) : Tells (.sort rank p) K N := by
  rintro o ⟨a, x, q, _⟩ r hr s hs; exact h a x r (q.mem_iff.mp hr) s (q.mem_iff.mp hs)
theorem tells_cut {p : Plan V} {K N} {s n : Nat} (h : Tells p K N) : Tells (.cut s n p) K N := by
  rintro _ ⟨a, x, rfl⟩ r hr t ht
  exact h a x r (List.mem_of_mem_drop (List.mem_of_mem_take hr)) t (List.mem_of_mem_drop (List.mem_of_mem_take ht))

/-! ### Groups -/

variable {κ : Type} [DecidableEq κ]

/-- Each once, where it came first. -/
def firsts : List κ → List κ
  | [] => []
  | k :: t => k :: (firsts t).filter (· ≠ k)

theorem mem_firsts (x : κ) : ∀ l : List κ, x ∈ firsts l ↔ x ∈ l
  | [] => by simp [firsts]
  | k :: t => by simp only [firsts, List.mem_cons, List.mem_filter, mem_firsts x t]; by_cases h : x = k <;> simp [h]

theorem nodup_firsts : ∀ l : List κ, (firsts l).Nodup
  | [] => by simp [firsts]
  | k :: t => by simp only [firsts, List.nodup_cons]; exact ⟨by simp, (nodup_firsts t).filter _⟩

theorem firsts_perm {a b : List κ} (h : a.Perm b) : (firsts a).Perm (firsts b) :=
  (List.perm_ext_iff_of_nodup (nodup_firsts a) (nodup_firsts b)).mpr fun x => by rw [mem_firsts, mem_firsts, h.mem_iff]

/-- Some rows for each part of the rows that has the same key, from its rows as they come. -/
def parted (key : Row V → κ) (of : κ → List (Row V) → List (Row V)) (l : List (Row V)) : List (Row V) :=
  (firsts (l.map key)).flatMap fun k => of k (l.filter fun r => key r = k)

theorem parted_same {R N : Nat → Bool} {key : Row V → κ} {of} (reads : Reads R key) {a b : List (Row V)}
    (blind : ∀ k, Same R (a.filter fun r => key r = k) (b.filter fun r => key r = k) →
      Same N (of k (a.filter fun r => key r = k)) (of k (b.filter fun r => key r = k))) (e : Same R a b) :
    Same N (parted key of a) (parted key of b) := by
  have keys : (a.map key).Perm (b.map key) := by
    have := e.map key; simp only [List.map_map] at this
    have k : (key ∘ on R : Row V → κ) = key := funext fun r => reads _ _ (on_on (fun _ h => h) r)
    rwa [k] at this
  refine (same_of_perm ((firsts_perm keys).flatMap_right _)).trans ?_
  show Same N _ ((firsts (b.map key)).flatMap _)
  generalize firsts (b.map key) = ks
  induction ks with
  | nil => exact .refl _
  | cons k t ih =>
    have here := blind k (same_filter (fun r s e => by rw [reads r s e]) e)
    have := here.append ih
    simpa only [Same, List.flatMap_cons, List.map_append] using this

/-- GROUP BY: fixed when each aggregate that is read gives the same for rows that look the same, and the rows are fixed in what the keys and these aggregates read. `agg` may count on the rows of a group:
they agree in the keys and in what the keys tell. -/
theorem fixed_group {p : Plan V} {R N K M : Nat → Bool} {key : Row V → κ} {agg : κ → List (Row V) → Row V} (reads : Reads R key) (told : Tells p K M)
    (blind : ∀ k a b, (∀ r ∈ a, key r = k) → (∀ r ∈ b, key r = k) → TellsIn K M a → TellsIn K M b → Same R a b → on N (agg k a) = on N (agg k b)) (h : Fixed p R) :
    Fixed (.seen (parted key fun k l => [agg k l]) p) N := by
  refine fixed_seen told (fun a b ta tb e => parted_same reads (fun k e' => ?_) e) h
  have part (l : List (Row V)) (t : TellsIn K M l) : TellsIn K M (l.filter fun r => key r = k) :=
    fun r hr s hs => t r (List.mem_filter.mp hr).1 s (List.mem_filter.mp hs).1
  have keyed (l : List (Row V)) : ∀ r ∈ l.filter (fun r => key r = k), key r = k := fun r hr => by simpa using (List.mem_filter.mp hr).2
  simp only [Same, List.map_cons, List.map_nil, blind k _ _ (keyed a) (keyed b) (part a ta) (part b tb) e']
  exact .refl _

/-- COUNT, and with a filter that reads `R` also `count(x)`. -/
theorem count_blind {R : Nat → Bool} {c : Row V → Bool} (reads : Reads R c) {a b : List (Row V)} (e : Same R a b) : (a.filter c).length = (b.filter c).length := by
  have := (same_filter (fun r s e => reads r s e) e).length_eq; simpa using this

/-- Sums, least and greatest values, and whatever else puts values together in any order. -/
theorem fold_blind {R : Nat → Bool} {read : Row V → β} {put : γ → β → γ} (reads : Reads R read) (any : ∀ z x y, put (put z x) y = put (put z y) x) {a b : List (Row V)}
    (e : Same R a b) (z : γ) : (a.map read).foldl put z = (b.map read).foldl put z := by
  have := e.map read; simp only [List.map_map] at this
  have k : (read ∘ on R : Row V → β) = read := funext fun r => reads _ _ (on_on (fun _ h => h) r)
  rw [k] at this
  exact this.foldl_eq' (fun x _ y _ z => any z x y) z

/-- `sort_array(collect_list(x))`, `size`, `count(DISTINCT x)`: what gives the same for every order of the values. -/
theorem list_blind {R : Nat → Bool} {read : Row V → β} {f : List β → γ} (reads : Reads R read) (any : ∀ x y : List β, x.Perm y → f x = f y) {a b : List (Row V)}
    (e : Same R a b) : f (a.map read) = f (b.map read) := by
  have := e.map read; simp only [List.map_map] at this
  have k : (read ∘ on R : Row V → β) = read := funext fun r => reads _ _ (on_on (fun _ h => h) r)
  rw [k] at this; exact any _ _ this

/-- `first(x)`, `collect_list(x)` and every other aggregate, where the keys tell `x`: then all rows that it reads look the same. -/
theorem any_of_same {R : Nat → Bool} {read : Row V → β} {f : List β → γ} (reads : Reads R read) {a b : List (Row V)} (one : ∀ r ∈ a, ∀ s ∈ a, read r = read s)
    (e : Same R a b) : f (a.map read) = f (b.map read) := by
  have := e.map read; simp only [List.map_map] at this
  have k : (read ∘ on R : Row V → β) = read := funext fun r => reads _ _ (on_on (fun _ h => h) r)
  rw [k] at this
  cases a with
  | nil => have := List.perm_nil.mp (List.Perm.symm this); rw [this]; rfl
  | cons r t =>
    have all : ∀ v ∈ (r :: t).map read, v = read r := by
      intro v hv; have ⟨s, hs, e⟩ := List.mem_map.mp hv; rw [← e]; exact one s hs r (by simp)
    have x := List.eq_replicate_iff.mpr ⟨rfl, all⟩
    have y := List.eq_replicate_iff.mpr ⟨rfl, fun v hv => all v (this.mem_iff.mpr hv)⟩
    rw [x, y, this.length_eq]

/-- After GROUP BY the keys tell all columns. -/
theorem tells_group {p : Plan V} {K : Nat → Bool} {key : Row V → κ} {agg : κ → List (Row V) → Row V} (N : Nat → Bool)
    (keeps : ∀ k j a b, (∀ r ∈ a, key r = k) → (∀ r ∈ b, key r = j) → a ≠ [] → b ≠ [] → on K (agg k a) = on K (agg j b) → k = j) :
    Tells (.seen (parted key fun k l => [agg k l]) p) K N := by
  rintro o ⟨a, m, _, _, q⟩ u hu v hv e
  have at_ : ∀ w ∈ o, ∃ k, w = agg k (m.filter fun r => key r = k) ∧ m.filter (fun r => key r = k) ≠ [] := by
    intro w hw
    have ⟨k, hk, x⟩ := List.mem_flatMap.mp (q.mem_iff.mp hw)
    have ⟨r, hr, e⟩ := List.mem_map.mp ((mem_firsts k _).mp hk)
    refine ⟨k, by simpa using x, List.ne_nil_of_mem (a := r) (List.mem_filter.mpr ⟨hr, by simpa using e⟩)⟩
  have ⟨k, ek, nk⟩ := at_ u hu
  have ⟨j, ej, nj⟩ := at_ v hv
  have keyed (i : κ) : ∀ r ∈ m.filter (fun r => key r = i), key r = i := fun r hr => by simpa using (List.mem_filter.mp hr).2
  have := keeps k j _ _ (keyed k) (keyed j) nk nj (by rw [← ek, ← ej]; exact e)
  subst this; rw [ek, ej]

/-! ### Windows -/

/-- The row with the value of the window in column `w`. -/
def with_ (w : Nat) (r : Row V) (v : V) : Row V := fun c => if c = w then v else r c

/-- A window: each part of the rows in its order, and for each row a value that may hang on its place. -/
def windowed (key : Row V → κ) (rank : Row V → Nat) (w : Nat) (f : List (Row V) → Nat → V) : List (Row V) → List (Row V) :=
  parted key fun _ l => (sorted rank l).mapIdx fun i r => with_ w r (f (sorted rank l) i)

theorem on_with {N M : Nat → Bool} {w : Nat} (sub : ∀ c, N c = true → c ≠ w → M c = true) {r s : Row V} {v : V} (e : on M r = on M s) : on N (with_ w r v) = on N (with_ w s v) := by
  funext c; unfold on with_
  by_cases n : N c = true
  · by_cases h : c = w
    · simp [h]
    · have := congrFun e c; simp only [on, sub c n h, ite_true] at this; simpa [n, h] using this
  · simp [n]

theorem mapIdx_same {N M : Nat → Bool} {w : Nat} (sub : ∀ c, N c = true → c ≠ w → M c = true) {f g : Nat → V} (same : ∀ i, f i = g i) :
    ∀ {a b : List (Row V)}, a.map (on M) = b.map (on M) → (a.mapIdx fun i r => with_ w r (f i)).map (on N) = (b.mapIdx fun i r => with_ w r (g i)).map (on N)
  | [], [], _ => rfl
  | [], _ :: _, e => by simp at e
  | _ :: _, [], e => by simp at e
  | r :: a, s :: b, e => by
    simp only [List.map_cons, List.cons.injEq] at e
    simp only [List.mapIdx_cons, List.map_cons, same 0, on_with sub e.1]
    exact congrArg _ (mapIdx_same sub (f := fun i => f (i + 1)) (g := fun i => g (i + 1)) (fun i => same (i + 1)) e.2)

/-- `row_number`, `lag`, a frame of ROWS: fixed when PARTITION BY and ORDER BY tell all that is read above, and what the window reads. Then rows that may change places look the same. -/
theorem fixed_by_place {p : Plan V} {R N K M : Nat → Bool} {key : Row V → κ} {rank : Row V → Nat} {w : Nat} {f : List (Row V) → Nat → V}
    (rk : Reads R key) (rr : Reads R rank) (below : ∀ c, M c = true → R c = true) (sub : ∀ c, N c = true → c ≠ w → M c = true)
    (keys : ∀ r s, key r = key s → rank r = rank s → on K r = on K s) (told : Tells p K M)
    (reads : ∀ a b i, a.map (on M) = b.map (on M) → f a i = f b i) (h : Fixed p R) : Fixed (.seen (windowed key rank w f) p) N := by
  refine fixed_seen told (fun a b ta _ e => parted_same rk (fun k e' => ?_) e) h
  have line : (sorted rank (a.filter fun r => key r = k)).map (on M) = (sorted rank (b.filter fun r => key r = k)).map (on M) := by
    refine sorted_same below rr ?_ ((same_of_perm (sorted_perm rank _)).trans (e'.trans (same_of_perm (sorted_perm rank _).symm))) (sorted_up rank _) (sorted_up rank _)
    intro r hr s hs q
    have hr := List.mem_filter.mp ((sorted_perm rank _).mem_iff.mp hr)
    have hs := List.mem_filter.mp ((sorted_perm rank _).mem_iff.mp hs)
    exact ta r hr.1 s hs.1 (keys r s (by have := hr.2; have := hs.2; simp_all) q)
  unfold Same; rw [mapIdx_same sub (fun i => reads _ _ i line) line]

/-- `rank`, `sum(..) OVER (PARTITION BY ..)`, and with ORDER BY a frame that takes in all equal rows: the value is one of the row and of the rows of its part, in whatever order they are. -/
theorem fixed_by_value {p : Plan V} {R N K M : Nat → Bool} {key : Row V → κ} {rank : Row V → Nat} {w : Nat} {f : List (Row V) → Nat → V} {h : List (Row V) → Row V → V}
    (rk : Reads R key) (sub : ∀ c, N c = true → c ≠ w → R c = true) (told : Tells p K M)
    (value : ∀ l i (x : i < (sorted rank l).length), f (sorted rank l) i = h l (sorted rank l)[i])
    (blind : ∀ a b r s, TellsIn K M a → TellsIn K M b → Same R a b → on R r = on R s → h a r = h b s) (hp : Fixed p R) : Fixed (.seen (windowed key rank w f) p) N := by
  refine fixed_seen told (fun a b ta tb e => parted_same rk (fun k e' => ?_) e) hp
  have to (l : List (Row V)) : ((sorted rank l).mapIdx fun i r => with_ w r (f (sorted rank l) i)) = (sorted rank l).flatMap fun r => [with_ w r (h l r)] := by
    have : (sorted rank l).flatMap (fun r => [with_ w r (h l r)]) = (sorted rank l).map fun r => with_ w r (h l r) := by
      generalize sorted rank l = m; induction m with | nil => rfl | cons r t ih => simp [List.flatMap_cons, ih]
    rw [this]
    apply List.ext_getElem (by simp); intro i x y
    simp only [List.getElem_mapIdx, List.getElem_map]; rw [value l i (by simpa using x)]
  rw [to, to]
  have part (l : List (Row V)) (t : TellsIn K M l) : TellsIn K M (l.filter fun r => key r = k) :=
    fun r hr s hs => t r (List.mem_filter.mp hr).1 s (List.mem_filter.mp hs).1
  refine same_flatMap (R := R) (fun r s q => ?_) ((same_of_perm (sorted_perm rank _)).trans (e'.trans (same_of_perm (sorted_perm rank _).symm)))
  simp only [Same, List.map_cons, List.map_nil, blind _ _ r s (part a ta) (part b tb) e' q, on_with sub q]
  exact .refl _

omit [Inhabited V] in
/-- `row_number() = 1` leaves one row for each part, so PARTITION BY tells all columns then. -/
theorem first_of_part {key : Row V → κ} {rank : Row V → Nat} {w : Nat} {num : Nat → V} (inj : ∀ i, num i = num 0 → i = 0) (l : List (Row V)) :
    ∀ u ∈ (parted key (fun _ l => (sorted rank l).mapIdx fun i r => with_ w r (num i)) l), ∀ v ∈ (parted key (fun _ l => (sorted rank l).mapIdx fun i r => with_ w r (num i)) l),
      u w = num 0 → v w = num 0 → (∀ r x, key (with_ w r x) = key r) → key u = key v → u = v := by
  intro u hu v hv eu ev keep e
  have at_ : ∀ x ∈ (parted key (fun _ l => (sorted rank l).mapIdx fun i r => with_ w r (num i)) l), x w = num 0 →
      ((sorted rank (l.filter fun r => key r = key x))[0]?).map (fun r => with_ w r (num 0)) = some x := by
    intro x hx ex
    have ⟨k, _, y⟩ := List.mem_flatMap.mp hx
    have ⟨i, hi, z⟩ := List.mem_mapIdx.mp y
    have : i = 0 := inj i (by rw [← ex, ← z]; simp [with_])
    subst this
    have inn : (sorted rank (l.filter fun r => key r = k))[0] ∈ l.filter fun r => key r = k := (sorted_perm rank _).mem_iff.mp (List.getElem_mem hi)
    have kx : key x = k := by rw [← z, keep]; simpa using (List.mem_filter.mp inn).2
    rw [kx, List.getElem?_eq_getElem hi]; simpa using z
  have a := at_ u hu eu; have b := at_ v hv ev
  rw [e] at a; rw [a] at b; exact Option.some.inj b

/-! ### Two sides -/

/-- Joins that go through the rows of one side and read the other as a whole: inner, left, semi and anti joins, EXISTS, IN. -/
theorem through_blind {A B N : Nat → Bool} {h : Row V → List (Row V) → List (Row V)} (reads : ∀ r s b b', on A r = on A s → Same B b b' → Same N (h r b) (h s b'))
    (a a' b b' : List (Row V)) (ea : Same A a a') (eb : Same B b b') : Same N (a.flatMap (h · b)) (a'.flatMap (h · b')) :=
  same_flatMap (fun r s e => reads r s b b' e eb) ea

/-- The rows that meet `r`, put together with it. `none`: what a row without a match becomes. -/
def meets (on_ : Row V → Row V → Bool) (put : Row V → Row V → Row V) (none : Row V → List (Row V)) (r : Row V) (b : List (Row V)) : List (Row V) :=
  if (b.filter (on_ r)).isEmpty then none r else (b.filter (on_ r)).map (put r)

theorem meets_reads {A B N : Nat → Bool} {on_ : Row V → Row V → Bool} {put none} (ro : ∀ r s x y, on A r = on A s → on B x = on B y → on_ r x = on_ s y)
    (rp : ∀ r s x y, on A r = on A s → on B x = on B y → on N (put r x) = on N (put s y)) (rn : ∀ r s, on A r = on A s → (none r).map (on N) = (none s).map (on N))
    (r s : Row V) (b b' : List (Row V)) (e : on A r = on A s) (eb : Same B b b') : Same N (meets on_ put none r b) (meets on_ put none s b') := by
  have f := same_filter (c := on_ r) (d := on_ s) (fun x y q => ro r s x y e q) eb
  have len : (b.filter (on_ r)).isEmpty = (b'.filter (on_ s)).isEmpty := by
    have := f.length_eq; simp only [List.length_map] at this
    cases h : b.filter (on_ r) <;> cases h' : b'.filter (on_ s) <;> simp_all
  unfold meets; rw [len]
  split
  · unfold Same; rw [rn r s e]
  · have := same_flatMap (N := N) (f := fun x => [put r x]) (g := fun y => [put s y]) (fun x y q => by simp only [Same, List.map_cons, List.map_nil, rp r s x y e q]; exact .refl _) f
    have to (g : Row V → Row V) : ∀ l : List (Row V), l.flatMap (fun x => [g x]) = l.map g := by intro l; induction l with | nil => rfl | cons x t ih => simp [List.flatMap_cons, ih]
    rwa [to, to] at this

/-- UNION ALL. A FULL JOIN is a left one and the rows of the right side without a match, one after the other. -/
theorem union_blind {N : Nat → Bool} (a a' b b' : List (Row V)) (ea : Same N a a') (eb : Same N b b') : Same N (a ++ b) (a' ++ b') := by
  simpa only [Same, List.map_append] using ea.append eb

/-! ### Looking at the rows
Where the question alone leaves something open, the rows may close it. If the rows of a step are fixed in what is read, then one answer shows what holds in all of them, and the code looks at one
(src/engine/looked.blood). -/

/-- Rows that are equal in `K` are equal in `N`: if that is so in one answer, it is in all. -/
theorem tells_seen {p : Plan V} {K N M : Nat → Bool} (k : ∀ c, K c = true → M c = true) (n : ∀ c, N c = true → M c = true) (h : Fixed p M)
    {l : List (Row V)} (x : Gives p l) (t : TellsIn K N l) : Tells p K N := by
  intro m y r hr s hs e
  have see : ∀ r ∈ m, ∃ r' ∈ l, on M r' = on M r := fun r hr => by
    have := (h m l y x).mem_iff.mp (List.mem_map_of_mem hr)
    obtain ⟨r', a, b⟩ := List.mem_map.mp this
    exact ⟨r', a, b⟩
  obtain ⟨r', hr', er⟩ := see r hr
  obtain ⟨s', hs', es⟩ := see s hs
  have a := t r' hr' s' hs' ((on_sub k er).trans (e.trans (on_sub k es).symm))
  exact (on_sub n er).symm.trans (a.trans (on_sub n es))

/-- A LIMIT that takes every row takes the same ones always. -/
theorem cut_all {p : Plan V} {N : Nat → Bool} {n : Nat} (h : Fixed p N) {l : List (Row V)} (x : Gives p l) (all : l.length ≤ n) : Fixed (.cut 0 n p) N := by
  have len : ∀ m, Gives p m → m.length ≤ n := fun m y => by have := (h m l y x).length_eq; simp at this; omega
  rintro a b ⟨u, hu, rfl⟩ ⟨w, hw, rfl⟩
  rw [List.drop_zero, List.drop_zero, List.take_of_length_le (len u hu), List.take_of_length_le (len w hw)]
  exact h u w hu hw

omit [Inhabited V] in
/-- The first `b` rows of a sorted list are those of a smaller rank than the first one that is left out, and some of its own rank. -/
theorem take_sorted {rank : Row V → Nat} {c : Nat} : ∀ {l : List (Row V)} {b : Nat}, (∀ x ∈ l.take b, rank x ≤ c) → (∀ x ∈ l.drop b, c ≤ rank x) →
    ∃ k, (l.take b).Perm (l.filter (fun x => rank x < c) ++ (l.filter (fun x => rank x = c)).take k) ∧ (l.take b).length = (l.filter (fun x => rank x < c)).length + k ∧
      k ≤ (l.filter (fun x => rank x = c)).length := by
  intro l b low high
  have less : (l.drop b).filter (fun x => rank x < c) = [] := by
    rw [List.filter_eq_nil_iff]; intro x hx; have := high x hx; simp; omega
  have fl : l.filter (fun x => rank x < c) = (l.take b).filter (fun x => rank x < c) := by
    conv => lhs; rw [← List.take_append_drop b l, List.filter_append, less, List.append_nil]
  have fe : l.filter (fun x => rank x = c) = (l.take b).filter (fun x => rank x = c) ++ (l.drop b).filter (fun x => rank x = c) := by
    conv => lhs; rw [← List.take_append_drop b l, List.filter_append]
  have split : ((l.take b).filter (fun x => rank x < c) ++ (l.take b).filter (fun x => rank x = c)).Perm (l.take b) := by
    have h := List.filter_append_perm (fun x => decide (rank x < c)) (l.take b)
    have e : (l.take b).filter (fun x => !decide (rank x < c)) = (l.take b).filter (fun x => rank x = c) := by
      apply List.filter_congr; intro x hx; have := low x hx
      by_cases q : rank x = c
      · simp [q]
      · have : rank x < c := by omega
        simp [q, this]
    rwa [e] at h
  refine ⟨((l.take b).filter (fun x => rank x = c)).length, ?_, ?_, ?_⟩
  · rw [fe, List.take_left' rfl, fl]; exact split.symm
  · have := split.length_eq; rw [List.length_append] at this; rw [fl]; exact this.symm
  · rw [fe, List.length_append]; omega

/-- Two sorted answers with the same rows have the same first `b` rows, if the rows that are equal in the order with the first one that is left out are equal in `N`. -/
theorem first_same {M N : Nat → Bool} {rank : Row V → Nat} (sub : ∀ c, N c = true → M c = true) (reads : Reads M rank) {o u : List (Row V)} (e : Same M o u)
    (so : o.Pairwise fun a b => rank a ≤ rank b) (su : u.Pairwise fun a b => rank a ≤ rank b) {b c : Nat} (at_ : b < o.length) (hc : ∀ h : b < o.length, rank (o[b]) = c)
    (one : ∀ r ∈ o, ∀ s ∈ o, rank r = c → rank s = c → on N r = on N s) : Same N (o.take b) (u.take b) := by
  have ranks : o.map rank = u.map rank := by
    have p : (o.map rank).Perm (u.map rank) := by
      have f : ∀ l : List (Row V), l.map rank = (l.map (on M)).map rank := fun l => by
        rw [List.map_map]; apply List.map_congr_left; intro r _; exact (reads _ _ (on_on (fun _ h => h) r)).symm
      rw [f o, f u]; exact e.map rank
    exact p.eq_of_pairwise (fun a b _ _ x y => Nat.le_antisymm x y) (List.pairwise_map.mpr so) (List.pairwise_map.mpr su)
  have len : o.length = u.length := by simpa using congrArg List.length ranks
  have sides : ∀ l : List (Row V), l.Pairwise (fun a b => rank a ≤ rank b) → ∀ h : b < l.length, rank (l[b]) = c → (∀ x ∈ l.take b, rank x ≤ c) ∧ (∀ x ∈ l.drop b, c ≤ rank x) := by
    intro l sl h eq
    rw [List.pairwise_iff_getElem] at sl
    constructor
    · intro x hx
      obtain ⟨i, hi, rfl⟩ := List.mem_iff_getElem.mp hx
      rw [List.getElem_take]; rw [List.length_take] at hi; rw [← eq]; exact sl i b (by omega) h (by omega)
    · intro x hx
      obtain ⟨i, hi, rfl⟩ := List.mem_iff_getElem.mp hx
      rw [List.getElem_drop]; rw [List.length_drop] at hi; rw [← eq]
      by_cases z : i = 0
      · subst z; simp
      · exact sl b (b + i) h (by omega) (by omega)
  have atu : rank (u[b]'(by omega)) = c := by
    have := List.getElem_map rank (l := o) (i := b) (h := by simpa using at_)
    have q : (o.map rank)[b]'(by simpa using at_) = (u.map rank)[b]'(by simpa using (by omega : b < u.length)) := by simp only [ranks]
    rw [List.getElem_map, List.getElem_map] at q; rw [← q]; exact hc at_
  obtain ⟨lo, ho⟩ := sides o so at_ (hc at_)
  obtain ⟨lu, hu⟩ := sides u su (by omega) atu
  obtain ⟨k, pk, nk, _⟩ := take_sorted lo ho
  obtain ⟨j, pj, nj, _⟩ := take_sorted lu hu
  have below : Same N (o.filter fun x => rank x < c) (u.filter fun x => rank x < c) :=
    (same_filter (c := fun x => decide (rank x < c)) (d := fun x => decide (rank x < c)) (fun r s h => by rw [reads r s h]) e).sub sub
  have mine : Same N (o.filter fun x => rank x = c) (u.filter fun x => rank x = c) :=
    (same_filter (c := fun x => decide (rank x = c)) (d := fun x => decide (rank x = c)) (fun r s h => by rw [reads r s h]) e).sub sub
  have kj : k = j := by
    have a := below.length_eq; simp only [List.length_map] at a
    rw [List.length_take] at nk nj; omega
  subst kj
  have here : ∃ v, ∀ x ∈ (o.filter fun x => rank x = c).map (on N), x = v := by
    refine ⟨on N (o[b]), fun x hx => ?_⟩
    obtain ⟨r, hr, rfl⟩ := List.mem_map.mp hx
    rw [List.mem_filter] at hr
    exact one r hr.1 _ (List.getElem_mem at_) (by simpa using hr.2) (hc at_)
  obtain ⟨v, hv⟩ := here
  have rep : ∀ l : List (Row V), (∀ x ∈ l, x = v) → l = List.replicate l.length v := fun l h => List.eq_replicate_iff.mpr ⟨rfl, h⟩
  have hw : ∀ x ∈ (u.filter fun x => rank x = c).map (on N), x = v := fun x hx => hv x (mine.mem_iff.mpr hx)
  have eqs : (o.filter fun x => rank x = c).map (on N) = (u.filter fun x => rank x = c).map (on N) := by
    rw [rep _ hv, rep _ hw, mine.length_eq]
  refine (pk.map (on N)).trans (List.Perm.trans ?_ (pj.map (on N)).symm)
  rw [List.map_append, List.map_append, List.map_take, List.map_take, eqs]
  exact List.Perm.append_right _ below

/-- LIMIT and OFFSET over ORDER BY: the rows are fixed if at both ends the cut is between rows that are not equal in the order, or are the same. One answer shows it. -/
theorem cut_between {p : Plan V} {M N : Nat → Bool} {rank : Row V → Nat} {s n : Nat} (sub : ∀ c, N c = true → M c = true) (reads : Reads M rank) (h : Fixed p M)
    (ends : ∀ o, Gives (.sort rank p) o → ∀ b, b = s ∨ b = s + n → ∀ hb : b < o.length, ∀ r ∈ o, ∀ q ∈ o, rank r = rank (o[b]) → rank q = rank (o[b]) → on N r = on N q) :
    Fixed (.cut s n (.sort rank p)) N := by
  rintro x y ⟨o, go, rfl⟩ ⟨u, gu, rfl⟩
  have e : Same M o u := fixed_sort h o u go gu
  have so : o.Pairwise fun a b => rank a ≤ rank b := by obtain ⟨_, _, _, w⟩ := go; exact w
  have su : u.Pairwise fun a b => rank a ≤ rank b := by obtain ⟨_, _, _, w⟩ := gu; exact w
  have len : o.length = u.length := by simpa using e.length_eq
  have first : ∀ b, b = s ∨ b = s + n → Same N (o.take b) (u.take b) := fun b hb => by
    by_cases q : b < o.length
    · exact first_same sub reads e so su q (fun _ => rfl) (fun r hr t ht a b' => ends o go b hb q r hr t ht a b')
    · rw [List.take_of_length_le (by omega), List.take_of_length_le (by omega)]; exact e.sub sub
  have parts : ∀ l : List (Row V), l.take (s + n) = l.take s ++ (l.drop s).take n := fun l => List.take_add
  have whole := first (s + n) (.inr rfl)
  rw [parts o, parts u] at whole
  unfold Same at whole ⊢
  rw [List.map_append, List.map_append] at whole
  exact (List.perm_append_left_iff _).mp ((List.Perm.append_right _ (first s (.inl rfl)).symm).trans whole)

/-- `max_by` and `min_by` take a row whose key is the best one. If those rows agree in what is taken, it is the same whichever is met first: equal keys below the best do not matter. -/
theorem best_told {α β : Type} {key : α → Nat} {f : α → β} {l k : List α} (same : ∀ r, r ∈ l ↔ r ∈ k)
    (agree : ∀ r ∈ l, ∀ s ∈ l, (∀ x ∈ l, key x ≤ key r) → (∀ x ∈ l, key x ≤ key s) → f r = f s)
    {a b : α} (ha : a ∈ l) (ta : ∀ x ∈ l, key x ≤ key a) (hb : b ∈ k) (tb : ∀ x ∈ k, key x ≤ key b) : f a = f b :=
  agree a ha b ((same b).mpr hb) ta fun x h => tb x ((same x).mp h)

/-- Two values at most give one sum. `swap`: adding in DOUBLE may change the two sides, and the first one is added to nothing. -/
theorem two_added {α : Type} {add : α → α → α} {z : α} (swap : ∀ a b, add (add z a) b = add (add z b) a) {l k : List α} (p : l.Perm k) (few : l.length ≤ 2) :
    l.foldl add z = k.foldl add z := by
  have n := p.length_eq
  match l, k, n, few, p with
  | [], [], _, _, _ => rfl
  | [a], [b], _, _, p => have e := List.singleton_perm_singleton.mp p; rw [e]
  | [a, b], [c, d], _, _, p =>
    have hc := p.mem_iff (a := a)
    by_cases h : a = c
    · subst h; have e := List.singleton_perm_singleton.mp (List.Perm.cons_inv p); rw [e]
    · have ad : a = d := by simpa [h] using hc
      subst ad
      have q := List.Perm.cons_inv (p.trans (List.Perm.swap a c []))
      have e := List.singleton_perm_singleton.mp q
      subst e; exact swap a b

/-! That a sum of DOUBLE is the same in every order if nothing is rounded is `exact_sum_is_settled` in Open.lean. -/

/-! ### Errors

SQL does not say in which order conditions are asked, nor whether a side of a join is asked anything once the other one has no rows. So a row that fails by one condition may be gone before by another, or not be asked at all.
The question is which rows a condition can meet at most: all below it, without the filters and joins on the way. -/

inductive Says where | yes | no | fails
  deriving DecidableEq

/-- What becomes of a row: the first condition that is not true ends it. NULL counts as `no`. -/
def inTurn {α : Type} : List (α → Says) → α → Says
  | [], _ => .yes
  | c :: rest, r => if c r = .yes then inTurn rest r else c r

/-- The rows that are left, or nothing where one of them fails. -/
def asked {α : Type} (cs : List (α → Says)) (rows : List α) : Option (List α) :=
  if rows.any (fun r => inTurn cs r == .fails) then none else some (rows.filter fun r => inTurn cs r == .yes)

theorem inTurn_sure {α : Type} (cs : List (α → Says)) (r : α) (sure : ∀ c ∈ cs, c r ≠ .fails) : inTurn cs r = if cs.all (fun c => c r == .yes) then .yes else .no := by
  induction cs with
  | nil => rfl
  | cons c rest ih =>
    have := ih fun d m => sure d (.tail _ m)
    have here := sure c (.head _)
    cases h : c r <;> simp_all [inTurn]

/-- Where no condition fails on the widest rows, every order of them gives the same rows of each part of these, and no error. -/
theorem no_error_in_any_order {α : Type} {cs ds : List (α → Says)} (same : ∀ c, c ∈ cs ↔ c ∈ ds) {wide rows : List α} (part : ∀ r ∈ rows, r ∈ wide)
    (sure : ∀ c ∈ cs, ∀ r ∈ wide, c r ≠ .fails) : asked cs rows = some (rows.filter fun r => cs.all fun c => c r == .yes) ∧ asked ds rows = asked cs rows := by
  have one (es : List (α → Says)) (all : ∀ c, c ∈ es → c ∈ cs) : asked es rows = some (rows.filter fun r => es.all fun c => c r == .yes) := by
    have e (r) (m : r ∈ rows) := inTurn_sure es r fun c h => sure c (all c h) r (part r m)
    have none : rows.any (fun r => inTurn es r == .fails) = false := by
      rw [List.any_eq_false]; intro r m; rw [e r m]; split <;> decide
    unfold asked; rw [none]
    simp only [Bool.false_eq_true, ite_false, Option.some.injEq]
    exact List.filter_congr fun r m => by rw [e r m]; cases es.all (fun c => c r == .yes) <;> rfl
  refine ⟨one cs fun _ h => h, ?_⟩
  rw [one cs fun _ h => h, one ds fun c h => (same c).mpr h]
  congr 1
  refine List.filter_congr fun r _ => ?_
  rw [Bool.eq_iff_iff, List.all_eq_true, List.all_eq_true]
  exact ⟨fun h c m => h c ((same c).mp m), fun h c m => h c ((same c).mpr m)⟩

/-- A condition asked at any step between the widest rows and where it stands: the rows that are left in the end are the same. -/
theorem no_error_at_any_step {α : Type} {c : α → Says} {d : α → Says} {wide : List α} (sc : ∀ r ∈ wide, c r ≠ .fails) (sd : ∀ r ∈ wide, d r ≠ .fails) :
    (asked [c] wide).bind (asked [d]) = (asked [d] wide).bind (asked [c]) ∧ (asked [c] wide).bind (asked [d]) = asked [c, d] wide := by
  have x := (no_error_in_any_order (cs := [c]) (ds := [c]) (fun _ => .rfl) (wide := wide) (rows := wide) (fun _ h => h) (by simpa using sc)).1
  have y := (no_error_in_any_order (cs := [d]) (ds := [d]) (fun _ => .rfl) (wide := wide) (rows := wide) (fun _ h => h) (by simpa using sd)).1
  have both := (no_error_in_any_order (cs := [c, d]) (ds := [c, d]) (fun _ => .rfl) (wide := wide) (rows := wide) (fun _ h => h)
    (by intro e m; simp only [List.mem_cons, List.not_mem_nil, or_false] at m; cases m with | inl h => exact h ▸ sc | inr h => exact h ▸ sd)).1
  rw [x, y, both]
  simp only [Option.bind_some]
  rw [(no_error_in_any_order (cs := [d]) (ds := [d]) (fun _ => .rfl) (wide := wide) (fun r h => (List.mem_filter.mp h).1) (by simpa using sd)).1,
    (no_error_in_any_order (cs := [c]) (ds := [c]) (fun _ => .rfl) (wide := wide) (fun r h => (List.mem_filter.mp h).1) (by simpa using sc)).1]
  simp only [List.filter_filter, Option.some.injEq]
  exact ⟨List.filter_congr fun r _ => by simp [Bool.and_comm], List.filter_congr fun r _ => by simp [Bool.and_comm]⟩

/-- A row that fails by one condition and that all others let pass fails in every order of them. So where every row is asked for, there is no other answer. -/
theorem fails_in_every_order {α : Type} {cs : List (α → Says)} {c : α → Says} {rows : List α} {r : α} (here : r ∈ rows) (among : c ∈ cs) (fails : c r = .fails)
    (pass : ∀ d ∈ cs, d r ≠ .yes → d r = .fails) : asked cs rows = none := by
  have turn : inTurn cs r = .fails := by
    clear here
    induction cs with
    | nil => cases among
    | cons d rest ih =>
      by_cases h : d r = .yes
      · have : c ∈ rest := by
          cases among with
          | head => rw [h] at fails; cases fails
          | tail _ m => exact m
        simp only [inTurn, h, ite_true]; exact ih this fun e m => pass e (.tail _ m)
      · simp only [inTurn, h, ite_false]; exact pass d (.head _) h
  unfold asked
  rw [ite_eq_left (List.any_eq_true.mpr ⟨r, here, by simp [turn]⟩)]

/-- One row that fails is enough for two answers, if another condition sends it away or nobody asks it. -/
theorem error_is_open : asked [fun _ : Nat => .fails, fun _ => .no] [0] ≠ asked [fun _ => .no, fun _ => .fails] [0] ∧ asked [fun _ : Nat => .fails] [0] ≠ asked [fun _ => .fails] [] := by decide

/-! ### That it is not for nothing -/

/-- LIMIT over keys that leave rows equal is not fixed: two answers of `ORDER BY k LIMIT 1`. -/
theorem limit_is_open : ¬ Fixed (.cut 0 1 (.sort (fun r => r 0) (.rows [fun _ => 0, fun c => c]))) (fun c => c == 1) := by
  intro h
  have a := h [fun _ => 0] [fun c => c] ⟨_, ⟨_, .refl _, .refl _, by simp⟩, rfl⟩ ⟨[fun c => c, fun _ => 0], ⟨_, .refl _, .swap _ _ _, by simp⟩, rfl⟩
  have := congrFun (List.perm_singleton.mp a |> List.cons.inj |>.1) 1
  simp [on] at this

end Fixed
