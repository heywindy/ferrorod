/-! Questions for the columns of a step that are not asked twice (`Meanings` in python/beside.py).

A plan is a step over plans. What the engine says of it, its meaning, is found from the step and from the meanings below: `over w s ms`, where `w` is what the session has set. This is assumed of
the engine, for the kinds of steps in `MEANT`; the steps of other kinds, and those with a program, a table or a whole plan inside of them, are always asked for.
A program gives each step a number, its class, by what the step says and by the classes below. It is shown that steps of one class have one meaning, whatever was asked before and in
which order, and although what nobody asks for is forgotten. So an answer that is remembered for a class is the answer. -/
namespace Meanings

variable {W S M : Type}

/-- What is remembered: for a key a class, and for a class what it means. `next`: the first number that no class has. -/
structure Known (W S M : Type) where
  class_of : W → S → List Nat → Option Nat
  means : Nat → Option M
  next : Nat

/-- All that is remembered is so: a key with a class means what `over` makes of the classes below. -/
def Right (over : W → S → List M → M) (k : Known W S M) : Prop :=
  (∀ w s below c, k.class_of w s below = some c → ∃ ms, below.map k.means = ms.map some ∧ k.means c = some (over w s ms)) ∧
  (∀ c m, k.means c = some m → c < k.next)

/-- A step that is remembered is not asked for, and has the meaning that the engine would tell. -/
theorem remembered (over : W → S → List M → M) (k : Known W S M) (h : Right over k) (w : W) (s : S) (below : List Nat) (ms : List M) (c : Nat)
    (here : below.map k.means = ms.map some) (found : k.class_of w s below = some c) : k.means c = some (over w s ms) := by
  obtain ⟨own, same, told⟩ := h.1 w s below c found
  have : own = ms := by
    have : own.map some = ms.map some := same.symm.trans here
    exact (List.map_inj_right (fun _ _ e => Option.some.inj e)).mp this
  rw [told, this]

/-- So two steps of one class have one meaning. -/
theorem same_class (over : W → S → List M → M) (k : Known W S M) (h : Right over k) (w v : W) (s t : S) (a b : List Nat) (ms ns : List M) (c : Nat)
    (ha : a.map k.means = ms.map some) (hb : b.map k.means = ns.map some) (fa : k.class_of w s a = some c) (fb : k.class_of v t b = some c) : over w s ms = over v t ns :=
  Option.some.inj ((remembered over k h w s a ms c ha fa).symm.trans (remembered over k h v t b ns c hb fb))

/-- Keys may be forgotten, any of them and at any time. The classes that DataFrames have keep their meaning, as no number is given twice. -/
theorem forgotten_right (over : W → S → List M → M) (k : Known W S M) (h : Right over k) (stays : W → S → List Nat → Bool) :
    Right over { k with class_of := fun w s b => if stays w s b then k.class_of w s b else none } := by
  refine ⟨fun w s b c found => ?_, h.2⟩
  by_cases e : stays w s b
  · simp [e] at found; exact h.1 w s b c found
  · simp [e] at found

variable [DecidableEq W] [DecidableEq S]

/-- The engine was asked for a step that is new, and its class is a new number. -/
def asked (k : Known W S M) (w : W) (s : S) (below : List Nat) (m : M) : Known W S M where
  class_of := fun w' s' b' => if w' = w ∧ s' = s ∧ b' = below then some k.next else k.class_of w' s' b'
  means := fun c => if c = k.next then some m else k.means c
  next := k.next + 1

theorem asked_right (over : W → S → List M → M) (k : Known W S M) (h : Right over k) (w : W) (s : S) (below : List Nat) (ms : List M)
    (here : below.map k.means = ms.map some) : Right over (asked k w s below (over w s ms)) := by
  -- What had a meaning keeps it: the new number is above all of these.
  have keeps : ∀ (b : List Nat) (ns : List M), b.map k.means = ns.map some → b.map (asked k w s below (over w s ms)).means = ns.map some := by
    intro b ns e
    rw [← e]
    apply List.map_congr_left
    intro c hc
    have : k.means c ∈ ns.map some := e ▸ List.mem_map_of_mem hc
    obtain ⟨m, _, hm⟩ := List.mem_map.mp this
    have := h.2 c m hm.symm
    simp [asked, Nat.ne_of_lt this]
  constructor
  · intro w' s' b' c found
    by_cases e : w' = w ∧ s' = s ∧ b' = below
    · obtain ⟨rfl, rfl, rfl⟩ := e
      simp [asked] at found
      exact ⟨ms, keeps _ _ here, by simp [asked, ← found]⟩
    · simp [asked, e] at found
      obtain ⟨ns, same, told⟩ := h.1 w' s' b' c found
      exact ⟨ns, keeps _ _ same, by have := h.2 c _ told; simp [asked, Nat.ne_of_lt this, told]⟩
  · intro c m hm
    by_cases e : c = k.next
    · simp [asked, e]
    · simp [asked, e] at hm
      have := h.2 c m hm
      simp [asked]; omega

end Meanings
