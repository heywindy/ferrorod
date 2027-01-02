/-! The helpers of python/worker.py: who may close them, and when.

A question in several pieces hands work to helper processes. Helpers it a timer is set that closes them, unless another
question used them in the meantime. The timer looks first and closes then: two steps, between which others go on. -/
namespace Helpers

inductive Phase where
  | idle | asking
  deriving DecidableEq, Repr, Hashable

structure State where
  /-- `Helper.used` -/
  used : Nat
  phase : Phase
  /-- The pipes to the helpers. -/
  opened : Bool
  /-- A timer that was set with this number of uses and has not looked yet. -/
  timer : Nat → Bool
  /-- A timer looked, may close, and has not done it. -/
  closing : Bool
  /-- "ValueError: write to closed file" -/
  failed : Bool

inductive Action where
  | call | write | finish | look (n : Nat) | close

def Action.samples : List Action := [.call, .write, .finish, .look 0, .look 1, .look 2, .look 3, .close]

def init : State := ⟨0, .idle, false, fun _ => false, false, false⟩

def step (s : State) : Action → State
  | .call => if s.phase = .idle ∧ s.closing = false then { s with phase := .asking, opened := true, used := s.used + 1 } else s
  | .write => if s.phase = .asking then { s with failed := s.failed || !s.opened } else s
  | .finish => if s.phase = .asking then { s with phase := .idle, used := s.used + 1, timer := fun n => n == s.used + 1 || s.timer n } else s
  | .look n => if s.timer n = true ∧ s.closing = false then { s with timer := fun m => m != n && s.timer m, closing := n == s.used } else s
  | .close => if s.closing = true then { s with opened := false, closing := false } else s

/-- No piece of work ever meets a closed pipe. -/
def never_closed_under_work (s : State) : Prop := s.failed = false

/-- During a question the pipes are open, and no timer is about to close them. -/
def open_while_asking (s : State) : Prop := s.phase = .asking → s.opened = true ∧ s.closing = false

/-- A timer never knows of more uses than there were, -/
def timers_are_late (s : State) : Prop := ∀ n, s.timer n = true → n ≤ s.used

/-- and during a question every timer knows of fewer: whoever looks then, leaves the helpers alone. -/
def older_while_asking (s : State) : Prop := ∀ n, s.phase = .asking → s.timer n = true → n < s.used

end Helpers
