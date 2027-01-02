/-! `ferrorod run`: who tells the program of a signal (src/running.blood).

A signal goes to the whole group, as by Ctrl-C, or to `ferrorod run` alone, and the kernel does not say which. The guard stands in the
same group. Whoever hears a signal alone hands it on. The kernel tells the members of a group one after the other, in an order that
nobody knows, and `look` waits until it is through: ROUND in the code. That is an assumption about time, and the only one. -/
namespace Interrupt

structure State where
  /-- Signals that were sent, and those that the program heard. -/
  sent : Nat
  heard : Nat
  /-- The kernel has yet to tell these of a signal to the group. -/
  toProgram : Bool
  toParent : Bool
  toGuard : Bool
  /-- A signal waits in them. -/
  parent : Bool
  guard : Bool
  /-- The guard heard it, and `ferrorod run` not yet: `early`. -/
  early : Bool
  deriving DecidableEq, Repr, Hashable

inductive Action where
  | group | alone | program | tellParent | tellGuard | look
  deriving Repr

def Action.samples : List Action := [.group, .alone, .program, .tellParent, .tellGuard, .look]

def init : State := ⟨0, 0, false, false, false, false, false, false⟩

/-- The one before has been dealt with. Two of a kind at the same moment are one, for the kernel too. -/
def quiet (s : State) : Bool := !s.toProgram && !s.toParent && !s.toGuard && !s.parent

def step (s : State) : Action → State
  | .group => if quiet s = true then { s with sent := s.sent + 1, toProgram := true, toParent := true, toGuard := true } else s
  | .alone => if quiet s = true then { s with sent := s.sent + 1, parent := true } else s
  | .program => if s.toProgram = true then { s with toProgram := false, heard := s.heard + 1 } else s
  | .tellParent => if s.toParent = true then { s with toParent := false, parent := true } else s
  | .tellGuard => if s.toGuard = true then { s with toGuard := false, guard := true } else s
  | .look =>
    if s.parent = true ∧ s.toProgram = false ∧ s.toGuard = false then
      let told := s.guard || s.early
      { s with parent := false, guard := false, early := false, heard := if told then s.heard else s.heard + 1 }
    else s

/-- When all is quiet, the program has heard of every signal, and of none twice. -/
def each_one_time (s : State) : Prop := quiet s = true → s.heard = s.sent

/-- What is still to come: of the program itself, or of `ferrorod run` when it heard the signal alone. -/
def nothing_is_lost (s : State) : Prop :=
  s.heard + (if s.toProgram then 1 else 0) + (if s.parent && !s.guard && !s.toGuard then 1 else 0) = s.sent

/-- A guard that heard something has a `ferrorod run` that heard or will hear it, and nothing is early between two signals. -/
def guard_never_alone (s : State) : Prop := (s.guard = true ∨ s.toGuard = true → s.parent = true ∨ s.toParent = true) ∧ s.early = false

/-- The guard is told in every round to the group. -/
def round_has_guard (s : State) : Prop := s.toProgram = true ∨ s.toParent = true → s.guard = true ∨ s.toGuard = true

end Interrupt
