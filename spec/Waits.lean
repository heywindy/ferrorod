/-! `ferrorod run`: the program and its server (python/beside.py, src/main.blood), and what ends each wait between them.

The program waits in four places: while its question goes into the pipe, for the answer, for an answer over gRPC, which is asked when another
thread has the pipe or a question was left in the middle by Ctrl-C, and for the end of the server in `Server.close`. A process that was forked
from the program holds the input of the server too, so the end of that input may never come.

Two things are assumed. The work of a question ends: a function of the user that never returns is waited for, as in Spark. And a server that has
ended has closed its pipes: no process that it starts holds them. -/
namespace Waits

inductive Client where
  | free
  /-- So many bytes of the question are not in the pipe yet. -/
  | writing (bytes : Nat)
  | reading
  /-- It asked over gRPC, and this much work is in it. -/
  | far (work : Nat)
  /-- `Server.close`: so much of its time is left. -/
  | closing (time : Nat)
  deriving DecidableEq, Repr

structure State where
  client : Client
  alive : Bool
  /-- What the server has still to work for the question in the pipe, and to write of its answer. -/
  work : Nat
  answer : Nat
  /-- Another process holds the input of the server. -/
  forked : Bool
  /-- The server was told that this is the end. That needs the pipe, which another thread may have. -/
  told : Bool
  deriving DecidableEq, Repr

def waits (s : State) : Prop := s.client ≠ .free

/-- What can happen next while the program waits and nothing goes wrong. -/
def next (s : State) : List State :=
  match s.alive, s.client with
  | _, .free => []
  -- The pipes end with the server, and then a question fails and `close` is done.
  | false, _ => [{ s with client := .free }]
  -- The server reads a question as a whole before it does anything else.
  | true, .writing 0 => [{ s with client := .reading }]
  | true, .writing (n + 1) => [{ s with client := .writing n }]
  | true, .reading =>
    if s.work > 0 then [{ s with work := s.work - 1 }]
    else if s.answer > 0 then [{ s with answer := s.answer - 1 }]
    else [{ s with client := .free }]
  -- A session works at one question at a time. One that was left goes to its end first; its answer is not in the way, though nobody reads it.
  | true, .far n =>
    if s.work > 0 then [{ s with work := s.work - 1 }]
    else match n with
      | 0 => [{ s with client := .free }]
      | n + 1 => [{ s with client := .far n }]
  | true, .closing t =>
    let hears := if s.told || !s.forked then [{ s with alive := false }] else []
    hears ++ [match t with
      | 0 => { s with alive := false } -- kill
      | t + 1 => { s with client := .closing t }]

/-- The server can end at any time. -/
def dies (s : State) : State := { s with alive := false }

/-- How far the end of a wait is at the most. -/
def left (s : State) : Nat :=
  match s.alive, s.client with
  | _, .free => 0
  | false, _ => 1
  | true, .writing n => n + s.work + s.answer + 4
  | true, .reading => s.work + s.answer + 3
  | true, .far n => s.work + n + 2
  | true, .closing t => t + 2

/-- In no wait is there nothing that can happen. -/
theorem never_stuck (s : State) (h : waits s) : next s ≠ [] := by
  obtain ⟨client, alive, work, answer, forked, told⟩ := s
  cases alive with
  | false => cases client <;> first | exact absurd rfl h | simp [next]
  | true =>
    cases client with
    | free => exact absurd rfl h
    | writing n => cases n <;> simp [next]
    | reading => simp only [next]; split <;> (try split) <;> simp
    | far n => cases n <;> simp only [next] <;> split <;> simp
    | closing t => simp [next]

/-- Whatever happens brings the end of the wait nearer. -/
theorem always_nearer (s t : State) (h : t ∈ next s) : left t < left s := by
  obtain ⟨client, alive, work, answer, forked, told⟩ := s
  cases alive with
  | false => cases client <;> simp [next] at h <;> subst h <;> simp [left]
  | true =>
    cases client with
    | free => simp [next] at h
    | writing n => cases n <;> simp [next] at h <;> subst h <;> simp [left]
    | reading =>
      simp only [next] at h
      split at h
      · simp at h; subst h; simp [left]; omega
      · split at h <;> simp at h <;> subst h <;> simp [left]; omega
    | far n => cases n <;> simp only [next] at h <;> split at h <;> simp at h <;> subst h <;> simp [left] <;> omega
    | closing n =>
      have two : t = { client := .closing n, alive := false, work, answer, forked, told } ∨ ∃ m, n = m + 1 ∧ t = { client := .closing m, alive := true, work, answer, forked, told } := by
        cases n <;> cases forked <;> cases told <;> simp_all [next]
      rcases two with e | ⟨m, e, f⟩
      · subst e; simp [left]
      · subst e; subst f; simp [left]

theorem death_is_nearer (s : State) (h : waits s) (a : s.alive = true) : left (dies s) < left s := by
  obtain ⟨client, alive, work, answer, forked, told⟩ := s
  cases client <;> simp_all [dies, left, waits] <;> omega

/-- One moment after another, for as long as the program waits. -/
inductive Run : State → Nat → State → Prop where
  | here (s) : Run s 0 s
  | step {s t u n} : waits s → t ∈ next s → Run t n u → Run s (n + 1) u
  | death {s u n} : waits s → s.alive = true → Run (dies s) n u → Run s (n + 1) u

/-- No wait is longer than `left` says, -/
theorem every_wait_ends {s u : State} {n : Nat} (r : Run s n u) : n + left u ≤ left s := by
  induction r with
  | here => simp
  | step _ h _ ih => have := always_nearer _ _ h; omega
  | death w a _ ih => have := death_is_nearer _ w a; omega

/-- and one that cannot go on is over. -/
theorem and_then_it_is_over (s : State) (h : next s = []) : s.client = .free := by
  cases c : s.client with
  | free => rfl
  | _ => exact absurd h (never_stuck s (by simp [waits, c]))

/-- `Server.close` as it was: it only closed the input of the server, and waited without a time. -/
def next_before (s : State) : List State := if s.alive then (if s.forked then [] else [{ s with alive := false }]) else [{ s with client := .free }]

/-- With a forked process it waited for ever. -/
theorem it_could_wait_for_ever : ∃ s, waits s ∧ next_before s = [] := ⟨⟨.closing 5, true, 0, 0, true, false⟩, by simp [waits], by simp [next_before]⟩

end Waits
