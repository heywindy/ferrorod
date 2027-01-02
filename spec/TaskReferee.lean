import Tasks
/-! The referee for aggregates beside one that collects. It reads tables and says what Spark answers, by `Tasks.answer` itself.
`table NAME LIMIT HOLE SIDES`: the limit, or `-` when Spark sorts at once; `1` if NULL is brought to the front; and for how many parts of the exchange
there is a task each, or 0 if one takes all. Then a line for each row: partition, key as its place in the order of all keys (0 is NULL), to which part it
goes, a BIGINT or `null`, the bits of a DOUBLE or `null`, and a number by which the largest is looked for. -/
open Tasks Core

structure Row where
  key : Nat
  v : Option Int
  x : Option UInt64
  o : Int

/-- The hash of Scala for a BIGINT, and what its tables make of it. -/
def mark (v : Int) : UInt32 :=
  let b := (v % 18446744073709551616).toNat.toUInt64
  let h : UInt32 := if -2147483648 ≤ v ∧ v < 2147483648 then b.toUInt32 else (b ^^^ (b >>> 32)).toUInt32
  h ^^^ (h >>> 16)
def signed (h : UInt32) : Int := if h.toNat < 2147483648 then h.toNat else (h.toNat : Int) - 4294967296

def lists : Agg Row (List Int) (List Int) := 
  { listOf (fun _ : Row => (0 : Int)) with step := fun s r => match r.v with | none => s | some v => s ++ [v] }
def sets : Agg Row (Table Int) (List Int) := setOf (fun size v => (mark v).toNat % size) (fun v => signed (mark v)) (·.v)
def firsts : Agg Row (Option (Option Int)) (Option Int) :=
  { zero := none, step := fun s r => s <|> some r.v, join := fun s t => s <|> t, pack := id, done := (·.join) }
def lasts : Agg Row (Option (Option Int)) (Option Int) :=
  { zero := none, step := fun _ r => some r.v, join := fun s t => t <|> s, pack := id, done := (·.join) }
/-- Of several that are the largest the last one. -/
def largest (s t : Option (Int × Option Int)) : Option (Int × Option Int) :=
  match s, t with | none, t => t | s, none => s | some a, some b => if b.1 < a.1 then some a else some b
def tops : Agg Row (Option (Int × Option Int)) (Option Int) :=
  { zero := none, step := fun s r => largest s (some (r.o, r.v)), join := largest, pack := id, done := (·.bind (·.2)) }
def plus (a b : Option Float) : Option Float := match a, b with | none, b => b | a, none => a | some a, some b => some (a + b)
def sums : Agg Row (Option Float) (Option Float) :=
  { zero := none, step := fun s r => plus s (r.x.map fun b => 0.0 + Float.ofBits b), join := plus, pack := id, done := id }

/-- How many, their mean, and the sum of the squares around it. -/
structure Moments where
  n : Float := 0
  mean : Float := 0
  squares : Float := 0
def moments : Agg Row Moments (Option Float) where
  zero := {}
  step s r := match r.x with
    | none => s
    | some b => let n := s.n + 1; let d := Float.ofBits b - s.mean; let e := d / n; { n, mean := s.mean + e, squares := s.squares + d * (d - e) }
  join s t := let n := s.n + t.n; let d := t.mean - s.mean; let e := if n == 0 then 0 else d / n
              { n, mean := s.mean + e * t.n, squares := s.squares + t.squares + d * e * s.n * t.n }
  pack := id
  done s := if s.n < 2 then none else some (s.squares / (s.n - 1)).sqrt

def all := both lists (both sets (both firsts (both lasts (both tops (both sums moments)))))
def told (l : List Int) : String := ",".intercalate (l.map toString)
def one : Option Int → String | none => "null" | some v => toString v
def bits : Option Float → String | none => "null" | some x => if x.isNaN then "9221120237041090560" else toString x.toBits

def say (head : List String) (t : Array (List Row)) (parts : Array Nat) : IO Unit := do
  let [_, name, limit, hole, sides] := head | throw (.userError s!"not a table: {head}")
  let part := fun k : Nat => parts.getD k 0
  let w : Ways Nat := { limit := limit.toNat?, hole := fun k => hole == "1" && k == 0, le := (· ≤ ·), part, side := fun k => if sides == "0" then 0 else part k }
  let sent := Tasks.sent w all (·.key) (t.toList.map List.reverse)
  for k in inLine (· ≤ ·) (met [] (sent.map (·.1))) do
    let (l, s, f, z, m, x, d) := taken w all sent k
    IO.println s!"{name} {k} {told l} {told s} {one f} {one z} {one m} {bits x} {bits d}"

def main (args : List String) : IO Unit := do
  let mut head := []
  let mut t : Array (List Row) := #[]
  let mut parts : Array Nat := #[]
  for l in ← IO.FS.lines args.head! do
    match l.splitOn " " with
    | "table" :: rest => if head != [] then say head t parts
                         head := "table" :: rest; t := #[]; parts := #[]
    | [p, k, home, v, x, o] =>
      let p := p.toNat!; let k := k.toNat!
      while t.size ≤ p do t := t.push []
      while parts.size ≤ k do parts := parts.push 0
      parts := parts.set! k home.toNat!
      t := t.modify p (⟨k, v.toInt?, x.toNat?.map (·.toUInt64), o.toInt!⟩ :: ·)
    | _ => throw (.userError s!"not a row: {l}")
  if head != [] then say head t parts
