import Groups
/-! The referee: reads rows with their partition and key, and says what Spark answers. It runs `Groups.answer`, the very thing the theorems are
about. A line is `partition key double-bits long units-of-a-decimal`, each number or `null`. The answer is a line for each key: the sum of DOUBLE,
of BIGINT with ANSI and without, of DECIMAL looked at after each row and when it is sent, how many rows and
doubles there are, and the smallest and the largest DOUBLE and BIGINT. -/
open Groups Core

structure Row where
  key : String
  d : Option UInt64
  n : Option Int
  m : Option Int

def doubles : Agg Row (Sum UInt64) (Sum UInt64) :=
  sumOf (0.0 : Float).toBits (fun a b => some (Float.ofBits a + Float.ofBits b).toBits) (·.d)
def longs : Agg Row (Sum Int) (Sum Int) := sumOf 0 long (·.n)
def wrapped : Agg Row (Sum Int) (Sum Int) := sumOf 0 wraps (·.n)
def most : Int := 10 ^ 38 - 1
def decimals : Agg Row (Sum Int) (Sum Int) := sumOf 0 (fits (-most) most) (·.m)

/-- The order of Spark: NaN is the largest, and 0.0 and -0.0 are equal. -/
def below (a b : UInt64) : Bool := let (x, y) := (Float.ofBits a, Float.ofBits b); !x.isNaN && (y.isNaN || x < y)
def opt [ToString ν] : Option ν → String | none => "null" | some v => toString v

def told [ToString ν] : Sum ν → String | .nothing => "null" | .value v => toString v | .error => "error"
def bits (b : UInt64) : UInt64 := if (Float.ofBits b).isNaN then 9221120237041090560 else b

def main (args : List String) : IO Unit := do
  let lines ← IO.FS.lines args.head!
  let mut t : Array (List Row) := #[]
  let mut keys : Array String := #[]
  for l in lines.reverse do
    match l.splitOn " " with
    | [p, k, d, n, m] =>
      let p := p.toNat!
      while t.size ≤ p do t := t.push []
      t := t.modify p (⟨k, d.toNat?.map (·.toUInt64), n.toInt?, m.toInt?⟩ :: ·)
    | _ => throw (.userError s!"not a row: {l}")
  for l in lines do
    let k := (l.splitOn " ")[1]!
    unless keys.contains k do keys := keys.push k
  for k in keys do
    let rows := t.toList.map (·.filter (·.key = k))
    let sum := match answer doubles (·.key) rows k with | .value b => .value (bits b) | s => s
    IO.println s!"{k} {told sum} {told (answer longs (·.key) rows k)} {told (answer wrapped (·.key) rows k)} {told (answer decimals (·.key) rows k)} {told (answer (whenSent most (·.m)) (·.key) rows k)} {answer (countOf fun _ : Row => true) (·.key) rows k} {answer (countOf fun r : Row => r.d.isSome) (·.key) rows k} {opt ((answer (bestOf (fun a b => below b a) (·.d)) (·.key) rows k).map bits)} {opt ((answer (bestOf below (·.d)) (·.key) rows k).map bits)} {opt (answer (bestOf (fun a b : Int => decide (b < a)) (·.n)) (·.key) rows k)} {opt (answer (bestOf (fun a b : Int => decide (a < b)) (·.n)) (·.key) rows k)}"
