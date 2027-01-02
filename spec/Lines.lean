import Order
import Std.Data.HashMap
import Std.Data.HashSet
/-! The order of rows and groups, run. Order.lean says when it does not depend on what Spark chooses by itself; here are the steps in which it does
depend on where rows are. tests/lines.py gives the questions of tests/ties.py to it and compares with what Spark answered.

A line that it reads is a question: `name numbers ; numbers ; …`, and the answer a line of places. -/
open Core Order
namespace Lines

/-- Guava's TopKSelector, by which Spark finds the first `k` of some rows: it keeps twice as many and cuts them down with a quickselect, which moves
equal ones around. -/
def least (rank : Nat → Nat) (k : Nat) (rows : List Nat) : List Nat := Id.run do
  let mut kept : Array Nat := #[]
  let mut most := 0
  for r in rows do
    if kept.size < k then
      kept := kept.push r; most := max most (rank r)
    else if rank r < most then
      kept := kept.push r
      if kept.size = 2 * k then
        let (cut, sure) := cutDown kept
        kept := cut.extract 0 k
        most := (kept.extract sure k).foldl (fun m x => max m (rank x)) 0
  return (sorted rank kept.toList).take k
where
  cutDown (given : Array Nat) : Array Nat × Nat := Id.run do
    let mut a := given
    let mut (left, right, sure) := (0, 2 * k - 1, 0)
    for _ in [0 : 3 * (2 * k - 2).log2 + 3] do
      if left ≥ right then return (a, sure)
      let pivot := a[(left + right + 1) / 2]!
      a := a.set! ((left + right + 1) / 2) a[right]!
      let mut next := left
      for i in [left : right] do
        if rank a[i]! < rank pivot then a := a.swapIfInBounds next i; next := next + 1
      a := (a.set! right a[next]!).set! next pivot
      if next > k then right := next - 1 else if next < k then left := max next (left + 1); sure := next else return (a, sure)
    return ((a.extract 0 left) ++ (sorted rank (a.extract left (right + 1)).toList).toArray ++ a.extract (right + 1) a.size, sure)

/-- ORDER BY … LIMIT: the first of each partition, and the first of these. -/
def top (rank : Nat → Nat) (k : Nat) (t : Placed Nat) : List Nat := least rank k (t.map (least rank k)).flatten

/-- A sort by one number collects the NULLs in front: each changes its place with the first other row, which goes to the end. -/
def holesFirst (null : Nat → Bool) (rows : List Nat) : List Nat :=
  (rows.foldl (fun (s : Array Nat × Nat) r => if null r then ((s.1.push r).swapIfInBounds s.2 s.1.size, s.2 + 1) else (s.1.push r, s.2)) (#[], 0)).1.toList

/-- ORDER BY, with the ranges and what is read together. `null`: none where the key is no number, or has no NULL. -/
def byKey (rank home : Nat → Nat) (null : Nat → Bool) (read : Nat → Nat) (pieces : Nat) (t : Placed Nat) : Placed Nat :=
  (shuffled home read pieces t).map fun p => sorted rank (holesFirst null p)

/-- Nothing moves without a NULL, and then `order_law` holds for what is run here. -/
theorem no_holes (rows : List Nat) : holesFirst (fun _ => false) rows = rows := by
  suffices ∀ a : Array Nat, (rows.foldl (fun (s : Array Nat × Nat) r => (s.1.push r, s.2)) (a, 0)).1.toList = a.toList ++ rows by
    simpa [holesFirst] using this #[]
  induction rows with
  | nil => simp
  | cons r rs ih => intro a; simp [ih]

/-- The ranges of a sort while Spark has seen every row: a range ends when so many rows are in it and in those before. -/
def ranges (most : Nat) (rank : Nat → Nat) (rows : List Nat) : List (Nat × Nat) := Id.run do
  let n := rows.length
  let line := (sorted rank rows).toArray
  let count := min most n
  let step := n.toFloat / count.toFloat
  let mut (target, bounds, last, i) := (step, 0, (none : Option Nat), 0)
  let mut out : List (Nat × Nat) := []
  for _ in [0 : n] do
    if i ≥ n then break
    let key := rank line[i]!
    let mut stop := i + 1
    for _ in [0 : n] do
      if stop < n && rank line[stop]! = key then stop := stop + 1 else break
    out := (key, bounds) :: out
    for k in [i : stop] do
      if bounds + 1 < count && (k + 1).toFloat ≥ target && last ≠ some key then
        bounds := bounds + 1; target := target + step; last := some key
    i := stop
  return out

/-- Where a key stands in the small table that is asked before the large one: `free` is no place at all, and then it is large from the start. -/
def noTable := 1000000000
def noPlace := 999999999

/-- The groups in the order in which one side of a shuffle first sees them. It looks at two places of its small table; who finds both taken comes last. -/
def seen (slot : Nat → Nat) (groups : List Nat) : List Nat := Id.run do
  let mut taken : Std.HashMap Nat Nat := {}
  let mut there : Std.HashSet Nat := {}
  let mut (early, late) := ((#[] : Array Nat), (#[] : Array Nat))
  for g in groups do
    if there.contains g then continue
    there := there.insert g
    let s := slot g
    if s = noTable then early := early.push g
    else if s = noPlace then late := late.push g
    else if !taken.contains s then taken := taken.insert s g; early := early.push g
    else if !taken.contains ((s + 1) % 131072) then taken := taken.insert ((s + 1) % 131072) g; early := early.push g
    else late := late.push g
  return early.toList ++ late.toList

/-- GROUP BY with states of a fixed width: each partition sends its groups, and the other side takes them in. -/
def groups (of slot after home : Nat → Nat) (t : Placed Nat) : List Nat :=
  seen after (t.map fun p => sorted home (seen slot (p.map of))).flatten

/-- With a list the table holds 128 groups. Then it is put aside, sorted by the key, and so are the rows that follow, which are taken in first.
A state is a group and its rows. -/
def lists (rank : Nat → Nat) (null : Nat → Bool) (states : List (Nat × List Nat)) : List (Nat × List Nat) := Id.run do
  let given := states.toArray
  let mut (line, turn) := ((#[] : Array Nat), (none : Option Nat))
  for i in [0 : given.size] do
    if !line.contains given[i]!.1 then line := line.push given[i]!.1
    if turn.isNone && line.size ≥ 128 && i + 1 < given.size then turn := some (i + 1)
  let mut order := List.range given.size
  if let some n := turn then
    order := holesFirst (fun i => null given[i]!.1) (order.drop n) ++ order.take n
    line := (sorted rank line.toList).toArray
  let mut all : Std.HashMap Nat (Array Nat) := {}
  for i in order do all := all.insert given[i]!.1 ((all.getD given[i]!.1 #[]) ++ given[i]!.2.toArray)
  return line.toList.map fun g => (g, (all.getD g #[]).toList)

def groupsOfLists (of rank home : Nat → Nat) (null : Nat → Bool) (t : Placed Nat) : List (Nat × List Nat) :=
  lists rank null (t.map fun p => sorted (fun s => home s.1) (lists rank null (p.map fun r => (of r, [r])))).flatten

/-- DISTINCT inside: the values of each group are found first, and then counted. `far`: the values are more than the keys, so the groups are sent once more. -/
def groupsOfValues (value slot place owner after home : Nat → Nat) (far : Bool) (t : Placed Nat) : List Nat :=
  let line := (groups value slot slot place t).map owner
  if far then sorted home (seen after line) else seen after line

def cut (sizes : List Nat) : Placed Nat := Id.run do
  let mut (out, at_) := ((#[] : Array (List Nat)), 0)
  for n in sizes do out := out.push (List.range' at_ n); at_ := at_ + n
  return out.toList

def answer (name : String) (c : Array (List Nat)) : List Nat :=
  let f (i : Nat) : Nat → Nat := let a := c[i]!.toArray; fun r => a[r]!
  let n (i : Nat) := c[0]![i]!
  let t := cut c[1]!
  match name with
  | "top" => top (f 2) (n 0) t
  | "sort" =>
    let to := Std.HashMap.ofList (ranges (n 0) (f 2) t.flatten)
    (byKey (f 2) (fun r => to.getD (f 2 r) 0) (fun r => f 3 r = 1) (fun _ => 0) 1 t).flatten
  | "stay" => (t.map fun p => sorted (f 2) (holesFirst (fun r => f 3 r = 1) p)).flatten
  | "window" => (byKey (f 2) (f 4) (fun r => f 3 r = 1) (fun _ => 0) 1 t).flatten
  | "groups" => groups (f 2) (f 3) (f 4) (f 5) t
  | "lists" => ((groupsOfLists (f 2) (f 3) (f 4) (fun g => f 5 g = 1) t).map fun s => s.1 :: s.2.length :: s.2).flatten
  | "values" => groupsOfValues (f 2) (f 3) (f 4) (f 5) (f 6) (f 7) (n 0 = 1) t
  | _ => []

end Lines

/-- A question on each line, an answer on each. -/
partial def serve (from_ to : IO.FS.Stream) : IO Unit := do
  let l ← from_.getLine
  if l.isEmpty then return
  match (l.trimAscii.toString.splitOn ";").map fun p => (p.splitOn " ").filter (· ≠ "") with
  | (name :: first) :: rest => to.putStrLn (" ".intercalate ((Lines.answer name ((first :: rest).map (·.map String.toNat!)).toArray).map toString)); to.flush
  | _ => throw (.userError s!"not a question: {l}")
  serve from_ to

def main : IO Unit := do serve (← IO.getStdin) (← IO.getStdout)
