import Files
/-! Runs the model of Files.lean on questions that Spark was asked: tests/files.py. A line of the file is
name, most, opening, wanted, limit or -, whole, and the sizes of the files as they are listed. -/
open Files

def main (args : List String) : IO Unit := do
  for l in ← IO.FS.lines (args.headD "") do
    let name :: most :: opening :: wanted :: limit :: whole :: sizes := l.splitOn " " | throw (.userError s!"not a question: {l}")
    let w : Ways := ⟨most.toNat!, opening.toNat!, wanted.toNat!, limit.toNat?⟩
    let files := (List.range sizes.length).zip (sizes.map String.toNat!)
    let parts := plan w (whole == "1") files
    IO.println (name ++ " " ++ if fails w (whole == "1") files then "fails" else "|".intercalate (parts.map fun p => ",".intercalate (p.map fun (f, a, n) => s!"{f}:{a}:{n}")))
