# Contributing to ferrorod

## Layout

```text
src/
├── main.blood      # the command: port, settings, start
├── sql/            # text to a tree: lexer, parser, names (bind), rewrites, subqueries (outer)
├── engine/         # a tree and tables to a table: cells, eval, run, groups, pieces; python asks for the functions of the user
├── functions/      # what SQL calls: text, dates, DECIMAL, JSON, VARIANT, XML, sketches ...
├── files/          # CSV, JSON, text and Parquet, and the disk
├── connect/        # Spark Connect: plans of DataFrames, sessions, recordings, the Python worker
├── generated/      # made from the protocol by tools/, not edited
└── timing/         # the engine alone, for measuring
tests/              # comparisons with a real Spark, and the answers it gave
tools/              # what makes src/generated
python/             # what makes src/connect/worker.blood and beside.blood
```

All files are one namespace, so a name exists once.

## How it works

- `engine/` is pure. When it needs a file, a clock or a Python function it fails with a `NEEDS_...` class; `Session.provide` gets that and asks again.
- What cannot be answered exactly as Spark does is refused with `UNSUPPORTED_FEATURE`. A guess is worse than a refusal.
- `nullable`, column names and error classes belong to an answer.

## Workflow

- Inner loop: `blood check` and `blood test`
- `tools/check.sh python` runs every check that needs no JVM; CI runs the same.
- With a real Spark at hand, before a commit: `./test.sh python servers.json questions.json book-folder`. `servers.json` says how to start `ours`, `spark` and `delta` (a Spark with Delta), each listening on `$PORT`.
- A new behaviour gets a line in the file of `tests/` it belongs to. The first run asks a real Spark and keeps the answer in `tests/spark_answers.json`.
- Where Spark itself is wrong, the right answer and the reason go into `tests/meant.json`.
- After editing a file in `python/` run it from this folder.
