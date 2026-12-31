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
├── c/              # the one thing Blood has no setting for: threads with a stack for deep plans
├── generated/      # made from the protocol by tools/, not edited
└── timing/         # the engine alone, for measuring
tests/              # comparisons with a real Spark, and the answers it gave
tools/              # the checks, and what makes src/generated
python/             # what makes src/connect/worker.blood and beside.blood
```

All files are one namespace, so a name exists once.

## How it works

- `engine/` is pure. When it needs a file, a clock or a Python function it fails with a `NEEDS_...` class; `Session.provide` gets that and asks again.
- What cannot be answered exactly as Spark does is refused with `UNSUPPORTED_FEATURE`. A guess is worse than a refusal.
- `nullable`, column names and error classes belong to an answer.

## Workflow

- Inner loop: `blood check` and `blood test`
- `tools/check.sh python` runs every check that needs no JVM; CI runs the same. It also asks [bandage](https://github.com/anveld-dev/bandage) whether a function got more tangled than it is on `main`, and then fails: put the new part in a function of its own.
- `python tests/speed.py build/ferrorod old/ferrorod` times the steps of a test suite, and fails when one is slower than in an older build. Run it against the last release before a new one.
- With a real Spark at hand, also `tools/check-with-spark.sh python`: see below.
- A new behaviour gets a line in the file of `tests/` it belongs to. The first run asks a real Spark and keeps the answer in `tests/spark_answers.json`.
- `tests/manual.txt` has the examples of Spark's own manual. `tests/gaps.py` asks for them anew, and lists by kind what is missing.
- Where Spark itself is wrong, the right answer and the reason go into `tests/meant.json`.
- After editing a file in `python/` run it from this folder.

## With a real Spark

`tools/check.sh` compares with answers that Spark gave before. Two things need Spark itself: recording it and replaying it, and folders of Delta that both write and read. It takes Java 17 and Spark 4.0.1, and `spark-submit` loads Delta 4.0.0 the first time.

```sh
python3.12 -m venv ~/spark-4.0.1 && ~/spark-4.0.1/bin/pip install pyspark==4.0.1
export SPARK_HOME=~/spark-4.0.1/lib/python3.12/site-packages/pyspark   # and JAVA_HOME, when java is not in the PATH
tools/check.sh python && tools/check-with-spark.sh python
```

`python` is one with `tests/requirements.txt`. How each server is started is in [tests/servers.example.json](tests/servers.example.json); for other places copy it and give the copy as the second argument. The same file lets a new line in `tests/` be asked of Spark: `python tests/frames.py tests/servers.example.json`.

## Branches and releases

- `main` is the only branch that stays. It always passes the checks, and nobody pushes to it directly.
- One short branch for one change, named after the change in a few words: `cores-of-the-master`, `fix/late-client`, `docs/install`.
- One pull request for one change. Its title is a plain sentence that says what is different afterwards, because it becomes the commit on `main`: "The master says into how many parts rows are divided, not the computer".
- Pull requests are squashed, and the branch is deleted. Both `check (macos)` and `check (linux)` must pass first.
- A release is a tag `vX.Y.Z` on a commit of `main`, with the same version in `package.blood` and `src/main.blood`. A published tag never moves; a mistake gets a new version. Write the version's part of `CHANGELOG.md` first: pushing the tag runs the checks, builds both binaries and publishes them with that text.
- There is no `dev` branch and no release branch. We add one when an old version needs fixes while `main` moves on.
