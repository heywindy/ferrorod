# Contributing to ferrorod

## Layout

```text
src/
├── main.blood      # the command: port, settings, start
├── running.blood   # `ferrorod run`: the program, its signals, and what is left when one of them is killed
├── sql/            # text to a tree: lexer, parser, names (bind), rewrites, subqueries (outer)
├── engine/         # a tree and tables to a table: cells, eval, run, groups, pieces; python asks for the functions of the user
├── functions/      # what SQL calls: text, dates, DECIMAL, JSON, VARIANT, XML, sketches ...
├── files/          # CSV, JSON, text and Parquet, and the disk
├── connect/        # Spark Connect: plans of DataFrames, sessions, recordings, the Python worker
├── c/              # the one thing Blood has no setting for: threads with a stack for deep plans
├── generated/      # made from the protocol by tools/, not edited
└── timing/         # the engine alone, for measuring
measure/            # a suite that never changes, and one command for every number of the README
tests/              # comparisons with a real Spark, and the answers it gave
tools/              # the checks, and what makes src/generated
python/             # what makes src/connect/worker.blood, beside.blood and rows.blood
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
- What is copied from others, or made from their files, gets a row in `THIRD-PARTY-NOTICES.md`; then run `python tools/notices.py`.
- Where Spark itself is wrong, the right answer and the reason go into `tests/meant.json`.
- After editing a file in `python/` run it from this folder.

`tests/readers.txt` keeps which questions are answered, for many forms of a query over many sources. When one is refused that was answered, the check fails. If that is right, since the answer was a guess, run `build/ferrorod run python3 tests/readers.py --keep "the reason"`, and the list gets it. Run it without a reason when more is answered than before.

## With a real Spark

`tools/check.sh` compares with answers that Spark gave before. Two things need Spark itself: recording it and replaying it, and folders of Delta that both write and read. It takes Java 17 and Spark 4.0.1, and `spark-submit` loads Delta 4.0.0 the first time.

```sh
python3.12 -m venv ~/spark-4.0.1 && ~/spark-4.0.1/bin/pip install pyspark==4.0.1
export SPARK_HOME=~/spark-4.0.1/lib/python3.12/site-packages/pyspark   # and JAVA_HOME, when java is not in the PATH
tools/check.sh python && tools/check-with-spark.sh python
```

`python` is one with `tests/requirements.txt`. How each server is started is in [tests/servers.example.json](tests/servers.example.json); for other places copy it and give the copy as the second argument. The same file lets a new line in `tests/` be asked of Spark: `python tests/frames.py tests/servers.example.json`.

## Numbers

```sh
tools/build.sh build/ferrorod --lto full
python measure/measure.py tests/servers.example.json --write
```

This measures every number of `README.md` with ferrorod, Sail and Spark, one after the other. It writes them with the commit, the computer and the day into `measure/numbers.json`, and from there into `README.md`, `STRATEGY.md` and the picture. It wants a Mac that does nothing else and a commit without changes. Without `--write` it only prints. `tools/check.sh` fails when a page says another number or version than `measure/numbers.json`, and tells when those numbers are of an older version. `measure/suite` never changes, so that its times can be compared between versions; new tests go into `tests/suite`.

## Branches and releases

- `main` is the only branch that stays. It always passes the checks, and nobody pushes to it directly.
- One short branch for one change, named after the change in a few words: `cores-of-the-master`, `fix/late-client`, `docs/install`.
- One pull request for one change. Its title is a plain sentence that says what is different afterwards, because it becomes the commit on `main`: "The master says into how many parts rows are divided, not the computer".
- The kind of a pull request is one short word. It says what has to be in it, and where it goes in the notes of a release:

  | Kind | What it is | What it holds |
  |---|---|---|
  | `wrong` | another answer than Spark's | the question in `tests/`, both answers, a line in `CHANGELOG.md` |
  | `crash` | the server ended or did not end | the question in `tests/hostile.py`, a line in `CHANGELOG.md` |
  | `new` | something that was refused | questions with the answers of a real Spark, `docs/support.md`, a line in `CHANGELOG.md` |
  | `faster` | the same answers in less time | `tests/speed.py` before and after, a line in `CHANGELOG.md` |
  | `inside` | code moved or made plain | "no answer changes", and the checks that say so |
  | `docs` | only text | every command and number in it was run |
  | `checks` | tests, tools and CI | what it finds that nothing found before |

- Pull requests are squashed, and the branch is deleted. Both `check (macos)` and `check (linux)` must pass first.
- A release is a tag `vX.Y.Z` on a commit of `main`, with the same version in `package.blood` and `src/main.blood`. A published tag never moves; a mistake gets a new version. Write the version's part of `CHANGELOG.md` first, in the form of [.github/release-notes.md](.github/release-notes.md): pushing the tag runs the checks, builds both binaries and publishes them with that text.
- What a version number says, until 1.0: a new third number (`0.0.17` to `0.0.18`) may change any answer, always towards that of Spark, and `CHANGELOG.md` marks such a change with **Wrong before**. The commands, the names of the `FERROROD_…` settings and recordings that were made stay as they are, or the notes say at the top what to do. Only the newest version gets repairs.
- `python tools/wheel.py build/ferrorod dist` puts the program into a wheel for `pip`. Wheels are not published yet; `tests/wheel.py` installs one and uses it.
- There is no `dev` branch and no release branch. We add one when an old version needs fixes while `main` moves on.
