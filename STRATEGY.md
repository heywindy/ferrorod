# Strategy

A ferro rod throws sparks when it is struck: small, always ready, and nothing to refuel. The name does not contain "Spark", which the trademark rules of Apache keep for Spark itself.

The job: run a PySpark test suite on a laptop or in CI without a JVM. Not a cluster, not a data warehouse.

1. **Never guess.** An answer comes from the engine, which is proven against real Spark, or from a recording of real Spark. Anything else is an error that says what is missing.
2. **Full coverage from the first day.** What the engine cannot do is asked of a real Spark once and recorded. Later runs, and CI, replay it without a JVM.
3. **Proof by use.** With a real Spark at hand, the engine and Spark both answer and are compared. Every difference is a bug with its own reproduction.
4. **Small enough to forget.** One binary of a few MB, a few MB of memory, ready in milliseconds.

Published only when all of these hold, measured on one computer with the same client:

| | must be |
|---|---|
| answers that differ from Spark | 0 |
| examples in PySpark's own documentation that work completely (`tests/doctests.py`) | more than Sail |
| questions from the issues of others (`tests/against_spark.py`) | more than Sail |
| size, memory and first answer against Spark | 100 times better |
| a real test suite against Sail | clearly faster |
| large data against Sail | not slower on what the engine claims |

## Where it stands (2026-12-30, one Mac with 10 cores)

| | ferrorod | Sail 0.8 | Spark 4.0 |
|---|---|---|---|
| documented things of PySpark that work completely, of 709 | **653** | 583 | 704 |
| examples in them that print something else than Spark | 10 | 104 | |
| programs of `tests/frames.py` with the same answer, of 1,790 | **1,751** | 966 (1,135 when `nullable` does not count) | |
| questions in SQL, of 170 | **164** | 118 | |
| of these, from the issues of others, of 112 | **107** | 76 | |
| first answer | **15 ms** | 60 ms | 3,540 ms |
| one small question | **0.96 ms** | 2.09 ms | 21.8 ms |
| memory | **1.9 MB** | 58 MB | 1,000 MB |

Large data (`tests/large.py`), milliseconds, ferrorod / Sail:

| rows | filter | group | groups | join | sort | text | window | processor time |
|---|---|---|---|---|---|---|---|---|
| 200,000 | 1.6 / 2.5 | 2.1 / 3.5 | 2.6 / 3.6 | 2.0 / 3.1 | 2.1 / 2.5 | 1.6 / 3.9 | 3.6 / 6.4 | 2.6 / 8.3 |
| 2,000,000 | 2.9 / 6.9 | 4.5 / 9.7 | 8.8 / 12.4 | 9.1 / 11.7 | 8.6 / 10.1 | 4.1 / 16.0 | 20.2 / 48.3 | 25.1 / 56.6 |

Known and open: these seven questions are ours, made of whole numbers from `range()`. DOUBLE sums, DECIMAL and files are not in them. A question with two mistakes at once can name the other one first.

Functions in Python, milliseconds after the first call, ferrorod / Sail / Spark: one small row function 2.1 / 1.1 / 124, one small pandas function 1.5 / 1.8 / 219, 200,000 rows by row 145 / 129 / 156, 200,000 rows by pandas 55 / 8 / 146. Sail is faster on many rows: it runs Python inside its own process, and here a function that might see the borders of partitions runs twice.

Tried from the issues of Spark on GitHub (`tests/issues.txt`): four programs where Spark 4.0.1 is wrong or fails are right here (`tests/meant.json`).
