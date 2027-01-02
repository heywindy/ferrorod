# Strategy

A ferro rod throws sparks when it is struck: small, always ready, and nothing to refuel. The name does not contain "Spark", which the trademark rules of Apache keep for Spark itself.

The job: run a PySpark test suite on a laptop or in CI without a JVM. Not a cluster, not a data warehouse.

1. **Never guess.** An answer comes from the engine, which is proven against real Spark, or from a recording of real Spark. Anything else is an error that says what is missing.
2. **Full coverage from the first day.** What the engine cannot do is asked of a real Spark once and recorded. Later runs, and CI, replay it without a JVM.
3. **Proof by use.** With a real Spark at hand, the engine and Spark both answer and are compared. Every difference is a bug with its own reproduction.
4. **Small enough to forget.** One binary of a few MB, a few MB of memory, ready in milliseconds.

These are the aims, measured on one computer with the same client. Releases came out before all of them were met; the last column says what is true today.

| | must be | today |
|---|---|---|
| answers that differ from Spark without a reason | 0 | met: 0 of 26,337 recorded ones. Those with a reason are in [docs/differences.md](docs/differences.md) |
| examples in PySpark's own documentation that work completely (`tests/doctests.py`) | more than Sail | met |
| questions from the issues of others (`tests/against_spark.py`) | more than Sail | met |
| memory and first answer against Spark | 100 times better | met |
| size against Spark | 100 times smaller | **not met:** 10 MB against 458 MB for PySpark with its jars, without Java. That is 46 times |
| a real test suite against Sail | clearly faster | **not measured** in a way that anyone can repeat |
| large data against Sail | not slower on what the engine claims | **met in part:** for seven questions about whole numbers. DOUBLE, DECIMAL and files are not measured here, and functions in Python over many rows are slower |

## Where it stands

The numbers without another date are of ferrorod 0.0.16 (commit 42e6270a01), Apple M2 Pro with 10 cores and 32 GB, 2026-12-31.

| | ferrorod | Sail 0.8 | Spark 4.0 |
|---|---|---|---|
| documented things of PySpark that work completely, of 709 | **658** | 583 | 704 |
| examples in them that print something else than Spark | 6 | 102 | |
| programs of `tests/frames.py` with the same answer, of the 1,790 of 2026-12-30 | **1,751** | 966 (1,135 when `nullable` does not count) | |
| questions in SQL, of 170, with the same rows, names, types and notes of columns | **167** | 87 (138 when only the rows count) | |
| of these, from the issues of others, of 112 | **109** | 46 (89 when only the rows count) | |
| first answer | **14 ms** | 91 ms | 3,766 ms |
| one small question | **0.96 ms** | 2.05 ms | 22 ms |
| memory | **3.5 MB** | 69 MB | 991 MB |

The row of `tests/frames.py` and the two paragraphs below are from 2026-12-30. Since then the programs became 4,995, of which 4,867 have the same answer and 124 are refused; in 4 more Spark is wrong or fails, and none is different. Sail was not asked again. [docs/differences.md](docs/differences.md) names what is refused and what differs.

To measure it yourself: [tests/servers.example.json](tests/servers.example.json) says how each server is started. Only Spark needs Java; [CONTRIBUTING.md](CONTRIBUTING.md#with-a-real-spark) says where to get it.

```sh
pip install -r tests/requirements.txt
python tests/doctests.py tests/servers.example.json                                # the examples in the documentation
python tests/against_spark.py tests/servers.example.json tests/from_issues.json    # questions, first answer, time and memory
```

Large data (`tests/large.py`), milliseconds, ferrorod / Sail:

| rows | filter | group | groups | join | sort | text | window | processor time |
|---|---|---|---|---|---|---|---|---|
| 200,000 | 1.6 / 2.5 | 2.1 / 3.5 | 2.6 / 3.6 | 2.0 / 3.1 | 2.1 / 2.5 | 1.6 / 3.9 | 3.6 / 6.4 | 2.6 / 8.3 |
| 2,000,000 | 2.9 / 6.9 | 4.5 / 9.7 | 8.8 / 12.4 | 9.1 / 11.7 | 8.6 / 10.1 | 4.1 / 16.0 | 20.2 / 48.3 | 25.1 / 56.6 |

Known and open: these seven questions are ours, made of whole numbers from `range()`. DOUBLE sums, DECIMAL and files are not in them. A question with two mistakes at once can name the other one first.

Functions in Python, milliseconds after the first call, ferrorod / Sail / Spark: one small row function 2.1 / 1.1 / 124, one small pandas function 1.5 / 1.8 / 219, 200,000 rows by row 145 / 129 / 156, 200,000 rows by pandas 55 / 8 / 146. Sail is faster on many rows: it runs Python inside its own process, and here a function that might see the borders of partitions runs twice.

Tried from the issues of Spark on GitHub (`tests/issues.txt`): four programs where Spark 4.0.1 is wrong or fails are right here (`tests/meant.json`).
