# Changes

## 0.0.2

Found by running a large suite of PySpark tests that was not written for ferrorod, and by asking every example of Spark's manual.

- Plans of hundreds of levels, such as two hundred `withColumn` or `union`, no longer end the server.
- A mistake in the rows shows when they are read, as in Spark. Before, `createOrReplaceTempView` and `spark.sql()` already failed, for example with `MALFORMED_RECORD_IN_PARSING`.
- SQL: `::`, `* EXCEPT`, `IS [NOT] DISTINCT FROM`, `IS TRUE`, `IS UNKNOWN`, `WITHIN GROUP`, `name => value`, `(a, b) IN (SELECT …)`, comments in comments, words such as `version` as names, `CREATE DATABASE … LOCATION`.
- VARIANT inside JSON in both directions, `CAST(… AS VARIANT)` of dates and binary, lambdas in lambdas, `TIMESTAMP` literals with a region.
- `collect_set` has the order Spark gives, also with `OVER`.
- `format_number`, `LIKE` with a wrong escape, numbers in CSV and about sixty functions answer as Spark does. An option of `from_csv` or `to_csv` that is not known is refused; before, it was ignored.
- Of the 1,048 examples in Spark's manual 954 have the same answer, 66 are refused, and 28 have no fixed answer, such as `rand()`.

## 0.0.1

The first release: a Spark Connect server for tests, without a JVM.

- `ferrorod run pytest tests` runs suites that make a session with `master("local[1]")` as they are.
- SQL and DataFrames as Spark 4.0 answers them, compared with a real one in about 2,900 programs and steps.
- Tables and folders of Delta, functions in Python, VARIANT, DECIMAL with 38 digits.
- What it cannot do is an error that says so. It does not guess.
