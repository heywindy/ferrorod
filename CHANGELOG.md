# Changes

## 0.0.18

- **Wrong before:** `aes_encrypt` without an IV could start in the same way for two inputs under one key, when only the border between the text and the additional data differed. What it gives without an IV is other than before; `aes_decrypt` reads both.
- `SECURITY.md` says which programs ferrorod starts, what its native code is for, and what its cryptography is not for.

## 0.0.17

- A `collect_set` of more than 11 values whose order depends on the partitions no longer stops the question. It is refused only where somebody asks for the order: `size`, `array_contains`, `exists`, `forall`, `sort_array`, `array_max`, `arrays_overlap` and the like get their answer, also through views, joins and UNION ALL.
- Text columns: `x IN ('a', 'b', …)` over 37,600 rows takes under 1 ms instead of 65. An expression with two regular expressions compiled both again for every row: 164 ms, now 34 on one core. From 8,192 rows on, what is worked out row by row is shared out over the cores: 8 ms.
- `ferrorod run` ends together with its program: asked to end (SIGTERM, SIGHUP), it hands that on, waits, and removes its folder in `$TMPDIR`. The program stayed behind before, for example after a job in CI was cancelled.
- `ferrorod --help` and `--version` print to the output and not to the errors, so `ferrorod --help | less` shows something.
- New pages: [what works and what does not](docs/support.md), with every function that is refused, and [how to record a real Spark](docs/recording.md), which was in `--help`.
- The lines that install ferrorod check the SHA-256 of the file, and each release says which commit it was built from: `gh attestation verify`.

## 0.0.16

- Errors say what Spark's say: the whole text, the SQLSTATE, `getSqlState()` and `getMessageParameters()`. Names that are most like a missing column are proposed, types that do not go together are listed, and a cast names the function to use. Of the 2,284 errors in Spark's own SQL tests that had the right class, 1,823 are now the same to the letter up to the SQLSTATE. `tests/errors.py` compares 137 with real Spark.
- **Wrong before:** `df["nope"]` and `fillna(…, subset=["nope"])` did not fail for a column that is not there.
- `OVER w` without a WINDOW is MISSING_WINDOW_SPECIFICATION.

## 0.0.15

- **Ended the server before (0.0.13 and 0.0.14):** a lambda beside a window function in one SELECT, such as `transform(h, x -> x + 1), row_number() OVER (…)`, also in the schema alone. The names of a lambda were taken for columns of the table.
- When the engine ends under `ferrorod run`, the program gets an error at once, with the exit code. PySpark asked a server that was gone for ten minutes, once for each test.
- Bounds of a frame with a type, `RANGE BETWEEN 1Y PRECEDING AND 1L FOLLOWING`, and frames near the largest TINYINT and SMALLINT, which gave rows where Spark has an error.
- Rows after a window function over a join, a GROUP BY or a DISTINCT are in the order of the window, as Spark leaves them.
- A step after a long chain of DataFrames costs less: 414 to 286 µs for `withColumn` after 30 others. Only what is new in the plan is read, and the number of the DataFrame before it stands for the rest.
- **Wrong before:** `struct(s.*)` of a struct column gave an empty struct.
- Tables named with their database in a column: `SELECT hs.o.id FROM hs.o`, `hs.o.*`, `spark_catalog.hs.o.id`, `global_temp.v.c`, also in MERGE, UPDATE and DELETE, and two tables of one name in different databases.
- Names that Spark takes in more places: `(0 AS sum, 0 AS n)` as the start of `aggregate`, `VALUES (1 AS x)`, `(a JOIN b) AS t(c, …)`, `OVER (w)`, `GROUP BY` an expression that uses the names of items, `grouping__id`.
- `WITH … INSERT INTO`, `CREATE TEMP VIEW IDENTIFIER('v')`, `DECLARE v = …`.
- `date'today'`, `timestamp'tomorrow Zulu'`, `epoch`, `now` and `yesterday`; `timediff`; `extract('year', d)`.
- Casts between numbers and every type of INTERVAL, and between types of INTERVAL.
- Aggregates inside window functions without GROUP BY, `sum(count(x)) OVER ()`, and `count(*) OVER` in a grouped query. `percentile` with FILTER.
- `t.*` of the row around a LATERAL query.
- A correlated query sees only the row directly around it, as in Spark. A column from two levels out is UNRESOLVED_COLUMN.
- `nanvl` works out its second argument only when it needs it.
- `CREATE TEMP VIEW v (a INT) USING csv OPTIONS (path '…', header 'true')` for csv, json, parquet and text, also GLOBAL and without a path.
- **Ended the server before:** times, dates and intervals at the edge of what they can hold, such as `DATE'9999-12-31' + INTERVAL '106751991' DAY`, `timestampadd` with a huge number, or `sequence` over all BIGINT. Now they give
  Spark's error or its answer. `tests/hostile.py` asks every operator and cast over 46 such values, with and without ANSI and in two other time zones.
- `STRING COLLATE UTF8_BINARY` is STRING. Other collations are refused by their name instead of a syntax error.

## 0.0.14

- Columns of a DataFrame that is joined with itself, or with one that is made from it: `d.join(b, d.k == b.k).select(d.v, b.n)`, `d['*']`, `drop(b.k)`. Which column is meant depends on how the program
  talks to Spark, and ferrorod follows both: under `ferrorod run` it is what a Spark with a JVM does, and over a connection it is what a Spark Connect server does. Where that Spark says that a column is
  ambiguous, so does ferrorod.
- A DataFrame after `localCheckpoint()` beside others. Its columns could have the numbers of other columns, and then a query was refused.
- Programs under `ferrorod run` that make many DataFrames take about half the time (42 to 20 ms for 20 steps over 40 columns, two views and two `collect`). PySpark wrote every step of a DataFrame out
  again for each question, noted for every column from which line it came, and looked for IPython at each call. ferrorod now keeps the message of a step, and works out no plan twice.
- A join inside a correlated query may use a column from around it in `ON`. This said that there was no such column.
- The names of correlated queries that use several columns, or one several times: `scalarsubquery(a, b)`.
- Every operator over every pair of 19 types gives what Spark gives, also its error, with and without ANSI: `1 + date`, `date - '2024-01-01'`, `'2024-01-01' + interval '1' day`, `NULL - interval`,
  `timestamp - timestamp_ntz`, `pmod('5', 3)`. Of 4,028 such questions 3,997 are the same and none is wrong.
- VARIANT in tables and files of Parquet, also inside arrays, structs and maps. Spark reads what ferrorod writes and the other way round.

## 0.0.13

- `DESCRIBE DETAIL t` for tables of Delta. The `id` is another one once the table is made again. What only files could tell is NULL: the place, the number of files, bytes and the versions of the protocol.
- **Wrong before:** `overwriteSchema` lost the properties and the comment of a table, and kept its partitions. In Delta it is the other way round.
- **Wrong before:** the order inside a `collect_set` of more than eleven values, after groups, windows, `repartition` or beside a `count(DISTINCT …)`. Spark's order tells how the rows were spread over partitions, and ferrorod now follows each row through filters, joins, groups, UNION, `explode` and saved tables. In 1,614 programs with one, two and four cores it is the same as in Spark; 116 of them are refused, and none is wrong.
- A large `collect_set` after a JOIN, over a saved table and as the first question of a session, which were refused.
- `max_by` and `min_by` where several rows are the best: the last of them, as in Spark. Where the order of the rows is open, only those who read the value get an error, so `HAVING count(*) = 1` can drop such groups.
- `df.isEmpty()`, `df.limit(n).count()` and the like after a join, a group, DISTINCT or UNION. LIMIT without an order is refused only for columns that somebody reads and that differ between the rows.
- Each DataFrame made from another one is about three times faster (2.4 to 0.7 ms with 40 to 50 columns). PySpark was asked for the types twice for each, and each time the
  whole chain was worked out again. Now it is once, and only the new step.
- Views on views and MERGE take about half the time (47 to 24 ms for eight views of 40 columns and two MERGE). The text of a view was read four times and now is once, and planning a query no longer
  copies its columns for every item.
- A query that uses a column from around it and has no alias is named after that column, `scalarsubquery(a)`, as in Spark. With several such columns it is refused.
- **Wrong before:** `|> SET y = (…)` with a query that uses columns from around it gave one more column.
- **Wrong before:** `spark.sql.optimizer.decorrelate…` and the `Legacy` settings of the optimizer, with which Spark gives other answers, were taken and did nothing. Now such queries are refused.
- `*` beside a query that uses columns from around it.
- A query as the argument of a Python function: `my_udf((SELECT max(x) FROM t))`, also one that uses columns from around it.

## 0.0.12

- **Wrong before, in 0.0.10 and 0.0.11:** a cell that failed, such as one with `raise_error` or a text that is no number, was taken for NULL when it was the key of a join or stood beside `explode`. Now it is the error, as in Spark. What the rows have to meet anyway is asked first, so a cell in a row that `WHERE` or `ON` leaves out still does no harm.
- **Wrong before:** two DECIMAL that need more than 38 digits between them were compared as they are. Spark first makes them one type, which can round: `CAST(3 AS DECIMAL(38,0)) = CAST(2.6 AS DECIMAL(38,2))` is true.
- **Wrong before:** the last digit of `sum`, `avg`, `stddev`, `corr` and the like over DOUBLE. Spark adds up each partition and then the partitions, and so does ferrorod. After a join, and beside `count(DISTINCT …)`, the last digit can still differ.
- Columns that nobody asks for are not worked out. A question over a view with a costly column that it does not read went from 327 ms to 14.
- A question that needs the time, the time zone or the number of cores is no longer worked out twice.
- `DESCRIBE HISTORY t` and `DESCRIBE HISTORY t LIMIT n` for tables of Delta: versions, times, commands, their parameters and how many rows they touched. Tables have no files here, so what counts files or bytes is left out, and so are the conditions of a command. After an overwrite that leaves no rows, no numbers are given.
- `CLUSTER BY` in `CREATE TABLE`, with what `DESCRIBE`, `SHOW CREATE TABLE` and `SHOW TBLPROPERTIES` say about it.
- Queries in the condition of `df.join(…)`.
- `spark.sql.ansi.enabled = false`: what cannot be read is NULL, whole numbers go round instead of failing, a division by zero is NULL, and STRING meets other types by the old rules. Tables still take values by the rules of ANSI, as in Spark. What differs in this mode and is not done yet is refused, such as FLOAT beside whole numbers and casts of intervals and maps.

## 0.0.11

- **Wrong before:** an empty text in a column that a table is partitioned by stayed an empty text. In Spark it is NULL when it comes back.
- Tables at a place of their own: `CREATE TABLE … LOCATION '…'`, `CREATE EXTERNAL TABLE`, `OPTIONS (path '…')`, `CREATE TABLE … LIKE … LOCATION` and `df.write.option("path", …).saveAsTable`. The rows are files there, so whatever else reads or writes these files sees the same. `DROP TABLE` leaves them.
- `INSERT INTO … PARTITION (p = 3)` and `MSCK REPAIR TABLE`.
- Columns of Parquet read as a wider type, such as INT as BIGINT. A type that Spark does not read is its error, once somebody reads the column.
- STRING beside another type, in CASE, IF, COALESCE, IN, arrays, maps, UNION, EXCEPT, INTERSECT, `sequence` and joins with USING: it is read as BIGINT, DOUBLE, BOOLEAN, DATE and so on, as Spark does. Where Spark does not, such as in `greatest`, `stack`, VALUES and `array_position`, it is the error of Spark.
- EXCEPT and INTERSECT over columns of different types.

## 0.0.10

- **Wrong before:** a column that fails, and that nobody reads, made the whole question fail. Spark works out a cell when it is read. So does ferrorod now: `SELECT k FROM t` answers although another column of `t` has a text that is no number, and so do `drop`, `filter`, `limit`, joins, groups and windows that do not need the bad cell. Rows that a program gives with `createDataFrame` over Spark Connect are still worked out at once, as Spark does.
- `collect_set` and DISTINCT over DECIMAL with more than 18 digits, also within structs and arrays with BOOLEAN, in the order of Spark.
- TIMESTAMP in a VARIANT: `to_variant_object`, `CAST(… AS VARIANT)`, `variant_get`, `schema_of_variant` and `to_json`, in the zone of the session.
- Names for the arguments of Python functions, in SQL as `f(v, c => true)` and in Python as `f(v, c=True)`.
- **Wrong before:** the names of arguments took any case. Spark wants them as they were declared.
- The errors of Spark for functions of SQL in LATERAL VIEW, in VALUES and with OVER.

## 0.0.9

- A long session stays fast. A question takes along only the functions that it calls, and no longer searches its text once for every view. With 300 functions and 300 views left behind, the same questions cost the server 1.6 ms instead of 9.3.
- **Wrong before:** `spark.catalog` gave no description for tables, views and columns that have a comment, and `SHOW CREATE TABLE` left comments out and called every table parquet.
- Comments and properties of tables and views: `COMMENT` and `TBLPROPERTIES` in `CREATE TABLE`, `COMMENT ON TABLE`, `ALTER TABLE … SET` and `UNSET TBLPROPERTIES`, `SHOW TBLPROPERTIES`, `ALTER COLUMN … COMMENT`.
- `CREATE TABLE … LIKE`, `DESCRIBE` of one column, `DESCRIBE EXTENDED` of a temporary view, `SHOW CREATE TABLE` of a view, `SHOW COLUMNS … FROM`, `SHOW CATALOGS`, `ALTER VIEW … AS` of a temporary view.
- `ANALYZE TABLE` and `REFRESH TABLE`, which change nothing here.

## 0.0.8

- Functions of SQL that stay: `CREATE FUNCTION`, `DROP FUNCTION`, with a schema in the name, defaults and arguments by name.
- Variables of a session: `DECLARE`, `SET VARIABLE`, `DROP TEMPORARY VARIABLE`.
- `EXECUTE IMMEDIATE`, with `INTO` and `USING`.
- `IDENTIFIER(…)` for the name of a table that is made, filled or dropped.
- A function of SQL in the condition of a join. In ORDER BY, in a generator and in a lambda it is an error, as in Spark.
- A view whose function calls another function finds that one too, and sees when it changes.
- **Wrong before:** a DECIMAL without digits behind the point, such as 100, made the whole VARIANT around it NULL, and so did NaN. What ferrorod cannot read back from a VARIANT is an error now and never NULL.
- **Wrong before:** `parse_json` took `Infinity`, and long numbers that end with a point.
- `\Q…\E` in regular expressions.
- The keys that `USING` and `NATURAL` hide: `o.k` and `o.*` behind `a LEFT JOIN o USING (k)`.
- A Python function may take what a lambda gives. Only inside of a lambda it is an error.
- `explode` and `inline` of an aggregate, also with GROUP BY, and aggregates inside of a lambda.
- `ALTER TABLE … RENAME TO`, and new names for temporary views.
- VARIANT columns in `createDataFrame`, and a VARIANT beside a STRING in `coalesce`, `CASE`, `array` and UNION.
- ORDER BY a number or a name when one column is chosen twice.
- `delta.enableTypeWidening` is accepted. A new type for a column is not there yet.

## 0.0.7

- What Spark notes about a column (`metadata`) goes with it through queries, tables, views, Delta and `createDataFrame`: comments, time windows, and the mark of a name that was made up. Before, SQL lost it, so that `df.schema == expected` could differ from Spark.
- `delta.columnMapping.mode = name`, with `ALTER TABLE … RENAME COLUMN` and `DROP COLUMN`, and columns of any name.
- `spark.sql.sources.default = delta`.
- Casts to and from types that hold a VARIANT inside, such as `ARRAY<STRUCT<a: VARIANT>>`.
- `COMMENT` on columns of tables that are not Delta. `DESCRIBE` of a table with partitions.
- `collect_set` of structs, arrays and binaries, in the order of Spark.
- `createDataFrame` with data that needs another type, such as an array of NumPy with a schema.
- `CREATE VIEW` over an expression without a name is an error, as in Spark.
- `GROUP BY all` where a column is called `all`. `typeof` of a struct.

## 0.0.6

The versions 0.0.3 to 0.0.5 have a tag and no files: what they changed is in this one.

- Views in a database: `CREATE VIEW`, `CREATE GLOBAL TEMPORARY VIEW`, `ALTER VIEW`, `SHOW VIEWS`. `DESCRIBE QUERY`.
- `localCheckpoint()`, `sql("… {df}", df=df)` and subqueries of DataFrames with more than 48 steps, which PySpark could not send.
- Names of zones in a text that becomes a time: `CAST('2026-01-02 00:00:00 Asia/Tokyo' AS TIMESTAMP)`.
- On a Mac a second session of a program could fail to start its server.
- The name of a zone counts with its capitals, also on a Mac.

## 0.0.4

- A server that ran under a long suite got slower and bigger all the time: `ferrorod run` kept every view that a test had replaced, with its rows, and copied them for each question. 300 rounds of views on views went from 14 to 98 ms a round and now stay at 9. All versions before this one have it.
- Writing a table no longer works out again the views that have nothing to do with it, and no longer refuses to read views on views that were read before.
- `tests/long.py` checks both.
- A program that stops a session and makes another one could hang, or fail with `cannot schedule new futures after shutdown`: PySpark closes the threads of all sessions when it collects an old one. With `ferrorod run` it no longer does.
- Functions in SQL: `CREATE TEMPORARY FUNCTION f(x INT, y INT DEFAULT 5) RETURNS INT RETURN x * y`.
- Queries in the condition of a join, in `GROUP BY` and in `ORDER BY`.

## 0.0.3

Spark's own SQL tests, 14,000 queries from its source, now run against ferrorod too. They found answers that were wrong without a word:

- `EXISTS`, `IN` and scalar subqueries that use a column of a join gave no rows, unless the query also read that column elsewhere.
- Subqueries that use the row around them lost their `UNION`, `EXCEPT`, `INTERSECT`, `ORDER BY`, `LIMIT` and `OFFSET` when there were eight rows or more around them.
- Outside of UTC, times in JSON, in CSV and inside of lists, maps and structs were read and written as UTC, and so was a DATE in a `UNION` with a TIMESTAMP. Files with times can be read in every time zone now.
- `GROUPING SETS` with a key in several sets or by number, and with no rows; `count(DISTINCT *)`.
- An item of the wrong type in JSON makes the whole list NULL, as in Spark. JSON writes milliseconds.
- `var_pop` and the like of an infinity, `power(1, NaN)`, `try_to_binary` of a bad base64, `uniform` of NULL.

- `.`, `^` and `$` in a regular expression know every end of a line that Java knows, such as `\r`. `(?s)` and `(?m)` work.

Suites with many views were slower in 0.0.2 than in 0.0.1: a new table read every view above it again at once. Now a view is read again when somebody asks for it. A new table below twenty views takes 9 ms and not 80 ms. The first reading of a view after a change still takes longer than in 0.0.1, which did not look at what had changed.

A mistake in a branch that is not taken beside an aggregate, as in `coalesce(max(k), raise_error('none'))`, no longer fails the query.

New:

- The pipes of Spark 4, `FROM t |> WHERE … |> AGGREGATE … GROUP BY …`.
- Tables `USING csv` and `USING json`.
- Date patterns with offsets (`XXX`, `Z`), quoted text, names of months and days, AM and PM, fractions, and fields of any width such as `yyyy/M/d`.
- Parameters in `INSERT`, `CREATE TABLE … AS` and other commands; `explode(m) AS (key, value)` in `selectExpr`.

Nothing that a query says may end the server. A new check calls every function of Spark with every number of arguments and with values at the edges, 88,000 calls; 651 of them ended the server before, among them `SELECT x + 1 FROM (SELECT rand() x)`.

## 0.0.2

Found by running a large suite of PySpark tests that was not written for ferrorod, and by asking every example of Spark's manual.

- Plans of hundreds of levels, such as two hundred `withColumn` or `union`, no longer end the server.
- A mistake in the rows shows when they are read, as in Spark. Before, `createOrReplaceTempView` and `spark.sql()` already failed, for example with `MALFORMED_RECORD_IN_PARSING`.
- Rows are worked out when somebody reads them. Making a DataFrame or a view only finds out its columns, as in Spark; before, every step worked out all of its rows again. A view that nobody reads costs nothing.
- A view made by a command in SQL is read again when a view, table or function that it names has changed, and one that would read itself fails with `RECURSIVE_VIEW`. Before, it kept the old rows, which was wrong.
- `transform`, `filter`, `exists` and `forall` work on whole columns, and what is the same for every row is worked out once. `array_max(filter(array(…), …))` of 40,000 rows takes 8 ms and not 265 ms.
- `sequence` takes whole numbers of different types.
- Functions inside functions take no longer than they should. The time doubled with every level of `nvl`, `if` or `try_add`: 16 levels of `try_add` took 51 s.
- Joins on `<=>` or on expressions such as `lower(a.t) = lower(b.t)` look rows up instead of comparing every pair: 1.3 ms and not 3.9 s for 8,000 rows on each side. Other conditions no longer keep every pair in memory. Queries that are asked for every row, and `IN` with a long list, are faster too.
- `IN (SELECT …)` is never NULL, as in Spark. `NULL NOT IN` a query without rows is true; before, the row was lost.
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
