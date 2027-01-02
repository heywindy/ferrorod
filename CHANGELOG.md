# Changes

## Unreleased

- Faster: many outer joins with a WHERE on what they give together. Each join made all joins below it once more, only to learn their columns, so 16 joins ran 136 times instead of 16. They now take what the same
  joins take without the WHERE and about as much again.
- **Fixed:** `element_at(array(1, 2), i)` and `array(1, 2)[i]` with an `i` that is NULL ended in `[INTERNAL_ERROR] Arrow: Error.NullabilityViolation`. They give NULL now. Spark says that such a column is never NULL and reads there what happens to stand in memory,
  such as the value of another row. The schema stays that of Spark, and the report of `FERROROD_TIES` tells the difference.
- **Fixed:** `grouping()` and `grouping_id()` in a query without GROUPING SETS, CUBE or ROLLUP are refused with the error of Spark, also of a column that is NULL.
- New test: every function is asked with arguments that are NULL.
- The check says why a part of it failed, whichever part it is.

## 0.0.18

In short: a suite that makes many DataFrames and views runs faster and keeps less. One of 5,800 tests, which another computer ran with the version before this work and with this one, gives the same result test by test, and its three slowest files took 22 % and 27 % less time, and 9 % more. Many answers that were wrong without an error are right now, or are refused; each is named below. `FERROROD_TIES` tells which answers the SQL leaves open, and `assertDataFrameEqual` says more when it fails.

- **Fixed, on Linux:** Ctrl-C in `ferrorod run` could end the engine or `ferrorod run` itself, by chance, before the program had closed its session: `ferrorod was ended from outside by signal 2`. Every thread leaves the signal to the program now.
- **New check:** `tests/grows.py` asks 13 kinds of questions with 40 parts and with 160, and fails when the time grows more than eightfold. A step that went through all names again for each name made a join with 40 conditions over both sides take 40 ms more in a build before this release.
- **New:** a program that asks PySpark for Spark Connect, with `.config("spark.api.mode", "connect")` or `SPARK_API_MODE=connect`, gets the meaning that names have there: a DataFrame reads the view that has the name when its rows are asked for. With a master alone it still reads the one of the time when it was made, as classic Spark does. Running a suite both ways shows the tests whose answer depends on it.
- **Less memory, and faster with many tests:** PySpark kept every DataFrame for good that `groupBy("a.b")`, `df["a.b"]`, `isEmpty()`, `isLocal()` or `inputFiles()` was called on, and with it the steps and the old views that it read. Now they go with the DataFrame.
- **Fixed:** `isEmpty()` gave its first answer again after rows came into a Delta table. It asks each time, as with a JVM.
- **Faster, and less memory:** a session of many tests that take the same names again. A view made with a query in the text of an expression, such as `filter("EXISTS (SELECT 1 FROM b)")`, was taken to read every view whose name stands in that text, its own old one too, so no old view was ever let go and each question read all of them. The same happened to every view with `from`, `select` or `table` in the name of a column, a comment or a row, such as `valid_from`. After 300 rounds the schema of such a view takes 0.13 ms and not 1.1.
- **Other rows than classic Spark before, without an error:** a DataFrame with a query in the text of an expression, or beside another DataFrame in `spark.sql("... {d}", d=df)`, after a view that it reads was replaced or dropped. It gave the rows of the new view, or an error; classic Spark gives those of the time when the DataFrame was made.
- **Faster:** a session that keeps many rows with `cache()`. Each question carried the queries of all of them from step to step; now they are one note of numbers, and a question beside 120 kept queries takes 0.25 ms and not 1.3.
- **Fixed:** `SELECT * EXCEPT (..)` over a query of WITH took the names after EXCEPT for a part of the name of the table, so the query below left out columns that were read: NULL, or `NullabilityViolation`.
- **Fixed:** a text that has a kept query inside gave the kept rows also after a view in it was replaced.
- **Faster:** a program that builds the same steps over the same columns again, as the tests of a suite do, asks the engine for their columns once. Each new DataFrame of an expression, an aggregate or a join on a condition then costs 50 µs and not 170. `spark.sql` of a query is one question and not two, and `createDataFrame` asks for its settings once. Mistakes still show at their own line. `FERROROD_COLUMNS=ask` and `check` count for this as well.
- **Faster:** questions over the rows of `createDataFrame`. These rows are read once for all questions, and each takes the columns that it reads; before, each question read and searched all of them again. Five joins and five groups over six DataFrames of 5,000 rows take 8 ms instead of 71, and a count of 20,000 rows 0.3 ms instead of 10.
- **Faster:** queries of many levels. What a step has to know of those below it is said once, and no step copies all of it, so the time no longer grows with the cube of the depth: 40 windows in a chain of WITH over ten rows take 24 ms instead of 470, 40 nested queries 4 instead of 15, and 40 joins 7 instead of 15. A view over a DataFrame of 120 steps is made in 5 ms instead of 13.
- **Faster:** maps and lists. `explode` copied the whole map or list beside each of its items, also when nothing above reads it: `sum` over the 192,000 items of 16,000 maps takes 54 ms and not 218. `m['key']` looks at the map without a copy and takes 20 ms and not 47, and a lambda such as that of `map_filter` copies the row around it once and not for each item, 166 ms and not 238.
- **New:** `FERROROD_TIES_LUCK=1` tells of each answer that the SQL does not fix, also where ferrorod gives the one of Spark: other rows, another order, other last digits, or an error for a row that may be sent away before. Each line has the step that opened it, what would close it and one cell that another order changes, and each kind can be left out. Rows that are equal for the step and the same in all that is read later are not told. See [docs/ties.md](docs/ties.md).
- **New:** under `ferrorod run` a failed `assertDataFrameEqual` says why: which row has no partner, the nearest one and the cells that differ, or that the tables are equal within the tolerance and Spark only paired the rows as text, and how to write the test so that it passes in both. It fails where it fails in Spark; `FERROROD_MATCH_ROWS=1` lets equal tables pass and tells where. See [docs/support.md](docs/support.md#when-assertdataframeequal-fails).
- **Told without need before:** `FERROROD_TIES` told of the order of all rows where the rows that are equal in `ORDER BY` are the same.
- **Missed before:** the error of a row that meets no other, where ON or WHERE asks something of one side of a join alone that fails for it, such as `a JOIN b ON a.k = b.k AND 10 / a.v > 2` with a zero in a row of `a` without a match. Spark asks that before the sides meet, unless it sees that the other side is empty or leaves the join out, and so does ferrorod now, for every kind of join, also where the condition has a lambda, in a view or a query of WITH for each reader by itself, and for what a correlated `EXISTS`, `IN` or a single value asks of the row around it. Where Spark does not come to the row, because the other side is empty or a later condition goes below, there is no error; where nobody knows it, `FERROROD_TIES` tells it.
- **A TIMESTAMP_NTZ that went through the time zone of the session before, without an error:** `hour`, `minute`, `second` and `extract` of an hour that the clocks of the zone skip, `unix_timestamp`, `to_csv`, one taken from a TIMESTAMP, beside a STRING in `coalesce`, `CASE`, a list or a UNION, and a list of them cast to a list of TIMESTAMP. `timestampadd` of one gives a TIMESTAMP_NTZ and no TIMESTAMP. `months_between` counts the time since midnight without the hour that is skipped.
- A query with much text and few rows is answered four to six times sooner. 60 `CASE` of 10 arms each, 31,000 characters over one row, took 39 ms from `spark.sql` to the rows and now take 9, and 68 and now 12 with a `sum` around each and a GROUP BY. The columns and the rows were worked out from the text three times, each step copied all expressions, and each aggregate was bound about six times. An item that has the name of a column no longer copies all items before it: 400 of them took 1.3 s and now take 0.08 s.
- **Another answer for large tables in files before:** a join with `-0.0` beside `0.0`, a division by zero that Spark meets on one side of a join inside another join, and `collect_list` over a join of tables in several files. What is refused or fails for a small table is so for a large one too.
- **Other rows than Spark before, without an error:** `-0.0` beside `0.0` where one condition asks for the number and another one tells them apart, and where a file of Parquet has only one of both. These are refused now if it makes a difference. `atan2` takes `-0.0` for `0.0`, as Spark does.
- **Another order than in Spark before:** rows after a join of tables that came with the question (`VALUES`, `createDataFrame` without a JVM) of which WHERE or ON took some away, and `DISTINCT` over such a LEFT JOIN that Spark leaves out. Spark drops the rows while it plans, also those without a key, and weighs and deals out only the others.
- **Not told before:** the order of groups over other groups or windows with a condition on what these give, as in `SELECT DISTINCT c FROM (SELECT k, count(*) c FROM t GROUP BY k HAVING c > 1)`. It was taken for known when one task had read all.
- **An error that Spark does not have, before:** several lists in WHERE, as in `a.k IN (SELECT ..) AND a.g IN (SELECT ..) AND 10 / a.v > 1`, of which one has no rows; and a group that fails, such as `sum(CAST(x AS INT))`, when WHERE asks the other side of the join for another key.
- **Other rows than Spark before, without an error:** `first`, `last`, lists, LIMIT and plain rows after a join. Which side Spark sends to the other is told now by the sizes that it takes them for, also of tables in files and of groups, and where that leaves two ways open the query is named (`FERROROD_TIES`) and not answered as if it were known. Most joins of small tables are known.
- **Other rows than Spark before, without an error:** joins with `hint("merge")`, `hint("shuffle_hash")` and with `broadcast()` around rows of `VALUES`, and `spark.sql.autoBroadcastJoinThreshold`, which was not looked at.
- **Other rows than Spark before, without an error:** `first`, `last` and the order of `DISTINCT` and `dropDuplicates` over a LEFT or RIGHT JOIN of whose other side nobody reads anything: Spark leaves such a join out where no aggregate counts rows, and the rows stand as they stood.
- **Other values than Spark before, without an error:** `spark_partition_id()` after a join of two sides that Spark sends by their key and of which one then turns out to be small.
- **Refused now:** `first`, `last` and lists over a table of several files after a join or a window without an order, where the rows differ. They gave another row than Spark without an error.
- `first`, `last`, lists and windows above a window with an `ORDER BY` are answered also when the rows below come from several files or a join: the window settles the order inside of its groups. Only rows that are equal for that window, and that lay apart before it, stay open.
- **Other rows than Spark before, without an error:** a view with two windows, of which a question reads only the upper one. Spark leaves the lower one out, and the upper one then counts equal rows in another order. It did not when the view had been read as a whole before.
- **Failed in between:** `No DataFrame with id … is found`, for a view over windows above a checkpoint, a cache or `createDataFrame`, when a question read only some of its columns. All that its plan reads is there again, by one way for every reason to work a view out again, and a checkpoint or a cache is an end: nothing below it is left out.
- **Refused in between:** `an empty relation`, for a query of `WITH`, or a DataFrame that a text names as `{d}`, with a window under a window of which a reader takes only the upper one. Each reader gets it without what he does not read, as Spark puts it in place, also in a view and in another `WITH`. Errors about such plans say which part is meant.
- **Other values than Spark before, without an error:** `first` and `last` in a DataFrame made by a text that names another one, as `spark.sql("… {d}", d=d)`, when the next step does not read a window below. What it reads was not handed on to the text, and Spark leaves that window out.
- **Other values than Spark before, without an error:** `first`, `last`, lists and plain values over a window below that nobody reads, where the statement has a query in an expression (`EXISTS`, `IN`, `NOT IN`, a scalar one, also `.exists()` and `.scalar()`), or where only one of two windows is read. What is read, and by whom, goes down through every step and every query inside now: `drop`, `toDF`, `replace`, `repartition`, `sample`, `dropna`, `unionByName`, `unpivot`, `describe`, NATURAL and ON, LATERAL, and a DataFrame that is there twice, for each place by itself.
- **Other values than Spark before, without an error:** the same over a view, a query of `WITH` or a DataFrame in a text with `JOIN … USING`, NATURAL, LATERAL, `explode`, UNION ALL, LIMIT or UNPIVOT above the windows. It forgot which windows were below.
- **Other values than Spark before, without an error:** the same through `DISTINCT`, `GROUP BY` without an aggregate that is read, `dropDuplicates()`, `a UNION a` and `a EXCEPT (a WHERE …)` over groups. No two of these rows are equal, so Spark leaves the step out, and then the window that only it read. Where it is not known whether Spark sees that, `FERROROD_TIES` tells it.
- **No rows, or too few, without an error:** `SELECT a FROM (SELECT v.*, … FROM v JOIN w ON … AND v.x > …)` over a view with windows, where nobody reads `x` but the join itself.
- **Other values than Spark before, without an error:** a view with windows that is joined with itself, or with a table that has a column of the same name. What is read of `r.x` counted for `l.x` too, so a window stayed that Spark leaves out. The same with `alias()` and with columns of a DataFrame.
- **Other values than Spark before, without an error:** `max_by` and `min_by` of equal keys through a view or a query of `WITH` over windows that nobody reads.
- `FERROROD_TIES` tells `sum(DISTINCT x)`, `avg` and deviations of DOUBLE, whose last digits hang on the order in which Spark takes the values.
- **Other values than Spark before, without an error:** the rows of a query of `WITH` that draws something, as `rand()`, `uuid()`, `shuffle()` or a function of the program with `asNondeterministic()`, in itself or in a view that it reads, and that is read more than once. Spark makes them once and deals them out to all partitions of a shuffle, so `first`, `collect_list`, `LIMIT` and `row_number()` with equal keys above it see another order. They are refused now, but for one partition (`spark.sql.shuffle.partitions = 1`), where nothing moves.
- **Another order of rows and groups than Spark before, without an error:** an outer join whose rows without a match are all sent away later, by a WHERE, by the next join or by USING, is an inner join for Spark, or keeps the rows of one side only. So is `RIGHT JOIN` below `RIGHT JOIN`, and `FULL JOIN` with a condition on one side. Which side goes to the other is told for the join that Spark plans.
- **Another order of groups than Spark before, without an error:** `GROUP BY` and `DISTINCT` above a join by the same key. Spark does not send the rows again, and the groups come in the order of the parts that are there.
- The matches of a row come from the last to the first also above a join whose own order is only likely. `FERROROD_TIES` tells both.
- `FERROROD_TIES` tells the order of a join over the rows of another join that may be sent once more. So it is above a `FULL JOIN`, where Spark was seen to do both.
- An order that nobody knows is refused only where the value that is read hangs on it: of the values of a window only those that equal keys leave open, and not `false AND …`, a branch of CASE that is not taken, or a column that nobody reads, also through views.
- **Other values than Spark before:** `first`, `last` and lists above several windows that stand beside `*`, or that `withColumn` made one after another, of which nobody reads the last. Spark leaves that window out, and its order with it.
- **Other values than Spark before:** the same above `WHERE a <= (SELECT max(b) FROM u WHERE u.k = t.k)`. Spark joins the rows with the groups, and they stand as that join leaves them. `FERROROD_TIES` names it, as either side may be the first.
- **Other values than Spark before, without an error:** `first`, `last`, lists and the order of rows over `cache()`, `persist()` and `catalog.cacheTable`. Only the first who read them got the rows as they are kept. Now each does, by whatever name: the same DataFrame, equal steps, a view, its text in another one. Groups that are kept stand in the parts to which they were sent, as windows did. `dropTempView`, and a text that gets the DataFrame as `{name}`, end it as in Spark. A DataFrame that was collected before keeps the plan that it had then, also when the cache begins or ends afterwards.
- **Other values than Spark before, without an error:** `first`, `last` and lists over a view or a `WITH` with a `FULL JOIN`, when a condition above it sends the rows without a match away. Spark makes another join of it then, for this reader alone.
- **Other values than Spark before, without an error:** `first`, `last`, lists and windows above a cache whose rows had been sent by a window, and above groups or joins over windows of which nobody reads what they give.
- **Other rows than Spark before, without an error:** a view that had been read once, after `spark.sql.shuffle.partitions`, `spark.sql.autoBroadcastJoinThreshold` or a setting of adaptive execution was changed. It kept the order of rows of the old setting.
- **Other rows than Spark before:** `first` and `last` above `DISTINCT`, `GROUP BY` or `dropDuplicates()` of one file or of a handed-over table. Spark leaves such a step out where no aggregate above it counts rows and nobody reads what it made of several rows, so they see the rows as they stand in the table. It was told in the report of open orders.
- **Refused before:** `where n = 1` above `row_number()` over a table of several files, where only rows further down have equal keys; the numbers of a window beside its keys, when nobody reads which row has which; windows, `DISTINCT` and `dropDuplicates()` over columns whose value is open, where the others tell all rows apart.
- A refusal for rows in several files names the table, why there are several, as with more than one thread in `local[2]`, and the join that took them over.
- `df.write.mode("errorifexists")` and `mode("default")`, which failed. A mode that Spark does not know fails at once, as in a Spark with a JVM.
- **Failed before in a long process:** `can't start new thread`, after some hundred queries with several Python functions. Each of them left threads that waited for half a minute. Now one thread waits for all.
- **A view that is made again and again does not make the next question slower.** When its name was also that of a column, or stood in a string, a comment or a `WITH` of its own text, each new one kept the one before. A view keeps only what it reads.
- With `FERROROD_PATHS=large`, and for all tables that rest in files, each question looked at all files of the session. It looks at those that it has laid or let go.
- `spark.conf.get("ferrorod.session.holds")` also tells the threads, open files and helpers of the processes, and how many tables rest in files.
- **Failed before, though Spark answers:** `.outer()` in a program with a master, for `exists()`, `scalar()` and `lateralJoin()`. `FERROROD_TIES` names the order of such rows where Spark may join both sides by the key.
- `dropDuplicates(["nobody"])` in a program with a master fails at its line and with the error of Spark.
- A program that makes many DataFrames waits less: after `alias`, `limit`, `distinct`, `drop`, `withColumnRenamed`, `toDF`, and after `select`, `orderBy`, `join` and `unionByName` by plain names, the columns are worked out in Python, and the engine is not asked. `FERROROD_COLUMNS=ask` asks it for each DataFrame as before; `FERROROD_COLUMNS=check` asks it too, and stops at a difference.
- After 4,096 steps, or after any change of a table, all that was made from an older DataFrame was worked out from its beginning, each time again. Now the older one is known again after the first time.
- `FERROROD_TIES=-` names each place of a query where its answer shows an order of rows for which ferrorod has no rule, and so may be another one than in Spark; `FERROROD_TIES=<file>` writes the same as JSON, with the view, the column, the expression, the test and the line, and how many groups of rows it is. Rows that agree in all that is read are of the level `tie`. pytest says at its end how many there were. A test passes with the report where it passes without it: no function of yours is called for it, and nothing is written. [How to read it](docs/ties.md).
- `FERROROD_TIES_FAIL=1` refuses a query that reads such an order, `=rows` also one that only gives out its rows in it, `=bits` also sums of DOUBLE of which the last digits are open. `FERROROD_TIES_KNOWN=<file>` passes over the places that you looked at, each with its reason; what met no query any more is named.
- `FERROROD_SHUFFLE=<number>` takes another order at each of these places and nowhere else, the same one for the same number. A test that fails then depends on what Spark does not promise.
- `ferrorod run` no longer says now and then, on a busy computer, that a program ran without ferrorod or had no session although all was well.
- **Refused before:** LIMIT over up to 128 groups with a list or a set, of a table that was sorted and kept with `localCheckpoint()`. They come in the same order from files as from memory.
- **Refused before, though the answer is known:** `array_sort(l, (a, b) -> …)` of a list whose order is open, when the comparison tells all its items apart; and `max_by` of a DOUBLE with one best row beside many groups.
- **Another answer than Spark before, without an error:** rows of `createDataFrame` in a Spark with a JVM counted as evenly spread, or as one partition. Python hands them over in pieces, and so 24 rows with 10 cores lie as 2, 2, 2, 2, 4, 2, 2, 2, 2, 4. That shows in `spark_partition_id()`, `monotonically_increasing_id()`, `rand()`, and in the last digits of `sum`, `avg` and `stddev` of DOUBLE.
- **Other rows than Spark before, without an error:** with a JVM, the second `collect()` of one DataFrame after its table changed. Spark gives the rows that the table held the first time: of Delta that version, of any other table the rows without those added since. Where the files have gone it is refused, as Spark fails there.
- `LATERAL` and `LATERAL VIEW` beside other tables in a comma join no longer make every pair of those, and a query for each row does not copy its tables: 150,000 rows of a `LATERAL` join take 3 s and not 95 s.
- `df.write` makes a file for each partition, as Spark does, and not always one. CSV, JSON and text have the same number of files with the same names of partitions and the same sizes.
- **Other rows than Spark before, without an error:** `first`, `last`, `head`, `limit`, lists and plain rows of CSV, JSON and text that were written from several partitions. Spark reads the largest file first, and so does ferrorod now. Where files have one size, and for several files of Parquet, questions that show the order are refused.
- **Other rows than Spark before, without an error:** files at a path or of a table that changed after a DataFrame was made. It keeps the names that it found: what was added later is not read, and a file that is gone is `FAILED_READ_FILE.FILE_NOT_EXIST`. A Spark Connect client has the files listed for every question, until the types of a DataFrame are asked for. A table that is not Delta keeps its list until `REFRESH TABLE` or a write. What Spark does by chance or by its cache is refused.
- `inputFiles()` of ``SELECT … FROM parquet.`path` ``, which failed.
- A list that a window collects from a table of several files is refused only where its order is read: `sort_array`, `size`, `exists` and the like answer.
- **Refused before:** LIMIT, `head`, large sets and what depends on partitions over files that are read, where sizes say which file comes first.
- **Other values than Spark before, without an error:** a window over a window. Spark works out the one with fewer keys first where it can, and the other one then sorts again. So `collect_list(v) OVER (PARTITION BY k)` over a query with `sum(v) OVER (PARTITION BY k, s ORDER BY d)` has the rows as they came. Lists, `first` and `row_number()` with equal keys showed it.
- **Other values than Spark before, without an error:** lists and `first` over an inner join of two sides that Spark both takes for large, such as a DataFrame and `SELECT DISTINCT k` of it: the side that is ready first is sent to the other one. Where both are ready at the same time the order changes in Spark itself from run to run.
- A refusal because of an open order names the column, the window or aggregate, and the rule by which the order is open.
- **Slower with every time zone that a session met:** each question built the rules of all of them again, also one that asks for no time. A session that had met every zone took up to 80 times as long for a small question. They are built once now. Setting many settings took time by the square of their number, and no longer does.
- **One setting does not stop a session any more.** A setting of Spark that ferrorod does not follow, such as `spark.sql.files.maxPartitionBytes`, `spark.sql.legacy.timeParserPolicy` or `spark.sql.sources.partitionOverwriteMode`, was refused for every question after it. Now it is refused where somebody reads what it decides, with its name, and every other question is answered. [Which one is refused where](docs/support.md#settings-of-spark). Real Spark was asked 573 questions with 293 settings each (`tests/settings.py`).
- `spark.databricks.delta.properties.defaults.*`: new tables of Delta get the property.
- **Refused now:** a name in `${…}` in SQL, where Spark puts the value of a setting, also inside of a string. It was taken as a text. What Spark leaves as it is, such as `${a b}` and `${other:name}`, is a text as before.
- **Wrong before, without an error:** `INSERT OVERWRITE t PARTITION (k = 'a')` for a table of Delta took away the other partitions too. Now only the rows of that partition go, for every form: several partition columns, some of them without a value, a list of columns, `BY NAME`. `INSERT INTO t PARTITION` takes several partition columns too. A value there is read as a text, so that `PARTITION (n = 1.0)` fails for an INT, and only a constant is allowed, as in Spark.
- **Wrong before, without an error:** `INSERT INTO t PARTITION (k = 'a')` for a table of Delta whose partition column is not its last one. The values went into each other's columns.
- **Refused before, though Spark answers:** a temporary view of files, once anything was written to any other folder. Also when it was written to the place of its files: the view keeps those that it found.
- **Failed before, though Spark answers:** reading a folder through a link to it, and links to files in a folder.
- The plan as text after `localCheckpoint()`, which was refused: one leaf, `LogicalRDD [k#1, v#2], false`, without the steps before it.
- **Answered before, though Spark fails:** `div` and `pmod` with NULL on the left and an error on the right. A division works out its divisor first.
- **Failed before, though Spark answers:** an error in an operand that Spark never works out, as in `NULL + raise_error("x")`, `raise_error("x") / NULL`, `NULL BETWEEN a / 0 AND 1`, or in an argument of `elt` that is not the one chosen. Which operands an operation asks for, and in which order, is one table now. With two errors it is the one of Spark that comes.
- **Other rows than Spark before:** LIMIT where it leaves open which rows it takes. With equal rows at the border, as in `ORDER BY country LIMIT 10`, and for `GROUP BY` and `DISTINCT` with LIMIT and no order, ferrorod now takes the rows that Spark takes and gives them in its order, or refuses. This holds for rows of `createDataFrame`, `range` and `VALUES`, for filters and groups over them, and with any `spark.sql.shuffle.partitions`.
- **Another order than Spark before:** sorted rows with equal numbers when a NULL is among the keys, and with that `row_number()`; rows that are sorted twice, since Spark leaves out the first sort; and `collect_list`, `first` and `last` with 128 groups or more.
- **Other names than Spark before, without an error:** the fields of `struct(g, max(x))` beside a `GROUP BY` or a window, which were numbers and not `g` and `col2`, also in `to_json` and under `AS`.
- The plan as text, `queryExecution().analyzed()` and `.optimizedPlan()`, of queries with several stars, with `s.*` and with items that make several columns, which were refused. A column keeps its number through views, subqueries and the steps after `spark.sql(…)`, as in Spark; before it had a new one there.
- **Other rows than Spark before, without an error:** `row_number()`, `lag`, `first_value` and lists of windows where rows have equal keys, after a join, a `GROUP BY` or another window, with a NULL among the keys, and in `WHERE n <= 10`; top N over groups of a large table; `first` and `last` beside an aggregate of text with a NULL as key; and the order of several matches in a join. What one task of Spark reads is worked out from the size of the rows and the settings `spark.sql.adaptive.*` and `spark.sql.shuffle.partitions`, no longer from a number of groups. Where nobody can know which rows a `LIMIT` takes, it is refused, and the message says how to make it sure.
- **Another order than Spark before, without an error:** rows over a view or a subquery with an aggregate of text or of an array, or with a window, that nobody reads in the end: Spark leaves these out, and the rows stand as they did without them. Lists, `first`, `last` and `row_number()` with equal keys showed it. The same for a join where a column is read by the name of its table (`a.x`), a `FULL JOIN` by `=`, and a `LIMIT` with equal rows over a join.
- **Failed before, though Spark answers:** `WHERE id IN (SELECT …) AND <a condition that fails>`, and the same with `EXISTS`, when the query inside gives no rows: Spark sees that first, and works out no row.
- **Failed before, though Spark answers:** LIMIT without an order that stops before a group whose DECIMAL sum has no room is refused now, and does not fail with an overflow.
- A `MERGE`, `UPDATE` or `DELETE` that is long for `spark.sql.analyzer.maxIterations` gives a warning in the output of the server: its rounds are not counted.
- **Wrong before, without an error, in tables of more than 100,000 rows since 0.0.1:** `monotonically_increasing_id()`, `spark_partition_id()` and the last digits of sums, averages and `stddev` of DOUBLE, after a filter on `range(n)` or a join with a small table. The rows counted as one partition. Now they are where Spark has them, at any size.
- **Wrong before, without an error:** a `raise_error`, or another error, in a row that the program does not get to see. It was lost where Spark has worked the row out all the same: in `WHERE id IN (SELECT …) AND <a condition that fails>` and with `EXISTS`; in a row that a join has no use for; in a cross join with an empty side; below a window or a `LIMIT` with a filter above it; in a row that `ORDER BY … LIMIT` does not take; and in `df.cache()` of which only other columns are read. Spark 4.0.1 was asked 2,919 such questions, which are in `tests/stops.py`.
- **Refused now:** a join where a row that meets no other fails, when it depends on the size of a side whether Spark gets there, and nobody can say that size.
- **Wrong before, without an error:** a `raise_error`, or another error, in an aggregation without `GROUP BY` was lost when a join or a filter then took its row away, as in `t CROSS JOIN checks` with an empty `t`. The same for one with `GROUP BY` below a `LIMIT`. Also lost: an error in a column of a view that an aggregate, a sort, or a join with an empty side names but does not get to, as in `max(if(k < 0, c, 0))`. `raise_error(NULL)` gave NULL, and now fails. What is still different: [differences](docs/differences.md).
- `spark.conf.get("ferrorod.schema.ways")` tells how the questions for a schema were answered since the session began, and why some took the whole plan. It is for finding out why a program is slow.
- A question for a schema whose text has `now`, `today` or `current_` in it, also as part of a name, made the server forget all steps that it knew, and the next questions were slow. It keeps them now.
- A question for a schema is quick also while some view that it does not read is old.
- What was pickled for a Python function with a name is read only where the function runs, and not for every view that calls it. Views over views that call functions of 20 KB take half the work that they took before, and functions that are registered again and again under the same names, or views that are replaced while their DataFrames stay, do not slow a session down.
- **A session does not get slower by what it holds.** A question takes as long beside 4,000 views, tables, checkpoints, functions or versions of a table as in a new session. Before, each question looked at all of them: with 4,000 checkpoints a question for a schema took twenty times as long.
- The same for DataFrames and views of files: the lists of files of a DataFrame that is gone are gone too, and no question goes through those of others.
- **Refused before, though Spark answers:** a view that was made from another view, where that one was replaced and a setting changed after it. ferrorod keeps how the first one was made for as long as somebody reads it. So does a view that a loop makes from itself again and again, also after 20,000 rounds.
- **Other rows than Spark before, without an error:** with `FERROROD_TIES`, a view over files that another program had written over since it was read.
- **Other rows than Spark before, without an error:** a write to files that `cache()` or `catalog.cacheTable` keeps. Spark lists them again for everything that was made from the same DataFrame, such as its view, and a second DataFrame of the same path reads the rows that are kept. After `unpersist()` the files are those of that last write.
- `spark.conf.get("ferrorod.session.holds")` tells how much the session holds: views, tables, checkpoints, versions, steps and bytes. It is for finding out what a long program never lets go.
- **Wrong before, without an error:** a DataFrame over a table, in a program with a master, once a temporary view took the name of the table. It gave the rows of the view. It stays with the table now, as in Spark.
- **Wrong before, without an error:** a DataFrame over a table, in a program with a master, after `USE` of another database that has a table of the same name: it gave the rows of that one. Without such a table it failed.
- **Refused or wrong before:** a view over a view, when a view of the same name as a table took its place in between.
- **Failed before, though Spark answers:** `CREATE VIEW` when the program had registered a function whose name is also part of the query, as `f` in `SELECT a FROM files`. Now only a call of it counts.
- With `FERROROD_PATHS=large`, a `collect_set` of up to 11 values is not refused any more.
- **Wrong before, without an error:** sums that have no room. Spark adds up each partition and then the partitions, and whether that fails depends on where the rows are. A sum of BIGINT or DECIMAL could give a number where Spark fails, or fail where Spark has an answer; without ANSI, and with `try_sum`, a number in place of NULL. Now the partitions count, for tables of any size. A large DECIMAL fails with `ARITHMETIC_OVERFLOW` where Spark does.
- **Wrong before, without an error:** `GROUP BY` with 128 groups or more and an aggregate that collects, such as `collect_list` or `percentile`. Spark then takes the rows of a group in another order, and it shows in the order of a `collect_set` of more than 11 values and of `listagg`, in `max_by` with several best rows, and in the last digits of sums, averages and `stddev` of DOUBLE beside it. The same for `first`, `last` and such sums beside a `max` of text when a key is NULL. ferrorod now does what Spark does.
- **Refused now,** where it was wrong or a guess before: the order of such a list where [nobody can know which groups share a task](docs/differences.md), as with groups of more than about 1 MB, or over files. Only who reads the order gets the error: `sort_array(collect_list(x))`, `size` and counts work as before.
- Where nobody can know the order of the rows in a group or under a `LIMIT`, the values decide and not the form of the query: when all rows that could be taken have the same value, there is an answer. `first(CASE WHEN chosen THEN struct(x, y) END, true)` beside `collect_list` works for any number of groups. The same value means the same to the last bit: 0.0 and -0.0 differ. A refusal names the aggregate.
- **Wrong before, without an error:** `any_value`, `first_value` and `last_value` with `IGNORE NULLS` beside an aggregate that collects, in 128 groups or more that differ and whose order nobody knows. They are refused now, as `first` was. So is `max_by` with several best rows in many `GROUPING SETS`.
- **Refused before, though nobody sees the order:** a list whose order is open, in functions that do not tell it: `array_contains(flatten(collect_list(x)), 'a')`, `size(filter(…))`, `sort_array(concat(…))`, `map_from_entries(collect_list(struct(k, v)))['a']`, and all of these in a lambda over another list or over a query inside. What reads the order, as `slice` or `to_json`, is refused only where the items differ.
- **Wrong before, without an error:** `array_distinct`, `array_union`, `array_intersect` and `array_except` took 0.0 and -0.0 in a list of DOUBLE for one value, and for Spark they are two. `sort_array` and `array_max` over a list with both, in an order that nobody knows, and `mode` of both are refused now.
- **Wrong before, without an error:** `first`, `last`, `collect_list` and `listagg` over a stored table that Spark writes as several files. Spark reads the files in order of their sizes, so its first row is often not the one that was written first. They are refused now where the rows differ in what is read, also after filters, new columns, `explode` and `UNION ALL`, and [not yet](docs/differences.md) after a join, a sort with equal keys or a window without an order; `max_by` with a column that tells them apart makes it sure.
- **Refused before, though the order is known:** LIMIT, `head`, `show`, `dropDuplicates`, `max_by`, `row_number()` with equal keys and `ORDER BY … LIMIT` over a stored table of one file: one written from one partition, and with one core every table that was written at once.
- `dropDuplicates` where nobody knows which row comes first fails only for a column whose rows differ, and only when something reads it: `count()` and the keys work.
- `aggregate(list, 0, (a, x) -> a + …)` over whole numbers is answered for a list whose order is open: a sum does not tell it, as long as there is room in every order.
- **Refused before, with one core:** `collect_set` of more than 11 values after a join and a condition on it.
- `spark.sql.objectHashAggregate.sortBased.fallbackThreshold`, `spark.sql.execution.useObjectHashAggregateExec` and `spark.sql.adaptive.enabled = false` count for such groups as in Spark. The first two were refused before.
- A sum without room is an error of its column only, as in Spark: `select k, c from (select k, sum(v) s, count(*) c … group by k)` works, and so does `having k = 'b'` when the sum of `b` has room. Before, the whole query failed.
- Sums and averages of DECIMAL whose values have up to 18 digits, and averages of whole numbers, without `GROUP BY` over large files of Parquet are read a part at a time, as sums of whole numbers, `count`, `min` and `max` were before.
- [How many rows each partition has](docs/differences.md#how-many-rows-each-partition-has) after each step, where it is not as in Spark. `spark_partition_id()` is 0 there, without an error.
- `FERROROD_PATHS=large` or `small`: every table goes the way of a large or of a small one. Run your tests with both: an answer that differs is a mistake in ferrorod. [All the numbers](docs/paths.md).
- **Wrong before, without an error:** `try_add(a / 0, 1)` and the other functions with `try_` gave NULL also for an error in their arguments. Now only the error of the function itself becomes NULL, as in Spark. This holds for `try_add`, `try_subtract`, `try_multiply`, `try_divide`, `try_mod`, `try_element_at`, `try_to_timestamp` with a format, `try_make_timestamp`, `try_url_decode` and `try_parse_url`.
- `try_divide` takes DECIMAL, and the arithmetic ones take a text or NULL beside a number.
- A DataFrame that is made from the one before it twice, again and again, costs what it has of different steps. Before, each such step doubled the time and what the client sends: with 12 of them a count took 2.4 s, and now 11 ms. With 30 it takes 50 ms.
- `ferrorod run`: a new step sends only itself, and not all steps before it. The question for its columns, which PySpark asks after each step, takes about 0.3 ms however long the plan is and however many views and functions the session has.
- **Wrong before, only with a server of its own:** which DataFrame `df["x"]` means when that DataFrame is there more than once. It was refused as ambiguous in cases that Spark takes. A request of more than 4 MB waited forever; now it may have 128 MB, as with Spark.
- **Accepted before, though Spark refuses it:** `df.toDF("a").select(df["a"])`. `toDF` makes new columns, also where the name stays.
- `a.k` after `a.join(b, "k").join(a, "k")`: it is the column that can be seen, and not also the key that the first join hides. It was refused as ambiguous.
- **Wrong before, refused now:** `rand(seed)` and its like after `orderBy("id")` of a `range()`. Spark leaves such a sort away and keeps the partitions, and so it draws other numbers.
- **Waited for ever before:** the client of a server of its own, for an answer of more than 4 MB. In `ferrorod run` that could happen when two threads asked at the same time, or after Ctrl-C.
- `ferrorod run`: `spark.stop()` does not wait for processes that were forked from the program. After Ctrl-C the program gets `KeyboardInterrupt`, and not `UNSUPPORTED_FEATURE`. What can be waited for, and that it ends, is in `spec/Waits.lean`.
- `ferrorod run`: a DataFrame with `observe` that is on both sides of a join or a union. It failed in PySpark.
- Python functions can be called with the names of their parameters, as in `f(y=col("b"), x=col("a"))` and `f(y => b)`. Before they were refused.
- Built with Blood 0.0.28.
- When something outside ends the server of `ferrorod run`, such as the system for lack of memory, the error says so. It said that this was a mistake in ferrorod.
- `FERROROD_DIALECT=databricks`: SQL as on Databricks, for tests that would else need a warehouse. It has catalogs (`dev.sales.orders`, `CREATE CATALOG`, `USE CATALOG`, `FERROROD_CATALOGS=dev,prod`), temporary tables, `try_to_date`, `charindex`, `j:a.b[0]` on JSON and VARIANT, `QUALIFY`, and Delta for a table without `USING`. What Databricks refuses there is refused. See docs/support.md.
- **Accepted before, though Spark refuses it:** `QUALIFY`. It now belongs to the dialect of Databricks.
- `dateFormat`, `timestampFormat` and `timestampNTZFormat` for JSON and CSV: to read and write files, and in `to_json`, `from_json`, `to_csv` and `from_csv`. Also `ignoreNullFields`, `maxCharsPerColumn`, a TIMESTAMP_NTZ in CSV, `isin([])`, and several options of `to_json` at once.
- `VACUUM … RETAIN` of less than 168 hours when `spark.databricks.delta.retentionDurationCheck.enabled` is `false`. Older versions of the table are refused after it.
- `checkpoint` and `localCheckpoint` put their rows in files of the server, column by column, and a step reads only the columns that it names. A kept DataFrame takes no memory any more, only disk. The files are in `TMPDIR`, in a folder that nobody else may open, and go when the DataFrame, the session or the server is gone, also after a kill. With `FERROROD_MEMORY=0` the rows stay in memory.
- Between two steps the rows of a large table stay in such files too: a filter, a new column, a window, `union`, `coalesce`, `dropDuplicates` and a sort read what they need and pass the rest on, and Parquet is written column by column. A join, `GROUP BY`, `distinct`, a window, a sort and `explode` look at their keys only, part by part when those are too large as well, and get the other columns afterwards. A step works with about 1 GB, however many rows there are. With a small `FERROROD_MEMORY` most programs get slower and do not stop; docs/support.md says what the limit means and what has to fit. The limit counts what is really in use: memory that was freed and that the system still counts is given back, and stops nothing. The error names both numbers.
- Columns of VARIANT take about a third less memory, and steps with them are faster.
- What programs ask of a JVM: `sqlParser().parsePlan(sql)`, `queryExecution().analyzed()` and `.optimizedPlan()` as text that is true about the plan of ferrorod, `hadoop.fs.Path` with `listFiles`, `hadoopConfiguration()`, `getPersistentRDDs()` and `DeltaLog.clearCache()`. Everything else behind `_jvm` is refused with its name. See docs/support.md.
- `sparkContext.accumulator(…)`: counts what functions add as Spark does. For plans where the number depends on how Spark runs them, such as below a sort or `take`, the value is refused with the reason.
- `inputFiles()` of folders and tables of Delta.
- `OPTIMIZE`, also with `WHERE` and `ZORDER BY`, and `RESTORE`, by SQL and by `DeltaTable`.
- A window, an aggregate or a Python function that nobody reads is not worked out, also through more steps between.
- **Another error than Spark before:** `spark.read.parquet("")`, an unknown type in `CAST`, a whole number too large for BIGINT, and `DROP TABEL x`, which was refused and is wrong SQL. `spark.read.text([])` has its column `value`.
- Patterns of dates with text that is not ASCII, `yyyy年M月d日`, to read and to write.
- A row that `WHERE` sends away can no longer make the condition of a join fail, such as `ON a.id = CAST(o.id AS BIGINT) WHERE o.id RLIKE '^[0-9]+$'`: each side of a join is asked first what it can answer alone, as in Spark. The same holds through a `WITH`, beside an `EXISTS`, and for a key of a `GROUP BY`.
- A DataFrame joined with a table that it was made from: the condition of the join may name both. It was refused as ambiguous, which Spark does only for steps after the join.
- The catalog may stand before a schema: `CREATE SCHEMA spark_catalog.x`, also with `DROP`, `USE`, `DESCRIBE SCHEMA`, `SHOW TABLES IN` and `SHOW SCHEMAS IN`. `current_schema()` works after `USE`.
- Comments of fields in a struct are kept: in the schema and in `SHOW CREATE TABLE`.
- `SHOW TBLPROPERTIES` of a table of Delta, more of its properties, the settings `spark.databricks.delta.stats.collect` and `…defaults.enableDeletionVectors`, and a table of Delta written over with rows read from itself.
- `spark.read.json` of an RDD, from `df.rdd.map(…)` or `sparkContext.parallelize(…)`; `enforceSchema=false` for CSV, where a header that does not fit fails even if the query needs only other columns; `[a-z&&[^b]]` and `\p{Cc}` in regular expressions.
- `ALTER TABLE … ADD CONSTRAINT … CHECK` and `DROP CONSTRAINT` of a table of Delta, kept to by every way to write, with Delta's errors. Also `ALTER COLUMN … DROP NOT NULL`, the option `replaceWhere`, `VACUUM`, and the property `comment`.
- `createDataFrame` and `toDF` of an RDD, with the types that Spark finds for it, and more steps of an RDD: `mapValues`, `keyBy`, `sortBy`, `union`, `reduce`, `sum` and others. What depends on the parts of an RDD is refused.
- A plan of which the columns are known is not worked out again when it stands on the right of a JOIN, in a UNION, under a view or below many new steps, and a new temporary view makes only those plans unknown that read it. With 240 steps on both sides, a question for the columns of a JOIN takes 4 ms, before 26.
- **Wrong before:** a DataFrame made from a view in SQL, which reads another temporary view, showed the new rows when that other view was replaced. As in Spark, it keeps what its names meant when it was made. When the first view was then replaced too, the program waited forever.
- Lists and structs of a large table stay columns, as numbers and text do, and rows of one window share theirs: `collect_set(struct(…)) OVER`, `exists`, `filter`, `transform`, `size`, `CASE`, and `max` of BOOLEAN, text and DOUBLE. All of it runs on every core. 35 nested pairs of a window and an `exists` over 4 million rows, with a `GROUP BY` at the end, take 10 s and 4.5 GB on an M2 Pro; before, an eighth of these rows did not end in 6 minutes.
- Folders of Delta are tables: ``delta.`/path` ``, `DeltaTable.forPath` and a table with that `LOCATION` take every command that a table by name takes, such as `MERGE`, `UPDATE`, `DELETE`, `INSERT`, `ALTER TABLE`, constraints, column mapping, `VACUUM`, `DESCRIBE HISTORY` and `DESCRIBE DETAIL`. The new version goes into the log on the disk, and an append writes only its own rows. Spark with Delta 4.0 reads and continues what ferrorod wrote, and the other way round.
- `spark.databricks.delta.schema.autoMerge.enabled`, `DeltaTable.merge(…).withSchemaEvolution()` and `mergeSchema`: new columns, new fields in structs, also inside lists and maps, and whole numbers up to INT that become wider. `MERGE WITH SCHEMA EVOLUTION` in SQL is read and adds nothing, as in Delta 4.0.
- **Very slow before:** GROUP BY, DISTINCT, `count(DISTINCT)` and joins over several keys where the last one is often NULL. All those rows had one hash, so the time grew with the square of the rows: 80,000 rows took 6.7 s and now 4 ms.
- Aggregates over frames of windows take time by the rows and no longer by the width of the frame, on all cores: `first_value(…) IGNORE NULLS` to the end of the partition, `max` over the last 2,000 rows, `RANGE BETWEEN`.
- A `pandas_udf`, or a `udf` with Arrow, answers when the last partition has no rows left, as after `explode` of an empty array. It was refused with "what a Python function returned".
- A `udf` that provably remembers nothing is called once for each different value, by several processes, and no longer twice for each row as a check: half a million rows with 229,000 different texts took 4.8 s and now 1.7 s. The proof reads the instructions of the function; where there is none, such as for `random`, files, `global` or an accumulator, it is called for each row as before. The same for a `pandas_udf` that is only `s.map(f)` from text to text.
- Slow Python functions run in up to 8 processes: partitions and groups each on their own, as in Spark. A large partition is cut in two ways; when both give the same, that is the answer, else one process works it out, so that a function may remember what it saw. On ten cores a `udf` that took 4.4 s takes 1.6 to 2.1 s, and `applyInPandas` 1.5 instead of 4.9 s. Functions that take less than about a second stay in one process. All programs on a machine share these processes: at most one for a core and one for two gigabytes of memory.
- **Very slow before, and with far too much memory:** a UNION ALL of many parts, in SQL and as `union` or `unionByName`. All rows so far were copied again for every part, on one core. The parts are now worked out side by side and put together once. 64 parts with 4 million rows, 12 texts and three windows, then a `GROUP BY` of 1.46 million keys with `max_by`, `collect_set` and `first`, take about 2 s and 4.5 GB on an M2 Pro; before, 8 GB were not enough for them after 87 s.
- `max_by`, `min_by`, `collect_set`, `collect_list`, `first` and every other aggregate of a large `GROUP BY` run on all cores and no longer keep something for each group while they do. Windows of one query run side by side. Of a table with a `WHERE` only the rows that stay are copied.
- `FERROROD_MEMORY=6`: how many gigabytes questions may take, three quarters of the machine or container unless you say so. A step that needs more fails with `UNABLE_TO_ACQUIRE_MEMORY` and its name, and the server and its sessions go on. Before, the machine swapped or the system ended the server. With little left, fewer things run at once. Nothing is written to the disk instead.
- `EXISTS`, `IN` and a query for one value that use the row around them are answered by one join and no longer row by row: 8,000 rows took 4 to 12 s and now 4 to 11 ms.
- Every aggregate works with OVER, such as `any_value`, `approx_count_distinct`, `percentile`, `median`, `skewness` and `regr_slope`; also `nth_value` over any frame and with IGNORE NULLS.
- **Wrong before:** `nth_value` took no notice of where a frame begins. A frame by RANGE over a DOUBLE with NaN left out rows. The name of a column with `RANGE BETWEEN 1 PRECEDING` over a BIGINT was not that of Spark.
- **Another answer than Spark before, now refused:** `(SELECT … ORDER BY … LIMIT 1)` for each row, where a column is compared with an expression of the row around. Spark 4.0 gives wrong rows there.
- Files of Parquet with ZSTD and GZIP. `to_json` of text with control characters. Reading an empty list of files fails with `UNABLE_TO_INFER_SCHEMA`, or gives no rows when the columns are said, as in Spark.
- `INSERT INTO … BY NAME` and `INSERT INTO … REPLACE WHERE …`. `isBlindAppend` in the history is told when it is known.
- **Wrong before:** a struct with fields of other names was added to a table of Delta by the places of its fields. It now fails as in Spark. The history told a `replaceWhere` in other words than the program had given.
- TIMESTAMP_NTZ in files of Parquet, to read and to write. pandas and pyarrow write it for every datetime without a zone. Nanoseconds fail with Spark's error.
- `isinstance(x, delta.tables.DeltaTable)` holds for what `DeltaTable.forName` gives, `spark.databricks.delta.vacuum.logging.enabled=false` is kept to, and a refused command is named: `this command, ALTER TABLE t, with SET LOCATION '…'`.
- A name that two columns have: `join(…, "id")` takes the first, `dropDuplicates(["id"])` all, and `unionByName` fails with `COLUMN_ALREADY_EXISTS`.
- A query goes on where it stands when a function of the user in Python has its results. Before, it began again after each function, so everything below was worked out twice. The rows are also copied less on the way. 4 million rows through 25 nested queries with one function: 36 s and 5.4 GB with Python itself, before 66 s and 6.9 GB without it (Apple M2 Pro).
- An item with a TIMESTAMP and no alias has a name in every time zone. It was refused in all but UTC.
- **Wrong before:** a session had the time zone UTC. It now has the one of the machine, as in Spark: from `TZ`, else from `/etc/localtime`. To keep UTC, set `spark.sql.session.timeZone` or `TZ=UTC`.
- **Ended the server or did not end before:** an argument that says how much there is to be. `count_min_sketch` with a confidence of 1 or an `eps` of 0, `array_insert` at a place far behind the end, `format_string('%2147483647d', …)`, `percentile` with a huge frequency, `range(9223372036854775807)`, and a range in thousands of millions of partitions. Each has Spark's error now, or is refused.
- **Ended the server before:** a name with the character of zero, such as `` `\0as`(1) ``. Names of ferrorod's own start with it, so such a name is refused wherever a program gives one.
- **Wrong before:** a BIGINT where Spark takes only an INT was accepted: `date_add(d, 2L)`, `date_sub`, `array_repeat`, `array_insert`, `format_number`, `ntile`, `lag`, `lead`, `ROWS BETWEEN 2L PRECEDING`. And `df.limit(-1)` gave all rows, `df.sample(-1.0)` none, `histogram_numeric` with less than 2 bins and `nth_value` with 0 a result, `-x` of the smallest INT itself, and `format_number` of a DOUBLE beyond 2^53 other digits. Spark has an error for all but the last.
- What Spark reads and ferrorod does not is `UNSUPPORTED_FEATURE` and no longer a syntax error: scripts (`BEGIN … END`), `SELECT TRANSFORM`, `MAP`, `REDUCE`, `FROM … INSERT INTO`, `ALTER DATABASE`, `ALTER TABLE … SET LOCATION`, `CONVERT TO DELTA`, `REORG`. What Spark refuses too, such as `EXPORT TABLE` or `COMMIT`, is `INVALID_STATEMENT_OR_CLAUSE`. `REPAIR TABLE` works without `MSCK`, and several `;` may end a statement.
- `FROM range(3) SELECT id` works. SELECT was taken for a name of the table.
- **Wrong before:** `aes_encrypt` without an IV could start in the same way for two inputs under one key, when only the border between the text and the additional data differed. What it gives without an IV is other than before; `aes_decrypt` reads both.
- **Wrong before:** `get_json_object` gave the numbers in a list or an object as they stood, `[5.00]`; Spark writes them again, `[5.0]`. It now also reads numbers with an exponent, and paths with `[*]`.
- `ferrorod run` answers a program through pipes, no longer through gRPC. A question for the columns of a DataFrame takes 17 µs, before 84, and `collect()` of a few rows a third of the time. This also ends a rare hang: PySpark could wait forever when Python collected garbage while one of its threads for gRPC worked.
- A chain of four or more `AND` or `OR` has the name in a column that Spark gives it, `((a AND b) AND (c AND d))`.
- `localCheckpoint()` and `checkpoint()` keep a `collect_set` of more than 11 values whose order nobody can know, also after a JOIN. They were refused before; now only what reads the order is. A Python function beside such a column works, and so does taking another field out of `to_json(struct(...))` that has it.
- `DeltaTable` of the package delta-spark: `forName`, `toDF`, `delete`, `update`, `merge` with every clause, `history`, `detail`, `create`, `createIfNotExists`, `replace` and `createOrReplace`. `clone` is refused.
- A table of Delta has the protocol and the features that Delta gives it, in `SHOW TBLPROPERTIES`, `DESCRIBE DETAIL` and the history, also after `ALTER TABLE`. New are `delta.appendOnly`, which is kept to, `delta.dataSkippingStatsColumns`, which is checked and follows a renamed column, and `delta.enableChangeDataFeed`.
- `_metadata` of files (`F.col("_metadata.file_modification_time")` and the others), `input_file_name()`, `df.inputFiles()`, the option `dropFieldIfAllNull` of JSON, and `rdd.zipWithIndex()`, `first()` and `toDF()`.
- The field of every struct in a list: `F.col("cs.a")`, `F.explode("cs.a")`, `df["cs.a"]`.
- A table or a folder written over with rows that may come from itself is refused only when they do, with Spark's error for a table.
- Properties of characters in regular expressions: all categories, scripts and binary properties of Java, `sc=`, `gc=`, `blk=`, `\p{java…}` and 50 blocks.
- **Wrong before:** `\p{IsHan}`, `\p{IsHiragana}`, `\p{IsKatakana}` and `\p{IsLatin}` also took what is written together with these letters, such as `、` and `。`. Every property was compared with Java 17 over all characters; what is left are characters that came after Unicode 13.
- **Ended the server before:** a letter outside of ASCII right behind a number, also in a comment: `-- 第1.7版`.
- A column of a DataFrame that is used twice is no longer called ambiguous where only a semi or anti join hides the other one.
- `EXPLAIN` and `explain()` check a statement and run nothing: a mistake in the text fails, and a table or column that is not there is told in the rows, both as in Spark. Where Spark shows its plan, ferrorod says that it shows none.
- Questions about the columns of a checkpoint no longer work on its rows: half the time for 200,000 rows.
- `SECURITY.md` says which programs ferrorod starts, what its native code is for, and what its cryptography is not for.
- **Wrong before:** Ctrl-C ended the server of `ferrorod run` together with the test that was running, so a fixture that closed its session or read a table afterwards failed with "ferrorod ended while it worked". The server now stays until its program ends.
- An interrupt for `ferrorod run` alone, as CI and supervisors send it, reaches the program. It was dropped, and everything went on. The program hears of every INT, TERM and HUP one time, whoever else was told.
- When `ferrorod run` is killed with KILL, its program is asked to end, and its folder goes away. Both stayed before. This does not help when the whole group is killed: then the folder stays.
- `ferrorod --licenses` prints the license of ferrorod and the notices of all that it was made from: texts and the protocol of Spark, texts of Delta, and parts of Blood. The release has them as a file, `THIRD-PARTY-NOTICES.md`.
- **Wrong before:** `spark.sql.warehouse.dir` and the place of the database `default` were `file:/spark-warehouse`. They are the folder `spark-warehouse` where the program was started, as in Spark.
- `ferrorod --version` names the commit that it was built from and the version of Blood, for reports of mistakes. `-V` and `version` work too.
- `ferrorod run` says so when no session came to ferrorod and the program failed or could not have been reached, such as with `python -I` or under tox. Until now a test then ran on a real Spark, or failed for want of one, without a word.
- What is refused is named as the program wrote it (`freqItems`, `writeTo`, `cogroup`) with the ways that are left and the page to tell of it. A wrong command says what is wrong with it. A folder or file that cannot be written gives `TASK_WRITE_FAILED`, not a failure to read.
- A RIGHT JOIN gives its rows in the order of the right side, as Spark does for tables small enough to be sent. Rows without a match came last. The order of the other joins without `ORDER BY` is that of the left side, which Spark does not promise and often does not give.
- **The server ended before:** `lag() OVER (…)` and `nth_value` with fewer than two arguments. A window function with a wrong number of arguments now fails in the words of Spark.
- [docs/differences.md](docs/differences.md) names every answer that is not that of Spark, with the reason, and what is only refused.
- **Wrong before:** `ORDER BY 1` after `GROUP BY` with the items in another order than the columns, as in `SELECT c, a … GROUP BY a, c ORDER BY 1`, put the rows in the order of another column.
- Files of Parquet above 1 MB are read by column and only when a question is asked: the columns that it names, and the rows that its conditions leave. A condition is asked once for each value in the dictionary of the file. A file written anew under a view is read again.
- Joins of many tables start with the largest and take next the table that leaves the fewest rows, by equalities from `ON`, from `WHERE` and from every branch of an `OR`. Before, `FROM a, b, c WHERE …` could make all pairs first and run out of memory.
- A query inside of another reads only what it names, `EXISTS (SELECT * …)` no more than its condition, and `(SELECT count(*) … WHERE b.k = a.k)` is answered for all rows at once: a table of 18,000 rows took 2 s and now 14 ms. `IN (SELECT …)` keeps only the different values.
- DECIMAL is reckoned by column, also `/`, `sum` and `avg`, and sums of DOUBLE use all cores with the very same last digits. `LIKE`, `substring`, `length`, `year`, `month` and `day` have a way for columns, and `LIKE '%a%b%c%'` no longer takes time without end.
- `stddev`, `variance` and their kin of DECIMAL, and columns of UINT_8 and UINT_16 in files of Parquet.
- `bench/run.py` asks the questions of derived TPC-H, derived TPC-DS and ClickBench of ferrorod, Spark or another server, and compares the answers.
- **Accepted before, though Spark refuses it:** a query that is too deep for Spark's analyzer, which gives up after 100 rounds: a DataFrame with 49 steps of `withColumn` that compute, for example. It now fails with the error of Spark, and `spark.sql.analyzer.maxIterations` is respected. How many rounds a query needs is worked out from its plan. Where that is not certain, the query is answered and the server prints one warning. A `localCheckpoint()` between the steps helps, as in Spark.
- `VALUES (1, 'a') AS (k, t)`: columns with names and a table without one.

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
