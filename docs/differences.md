# Where the answers are not those of Spark

Two things can happen when ferrorod and Spark are asked the same: ferrorod **refuses**, with `UNSUPPORTED_FEATURE` and the name of what is missing, or it gives an answer that is **different**. The first is a gap, the second would be a mistake unless it stands here. Counted on 2026-12-31 against Spark 4.0.1.

| asked | the same | refused | different |
|---|---|---|---|
| recorded answers of Spark (`tools/check.sh`), 26,337 | all others | about 900, and 40 that follow a refused step | in the words of 11 errors, below; in 9 more Spark itself is wrong or fails, with reasons in `tests/meant.json` |
| of these, programs with DataFrames and SQL (`tests/frames.py`), 4,995 | 4,868 | 123 | 0; in 4 more Spark is wrong or fails |
| things in PySpark's documentation (`tests/doctests.py`), 709 | 664 complete | in 41 | in 4: 5 examples, below |
| questions in SQL (`tests/against_spark.py`), 170 | 167 | 3, below | 0 |

## Different

| | what differs | why |
|---|---|---|
| `DataFrame.cache`, `DataFrame.explain`, `DataFrame.hint`, `DataFrame.persist` | the 5 examples that print a plan with `explain()` | ferrorod has no plan of Spark. It says so in place of it, and checks the statement |
| a DataFrame of files at a path, or of a table that is not Delta, whose files somebody else changed: one grew, two DataFrames of one question found different files, or `cache()` was called before the change | refused. Everything else is as in Spark: a DataFrame keeps the names of the files that it found, and a table has one list until the next statement about it | the old rows, the new ones or an error, by what was read before |
| with a JVM, a DataFrame asked for its rows again after the files of its table have gone, by an overwrite, `TRUNCATE` or `DROP` | refused | the error for a file that is gone, or the old rows if an exchange on the way kept them |
| with a JVM, a DataFrame of a table that is not Delta, made before an overwrite and asked for the first time after it; or asked with `count()` and the like after two appends | the rows that are there now, **without an error** | the error for a file that is gone; the rows after the first append |
| with a JVM, `current_timestamp()` in a DataFrame that is asked twice, and a DataFrame of Delta that `foreach()` or `explain()` asked before its table changed | the time of each question, the rows that are there now, **without an error** | the time and the rows of the first question |
| the same, when a file is gone and the query does not come to it: LIMIT, `head`, `WHERE false`, a filter on the folders, `inputFiles()` | the error for a file that is gone | an answer |
| a DataFrame of an external table, after `saveAsTable` with `overwrite` and no path gave the table another place | it reads the new place, **without an error** | the files at the old place |
| the text of 11 of 186 mistakes in `tests/errors.txt`, marked there with `~` | the words, not the class or the SQLSTATE | their text is not made yet |
| an error in what Spark's optimizer leaves out: the other side of `AND false` or `OR true`, a condition whose branches are the same, a field or item of a `struct(..)` or `array(..)` that nobody reads, the rows after the first in `first` | the error comes | Spark never works it out, depending on the plan. `KNOWN` in `tests/asks.py` has them all |
| a query near the limit of `spark.sql.analyzer.maxIterations`, 100 by default | it may be answered where Spark gives up, with a warning in the output of the server | for some steps, such as pivots, DECIMAL and text beside numbers, ferrorod only knows between which numbers of rounds they need. It fails only where it is certain. Of 975 programs in `tests/rounds.py`, 865 fail at the same limit as in Spark, 110 may be answered one or a few rounds too long, and none fails that Spark takes |
| `MERGE`, `UPDATE` and `DELETE` near that limit | they are done where Spark may give up, with a warning in the output of the server | Delta makes other plans of them, and their rounds are not counted. A command shorter than 5 bytes for each round that is allowed, which is 500 by default, is taken for harmless and gives no warning. |
| which of several equal rows `ORDER BY … LIMIT` takes, which of them `row_number()` counts first, and the order of equal rows and of groups | refused where nobody can know it, and the message says how to make it sure: after an exchange of more than about 1 MB, of a sort with NULLs over many rows, over groups of a table in files, and after a join where the sizes do not say which side stays. With one shuffle partition or without adaptive execution it is known at any size | Spark promises no order, and what it does depends on where each row is. Where that is known the rows are the same: 1,920 questions in `tests/ties.py`, 52 of them refused and 59 as a large table, and 1,632 in `tests/nested.py` with one core and with ten. `show()` of equal rows from several partitions changes in Spark itself from run to run |
| the same, when all rows are given out and nothing above reads their order, as in `collect()` of `ORDER BY country` or of a join | all rows, in an order that the query allows | another order that the query allows. 4 of the questions in `tests/ties.py`, listed there as `OPEN` |
| a table that Spark writes as several files, as from `createDataFrame` or `range` with several cores, or after an append: LIMIT, `head`, `show`, `first`, `last`, `collect_list`, `listagg`, `max_by` with several best rows, `dropDuplicates`, `row_number()` with equal keys | refused, **if the rows differ in what is read**. After a window with an `ORDER BY` that tells the rows apart it is answered, as the window puts each of its groups in order. A table of one file is answered: one written from one partition, as after `coalesce(1)`, `ORDER BY` or a small `GROUP BY`, and every table with one core that was written at once. So 24 rows of `createDataFrame` that are written with 10 cores are 10 files: write with one core or `coalesce(1)`, or ask with `ORDER BY`. The same holds for files of Parquet at a path. CSV, JSON and text have the same sizes here, so there the order of Spark is known, and only files of one size are refused | Spark reads the files in order of their sizes, which depend on how it packs them. Files of one size come as the directory lists them: asked twice, Spark itself gave other rows. Where nobody can say whether Spark writes one file or several, as after a join, `first` and lists are answered and the others refused |
| the same table, when all rows are given out: `collect()`, and `limit(n)` or `show(n)` with n no less than the number of rows | all rows, in the order in which they were written, **without an error** | the files in order of their sizes |
| `first`, `last`, `collect_list` and `listagg`, also as windows, and `row_number()`, `lag` and the like where rows have equal keys, over rows for whose order ferrorod has no rule: of an inner join of two sides that are both large for Spark and ready at the same time, or of which windows gave one; of an inner join of two tables in files, or of groups of them, of about the same size (`broadcast()` around one side makes it sure); of an exchange or of `ORDER BY` with equal rows above 1 MB, of `repartition()`, of a table of several files after a sort with equal keys, and of a table that was written from a join | the items in an order that the query allows, **without an error** | another such order. `sort_array()` or `max_by` makes it sure. The last digits of sums, averages and deviations of DOUBLE over these rows may differ too. `FERROROD_TIES` names each such place, `FERROROD_TIES_FAIL=1` refuses it, and `FERROROD_SHUFFLE` takes another order there: [how](ties.md) |
| **only in large tables, so tests with small ones do not see it:** the ids of `monotonically_increasing_id()` and `spark_partition_id()` after a sort, and the last digits of sums, averages and deviations of DOUBLE after a FULL JOIN or a window | the same with 90,000 rows, another with 1,000,000. The ids are different from each other but not those of Spark, as if all rows were in one partition. DOUBLE differs from about the 15th digit, `stddev` from about the 9th | Spark keeps several partitions there once the rows are many, and ferrorod takes one. `tests/places.py` lists each case |
| the same ids and sums, at any size, where Spark has moved the rows or ferrorod does not follow where they stay: after `dropDuplicates`, `GROUP BY` and `repartition(n)`, a join where the right side stays, and files that are larger than 4 MB or more than there are cores, if they are of Parquet, or that were written after `repartition(n)` | as above | as above |
| `element_at(array(1, 2), i)` and `array(1, 2)[i]` where `i` is NULL | NULL, and the report of `FERROROD_TIES` tells it | Spark says that the column is never NULL. It then gives the value of another row, or fails with an index of -1. The schema is the same |
| `sort_array()` of a list of DOUBLE that has 0.0 before -0.0 and cannot have a NULL; `mode` of both | refused | Spark has two ways to sort numbers: -0.0 comes first where it makes code, and both stay as they came where it does not, as for a table of `VALUES`. `mode` counts them as two values |
| `if(c, 0D, -0.0D)` and `CASE` where the results are 0.0 and -0.0 | each row has the zero of its branch | Spark takes the two for equal and leaves the condition away, so all rows have the same zero. `1 / x` or `CAST(x AS STRING)` shows it |
| `raise_error` and other errors of a row, **missed:** a join in SQL with the hint `BROADCAST`, `MERGE` or `SHUFFLE_HASH`, where the row that fails meets no other | the error is not raised, because ferrorod does not read these hints in SQL. `df.hint` and `broadcast(df)` are read | the hint says which side Spark works out whole. Of 2,919 questions in `tests/stops.py`, these 4 are missed |
| the same, **told by `FERROROD_TIES`:** a condition on one side of a join that fails for a row without a match, where nobody knows whether Spark comes to that row: the other side has no rows, which shows only when the plan runs, and adaptive execution sends both sides around at the same time (the one that is there first decides, so Spark gives now the error and now no rows); it has none left after a `GROUP BY` or a window; a `LIMIT` without an order stands above; the key of the other side sends the row away (`x.k < 3` for `y` in `x JOIN y ON x.k = y.k`); `WHERE (SELECT count(*) …) = 1` with such a condition on the row around it | the answer without the error, as before | the error in some of these. Without the report it is not seen. Of 490 questions in `tests/unmet.py` these are 8, of 6,740 in `tests/empties.py` they are listed in `tests/empties.json` |
| the same, **in a chain of joins:** several joins, or a join and `IN` or `EXISTS`, where a row fails by a condition and a side or a join has no rows, or another step sends the row away first | the answer without the error, **told by `FERROROD_TIES`** | now the error and now no rows: of stages that run at the same time one is seen to be empty before the other fails, or after. Of 3,000 joins drawn by chance in `tests/joins.py` about 330 are like this; 29 of them are not told yet: most have `IN` over a view of `VALUES`, or a condition of ON on the side that stays |
| the same, **raised though Spark does not**, in 66 of these 3,000: a condition that `IN` keeps from being asked, as no row of the file is left by the key of the join; the same of a part of a `UNION` of files; `(…) OR false` in ON | the error | the file is not read, or the condition is asked later |
| `cache()` of a view of `VALUES` with a row that fails | the error comes with the first action | the error comes with `cache()` |
| `0.0` beside `-0.0` in a DOUBLE that a condition says to be equal to a constant or to another column, and one more condition that tells them apart: `WHERE f = 0 AND CAST(f AS STRING) <> '-0.0'`, `a.f = b.f` with such a condition on `a.f`, `DISTINCT f` below it | refused if the sign of a zero in these rows changes what is kept. A table of `VALUES` asked alone is answered | it puts the constant or the other column in the place of `f`, or asks both, by how the plan looks and where the rows come from |
| `WHERE f = 0` over files of Parquet of which one has `-0.0` in `f` and no `0.0`, also through a join by `f` | refused. Where a file has more than one piece, or nobody knows any more which row came of which file, and both zeros are there, it is answered and told by `FERROROD_TIES` | it loses these rows: it looks for the bits of `0.0` in the dictionary of the file, and does not read it if they are not there |
| the order of groups over other groups or over a window, with a condition on what these give: `SELECT DISTINCT c FROM (SELECT k, count(*) c FROM t GROUP BY k HAVING c > 1)` | answered as if one task had them, and told by `FERROROD_TIES` | the groups are sent around once more, by their hash |
| of two rows that fail in one question, on two sides of a join or in two columns | sometimes the error of the other one | the one that it comes to first |
| errors of a row, **raised though Spark does not:** a query over files below `WHERE false AND k IN (…)` | the error | nothing is read |
| the same, **raised though Spark does not:** a filter above `DISTINCT`, `UNION`, `INTERSECT`, `EXCEPT` or `explode` that takes the row away; `WHERE id IN (SELECT …)` or `EXISTS` where the query inside gives no rows, when the failing condition is in a view below it or beside another join; a column of a view that fails and that WHERE asks, in a join whose other side has no rows; `NOT IN` of a query that fails, asked of no rows; some joins that Spark knows to be empty | ferrorod works out what the query names | Spark asks the filter first, or sees that nothing can come out |
| a join where a row that meets no other fails, and nobody can say how large a side is, such as after `explode` | refused | by its size Spark decides which side it works out whole |
| `GROUP BY` with 128 groups or more and an aggregate that collects (`collect_list`, `collect_set`, `array_agg`, `listagg`, `percentile` and the like), where nobody can know which groups share a task: groups that take more than about 1 MB when the partitions send them, rows from files, `GROUPING SETS`, a `DISTINCT` beside it, settings of `spark.sql.adaptive.*` that ferrorod does not follow, as `skewJoin` | refused where the order of a list is read, and for `first`, `last`, `max_by` with several best rows, and sums of DOUBLE beside it, **if the rows of a group differ in what is read**. Where they agree, as in `first(CASE WHEN chosen THEN struct(x, y) END, true)` with one chosen row in each group, there is an answer. `sort_array()` around a list makes it known, and counts always are. `filter`, `transform`, `concat`, `flatten` and the like hand the open order on, and `size`, `array_contains`, `exists`, `array_max` and `sort_array` end it, also in a lambda over another list. `l[0]`, `slice`, `array_join`, `to_json`, a lambda with an index and the list itself read it. So does `array_sort` with a comparison that takes two different items for equal, sorting a list with both 0.0 and -0.0, and `exists` where the condition fails for an item (`spec/OpenLists.lean`) | a task that has met 128 groups sorts the rows that are left, takes these first, and then what it had before (`spec/Tasks.lean`). ferrorod does the same wherever the task of a group is known |
| `row_number()`, `lag`, `first` or a list of a window where rows have equal keys and differ, over another window that divides by the same keys and more, as `PARTITION BY g` over `PARTITION BY g, t` | refused: `UNSUPPORTED_FEATURE` | it works out the upper window first, over the rows as they were before both |
| `UNION ALL`, and other rows of several partitions, with `ORDER BY … LIMIT` and equal rows at the border | the rows that Spark Connect takes, always the same | classic Spark takes what its tasks bring first, so the answer changes from run to run |
| `sum(DISTINCT x)` of DECIMAL without room, over several partitions | the error `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` | `ARITHMETIC_OVERFLOW` |
| rows without `ORDER BY` | joins give them in the order of Spark where it can be known: by the sizes of both sides, by `broadcast()` and `hint()`, and by `spark.sql.autoBroadcastJoinThreshold`. Where that is set close to the size of a side, as to 300 bytes beside a table of a few rows, `LIMIT` and `first` over an outer join are refused, since ferrorod knows that size only roughly | Spark promises no order. `tests/sides.py` has 898 such questions with the answers of Spark; of 75 of them ferrorod says that it does not know the order |

### How many rows each partition has

`spark_partition_id()`, `monotonically_increasing_id()`, the last digits of sums of DOUBLE, whether a sum has room, and the first of equal values depend on it. Measured with 40 rows of `range(0, 40, 1, 4)` and 10 cores. In the steps below ferrorod takes all rows as one partition, and **`spark_partition_id()` is 0 there for every row, without an error.**

| after | Spark | ferrorod |
|---|---|---|
| `distinct`, `dropDuplicates`, `GROUP BY` with many groups, also after a checkpoint, `pivot` | 10, 10, 10, 10 | 40 |
| `INTERSECT` | 4, 10, 10, 10 | 34 |
| a window, when nobody reads its column | 10, 10, 10, 10 | 40 |
| an inner join that keeps the partitions of the right side, as the left one is small | 10, 10, 10, 10 | 40 |
| `mapInPandas` | 10, 10, 10, 10 | 40 |
| `unpivot` | 20, 20, 20, 20 | 80 |
| `repartition(3)` | 14, 13, 13 | refused, as it is open which row is where. Sums of DOUBLE take one partition |

The same as in Spark: `range`, filters, `UNION`, `coalesce`, `repartition` by a column, `repartitionByRange`, `ORDER BY`, `sortWithinPartitions`, `LIMIT`, `GROUP BY` with few groups and with grouping sets, the other joins, also of three tables, `EXCEPT`, `explode`, `VALUES`, checkpoints, `cache`, `sample`, and `IN` with a query. That is for small tables: with many rows Spark keeps several partitions after more steps, see above.

`tests/doctests.py` fails when an example differs that has no row here, or when a row is no longer needed.

### Found while settings were asked for

`tests/settings.py` asks with Spark's own settings first. These answers were other ones already, and are not repaired yet:

| | ferrorod |
|---|---|
| files of Parquet | not compressed, where Spark has snappy; a column that cannot be NULL is written as one that can |
| schemas | `fillna` with a number, `SHOW COLUMNS` and a cast to a smaller DECIMAL say something else about NULL |
| many small files | they are one partition, and `monotonically_increasing_id()` goes by that |
| CSV | with `DROPMALFORMED` and only some columns read, a line that is broken in another column is dropped. An empty file more may be written |
| JSON | a file with broken lines and no schema: whole numbers in it become texts. `from_json` keeps white space in a part that is read as a text, and gives NULL for a number as TIMESTAMP |
| maps | another order of the keys, after `GROUP BY` and in files |
| functions | `upper('ß')` is `ß`; `elt` of BINARY gives a text; `format_string('%0$s', 'a')` is no error |
| names | `try_cast(x AS t)` in SQL is called so, and not `x` |
| errors | `sum(v) OVER W` with a window `w`: no error. `DECIMAL(3,-1)` is taken |
| Delta | `numFiles` in `DESCRIBE DETAIL` is NULL |

## The questions that are refused

| | why |
|---|---|
| `SELECT version()` | it names the commit of a Spark |
| `SELECT try_divide(10.0, 2.2)` | `try_divide` of DECIMAL is not there yet; it works for DOUBLE |
| `a.k` after `a.join(b, "k", "right")` or `"full"`, with `a` and `b` as aliases | the key of the side that such a join hides is not found by its name yet |
| `SELECT max(id), monotonically_increasing_id() … GROUP BY monotonically_increasing_id()` | the numbers depend on the parts that Spark makes of the rows |

## The 123 programs that are refused

`python tests/frames.py servers.json` prints each with its reason. The largest groups:

| programs | what |
|---|---|
| 32 | an INTERVAL with years, months or both kinds as a value for `collect()`: the client has no type for it. `show()` and a cast to STRING work |
| 17 | the functions for Avro, Protobuf, XML and `hll_…` sketches |
| 9 | percentiles and medians of an INTERVAL |
| 8 | `hash` of a DECIMAL with more than 18 digits |
| 8 | `aggregate`, `div`, `sentences` and others with arguments of a rare type |

The others are alone or in pairs, such as `COLLATE`, `TABLESAMPLE`, `WITH RECURSIVE`, `CLUSTER BY`, or a percentile where Spark's own answer depends on how it divides the rows. All that is missing by name is in [what works](support.md).
