# What works and what does not

What ferrorod cannot answer exactly as Spark does it refuses with `UNSUPPORTED_FEATURE` and the name of what is missing. Such a question can be [recorded from a real Spark](recording.md) once. Not on this page and refused, or answered differently? [Tell us](https://github.com/heywindy/ferrorod/issues/new/choose).

## Versions

| | tested for every change | tried once by hand (2026-12-31) |
|---|---|---|
| PySpark | `pyspark-client` 4.0.5 | `pyspark` 4.0.1, 30 of the tests of `tests/suite` |
| Python | 3.12 | |
| beside it | pandas 3.1.2, pyarrow 27.0.0, numpy 2.6.0, grpcio 1.86.1 | |
| system | macOS 26 on Apple silicon, Ubuntu 24.04 on x86-64 | |

The answers are those of Spark 4.0.1 with Delta 4.0.0. Nobody has tried other versions of PySpark or Python.

SQL is that of Spark. With `FERROROD_DIALECT=databricks` it is that of Databricks, for tests that would else need a warehouse: catalogs, temporary tables, `QUALIFY`, `j:a.b[0]` on JSON. The [changes](../CHANGELOG.md) of 0.0.18 name all of it.

## Works

- SQL and DataFrames: joins, groups, windows, subqueries, `LATERAL`, `PIVOT`, `MERGE`, SQL functions, variables, `EXECUTE IMMEDIATE`, parameters
- VARIANT, and arrays, maps and structs inside each other
- functions in Python: `udf`, `pandas_udf`, `mapInPandas`, `mapInArrow`, `applyInPandas`
- slow functions in several processes, and a `udf` that provably remembers nothing once for each different value
- files: csv, json, parquet (also with ZSTD and GZIP), text, and folders of Delta; `*` and `?` in paths; `_metadata` and `input_file_name()`
- tables of Delta, in memory and as folders by their path or `LOCATION`: `MERGE`, `UPDATE`, `DELETE`, `ALTER TABLE`, constraints, new columns with `mergeSchema` or `autoMerge`, `VERSION AS OF`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`, `VACUUM`, `OPTIMIZE`, `RESTORE`, `INSERT … BY NAME` and `REPLACE WHERE`, the option `replaceWhere`, and the same by way of `DeltaTable`
- `EXPLAIN` and `explain()` say whether a statement is well formed and its query works. They show no plan.
- simple steps of an RDD, and some of [what programs ask of the JVM](#what-programs-ask-of-the-jvm)
- 460 of the 485 names that `SHOW FUNCTIONS` lists in Spark 4.0.1. Some are refused for some types or options; the error says which.

## Functions that are refused

| | |
|---|---|
| Avro and Protobuf | `from_avro`, `to_avro`, `schema_of_avro`, `from_protobuf`, `to_protobuf` |
| XML (the `xpath` functions work) | `from_xml`, `to_xml`, `schema_of_xml` |
| sketches (`approx_count_distinct` works) | `hll_sketch_agg`, `hll_sketch_estimate`, `hll_union`, `hll_union_agg` |
| calls of Java | `java_method`, `reflect`, `try_reflect` |
| about the file, the user or Spark itself | `input_file_name`, `input_file_block_start`, `input_file_block_length`, `current_user`, `session_user`, `user`, `version`, `sql_keywords` |
| collations | `collate`, `collations` |

`tests/support.py` checks that each of them is still refused. `make_interval`, `try_make_interval` and `make_ym_interval` work inside a query, but `collect()` refuses their values: cast them to STRING.

## Other things that are missing

| | |
|---|---|
| DataFrames | `freqItems`, `sameSemantics`, `semanticHash`, `writeTo`, `applyInArrow`, `cogroup`, Python table functions (`udtf`) |
| the JVM | what is behind `spark._jvm` and the like and is not in [the table below](#what-programs-ask-of-the-jvm); `df.rdd` beyond simple steps such as `map`, `zipWithIndex`, `sortBy`, `reduce` and `toDF`, and whatever depends on the parts of an RDD |
| streaming | `readStream`, `withWatermark`, `dropDuplicatesWithinWatermark` |
| SQL | scripts (`BEGIN … END`), `SELECT TRANSFORM` with its other names `MAP` and `REDUCE`, `FROM … INSERT INTO`, `CACHE TABLE`, `SHOW FUNCTIONS`, `DESCRIBE FUNCTION`, `TABLESAMPLE`, `WITH RECURSIVE` |
| files | orc, xml, avro, jdbc; `{a,b}` and `[ab]` in paths; `CLONE` and the change-data feed of Delta; folders of Delta with deletion vectors or whose log no longer begins at version 0 |
| sizes | a single value of more than 64 MB, a range of more than 1,000,000,000 rows, more than 1,000,000 partitions |

`explain()` and `EXPLAIN` check the statement and say that there is no plan. `tests/support.py` checks that every name of this table is still refused.

What ferrorod answers in another way than Spark is in [differences.md](differences.md).

## Settings of Spark

A setting that has another value than the usual one is refused where somebody reads it, with its name, and nowhere else. Questions that do not get there are answered as if it were not there. Who reads which setting is one table, `src/functions/settings.blood`; the law behind it is proved in `spec/Settings.lean`. `tests/settings.py` has asked Spark 573 questions with 293 settings each.

| settings | what is refused with another value |
|---|---|
| `spark.sql.files.maxPartitionBytes`, `openCostInBytes`, `minPartitionNum`, `maxPartitionNum` | reading several files, or one of more than 4 MB, unless the value still has room for all of them together |
| `spark.sql.files.maxRecordsPerFile` | writing more rows than that |
| `spark.sql.files.ignoreCorruptFiles`, `ignoreMissingFiles`, `spark.sql.parquet.mergeSchema` | files that are broken, gone or have several schemas |
| `spark.sql.parquet.*` about moments, bytes and days before 1582 | files of Parquet with such columns or days |
| `spark.sql.parquet.compression.codec` | writing files of Parquet at a path |
| `spark.sql.sources.partitionOverwriteMode` = `dynamic` | overwriting a table or a folder that has partitions and is there |
| `spark.sql.legacy.timeParserPolicy` | a pattern for dates that the old classes of Java may take in another way, a date that the new ones cannot read, and dates in CSV and JSON. `yyyy-MM-dd HH:mm:ss` and the like are answered |
| `spark.sql.timestampType` | the word `TIMESTAMP` in SQL and in a schema, `to_timestamp` and its like |
| `spark.sql.caseSensitive` = `true` | questions where two names differ only in capital letters, or a name is not written as its column |
| `spark.sql.groupByOrdinal`, `orderByOrdinal`, `groupByAliases`, `lateralColumnAlias.enableImplicitResolution`, `retainGroupColumns` | `GROUP BY 1`, `ORDER BY 1`, the name of an item in `GROUP BY` or beside it, `groupBy().agg()` |
| `spark.sql.crossJoin.enabled` = `false` | every inner or outer join but `CROSS JOIN`, and `MERGE`: Spark looks for a condition only after it has put constants in place |
| `spark.databricks.delta.properties.defaults.*` | the versions of the protocol. Of the others a new table gets the property |
| `spark.sql.storeAssignmentPolicy` | a value of another type than its column, in `INSERT`, `UPDATE` and `MERGE` |
| those of the parser, such as `spark.sql.ansi.doubleQuotedIdentifiers`, `spark.sql.parser.escapedStringLiterals` | the texts that they are about |
| `spark.sql.legacy.*` about one function, such as `sizeOfNull` | that function |

A setting that is not in the table, and some that change most answers, such as `spark.sql.stableDerivedColumnAlias.enabled`, are refused for every question. A view keeps the settings of its creation for what Spark decides when it looks at a plan, and reads the others when its rows are wanted.

`${name}` in SQL is where Spark puts the value of a setting, before it reads any of the text, so that this also happens in a string and a comment. It is refused, and is a text with `spark.sql.variable.substitute` = `false`. So it is with `${kind:name}` for the kinds `env`, `system`, `spark`, `sparkconf`, `hivevar` and `hiveconf`. Anything else, such as `${a b}` and `${other:name}`, is a text in Spark too.

## Classic Spark or Spark Connect

What a name in a DataFrame means after the view of that name was replaced is not the same in both. With a master, as in `SparkSession.builder.master("local[2]")`, PySpark starts classic Spark: a DataFrame reads the view that was there when it was made. Spark Connect, which is also what serverless compute of Databricks has, looks for the name when the rows are asked for, so the same program gets the rows of the new view, or an error if the view was dropped.

`ferrorod run` follows what the program asks PySpark for: the first, or the second with `.config("spark.api.mode", "connect")` or `SPARK_API_MODE=connect`. To see whether a suite depends on it, run it both ways. In both, a view that is made from a DataFrame keeps what it read then. Spark Connect has a cache of plans, which for a while gives the older rows of a view that was dropped; here that is an error at once.

## What programs ask of the JVM

There is none, but `ferrorod run` answers these. Anything else behind `_jvm`, `_jsc`, `_jdf` and `_jsparkSession` fails with `JVM_ATTRIBUTE_NOT_SUPPORTED` and the name that is not there.

| | |
|---|---|
| `spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)` | Fails with `ParseException` when the text is no SQL. Names are not looked up. What it gives back has no text. A statement that ferrorod does not know is refused, and not called wrong. |
| `df._jdf.queryExecution().analyzed()` and `.optimizedPlan()`, with `.toString()` | See [plans](#plans). |
| `spark.sparkContext.accumulator(…)` | See [accumulators](#accumulators). |
| `spark._jvm.org.apache.hadoop.fs.Path`, `FileSystem.get`, `path.getFileSystem(conf)` | Files of this computer: `listFiles`, `listStatus`, `getFileStatus`, `exists`, and of each `getPath`, `getLen`, `isFile`, `isDirectory`, `getModificationTime`. `s3a:` and others are refused. An error of Java is a `Py4JJavaError` where Py4J is installed, else a `RuntimeError` with its name. |
| `spark._jsc.hadoopConfiguration()` | `get`, `set`, `unset`. Nothing reads it. |
| `spark._jsc.getPersistentRDDs()` | `size()` and `values()`: one for each different plan that `cache()` was called for and somebody has read, and for each checkpoint. |
| `….delta.DeltaLog.clearCache()` | does nothing |

`df.inputFiles()` gives the files of a folder or table of Delta that belong to its version, and no others. Below a filter, a limit or an aggregate without keys Spark leaves out files by what it knows of each; there it is refused, and so it is for a table without a `LOCATION`, which is in memory.

### Plans

The text is not a copy of what Spark would print. It is drawn from the steps that ferrorod itself takes, in the words of Spark: `Project`, `Filter`, `Window`, `Aggregate`, `Join`, `Sort`, `Union`, `Relation` and others, with columns as `name#id`. These things are true about it:

- `analyzed()` has every step of the DataFrame, and `Filter` stands in it only if there is a condition. After `localCheckpoint()` there are no steps before it: the plan is one leaf, `LogicalRDD`.
- `optimizedPlan()` leaves out the columns, windows, aggregates and Python functions that nobody reads. ferrorod really does not work them out: what draws the plan and what runs the query ask the same function.
- A column has the same number wherever it is only passed on, also through a view, a subquery and the steps after `spark.sql(…)`. Several stars, `s.*` and an item that makes several columns are drawn column by column.

Spark's smaller plan does more: it moves filters down, folds `1 = 1`, adds `isnotnull` and joins neighbours. ferrorod does not claim that. Above a window or a `GROUP BY` it asks the filter afterwards, and below a join only where it sees at run time that this is cheaper, so a text with the filter further down would not be true. A test of where Spark puts a filter tests Spark's optimizer, and needs Spark; a test of the rows does not. A view, a query of `WITH` and what stands under `repartition` are worked out whole, so their columns stay in the text. Pivot, grouping sets, functions that make tables and views in a database are refused, and so is `executedPlan()`.

### Accumulators

A function that has an accumulator with it runs once for each row and never twice as a check. `.value` is the number that Spark has, or it fails and says why only Spark knows it. Then the rows are right all the same, and the program can go on counting after it set the value, such as `counter.value = 0`.

There is a value for selected columns, `groupBy`, `distinct`, `union` with other rows, `mapInPandas`, writing and `localCheckpoint()`. A column that nobody reads counts nothing. Rows of a DataFrame with `cache()` count once, until `unpersist()`.

There is none where the number depends on how Spark runs the plan. Spark promises the number only for functions that an action runs itself, such as `foreach`, and says that in a transformation an update may count more than once. What Spark 4.0 was seen to do with `n` rows: `n` and once more each row that passes for a filter on the function's own column, only the rows that pass for a filter on another one, `2n` for a sort, and for `take` and `limit` numbers that follow no rule. ferrorod has no value here:

- below a sort, a filter, a join or a pivot, and with `take`, `first`, `show` and `limit`
- where Spark may find a way around the column: a part of a `struct`, `count(x)` of what is never NULL, `coalesce` and `CASE` with fixed values
- when the same DataFrame with a `groupBy`, a window or `repartition` is asked for its rows again, or when it was asked before `cache()`
- for the same call twice in a plan, for a function in a view, and after an action that failed

A function in pandas with an accumulator is refused where only Spark knows which rows it gets together.

## When assertDataFrameEqual fails

Without `checkRowOrder` PySpark sorts both tables as text and compares them by position. So it fails tables that are equal within its tolerance: 10.0 and 9.9999999999 stand on other sides of 5.0. Under `ferrorod run` it fails too, as the same test would fail in Spark, and the error says more at its end:

    ferrorod: the tables are equal within rtol=1e-05 and atol=1e-08: each row has a partner of its own. Spark sorts the rows as text and compares them by position, and so it compared
      expected  Row(x=5.0, s='b')
      with      Row(x=10.0, s='a')
      and not   Row(x=5.0, s='b')
    To pass here and in Spark, sort by what is exact: assertDataFrameEqual(actual.orderBy('s'), expected.orderBy('s'), checkRowOrder=True)

If the tables do differ, it names a row that can be paired with none, the nearest one and the cells that differ, or some rows that have too few partners for all of them. With `checkRowOrder=True` it names the cells that differ. Two cells are equal when PySpark's own comparison says so; for it NaN is equal to every number.

`FERROROD_MATCH_ROWS=1` lets tables pass in which each row has a partner, and `ferrorod run` says at its end in which lines that was so. Real Spark still fails there.

An assertion that passes is not looked at. After one that failed, the search may take as long again as the assertion, beyond one look at each cell. It needs more only where several columns with a tolerance are close together in many rows and no exact column tells them apart, and then it says that it was stopped. The rules are in `spec/Rows.lean`. PySpark 4.0 cannot load `pyspark.pandas` beside pandas 3, and then every such assertion ends in an `ImportError`, in Spark as well.

## Memory

`FERROROD_MEMORY=6` lets the questions of one server take 6 GB, and without it they may take three quarters of the machine. What a large step needs it reads from files a part at a time, so a small limit makes a program slower and does not stop it:

- Rows between two steps, and those of `checkpoint` and `localCheckpoint`, are in files of the server in `TMPDIR`. A filter, a new column, a `UNION` or a `LIMIT` reads them batch by batch.
- A join, `GROUP BY`, `distinct`, `dropDuplicates`, a window and a sort look at their keys and the numbers of the rows only. When the keys are too large as well, they are divided by hash or by ranges and worked out part by part. The answer and the order of its rows are the same.

What still has to be in memory at once: the number of each row at 8 bytes, several times over in a join or a sort; one group of `collect_list`, `collect_set` or `string_agg`; one partition of a window; the rows that a client asks for with `collect` or `toPandas`; and steps that cannot be divided yet, such as a table of Delta, `GROUPING SETS`, `PIVOT`, a join without a key that is equal on both sides, and Parquet with `partitionBy`. When such a step finds no room the question ends with `UNABLE_TO_ACQUIRE_MEMORY`, which says what needed it and how much. The session goes on.

The limit is asked before a step takes something large, and is no wall. A step takes up to an eighth of what is left, and never less than 32 MB, and what it makes of that, on every core, is not counted before it is there. A server with a limit of 1 GB was seen with 1.35 GB in use, and with a limit of 0.3 GB with 0.9. What counts is what the server has really in use; memory that it gave back counts no more, even if the system still shows it. The processes for Python functions are not in it: each takes about 0.1 GB, and there are at most as many as cores on the whole machine.

With `FERROROD_MEMORY=0` there is no limit, and everything stays in memory.

Large tables go other ways than small ones, with the same answers. [Which, and from which size](paths.md); `FERROROD_PATHS=large` or `small` takes one way for all.

## OPTIMIZE and RESTORE

`OPTIMIZE t WHERE … ZORDER BY (…)` and `RESTORE TABLE t TO VERSION AS OF` or `TIMESTAMP AS OF` change folders on the disk, and Spark reads them afterwards. Where the answers differ from Spark:

- A table in memory has no files. Their numbers and sizes are NULL, and `OPTIMIZE` is refused when the number of files would decide whether there is anything to do.
- `ZORDER BY` sorts by the columns one after the other and not along a Z curve. A field of a struct is refused.
- A time in `RESTORE` is one of the session. Spark reads it in the zone of its JVM in some places.
- `RESTORE` in memory over a change of the properties is refused.

## The dialect of Databricks

`FERROROD_DIALECT=databricks` takes SQL as Databricks does, for tests that would else need a warehouse: catalogs (`FERROROD_CATALOGS=dev,prod` names those that are there), temporary tables, `QUALIFY`, `try_to_date`, `charindex`, `j:a.b[0]`, and Delta for a table without `USING`. `tests/databricks` shows what is tested. No answer of a real warehouse stands behind it for every change, as it does for Spark.
