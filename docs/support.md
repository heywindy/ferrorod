# What works and what does not

What ferrorod cannot answer exactly as Spark does it refuses with `UNSUPPORTED_FEATURE` and the name of what is missing. Such a question can be [recorded from a real Spark](recording.md) once. Not on this page and refused, or answered differently? [Tell us](https://github.com/heywindy/ferrorod/issues/new/choose).

## Versions

| | tested for every change | tried once by hand (2026-12-31) |
|---|---|---|
| PySpark | `pyspark-client` 4.0.5 | `pyspark` 4.0.1, the 30 tests of `tests/suite` |
| Python | 3.12 | |
| beside it | pandas 3.1.2, pyarrow 27.0.0, numpy 2.6.0, grpcio 1.86.1 | |
| system | macOS 26 on Apple silicon, Ubuntu 24.04 on x86-64 | |

The answers are those of Spark 4.0.1 with Delta 4.0.0. Nobody has tried other versions of PySpark or Python.

## Works

- SQL and DataFrames: joins, groups, windows, subqueries, `LATERAL`, `PIVOT`, `MERGE`, SQL functions, variables, `EXECUTE IMMEDIATE`, parameters
- VARIANT, and arrays, maps and structs inside each other
- functions in Python: `udf`, `pandas_udf`, `mapInPandas`, `mapInArrow`, `applyInPandas`
- files: csv, json, parquet, text, and folders of Delta
- tables of Delta in memory: `MERGE`, `UPDATE`, `DELETE`, `VERSION AS OF`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`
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
| DataFrames | `explain`, `freqItems`, `inputFiles`, `sameSemantics`, `semanticHash`, `writeTo`, `applyInArrow`, `cogroup`, Python table functions (`udtf`) |
| the JVM | `df.rdd` and `spark._jvm`, for which PySpark says "do not use Spark Connect"; `sparkContext` beyond its settings |
| streaming | `readStream`, `withWatermark`, `dropDuplicatesWithinWatermark` |
| SQL | `EXPLAIN`, `CACHE TABLE`, `SHOW FUNCTIONS`, `DESCRIBE FUNCTION`, `TABLESAMPLE`, `WITH RECURSIVE` |
| SQL, with a syntax error instead of `UNSUPPORTED_FEATURE` | scripts (`BEGIN … END`), `SELECT TRANSFORM` |
| files | orc, xml, avro, jdbc; SQL that changes a folder of Delta; deletion vectors |
| known mistake | `count_min_sketch` with a confidence of 1 does not end, where Spark has an error |

One difference is meant: a DataFrame or view always reads what a table holds now. A Spark with a JVM may keep to the files that it found earlier.
