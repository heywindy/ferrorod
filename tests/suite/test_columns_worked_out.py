"""The columns of a DataFrame that are worked out beside the program are those that the engine has for it. See `columns_rules` in python/beside.py.
FERROROD_COLUMNS=check asks the engine for each DataFrame of a program, and stops at a difference."""
import os
import pytest
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import functions as F, types as T

STEPS = {
    "alias": lambda d: d.alias("x"), "limit": lambda d: d.limit(1), "offset": lambda d: d.offset(1), "distinct": lambda d: d.distinct(),
    "without doubles": lambda d: d.dropDuplicates(d.columns[:1]), "sort": lambda d: d.orderBy("id", F.desc("n")), "partitions": lambda d: d.repartition(2), "hint": lambda d: F.broadcast(d),
    "names": lambda d: d.select("id", "n"), "large letters": lambda d: d.select("ID"), "all": lambda d: d.select("*"), "all and one": lambda d: d.select("*", "id"),
    "own column": lambda d: d.select(d["n"]), "another name": lambda d: d.select(F.col("id").alias("x y")), "with metadata": lambda d: d.select(F.col("id").alias("m", metadata={"a": 1})),
    "drop": lambda d: d.drop("n"), "drop nothing": lambda d: d.drop("nobody"), "renamed": lambda d: d.withColumnRenamed("id", "z"), "renamed to a second": lambda d: d.withColumnRenamed("id", "n"),
    "to": lambda d: d.toDF(*[f"c{i}" for i in range(len(d.columns))]), "filter": lambda d: d.filter("id > 0"), "with": lambda d: d.withColumn("w", F.col("n")),
}


def frames(spark):
    a = spark.createDataFrame([(1, "a", 2.0)], T.StructType([T.StructField("id", T.LongType(), False), T.StructField("n", T.StringType()), T.StructField("Up", T.DoubleType(), False)]))
    b = spark.createDataFrame([(1, "b")], T.StructType([T.StructField("id", T.LongType()), T.StructField("n", T.StringType(), False)]))
    told = b.select("id", F.col("n").alias("n", metadata={"comment": "q"}))
    # The copy shows the metadata, but not after the next step.
    return [a, b, a.join(b, a.id == b.id), told, told.withColumn("copy", F.col("n")), spark.range(3).withColumn("n", F.lit("x"))]


def said(make):
    """The columns, and what the engine says when it is asked for them; or the mistake."""
    def engine(d): return d._session.client.schema(d._plan.to_proto(d._session.client)).json()
    try: d = make(); types = d.schema.json()
    except PySparkException as e: return e
    assert types == engine(d)


@pytest.mark.parametrize("name", STEPS)
def test_one_step_and_one_more(spark, name):
    for d in frames(spark):
        if said(lambda: STEPS[name](d)) is not None: continue
        for top in STEPS.values(): said(lambda: top(STEPS[name](d)))


@pytest.mark.parametrize("how", ["inner", "left", "right", "outer", "left_semi", "left_anti"])
def test_joins_by_names(spark, how):
    for a in frames(spark):
        for b in frames(spark): said(lambda: a.join(b, "id", how)); said(lambda: a.alias("x").join(b.alias("y"), ["id", "n"], how))


def test_unions(spark):
    for a in frames(spark):
        for b in frames(spark): said(lambda: a.union(b)); said(lambda: a.unionByName(b)); said(lambda: b.unionByName(a, allowMissingColumns=True))


def test_a_mistake_shows_at_its_own_line(spark):
    d = spark.range(3).alias("a").limit(2)
    for wrong in (lambda: d.select("nobody"), lambda: d.orderBy("nobody"), lambda: d.join(d, "nobody"), lambda: d.limit(-1), lambda: d.toDF("a", "b")):
        with pytest.raises(AnalysisException): wrong()


def test_the_engine_is_not_asked_for_steps_that_cannot_be_wrong(spark):
    def asked(): return sum(int(line.split(" ", 1)[0]) for line in spark.conf.get("ferrorod.schema.ways").split("\n") if line)
    if os.environ.get("FERROROD_COLUMNS"): pytest.skip("it is asked for all")
    d = spark.createDataFrame([(1, 2)], "id int, v int").filter("id > 0"); e = d.withColumnRenamed("v", "w")
    before = asked()
    for i in range(5): assert d.alias("a").select("id", "v").join(e.limit(i), "id", "left").distinct().columns == ["id", "v", "w"]
    assert asked() == before


def asked(spark): return sum(int(line.split(" ", 1)[0]) for line in spark.conf.get("ferrorod.schema.ways").split("\n") if line)


def built(spark, table, k):
    """What a test of a program does again and again, with rows of its own."""
    d = spark.createDataFrame([(k, "a", 2.0)], "id long, n string, v double") if table is None else spark.table(table)
    e = d.withColumn("w", F.col("v") * 2).filter(d["id"] > 0).withColumn("r", F.when(F.col("w") > 1, F.upper("n")).otherwise("q"))
    g = e.groupBy("n").agg(F.sum("w").alias("s"), F.count("*").alias("k"))
    return e.join(g, e["n"] == g["n"], "left").select(e["id"], g["s"], (g["k"] + 1).alias("one more"))


@pytest.mark.parametrize("table", [None, "meant_view", "meant_table"])
def test_the_same_steps_over_the_same_columns_are_asked_for_once(spark, table):
    if os.environ.get("FERROROD_COLUMNS") or os.environ.get("FERROROD_PATHS") == "large": pytest.skip("it is asked for all, or nothing is remembered")
    d = spark.createDataFrame([(1, "a", 2.0)], "id long, n string, v double")
    d.createOrReplaceTempView("meant_view"); d.write.mode("overwrite").saveAsTable("meant_table")
    first = built(spark, table, 1); types = first.schema
    before = asked(spark)
    for k in range(5): assert built(spark, table, k).schema == types
    # The table itself is another one each time.
    assert asked(spark) - before == (0 if table is None else 5)
    said(lambda: built(spark, table, 1))
    spark.sql("drop table meant_table"); spark.catalog.dropTempView("meant_view")


def test_what_differs_is_asked_for(spark):
    """Pairs that agree in the step or in the columns below it, and mean something else."""
    one = lambda: spark.createDataFrame([(1, 2)], "id int, n int")
    for a, b in (
        # The same names and types, and another alias or a column that only the steps below have.
        (lambda: one().alias("a").select("a.id"), lambda: one().alias("b").select("a.id")), (lambda: one().select("id").filter("n > 1"), lambda: one().select("id").select("id").drop("n").limit(3).filter("n > 1")),
        (lambda: one().select("id").filter("n > 1"), lambda: spark.createDataFrame([(1,)], "id int").filter("n > 1")),
        # The same DataFrame on both sides, or another one of the same kind.
        (lambda: (lambda x: x.join(x, x["id"] == x["id"]))(one()), lambda: (lambda x, y: x.join(y, x["id"] == y["id"]))(one(), one())),
        (lambda: (lambda x: x.join(x.filter("id > 0"), x["id"] == 1).select(x["n"]))(one()), lambda: (lambda x, y: x.join(y.filter("id > 0"), x["id"] == 1).select(x["n"]))(one(), one())),
        (lambda: (lambda x, y: x.join(y, "id").select(x["n"]))(one(), one()), lambda: (lambda x, y: x.join(y, "id").select(y["n"]))(one(), one())),
        (lambda: (lambda x, y: x.join(y, "id").select(x["n"]))(one(), one()), lambda: (lambda x, y: x.join(y, "id").select("n"))(one(), one())),
    ):
        for make in (a, b, a, b): said(make)


def test_what_is_set_is_part_of_the_meaning(spark):
    d = lambda: spark.createDataFrame([(None, None)], "Id decimal(38,18), n decimal(38,18)")
    try:
        for value in ("true", "false", "true", "false"):
            spark.conf.set("spark.sql.decimalOperations.allowPrecisionLoss", value); said(lambda: d().select((F.col("n") * F.col("Id")).alias("x")))
            spark.conf.set("spark.sql.caseSensitive", value); said(lambda: d().select("ID"))
            spark.sql(f"set spark.sql.ansi.enabled = {value}"); said(lambda: d().select((F.col("n") + F.lit("1")).alias("x")))
        for kind in ("int", "string", "array<int>"):
            spark.udf.register("meant", lambda x: None, kind); said(lambda: d().select(F.expr("meant(n)").alias("x"))); said(lambda: d().select(F.call_function("meant", F.col("n")).alias("x")))
        for value in ("1", "'a'", "1.5"):
            spark.sql(f"declare or replace variable meant_value = {value}"); said(lambda: d().select(F.expr("meant_value").alias("x")))
            spark.sql(f"create or replace temp view meant_view as select {value} as v"); said(lambda: d().select(F.expr("(select max(v) from meant_view)").alias("x"))); said(lambda: spark.table("meant_view").select("v"))
    finally:
        for name in ("spark.sql.decimalOperations.allowPrecisionLoss", "spark.sql.caseSensitive", "spark.sql.ansi.enabled"): spark.conf.unset(name)
        spark.sql("drop temporary variable if exists meant_value"); spark.catalog.dropTempView("meant_view")


def test_a_mistake_is_never_remembered(spark):
    for _ in range(3):
        d = spark.createDataFrame([(1, 2)], "id int, n int")
        for wrong in (lambda: d.withColumn("x", F.col("nobody")), lambda: d.filter(F.col("n") + 1), lambda: d.groupBy("id").agg(F.col("n")), lambda: spark.sql("select nobody from {d}", d=d), lambda: spark.sql("select nobody"), lambda: spark.sql("selec 1")):
            with pytest.raises(PySparkException): wrong()
