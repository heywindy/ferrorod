"""INSERT … PARTITION for a table of Delta. Every answer here is what Spark 4.0.1 with Delta 4.0 gave."""
import pytest

ONE, TWO = "id int, d string", "id int, d string, e int"


@pytest.fixture
def table(spark):
    made = []

    def make(columns, by, rows):
        name = f"parted{len(made)}"
        made.append(name)
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"CREATE TABLE {name} ({columns}) USING delta PARTITIONED BY ({by})")
        spark.sql(f"INSERT INTO {name} VALUES {rows}")
        return name
    yield make
    for name in made: spark.sql(f"DROP TABLE {name}")


def left(spark, name): return sorted(map(str, (tuple(r) for r in spark.table(name).collect())))
def last(spark, name): return spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()


@pytest.mark.parametrize("rest, after, predicate", [
    ("(d='x') SELECT 9", ["(2, 'y')", "(3, None)", "(9, 'x')"], "(d <=> 'x')"),
    ("(D='x') VALUES (9),(10)", ["(10, 'x')", "(2, 'y')", "(3, None)", "(9, 'x')"], "(d <=> 'x')"),
    ("(d='z') SELECT 9", ["(1, 'x')", "(2, 'y')", "(3, None)", "(9, 'z')"], "(d <=> 'z')"),
    ("(d='x') SELECT 9 WHERE false", ["(2, 'y')", "(3, None)"], "(d <=> 'x')"),
    ("(d=null) SELECT 9", ["(1, 'x')", "(2, 'y')", "(9, None)"], "(d IS NULL)"),
    ("(d=5) SELECT 9", ["(1, 'x')", "(2, 'y')", "(3, None)", "(9, '5')"], "(d <=> '5')"),
    ("(d='x') (id) SELECT 9", ["(2, 'y')", "(3, None)", "(9, 'x')"], "(d <=> 'x')"),
    ("(d='x') BY NAME SELECT 9 id", ["(2, 'y')", "(3, None)", "(9, 'x')"], "(d <=> 'x')"),
    ("(d='x') SELECT id + 1 FROM parted0 WHERE d = 'x'", ["(2, 'x')", "(2, 'y')", "(3, None)"], "(d <=> 'x')"),
    ("(d) SELECT 9, 'x'", ["(9, 'x')"], None)])
def test_one_partition(spark, table, rest, after, predicate):
    t = table(ONE, "d", "(1,'x'),(2,'y'),(3,null)")
    spark.sql(f"INSERT OVERWRITE {t} PARTITION {rest}")
    assert left(spark, t) == after
    deed = last(spark, t)
    assert (deed.version, deed.operation, deed.operationParameters.get("predicate"), deed.isBlindAppend) == (2, "WRITE", predicate, False)


@pytest.mark.parametrize("rest, after, predicate", [
    ("(d='x', e=1) SELECT 9", ["(2, 'x', 2)", "(3, 'y', 1)", "(9, 'x', 1)"], "((d <=> 'x') AND (e <=> 1))"),
    ("(e='1', d='x') SELECT 9", ["(2, 'x', 2)", "(3, 'y', 1)", "(9, 'x', 1)"], "((e <=> 1) AND (d <=> 'x'))"),
    ("(d='x') SELECT 9, 5", ["(3, 'y', 1)", "(9, 'x', 5)"], "(d <=> 'x')"),
    ("(e=1) SELECT 9, 'q'", ["(2, 'x', 2)", "(9, 'q', 1)"], "(e <=> 1)"),
    ("(d, e=1) SELECT 9, 'q'", ["(2, 'x', 2)", "(9, 'q', 1)"], "(e <=> 1)"),
    ("(d='x') (e, id) SELECT 5, 9", ["(3, 'y', 1)", "(9, 'x', 5)"], "(d <=> 'x')"),
    ("(d='x') (id) SELECT 9", ["(3, 'y', 1)", "(9, 'x', None)"], "(d <=> 'x')"),
    ("(e, d) SELECT 9, 'q', 7", ["(9, 'q', 7)"], None)])
def test_two_partitions(spark, table, rest, after, predicate):
    t = table(TWO, "d, e", "(1,'x',1),(2,'x',2),(3,'y',1)")
    spark.sql(f"INSERT OVERWRITE {t} PARTITION {rest}")
    assert left(spark, t) == after
    assert last(spark, t).operationParameters.get("predicate") == predicate


def test_more_rows_for_two_partitions(spark, table):
    t = table(TWO, "d, e", "(1,'x',1)")
    spark.sql(f"INSERT INTO {t} PARTITION (e=1, d='y') SELECT 9")
    spark.sql(f"INSERT INTO {t} PARTITION (d='y', e) SELECT 8, 5")
    assert left(spark, t) == ["(1, 'x', 1)", "(8, 'y', 5)", "(9, 'y', 1)"]


def test_a_partition_that_is_the_first_column(spark, table):
    t = table("d string, id int, v int", "d", "('x',1,1),('y',2,2)")
    spark.sql(f"INSERT INTO {t} PARTITION (d='x') SELECT 7, 8")
    assert left(spark, t) == ["('x', 1, 1)", "('x', 7, 8)", "('y', 2, 2)"]
    spark.sql(f"INSERT OVERWRITE {t} PARTITION (d='x') SELECT id, v FROM {t} WHERE d = 'y'")
    assert left(spark, t) == ["('x', 2, 2)", "('y', 2, 2)"]


@pytest.mark.parametrize("kind, value, predicate", [
    ("bigint", "'7'", "(d <=> 7L)"), ("smallint", "7", "(d <=> 7S)"), ("int", "-7", "(d <=> -7)"), ("date", "'2024-01-01'", "(d <=> DATE '2024-01-01')"), ("double", "2", "(d <=> 2.0D)"),
    ("float", "1.5", "(d <=> CAST('1.5' AS FLOAT))"), ("decimal(8,2)", "1.555", "(d <=> 1.56BD)"), ("timestamp", "'2024-01-01 01:00:00'", "(d <=> TIMESTAMP '2024-01-01 01:00:00')"), ("string", "1.50", "(d <=> '1.50')")])
def test_types(spark, table, kind, value, predicate):
    t = table(f"id int, d {kind}", "d", "(1, null)")
    spark.sql(f"INSERT OVERWRITE {t} PARTITION (d={value}) SELECT 9")
    assert last(spark, t).operationParameters["predicate"] == predicate and [r.id for r in spark.table(t).orderBy("id").collect()] == [1, 9]


@pytest.mark.parametrize("rest, error", [
    ("(d='x') SELECT 'q'", "CAST_INVALID_INPUT"), ("(q='x') SELECT 9", "NON_PARTITION_COLUMN"), ("(id=1) SELECT 'x'", "NON_PARTITION_COLUMN"), ("(d=concat('x','')) SELECT 9", "PARSE_SYNTAX_ERROR"), ("(d=x) SELECT 9", "PARSE_SYNTAX_ERROR"),
    ("(d='x', d='y') SELECT 9", "DUPLICATE_KEY"), ("(d='x') (id, d) SELECT 9, 'x'", "STATIC_PARTITION_COLUMN_IN_INSERT_COLUMN_LIST"), ("(d='x') SELECT 9, 8", "_LEGACY_ERROR_TEMP_DELTA_0007"),
    ("(d='') SELECT 9", "UNSUPPORTED_FEATURE")])
def test_errors_change_nothing(spark, table, rest, error):
    t = table(ONE, "d", "(1,'x')")
    with pytest.raises(Exception) as e: spark.sql(f"INSERT OVERWRITE {t} PARTITION {rest}")
    assert e.value.getCondition() == error and left(spark, t) == ["(1, 'x')"]


def test_a_number_is_read_as_a_text(spark, table):
    t = table("id int, d int", "d", "(1, 1)")
    for how in ("INTO", "OVERWRITE"):
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"): spark.sql(f"INSERT {how} {t} PARTITION (d=1.0) SELECT 9")


def test_constraints(spark, table):
    t = table("id int not null, d string", "d", "(1,'x')")
    spark.sql(f"ALTER TABLE {t} ADD CONSTRAINT c CHECK (id > 0)")
    for bad in ("-1", "CAST(null AS int)"):
        with pytest.raises(Exception) as e: spark.sql(f"INSERT OVERWRITE {t} PARTITION (d='x') SELECT {bad}")
        assert e.value.getCondition() == "DELTA_REPLACE_WHERE_MISMATCH"
    assert left(spark, t) == ["(1, 'x')"]
