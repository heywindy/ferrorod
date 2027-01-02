"""What a TIMESTAMP_NTZ gives in zones whose clocks are put forward and back: it is what a clock showed, and only what Spark turns into a TIMESTAMP goes through the zone of the session.

usage: ferrorod run python walls.py ours     compares with walls.json
       walls.py spark                        with a real Spark 4.0: writes its answers there

Each zone has an hour or a half that its clocks skip, and one that they show twice. An entry is the zone, the question and the answers, one for each row."""
import json, os, re, shutil, sys, tempfile
from pyspark.sql import SparkSession, functions as F

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "walls.json")
ZONES = ["UTC", "America/New_York", "Australia/Lord_Howe"]
ROWS = ["2024-03-10 02:30:00", "2024-03-10 03:10:00", "2024-11-03 01:30:00", "2024-10-06 02:10:15.25", "2024-04-07 01:45:00", "2024-02-29 12:00:00.5", None]
UNITS = ["YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND"]
OTHER = "TIMESTAMP_NTZ '2024-03-09 02:45:00'"
ONE = (
    # A part of the clock or of its day.
    "hour(z)", "minute(z)", "second(z)", "year(z)", "quarter(z)", "month(z)", "day(z)", "dayofyear(z)", "dayofweek(z)", "weekday(z)", "weekofyear(z)", "last_day(z)", "dayname(z)", "monthname(z)", "to_date(z)", "date(z)",
    *(f"extract({u} FROM z)" for u in ("YEAR", "WEEK", "DAY", "DOW", "HOUR", "MINUTE", "SECOND")), *(f"date_part('{u}', z)" for u in ("MONTH", "HOUR", "MINUTE", "SECOND")), "datepart('HOUR', z)",
    *(f"date_trunc('{u}', z)" for u in UNITS), "trunc(z, 'MM')", "date_format(z, 'yyyy-MM-dd HH:mm:ss')", "date_format(z, 'HH')", "date_format(z, 'XXX')",
    # Casts, and the way there and back.
    "CAST(z AS STRING)", "z || ''", "concat(z, 'x')", "CAST(z AS DATE)", "CAST(z AS TIMESTAMP)", "CAST(CAST(z AS TIMESTAMP) AS TIMESTAMP_NTZ)", "CAST(CAST(z AS STRING) AS TIMESTAMP_NTZ)", "CAST(CAST(z AS DATE) AS TIMESTAMP_NTZ)",
    "TRY_CAST(z AS DATE)", "TRY_CAST(z AS TIMESTAMP)", "CAST(array(z) AS ARRAY<STRING>)", "CAST(struct(z) AS STRING)", "CAST(map('a', z) AS STRING)", "CAST(array(z) AS ARRAY<TIMESTAMP>)", "CAST(array(z) AS ARRAY<DATE>)",
    "to_timestamp(z)", "to_timestamp_ntz(z)", "to_timestamp_ltz(z)", "unix_timestamp(z)", "to_unix_timestamp(z)", "unix_micros(CAST(z AS TIMESTAMP))", "to_char(z, 'HH:mm')", "to_varchar(z, 'HH:mm')", "format_string('%s', z)",
    # With an interval, or another one.
    *(f"z {op} INTERVAL {i}" for op in "+-" for i in ("'1' HOUR", "'30' MINUTE", "'1' DAY", "'24' HOUR", "'1' MONTH", "'1 1' DAY TO HOUR", "1 DAY 1 HOUR")),
    *(f"timestampadd({u}, {n}, z)" for u in UNITS for n in (1, -3)), *(f"timestampdiff({u}, {OTHER}, z)" for u in UNITS), *(f"timestampdiff({u}, z, {OTHER})" for u in ("DAY", "HOUR", "MINUTE")), "dateadd(HOUR, 1, z)", "date_add(z, 1)",
    "datediff(z, DATE '2024-03-01')", "datediff(HOUR, TIMESTAMP_NTZ '2024-03-10 00:00:00', z)", "add_months(z, 1)", "next_day(z, 'MO')", "months_between(z, TIMESTAMP_NTZ '2024-01-10 02:30:00')", f"z - {OTHER}", "z - DATE '2024-03-01'", "z - TIMESTAMP '2024-03-09 02:45:00'", "z - CAST(z AS TIMESTAMP)",
    # Compared.
    "z = TIMESTAMP_NTZ '2024-03-10 02:30:00'", "z < TIMESTAMP_NTZ '2024-03-10 03:00:00'", "z = '2024-03-10 02:30:00'", "z < '2024-03-10 03:00:00'", "z > DATE '2024-03-10'", "z = TIMESTAMP '2024-03-10 03:30:00'", "z = CAST(z AS TIMESTAMP)", "z < TIMESTAMP '2024-03-10 03:20:00'",
    "z BETWEEN TIMESTAMP_NTZ '2024-03-10 02:00:00' AND TIMESTAMP_NTZ '2024-03-10 03:00:00'", "z IN (TIMESTAMP_NTZ '2024-03-10 02:30:00')", "greatest(z, TIMESTAMP_NTZ '2024-03-10 03:00:00')", "least(z, TIMESTAMP_NTZ '2024-03-10 03:00:00')", "coalesce(z, TIMESTAMP_NTZ '2024-03-10 02:30:00')",
    "coalesce(z, TIMESTAMP '2024-03-10 02:30:00')", "nullif(z, TIMESTAMP_NTZ '2024-03-10 02:30:00')", "CASE WHEN k > 1 THEN z ELSE TIMESTAMP_NTZ '2024-03-10 02:30:00' END", "array_contains(array(z), TIMESTAMP_NTZ '2024-03-10 02:30:00')", "array_max(array(z, TIMESTAMP_NTZ '2024-03-10 02:45:00'))",
    # Made, written and read.
    "make_timestamp_ntz(2024, 3, 10, 2, 30, 0)", "make_timestamp(2024, 3, 10, 2, 30, 0)", "to_timestamp_ntz('2024-03-10 02:30:00')", "to_timestamp_ntz('10/03/2024 02:30', 'dd/MM/yyyy HH:mm')", "hour(to_timestamp_ntz('2024-03-10 02:30:00'))", "hour('2024-03-10 02:30:00')", "hour(TIMESTAMP_NTZ '2024-03-10 02:30:00')",
    "hour(CAST(z AS STRING))", "minute(CAST(z AS STRING))", "hour(CAST(z AS TIMESTAMP))", "second(CAST(z AS TIMESTAMP))", "hour(CAST(z AS DATE))", "convert_timezone('America/New_York', 'UTC', z)", "convert_timezone('UTC', z)", "from_utc_timestamp(z, 'Asia/Tokyo')", "to_utc_timestamp(z, 'Asia/Tokyo')",
    "to_json(struct(z))", "to_json(array(z))", "to_csv(struct(z))", "from_json(to_json(struct(z)), 'z TIMESTAMP_NTZ')", "from_csv(to_csv(struct(z)), 'z TIMESTAMP_NTZ')", "from_json('{\"z\":\"2024-03-10T02:30:00\"}', 'z TIMESTAMP_NTZ')", "to_json(struct(z), map('timestampNTZFormat', 'HH:mm'))",
    "hash(z)", "xxhash64(z)", "sequence(z, z + INTERVAL '2' HOUR, INTERVAL '1' HOUR)", "sequence(z, z + INTERVAL '2' DAY, INTERVAL '1' DAY)", "typeof(z)", "transform(array(z), x -> hour(x))", "filter(array(z), x -> hour(x) = 2)", "struct(hour(z) h, z).h",
    # Beside something of another type, alone and inside of a list or a struct.
    "coalesce(z, 'x')", "if(k > 1, z, 'x')", "CASE WHEN k > 1 THEN z ELSE DATE '2024-03-10' END", "array(z, 'x')", "array(z, DATE '2024-03-10')", "map('a', z, 'b', 'x')", "nvl2(z, 'x', z)", "array(z, CAST(z AS TIMESTAMP))[0] = CAST(z AS TIMESTAMP)", "z IN ('2024-03-10 02:30:00', 'x')", "z IN ('2024-03-10 02:30:00')",
    "CAST(struct(z, CAST(z AS TIMESTAMP) l) AS STRING)", "CAST(array(array(z), array(CAST(z AS TIMESTAMP)))[0][0] AS STRING)", "CAST(named_struct('a', CAST(z AS TIMESTAMP), 'b', 1) AS STRUCT<a: TIMESTAMP, b: BIGINT>).a", "CAST(named_struct('a', z, 'b', 1) AS STRUCT<a: TIMESTAMP_NTZ, b: BIGINT>).a",
    "CAST(named_struct('a', z, 'b', 1) AS STRUCT<a: TIMESTAMP, b: BIGINT>).a", "CAST(named_struct('a', z, 'b', CAST(z AS TIMESTAMP)) AS STRUCT<a: STRING, b: TIMESTAMP>).b", "CAST(map('a', CAST(z AS TIMESTAMP)) AS STRING)", "concat_ws(',', z, 'x')", "TIMESTAMP '2024-03-09 02:45:00' - z", "CAST(z AS TIMESTAMP) - TIMESTAMP '2024-03-09 02:45:00'",
    "months_between(CAST(z AS TIMESTAMP), TIMESTAMP '2024-01-11 01:00:00')", "months_between(TIMESTAMP '2024-11-03 20:00:00', CAST(z AS TIMESTAMP))", "timestampadd(HOUR, 1, CAST(z AS TIMESTAMP))", "timestampadd(DAY, 1, DATE '2024-03-10')", "to_csv(struct(z, CAST(z AS TIMESTAMP) l, k))", "from_csv('', 'z TIMESTAMP_NTZ')", "from_csv('', 'z INT')", "to_csv(struct(z), map('nullValue', '-'))",
    "shown(z)", "same(z)", "hour(same(z))",
)
ALL = (
    "SELECT hour(z) h, count(*) n FROM t GROUP BY 1", "SELECT z, count(*) n FROM (SELECT z FROM t UNION ALL SELECT z FROM t) GROUP BY z", "SELECT a.k, b.k FROM t a JOIN t b ON a.z = b.z", "SELECT a.k, b.k FROM t a JOIN f b ON a.z = b.z", "SELECT a.k, b.k FROM t a JOIN t b ON hour(a.z) = hour(b.z)",
    "SELECT a.k, b.k FROM t a JOIN (SELECT k, CAST(z AS TIMESTAMP) z FROM t) b ON a.z = b.z", "SELECT min(z), max(z), count(DISTINCT z) FROM t", "SELECT k, z FROM f", "SELECT k, hour(z), CAST(z AS STRING) FROM f", "SELECT k FROM f WHERE z = TIMESTAMP_NTZ '2024-03-10 02:30:00'", "SELECT k FROM f WHERE hour(z) = 2",
    "SELECT k FROM f WHERE z < TIMESTAMP_NTZ '2024-03-10 03:00:00'", "SELECT k, z FROM j", "SELECT k, z FROM c", "SELECT k, row_number() OVER (ORDER BY z, k) r FROM t", "SELECT k, count(*) OVER (ORDER BY z RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW) r FROM t",
    "SELECT window.start, window.end, count(*) n FROM t GROUP BY window(z, '1 hour')", "SELECT window.start, count(*) n FROM t GROUP BY window(z, '1 day')", "SELECT session_window.start, session_window.end, count(*) n FROM t GROUP BY session_window(z, '1 hour')", "SELECT DISTINCT date_trunc('DAY', z) d FROM t",
    "SELECT z FROM t UNION SELECT CAST(z AS TIMESTAMP_NTZ) FROM t", "SELECT z FROM t UNION SELECT CAST(z AS TIMESTAMP) FROM t", "SELECT z FROM t EXCEPT SELECT z FROM f", "SELECT k, h FROM (SELECT k, hour(z) h FROM f) WHERE h = 2",
    "SELECT z FROM t UNION ALL SELECT 'x'", "SELECT z FROM t INTERSECT SELECT CAST(z AS STRING) FROM t", "SELECT array(z) a FROM t UNION ALL SELECT array(CAST(z AS STRING)) FROM t", "SELECT a[0] = CAST(z AS TIMESTAMP) FROM (SELECT array(z) a, z FROM t UNION ALL SELECT array(CAST(z AS TIMESTAMP)), z FROM t)",
    "SELECT * FROM (SELECT k, z FROM t WHERE k < 5) PIVOT (max(k) FOR z IN (TIMESTAMP_NTZ '2024-03-10 02:30:00' a, TIMESTAMP_NTZ '2024-03-10 03:10:00' b))", "SELECT k, lag(z) OVER (ORDER BY k) l, hour(lag(z) OVER (ORDER BY k)) h FROM t", "SELECT k, first_value(z) OVER (ORDER BY z DESC, k) l FROM t",
    "SELECT hour(max(z)) a, max(hour(z)) b FROM t", "SELECT hour(z) h, max(k) k FROM f GROUP BY hour(z) HAVING h = 2", "SELECT k FROM t WHERE minute(z) = 10 AND hour(z) = 2", "SELECT k FROM t ORDER BY hour(z), k LIMIT 3",
)


def answer(s, q):
    """What the program gets, a TIMESTAMP as the zone of the session shows it."""
    try:
        d = s.sql(q)
        for c, kind in d.dtypes:
            if kind == "timestamp": d = d.withColumn(c, F.col(c).cast("string"))
        return sorted(str(tuple(r)) for r in d.collect())
    except Exception as e:
        found = re.search(r"\[([A-Z][A-Z_.0-9]+)\]", str(e))
        return found.group(1) if found else type(e).__name__


def asked(s, folder):
    s.conf.set("spark.sql.session.timeZone", "UTC")
    rows = ", ".join(f"({i + 1}, {'NULL' if z is None else f'{z!r}'})" for i, z in enumerate(ROWS))
    s.sql(f"SELECT k, CAST(z AS TIMESTAMP_NTZ) z FROM VALUES {rows} v(k, z)").createOrReplaceTempView("t")
    s.udf.register("shown", str, "string")
    s.udf.register("same", lambda z: z, "timestamp_ntz")
    for zone in ZONES:
        s.conf.set("spark.sql.session.timeZone", zone)
        # Written and read in the zone.
        for view, form in (("f", "parquet"), ("j", "json"), ("c", "csv")):
            s.table("t").coalesce(1).write.mode("overwrite").format(form).save(f"{folder}/{view}")
            s.read.schema("k INT, z TIMESTAMP_NTZ").format(form).load(f"{folder}/{view}").createOrReplaceTempView(view)
        for q in (*(f"SELECT k, {e} x FROM t" for e in ONE), *(f"SELECT k, {e} x FROM f" for e in ONE[:3]), *ALL): yield zone, q, answer(s, q)


if __name__ == "__main__":
    folder = tempfile.mkdtemp()
    s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").config("spark.sql.ansi.enabled", "true").config("spark.ui.enabled", "false").getOrCreate()
    got = list(asked(s, folder))
    shutil.rmtree(folder)
    if sys.argv[1] == "spark":
        with open(BOOK, "w") as f: f.write("[\n" + ",\n".join(json.dumps(e) for e in got) + "\n]\n")
        sys.exit()
    want = {(zone, q): a for zone, q, a in json.load(open(BOOK))}
    bad = refused = 0
    for zone, q, a in got:
        if a == want[zone, q]: continue
        if a == "UNSUPPORTED_FEATURE": refused += 1; print("refused", zone, q) if "-v" in sys.argv else None; continue
        bad += 1
        print("WRONG  ", zone, q, "\n    spark:   ", want[zone, q], "\n    ferrorod:", a)
    print(f"{len(got)} questions about what a clock showed, {refused} of them refused, {bad} wrong")
    sys.exit(1 if bad else 0)
