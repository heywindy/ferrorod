"""The suite that README.md measures. It never changes, so that its times can be compared between versions: new tests go into tests/suite."""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("unit")
         .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.0")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.warehouse.dir", "/tmp/ferrorod-suite")
         .config("spark.sql.shuffle.partitions", 1)
         .config("spark.sql.adaptive.enabled", False)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.ansi.enabled", "true")
         .config("spark.default.parallelism", "1")
         .config("spark.driver.memory", "2g").config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC").config("spark.executor.instances", "1")
         .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.rdd.compress", "false").config("spark.shuffle.compress", "false").config("spark.shuffle.spill.compress", "false")
         .config("spark.dynamicAllocation.enabled", "false").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.databricks.delta.snapshotPartitions", "2").config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
         .config("spark.task.maxFailures", "1").config("spark.a.setting.of.nobody", "x")
         .enableHiveSupport().getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
