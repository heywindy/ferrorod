# ferrorod

Runs PySpark tests without a JVM. One small program that speaks Spark Connect, written in Blood.

```sh
ferrorod run pytest tests
```

Tests that make a session with `master("local[1]")` run as they are: every Python process gets a server of its own, which ends with it. PySpark is needed, Java is not. A server for programs that name one:

```sh
ferrorod 15002
```

```python
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
```

## Install

For a Mac with Apple silicon and macOS 15 or later. On Linux (x86-64, Ubuntu 24.04 or as recent), use `ferrorod-linux-x86_64` in the address.

```sh
mkdir -p ~/.local/bin && cd ~/.local/bin
curl -fL -o ferrorod.new https://github.com/heywindy/ferrorod/releases/latest/download/ferrorod-macos-arm64
chmod +x ferrorod.new && mv -f ferrorod.new ferrorod
```

The same lines update it. Each [release](https://github.com/heywindy/ferrorod/releases) has a `SHA256SUMS.txt`. With Blood 0.0.27, `blood build ferrorod.main --release --lto full -o build/ferrorod` builds it.

## What it does

This is a young project and versions come often. Before you trust it with a suite, run the suite once with Spark and once with ferrorod and compare; what was wrong in earlier versions is in the [changes](CHANGELOG.md).

It answers as Spark 4.0 does or says that it cannot; it does not guess. What it cannot do can be asked of a real Spark once and is then replayed from a recording: see `ferrorod --help`. One known difference: a DataFrame or view always reads what a table holds now, where a Spark with a JVM may keep to the files that it found earlier: `collect()` a second time on the same DataFrame gives the old rows there, or fails when the table was overwritten in between.

Tables of Delta work in memory: `USING delta`, `MERGE INTO`, `UPDATE`, `DELETE`, `VERSION AS OF` and `TIMESTAMP AS OF`. Folders of Delta (`format("delta").save(path)` and `load(path)`) are on the disk, and Spark with Delta reads what ferrorod wrote and the other way round.

On one Mac, a suite of 29 small tests takes 0.8 s here and 20.9 s with Spark and its JVM. The server needs 3 MB of memory where Spark needs 1,000 MB, and gives its first answer after 15 ms and not 3.5 s.

Not there yet: changing a folder of Delta in SQL, `DESCRIBE HISTORY` of a folder, deletion vectors, streaming, Python table functions, ORC, `sparkContext` beyond its settings. Numbers and what they are measured with are in [STRATEGY.md](STRATEGY.md), the layout of the code in [CONTRIBUTING.md](CONTRIBUTING.md).

Apache Spark is a trademark of the Apache Software Foundation, which has nothing to do with this project.
