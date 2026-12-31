<img src="docs/icon.svg" alt="" width="96" height="96">

# ferrorod

**Runs PySpark tests without a JVM.** One small program that speaks Spark Connect, written in [Blood](https://www.blood.so).

[![check](https://github.com/heywindy/ferrorod/actions/workflows/check.yml/badge.svg?branch=main)](https://github.com/heywindy/ferrorod/actions/workflows/check.yml) [![release](https://img.shields.io/github/v/release/heywindy/ferrorod)](https://github.com/heywindy/ferrorod/releases)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/run-dark.svg">
  <img src="docs/run-light.svg" alt="29 tests in 1.0 s with ferrorod, and in 15.7 s with Spark 4.0 and its JVM">
</picture>

<sub>Both ran on one Mac, one after the other. The test left out looks for an error that only ferrorod has. The picture is drawn by <a href="tools/picture.py">tools/picture.py</a> from what the commands printed.</sub>

This is a young project and versions come often. Before you trust it with a suite, run the suite once with Spark and once with ferrorod and compare. What was wrong in earlier versions is in the [changes](CHANGELOG.md).

## Install

For a Mac with Apple silicon and macOS 15 or later. On Linux (x86-64, Ubuntu 24.04 or as recent), write `ferrorod-linux-x86_64` for `ferrorod-macos-arm64`.

```sh
mkdir -p ~/.local/bin && cd ~/.local/bin
from=https://github.com/heywindy/ferrorod/releases/latest/download
curl -fL -O $from/ferrorod-macos-arm64 -O $from/SHA256SUMS.txt
shasum -a 256 -c --ignore-missing SHA256SUMS.txt &&
  chmod +x ferrorod-macos-arm64 && mv -f ferrorod-macos-arm64 ferrorod
rm SHA256SUMS.txt
~/.local/bin/ferrorod --version
```

The same lines update it. When the shell says `command not found: ferrorod`, put `export PATH="$HOME/.local/bin:$PATH"` into `~/.zshrc` or `~/.bashrc` and open a new terminal. `shasum` says `OK` when the file is the one that was published; otherwise nothing is installed. From 0.0.17 on, `gh attestation verify ~/.local/bin/ferrorod --repo heywindy/ferrorod` also proves which commit it was built from. With Blood 0.0.27, `blood build ferrorod.main --release --lto full -o build/ferrorod` builds it.

## Use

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

## Is it right?

It answers as Spark 4.0 does or says that it cannot; it does not guess. What it cannot do can be asked of a real Spark once and is then [replayed from a recording](docs/recording.md). Every function that is refused, and the versions of PySpark and Python that are tested, are in [what works](docs/support.md).

| | ferrorod | [Sail](https://github.com/lakehq/sail) 0.8 | Spark 4.0 |
|---|---|---|---|
| things in PySpark's documentation whose examples all work, of 709 | 658 | 583 | 704 |
| examples in them that print something else than Spark | 6 | 102 | |

Before each release about 26,000 recorded answers of real Spark are compared, in values, types, order and the words of errors. Those that differ without an explanation have to be none.

| | |
|---|---|
| SQL and DataFrames, functions in Python and pandas, windows, VARIANT, temporary views, SQL functions, csv, json, parquet, text | yes |
| Delta tables: `MERGE`, `UPDATE`, `DELETE`, `VERSION AS OF`, `DESCRIBE HISTORY` | yes, in memory |
| Delta folders: `format("delta").save(path)` and `load(path)` | on the disk, and Spark reads them; not yet changed by SQL |
| settings of old Spark, such as `spark.sql.ansi.enabled=false` | most |
| streaming, ORC, Python table functions, deletion vectors, `sparkContext` beyond its settings | not yet |

One known difference: a DataFrame or view always reads what a table holds now, where a Spark with a JVM may keep to the files that it found earlier: `collect()` a second time on the same DataFrame gives the old rows there, or fails when the table was overwritten in between.

An answer that is not Spark's is a bug: [tell us](https://github.com/heywindy/ferrorod/issues/new/choose) the question and both answers.

## How fast?

| | ferrorod | Sail 0.8 | Spark 4.0 |
|---|---|---|---|
| first answer after the start | 14 ms | 91 ms | 3,766 ms |
| one small question | 0.96 ms | 2.05 ms | 21.97 ms |
| memory of the server | 3.5 MB | 69 MB | 991 MB |

It is made for many small questions, as tests ask them. For large data use Spark: ferrorod works on one computer and keeps tables in memory. For functions in Python over many rows Sail is faster: 200,000 rows through pandas take it 8 ms and ferrorod 55 ms. How to measure this yourself is in [STRATEGY.md](STRATEGY.md).

## More

[CONTRIBUTING.md](CONTRIBUTING.md) has the layout of the code, [STRATEGY.md](STRATEGY.md) the aims and all numbers. [SECURITY.md](SECURITY.md) says which programs it starts (yours, Python, and `sysctl` on a Mac), what its native code is for, and why its cryptography is not for real data. Apache Spark is a trademark of the Apache Software Foundation, which has nothing to do with this project.
