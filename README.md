<img src="docs/icon.svg" alt="" width="96" height="96">

# ferrorod

**Runs PySpark tests without a JVM.** One small program that speaks the protocol of Apache Spark™ Connect, written in [Blood](https://www.blood.so).

<sub>Apache Spark is a trademark of the Apache Software Foundation. ferrorod is an independent project, which the Foundation neither endorses nor supports.</sub>

[![check](https://github.com/heywindy/ferrorod/actions/workflows/check.yml/badge.svg?branch=main)](https://github.com/heywindy/ferrorod/actions/workflows/check.yml) [![release](https://img.shields.io/github/v/release/heywindy/ferrorod)](https://github.com/heywindy/ferrorod/releases)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/run-dark.svg">
  <img src="docs/run-light.svg" alt="29 tests in 1.0 s with ferrorod, and in 15.7 s with Spark 4.0 and its JVM">
</picture>

<sub>Both ran on one Mac, one after the other. The tests are in [measure/suite](measure/suite). The picture is drawn by <a href="tools/picture.py">tools/picture.py</a> from what the commands printed.</sub>

This is a young project and versions come often. Before you trust it with a suite, run the suite once with Spark and once with ferrorod and compare. What was wrong in earlier versions is in the [changes](CHANGELOG.md).

## Install

For a Mac with Apple silicon and macOS 15 or later. There is no program for Macs with Intel, Linux on ARM, or Windows. On Linux (x86-64, Ubuntu 24.04 or as recent), write `ferrorod-linux-x86_64` for `ferrorod-macos-arm64`.

```sh
mkdir -p ~/.local/bin && cd ~/.local/bin
from=https://github.com/heywindy/ferrorod/releases/latest/download
curl -fL -O $from/ferrorod-macos-arm64 -O $from/SHA256SUMS.txt
shasum -a 256 -c --ignore-missing SHA256SUMS.txt &&
  chmod +x ferrorod-macos-arm64 && mv -f ferrorod-macos-arm64 ferrorod
rm SHA256SUMS.txt
~/.local/bin/ferrorod --version
```

The same lines update it. When the shell says `command not found: ferrorod`, put `export PATH="$HOME/.local/bin:$PATH"` into `~/.zshrc` or `~/.bashrc` and open a new terminal. `shasum` says `OK` when the file is the one that was published; otherwise nothing is installed. From 0.0.17 on, `gh attestation verify ~/.local/bin/ferrorod --repo heywindy/ferrorod` also proves which commit it was built from. With Blood 0.0.28, `tools/build.sh build/ferrorod --lto full` builds it.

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

It answers as Spark 4.0 does or says that it cannot; it does not guess. The few answers that are different are [named with their reasons](docs/differences.md). What it cannot do can be asked of a real Spark once and is then [replayed from a recording](docs/recording.md). Every function that is refused, and the versions of PySpark and Python that are tested, are in [what works](docs/support.md).

| | ferrorod | [Sail](https://github.com/lakehq/sail) 0.8 | Spark 4.0 |
|---|---|---|---|
| things in PySpark's documentation whose examples all work, of 709 | 658 | 583 | 704 |
| examples in them that print something else than Spark | 6 | 102 | |

Before each release about 26,000 recorded answers of real Spark are compared, in values, types, the order of `ORDER BY` and the words of errors. None may differ without a reason that is [written down](docs/differences.md).

| | |
|---|---|
| SQL and DataFrames, functions in Python and pandas, windows, VARIANT, temporary views, SQL functions, csv, json, parquet, text | yes |
| Delta tables: `MERGE`, `UPDATE`, `DELETE`, `VERSION AS OF`, `DESCRIBE HISTORY` | yes, in memory |
| Delta folders: `format("delta").save(path)` and `load(path)` | on the disk, and Spark reads them |
| settings of old Spark, such as `spark.sql.ansi.enabled=false` | most |
| streaming, ORC, Python table functions, deletion vectors, most of the JVM behind `sparkContext` and `_jvm` | not yet; [what is answered](docs/support.md#what-programs-ask-of-the-jvm) |

One known difference: a DataFrame or view always reads what a table holds now, where a Spark with a JVM may keep to the files that it found earlier: `collect()` a second time on the same DataFrame gives the old rows there, or fails when the table was overwritten in between.

An answer that is not Spark's is a bug: [tell us](https://github.com/heywindy/ferrorod/issues/new/choose) the question and both answers.

## How fast?

| | ferrorod | Sail 0.8 | Spark 4.0 |
|---|---|---|---|
| first answer after the start | 14 ms | 91 ms | 3,766 ms |
| one small question | 0.96 ms | 2.05 ms | 22 ms |
| memory of the server | 3.5 MB | 69 MB | 991 MB |

<sub>Measured with ferrorod 0.0.16 (commit 42e6270a01), Apple M2 Pro with 10 cores and 32 GB, 2026-12-31; memory as macOS counts it (`footprint`), after 200 questions.</sub>

The time of a slow function in Python also depends on what else the computer does: it gets several processes only where cores are free. It is made for many small questions, as tests ask them. For large data use Spark: ferrorod works on one computer and keeps tables in memory. For functions in Python over many rows Sail is faster: 200,000 rows through pandas take it 8 ms and ferrorod 55 ms. One command measures all numbers of this page again: see [CONTRIBUTING.md](CONTRIBUTING.md#numbers).

## More

[CONTRIBUTING.md](CONTRIBUTING.md) has the layout of the code, [STRATEGY.md](STRATEGY.md) the aims and all numbers. ferrorod has the [MIT License](LICENSE); [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) says what is from others. [SECURITY.md](SECURITY.md) says which programs it starts (yours, Python, and `sysctl` on a Mac), what its native code is for, and why its cryptography is not for real data. It sends nothing to anybody: no counts, no reports, no look for a new version. The only connection that leaves the computer is the one to a Spark that you name in `FERROROD_SPARK`.
