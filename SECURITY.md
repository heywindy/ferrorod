# Security

Please report a vulnerability privately, with [Report a vulnerability](https://github.com/heywindy/ferrorod/security/advisories/new), not in a public issue. Say which version you use, what an attacker needs, and how to reproduce it. Fixes go into the latest version only.

What to know before you use it:

- It is for tests. The server listens on 127.0.0.1 only and asks nobody for a password, as Spark Connect does. Every program on the computer that finds the port can run queries, read and write files, and run functions in Python as you.
- `ferrorod run` starts a server for each Python process and ends it with the process.
- Nobody has audited the code. Blood is a language in early development.

## Programs it starts

None through a shell, and none is chosen by a query, a file or a setting of the session.

- `ferrorod run program …` starts that program, through `env`, with the arguments you gave. In it, PySpark starts `ferrorod beside`, the server.
- The first Python function of a session starts Python: `FERROROD_PYTHON`, else `PYSPARK_PYTHON`, else `python3`. That one starts itself once more as the worker. The code of the functions reaches it over a connection on 127.0.0.1, not as an argument. It runs as you, without a sandbox.
- On a Mac, `/usr/sbin/sysctl -n hw.logicalcpu` tells the number of cores, when `FERROROD_CORES` does not.

## Native code

One file, [src/c/stack.c](src/c/stack.c), gives threads a stack of 512 MiB instead of 8, because plans nest deeply. It reads no data.

## Cryptography

It comes from Blood's standard library, or for AES in the modes CBC and ECB from ferrorod itself. Nobody has audited either. Do not protect real data with it.

- `md5`, `sha1`, `sha2`, `aes_encrypt` and `aes_decrypt` are there because Spark has them. Without an IV of yours, `aes_encrypt` makes one from the key, the text and the additional data, so the same input gives the same output. Spark takes a random one.
- BLAKE3 makes names: for recordings, for results of Python functions and for the id in `DESCRIBE DETAIL`.
- Connections are not encrypted, neither to ferrorod nor from it to the Spark that `FERROROD_SPARK` names. The package `tls` is there because the packages for HTTP and gRPC need it, and is switched off.
