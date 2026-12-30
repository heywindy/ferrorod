# Security

Please report a vulnerability privately, with [Report a vulnerability](https://github.com/windyboy03/ferrorod/security/advisories/new), not in a public issue. Say which version you use, what an attacker needs, and how to reproduce it. Fixes go into the latest version only.

What to know before you use it:

- It is for tests. The server listens on 127.0.0.1 only and asks nobody for a password, as Spark Connect does. Every program on the computer that finds the port can run queries, read and write files, and run functions in Python as you.
- `ferrorod run` starts a server for each Python process and ends it with the process.
- Nobody has audited the code. Blood is a language in early development.
