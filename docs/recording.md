# Recording a real Spark

What ferrorod refuses can be asked of a real Spark once. The answer is kept in a file, and from then on neither a JVM nor that Spark is needed, on your computer or in CI.

1. Start a Spark Connect server, for example the one of Spark 4.0.1 with Java 17:

   ```sh
   $SPARK_HOME/sbin/start-connect-server.sh
   ```

   `pip install pyspark` does not bring this script; then start it as [tests/servers.example.json](../tests/servers.example.json) does.

2. Run the tests once with its address:

   ```sh
   FERROROD_SPARK=localhost:15002 ferrorod run pytest tests
   ```

   Only what ferrorod cannot answer itself, and what is not recorded yet, goes to Spark. Each new file is named: `ferrorod: recorded .ferrorod/15a5…`.

3. Commit the folder `.ferrorod`. It holds the answers of your queries, so record made-up data only.

4. Run the tests as always: `ferrorod run pytest tests`.

A recording belongs to the question and to the data that it reads. When a test changes its query or its rows, the old answer is not used; the test fails with `UNSUPPORTED_FEATURE` until you record again. Files that nothing asks for any more stay: delete the folder and record anew to be rid of them.

Spark is asked with ANSI on and the time zone UTC, unless your program sets something else.

| | |
|---|---|
| `FERROROD_SPARK=host:port` | the real Spark Connect server; without it only recordings are used |
| `FERROROD_BOOK=folder` | where recordings are, `.ferrorod` in the folder you start from when it is not set |
| `FERROROD_ENGINE=off` | ferrorod answers nothing itself: everything comes from recordings and the real Spark. For finding out whether a difference comes from ferrorod |
