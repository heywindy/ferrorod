# Orders that Spark does not promise

`collect_list`, `first`, a `LIMIT`, or `row_number()` over equal keys show in which order rows came. Spark promises none, yet it has one, and a test that passes there depends on it. For each such place ferrorod has one of three answers:

| | | what happens |
|---|---|---|
| known | there is a rule, and the order is that of Spark | it answers |
| open | a rule says that Spark leaves the order open itself, or that ours is another one | it refuses, and the message names the column, the window or aggregate, and the rule |
| unknown | nobody wrote a rule for this plan yet | it answers with an order that the query allows, which **may not be the one of Spark** |

The third kind can be seen:

    FERROROD_TIES=- ferrorod run pytest tests                  # one line in the errors for each place
    FERROROD_TIES=ties-%p.jsonl ferrorod run pytest -n 4 tests # the same as JSON, a file for each process
    FERROROD_TIES_FAIL=1 ferrorod run pytest tests             # a query that reads such an order is refused
    FERROROD_TIES_FAIL=rows,bits ferrorod run pytest tests     # and one that only gives out rows in it, or sums of DOUBLE
    FERROROD_TIES_KNOWN=known.jsonl ferrorod run pytest tests  # with either: places that you have looked at are passed over
    FERROROD_SHUFFLE=7 ferrorod run pytest tests               # every such order is another one

    {"level":"open","name":"9ce61203b552","kind":"first","view":"daily","column":"f","expression":"first(v)","rule":"there is no rule yet for the two sides of a join that are ready at the same time","test":"tests/test_a.py::test_daily","line":"tests/test_a.py:12","groups":7,"largest":5}
    {"level":"end","queries":1,"places":1,"kinds":{"first":1}}

Each place of a query has its line. `name` stays the same from run to run. `view` is the temporary view in which the place is, `groups` how many groups of rows have an open order that shows, and `largest` the rows of the largest; both are left out where nobody counted. Values in an expression are written as `?`. No data is in a line; names of columns, views, tables, tests and files of your code are. The last line has the numbers, also when they are 0. After pytest there is one more line, if there is something to say:

    ferrorod: 2 places show an open order (1 first, 1 limit), 1 only all rows in one: ties-4711.jsonl

## What is told

There are two levels. `open`: the rows differ in what is read, so another order gives another answer. `tie`: the order is open and the rows agree in all that is read, so that the answer is sure for this data, and may not be for other data. A `tie` is never refused.

`sort_array(collect_list(v))`, `size(..)`, an `ORDER BY` above, a `max_by` with one best row, and `array_sort` with a comparison that tells all items apart are not told at all, in whichever later step they stand: these are the same in every order. A `row_number()` over equal keys is `open` when its number or the chosen row is read, and a `tie` when nothing of the chosen rows is but how many they are.

Two kinds are apart, and `FERROROD_TIES_FAIL=1` does not refuse them:

- `rows`: rows that the program collects while their order is open. Most programs sort them afterwards, which ferrorod does not see.
- `bits`: sums, averages and deviations of DOUBLE. Each order rounds in another way, so the last digits may differ and nothing else. It shows only where a later step compares or rounds. Sums that are exact in every order are not told: all numbers are multiples of one power of two and together less than 2^53 of it, as with 0.5, 2.25 or whole numbers (`exact_sum_is_settled` in `spec/Open.lean`).

A Python function that gets a list in an open order is told, also when it sorts the list or only counts it: ferrorod cannot see into it. The shuffle below helps there.

What to do about a line: say which order you mean. `sort_array()` around a list, `max_by(v, t)` in place of `first(v)`, one more column in an `ORDER BY`.

## What the question itself leaves open

All of the above asks whether ferrorod knows the order that Spark has. `FERROROD_TIES_LUCK` asks something else: does the SQL fix this answer at all? An answer may be the one of Spark to the last row and still be luck, and change with the next version, a larger cluster or one more file.

    FERROROD_TIES=- FERROROD_TIES_LUCK=1 ferrorod run pytest tests                        # all kinds
    FERROROD_TIES=- FERROROD_TIES_LUCK=rows,digits,error ferrorod run pytest tests        # not the order of rows alone

    {"level":"luck-rows","step":"LIMIT over ORDER BY day","close":"rows that are equal in day differ in id: add it to ORDER BY","other":"id is 7 or 9 in row 3","spark":"known","test":"tests/test_a.py::test_last","line":"tests/test_a.py:31"}

| level | another arrangement that the SQL allows gives |
|---|---|
| `luck-rows` | other rows or other values: `first`, a list, a `LIMIT` or `row_number()` over equal keys |
| `luck-order` | the same rows, in another order |
| `luck-digits` | other last digits of a sum of DOUBLE |
| `luck-error` | an error in place of rows, or rows in place of an error: a division, a cast and the like fails for a row that another condition, a join or a `LIMIT` may send away before |
| `luck-unknown` | not known: there is no rule for a step, such as `PIVOT` in SQL or a Python function beside other conditions |

`step` is the one that opened it, `close` what would close it, and `other` one cell that another order changes, found in the rows of this data. Equal rows that are the same in all that is read later open nothing. For a sum `other` gives the two results, or says that the orders that were tried agree and only rounding allows another one; for an error it names the row that fails. It is empty where the rows are large and stay in files, or hang on an earlier step that is open itself. `spark` is `known` where ferrorod follows a rule for what Spark does, and `open` where it has none. A question without a line is fixed: every order of rows, partitions and conditions gives this answer, for the data that it was asked with. The rules and their proof are in `spec/Fixed.lean`, with what they assume. Only that side is proved. A line says that no rule closes the question, and now and then an answer could not have changed.

Nothing is refused for it, and `FERROROD_TIES_FAIL`, `FERROROD_TIES_KNOWN` and the other levels stay as they are. An error is told only when a row of the data fails. One that fails in every order is not told, as far as that is seen: where the row passes all other conditions of its step and every row of that step is asked for. If two things fail with different errors, which comes first is told.

It first reads the question alone. Only if that leaves something open it looks at the rows, and asks the steps that matter again. Small questions take about a millisecond more, and a large `ORDER BY .. LIMIT` with many equal rows takes several times as long. Without the setting nothing of this runs.

## Places that you have looked at

`FERROROD_TIES_KNOWN` names a file with one place in each line: the line of the report with a `reason`, which must not be empty. These are neither told nor refused. This makes the file from reports; save it as `known.py`:

<!-- known.py -->
    import json, sys
    seen = {}
    for f in sys.argv[2:]:
        for l in map(json.loads, open(f)):
            if l["level"] in ("open", "tie"): seen.setdefault((l["name"], l["column"]), {**l, "reason": sys.argv[1]})
    for l in seen.values(): print(json.dumps(l))

    python known.py "sorted in the UDF, looked at by Ann" ties-*.jsonl > known.jsonl

Look at each line before you keep it. A line covers a place only while `name`, `column` and `rule` are the same. The name is made of the view, the expression with its values, and the rule, so a changed expression or another plan is told again. A line of level `tie` does not cover the place when its rows begin to differ. Two places of one query with the same view, expression and rule count as one.

What met no query is told at the end, so that the list does not grow old: `met_no_query` in the last line of each process, and for all processes together in the line after pytest.

    ferrorod: 2 of 3 known ones passed over, no query met 662762810f1b

## Another order on purpose

`FERROROD_SHUFFLE=<whole number>` takes another order at every place that the report would tell as `open`, and nowhere else. With the same data and settings the same number gives the same orders. Orders that Spark has for sure stay. A test that fails under one number and passes without it depends on an order that Spark does not promise; pytest prints the number then. A test that passes under a few numbers is not proved by that (`seeds_prove_nothing` in `spec/Open.lean`).

Not shuffled: `monotonically_increasing_id()`, `spark_partition_id()`, `rand()` and which rows `sample()` takes. What is refused without the number because its order is open may be answered with it, so a test that expects such a refusal fails then.

## How it is made

The report and the shuffle have to agree: an answer that changes under some number was told. `tests/shuffle.py` asks 4,092 questions that were recorded from Spark, first with the report and then under three numbers: nothing changed that was not told.

Looking changes nothing. A query is answered first, as without the setting, and then looked at again on a copy of the session from before it. There an order without a rule refuses as soon as something reads it. The place that refused is noted and passed over in the next look, until nothing refuses. So a query takes one look more for each of its places, and twice the time when it has none.

Why there are two passes, and not marks that the first answer collects as it goes: every function of the engine would have to hand such a mark on, and one that forgets it would be silent. In the second pass the order is closed to the outside: what nobody thought of refuses, or misses a result and says `not checked`. An error of ours is then one line too many and not one too few.

The looks write nothing and call no function of yours: they get what your functions gave the first time. Where that is missing the line says `not checked`, as it does for a query with more than 50 places. So a test passes with the report exactly where it passes without it (`tests/report.py` counts the calls and the writes). With `FERROROD_TIES_FAIL` a query is refused before it writes anything, though its functions have run by then. While no setting is on, nothing of this runs.

1,632 questions whose answers were recorded from Spark are in `tests/nested.py`: with `FERROROD_TIES_FAIL=rows` every answer that is left is that of Spark, and each of the 10 that changed there from run to run is refused. The setting gives the answer without it or refuses, so the questions asked with it are those whose plain answer is another one.

Not told: the line of your code and the test when the program does not run under `ferrorod run`.
