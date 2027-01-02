# Large and small tables go other ways

A table with three rows and one with three million are not worked on in the same way: a large one is divided over the cores, its rows go to files when the memory gets short, and a function in Python runs in several processes. The answer has to be the same. A mistake in one of these ways shows only in tables of that size, and tests have small ones.

`FERROROD_PATHS` is for that. It moves all the numbers of this page at once:

| | |
|---|---|
| not set | each step goes by the size of its table, as in the last column but one |
| `FERROROD_PATHS=large` | every step goes as for a large table, also with three rows: in three pieces, through files, with no more known of where the rows are than of a large one |
| `FERROROD_PATHS=small` | every step goes the plain way in memory, on one core, also with three million rows |

Run the same tests with both:

```
FERROROD_PATHS=large ferrorod run pytest tests
FERROROD_PATHS=small ferrorod run pytest tests
```

**An answer that is another one is a mistake in ferrorod, please report it.** What may differ is that `large` refuses more, with `UNSUPPORTED_FEATURE`: of a large table ferrorod counts the rows of each partition and does not write down where each row is, so it cannot say what depends on that, such as the order of `collect_set`.

It is for tests and not for speed: `large` with small tables is slower, and `small` with large ones is much slower and takes more memory. `ferrorod --version` and the first line of a server say when it is on. Any other value is refused when the program starts.

`FERROROD_MEMORY=0` switches files off, also with `large`.

## The numbers

To see both ways without the switch, take a table on each side of the number. They stand in `src/engine/ways.blood`, `python/worker.py` and `python/beside.py`, and `tests/ways.py` fails when one is missing here or stands somewhere else.

### How the work is divided

| name | from | what the other way does |
|---|---|---|
| `MANY` | 131,072 rows | a filter, an expression, a join, `GROUP BY`, `row_number`, `rank`, a window, a sort and `UNION` are done in pieces by all cores |
| `PIECE` | 65,536 rows | the size of these pieces. From so many rows on a view is filtered before it is read |
| `FEW` | 8,192 rows | `GROUP BY` puts the rows in a line, group after group, and works on several groups at once; several windows are worked out side by side |
| `SHARED` | 8,192 rows | an expression that has no fast way is worked out row by row on all cores |
| `MANY_SUMS` | 4,097 groups | sums, counts and means take the partitions one after the other, not side by side |
| `TOGETHER` | 65,536 items | a lambda looks at the items of so many lists together |
| `PAIRS` | 262,144 pairs | a join without an equal key asks its condition for so many pairs at a time |
| cores | all | `large` works with three, `small` with one. This is not `FERROROD_CORES`, which says how Spark divides the rows |

### Another algorithm

| name | from or up to | what the other way does |
|---|---|---|
| `SOME` | 16 rows | an expression is looked at before it is worked out: what is the same for all rows is done once |
| `SAMPLED` | 2,048 rows | an expression over one column with few values (up to 256 in a sample of 1,024, and at most a quarter of the rows) is worked out once for each value |
| direct keys | keys within 4 × rows + 1,024, in a join of several tables + 65,536 | whole numbers near to each other have a place each; otherwise they are found by hash |
| `KEY_BITS` | 63 bits | keys of a sort or a window that fit into so many bits are sorted as one number; otherwise they are compared one by one |
| `FIRST_ROWS`, `FIRST_SHARE` | fewer than 1,024 rows and less than 1/16 of all | `ORDER BY … LIMIT` looks for the first rows without sorting the others |
| `LISTED` | 17 items | `IN (…)` looks a value up in place of comparing it with each |
| `HASHED` | 16 values | the set of a group (`collect_set`, `count(DISTINCT)`) is found by hashes |
| `SURE_SET` | 11 values | up to here the order of `collect_set` does not depend on the partitions. A fact about Spark: the switch does not move it |
| `WRITTEN` | 64 items | up to here a lambda over a list that is written in the query goes item by item |

### Files and memory

| name | from | what the other way does |
|---|---|---|
| `REST_FROM` | 1,048,576 bytes; 8 times as many between two steps | the rows of a checkpoint, and those between two steps, go into files of the server. Joins, groups, windows and sorts then read their keys only, and fetch the rest afterwards |
| `FAR_FROM` | 1,048,576 bytes | of Parquet only the columns and groups that are needed are read, from where they stand |
| `LOT` | 65,536 rows, or 8 MB and at least 4,096 rows | rows that lie together in such a file |
| `LOT_ANEW` | 16,384 rows | the same for files that are written in another order |
| `PAGE_ROWS` | 16,384 rows | a page of a Parquet file that is written; a group has 128 MB |
| memory | an eighth of what is left, 1 GB at most and 32 MB at least | what a step reads at once. When its keys take more, a join, a group, a window or a sort is divided by hash or by ranges into up to 256 parts. `large` always takes three |

### What is known of the rows

| name | up to | above it |
|---|---|---|
| `FOLLOWED` | 100,000 rows | the partition of Spark is not written down for each row, but counted: so many rows in each. That is as good for rows that lie in line, which they do after filters, projections, `UNION`, and joins that send the other side around. It is not enough for an inner join where the right side stays, for a window or an ORDER BY that nobody reads, and for the order of `collect_set`: these are refused or listed in [differences](differences.md). The order of equal rows does not go by this number: see below |
| what one task reads (`src/engine/exchange.blood`) | 1 MB, or what the settings of the session say | not a number of ferrorod but of Spark: up to it one task reads all that an exchange sent, and then it is known in which order rows and groups come. ferrorod counts the bytes too high, never too low, so it says "nobody knows" too early and not too late (`told_is_true`). Above it an answer that reads the order is refused. With one shuffle partition, or without adaptive execution, it is known at any size. Joins of three and more tables are done at once and not one after the other |

### Questions without rows

| name | from | what the other way does |
|---|---|---|
| `MANY_VIEWS` | 9 views | the text of a query is looked through for the names of views first |
| `TREES`, `STEPS`, `STEP_COLUMNS`, `NEW_STEPS` | 64 queries, 4,096 steps, 262,144 columns, 64 new steps | what was read before is forgotten and read again |
| `REMEMBERED` (python/beside.py) | 4,096 meanings of steps, as many as the engine remembers, and those that were asked for among the 4,096 before | the engine is asked for the columns of such a step again. Why a remembered answer is the answer: `spec/Meanings.lean` |
| `KEPT_BYTES` | 67,108,864 bytes | rows of a part that a plan has twice are not kept for the second place |
| `KEPT_PLAN` | 200,000 bytes | the client does not keep the message of a DataFrame |

### Functions in Python

| name | from | what the other way does |
|---|---|---|
| `EQUAL_FROM` | 1,000 rows | a function that remembers nothing is asked once for equal rows, when at least a tenth is saved |
| `SHARE`, `SMALL_SHARE` | 2,048 and 256 rows for each | the rows are cut into up to 8, 16 or 64 parts, which may go to several processes. Where a function can tell the difference they are cut in two ways, and both answers have to agree |
| `START`, `CALL`, `CALL_TWICE` | 0.8, 0.05 and 0.15 seconds | more processes help. `large` calls three at once, `small` none |

## Why both ways give the same

The laws are in `spec/Core.lean` and `spec/Groups.lean`, proved. Whether their model says what Spark does is looked at by `tests/referee.py`. Each number needs one, or it is a place where the next mistake can be.

| law | it says | numbers |
|---|---|---|
| `any_cut` | pieces one after the other, with the state handed on, are as good as the whole | `PIECE`, `MANY_SUMS`, `TOGETHER`, `PAIRS`, `LOT`, `LOT_ANEW`, `PAGE_ROWS`, `MANY` and `SHARED` where each row is worked out alone |
| `side_by_side` | pieces at the same time are, when their results can be joined in any grouping | `MANY` and `FEW` for counts. Sums of DOUBLE cannot, and go by `any_cut` in each partition |
| `best_side_by_side` | the smallest and the largest can, whatever values are called equal: the first one of them stays, as with 0.0 and -0.0 | `MANY`, `FEW`, and a table in files |
| `sure_side_by_side`, `sent_side_by_side`, `wraps_side_by_side` | sums of BIGINT and DECIMAL can while nothing could have run out of room, and BIGINT without ANSI always. Else they go by `any_cut` in each partition | `MANY`, `PIECE`, and a table in files |
| `one_way`, `size_is_never_seen` | a sum for each partition, joined in their order, is what Spark does, and nothing in it depends on how many rows there are | none: this is `src/engine/aggregate.blood` |
| `few_groups`, `no_task_shows`, `neighbours_show` | beside an aggregate that collects, as `collect_list`, a group is not alone: from 128 groups on a task of Spark takes its rows in another order. Fewer groups do not show, and neither do counts and sums of whole numbers (`spec/Tasks.lean`, `tests/tasks.py`), nor `first`, lists and the like where all rows of a group agree (`Col.agreeing`, `spec/Open.lean`, `tests/agree.py`), nor a list of which nobody reads the order (`with_open` in `sets.blood`, `spec/OpenLists.lean`, `tests/marks.py`) | none: 128 is a setting of Spark |
| `by_hash_same` | rows may be divided by a hash when equal keys are made the same first | memory, `HASHED`, direct keys, `MANY` for joins and groups |
| `told_is_true`, `too_little_lies`, `settled_by_settings` | what is said of the tasks after an exchange is true while the bytes are counted too high | none: `Memory.reading` in `src/engine/exchange.blood` is the only place that says it |
| `forgetting_is_final` | where the rows are is part of the table, and cannot be found again | none: `FOLLOWED` goes against it, see below |

These have no proved law. They rest on tests at both ends:

| numbers | what has to hold |
|---|---|
| `FOLLOWED` | that nothing asks where a single row is. It is not true in the cases above |
| `SAMPLED`, `EQUAL_FROM` | that a function gives the same for equal values, and that "equal" means the same bits (0.0 and -0.0, two NaN) |
| `SHARE`, `SMALL_SHARE`, `START`, `CALL`, `CALL_TWICE` | that a function in Python does not see how its rows are cut. It is tried with two cuts, which is no proof |
| `KEY_BITS`, division by ranges | that the numbers made of the keys have the order of the keys |
| `FIRST_ROWS`, `FIRST_SHARE` | that the first rows of a sorted table are found without sorting it, equal ones in the same order |
| `SOME`, `WRITTEN`, `LISTED` | that an expression means the same when it is worked out once, item by item or by looking up, errors included |
| `REST_FROM`, `FAR_FROM` | that what is written to a file comes back with the same bits |
| `SURE_SET` | a rule of the hash set of Spark |
| `FOLLOWED` for three tables and more | that joins may be done in another order. The order of the rows may differ |
| `MANY_VIEWS`, `TREES`, `STEPS`, `STEP_COLUMNS`, `NEW_STEPS`, `KEPT_BYTES`, `KEPT_PLAN`, `REMEMBERED` | that what is remembered is what would be worked out again |

## Numbers that are the same everywhere

These are limits of Spark or of ferrorod, not another way, and the switch leaves them: 10,000 rows in a batch for a function of pandas and 1,000 for a plain one, 10,000 values of `PIVOT`, 10 MB that Spark sends around in a join, 4 MB up to which it surely reads a file in one piece, 1 GB for a file of `OPTIMIZE`, 128 MB for a plan and for a file with `_metadata`, 64 MB for a single value, and 4 GB of text in one column of a batch, from which on the places in it take eight bytes and not four.
