"""What ferrorod answers and what it refuses, so that nobody takes an answer away without knowing it. Every reader (a window, a group, a function over a list, a LIMIT)
over every source (VALUES, a DataFrame, files, a join, a group, a window, a sort). tests/readers.txt has for each question whether it is answered, and a digest of what
Spark 4.0.1 answered.

usage: readers.py default | large     in a program of ferrorod: a third of the questions each, another third for each
       readers.py --keep "reason"     in a program of ferrorod: writes down what is answered now. A question that is refused from now on gets the reason.
       readers.py --record            in a program of a real Spark: writes down its answers, and keeps the rest

It fails when a question that was answered is refused, when an answer is not the one of Spark, and when a question is missing. A state is `answered`, `refused`, or
`other`: known to differ from Spark, which is a fault that waits for its repair. These are told each time.
"""
import hashlib, os, sys, tempfile
from refusal import is_refusal

KEPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "readers.txt")
# So many there have to be: who takes a reader or a source away changes this line too.
READERS, SOURCES, WAYS = 70, 23, {"default": 0, "large": 1}

# Spark has no fixed answer to these: the program takes what its tasks give first, so which of the equal rows come changes from run to run. Asked four times it gave four answers.
CHANCE = {"ltop union_vals", "ltop union_big"}

OVER = {
    "join": "select d.* from {b} d join (select distinct k from {b}) e on d.k=e.k",
    "left": "select d.* from {b} d left join (select k,max(a) m from {b} group by k) e on d.k=e.k",
    "hint": "select /*+ broadcast(e) */ d.* from {b} d join (select distinct k from {b}) e on d.k=e.k",
    "semi": "select * from {b} where k in (select k from {b} where a=1)",
    "group": "select k,p,max(a) a,first(xs) xs,max(s) s,max(d) d from {b} group by k,p",
    "union": "select * from {b} union all select k,concat(p,'u'),a,xs,s,d from {b}",
    "dist": "select distinct * from {b}",
    "win": "select k,p,a,xs,s,d from (select *,row_number() over(partition by k,s order by p) n from {b}) where n<3",
    "order": "select * from {b} order by p",
}
LISTS = {
    "raw": "l", "flat": "f", "sort": "sort_array(l)", "asort": "array_sort(f)", "fsort": "sort_array(filter(l,o->o.c>0))", "exists": "exists(l,o->o.c>1)", "forall": "forall(l,o->o.c>=0)",
    "has": "array_contains(f,'b3')", "size": "size(l)", "min": "array_min(f)", "cmp": "array_sort(l,(x,y)->case when x.c<y.c then -1 when x.c>y.c then 1 else 0 end)", "first": "l[0].p",
    "join": "array_join(f,',')", "json": "to_json(l)", "dist": "size(array_distinct(f))", "map": "sort_array(transform(l,o->concat(o.p,o.s)))", "agg": "aggregate(l,0,(x,o)->x+o.c)",
}
LISTS_OF = {
    "w": "(select *,collect_list(named_struct('p',p,'c',a,'s',s)) over(partition by k) l,flatten(collect_list(xs) over(partition by k)) f from {t})",
    "g": "(select k,collect_list(named_struct('p',p,'c',a,'s',s)) l,flatten(collect_list(xs)) f,collect_set(s) u from {t} group by k)",
}
WINDOWS = {
    "rn": "row_number() over(partition by k order by p)", "rntie": "row_number() over(partition by k order by s)", "rank": "rank() over(partition by k order by s)", "lag": "lag(p) over(partition by k order by s)",
    "fv": "first_value(p) over(partition by k order by s)", "lv": "last_value(p) over(partition by k order by p)", "run": "sum(a) over(partition by k order by s)", "fnone": "first(p) over(partition by k)",
    "cume": "collect_list(p) over(partition by k order by p)", "cset": "size(collect_set(s) over(partition by k))",
}
AGGREGATES = {
    "first": "first(p)", "last": "last(p)", "any": "any_value(s)", "max_by": "max_by(p,a)", "fign": "first(case when p='p3' then p end,true)", "set": "collect_set(s)", "sset": "sort_array(collect_set(s))",
    "sagg": "string_agg(p,',')", "mode": "mode(a)", "sum": "sum(d)",
}


def readers():
    out = {w + n: f"select k,{e} r from {of}" for w, of in LISTS_OF.items() for n, e in LISTS.items()}
    out |= {"o" + n: f"select k,p,{e} r from {{t}}" for n, e in WINDOWS.items()}
    out["orall"] = "select k,a,s,r from (select *,row_number() over(partition by k order by a,s,d) r from {t})"
    out["orvis"] = "select k,a,s,r from (select *,row_number() over(partition by k order by a,s) r from {t})"
    out |= {"a" + n: f"select k,{e} r from {{t}} group by k" for n, e in AGGREGATES.items()}
    out |= {"b" + n: f"select k,count(*) c,{e} r,sort_array(collect_list(p)) l from {{t}} group by k" for n, e in AGGREGATES.items()}
    out |= {"llimit": "select * from {t} limit 5", "ltop": "select k,p from {t} order by s limit 5", "ltopall": "select k,p from {t} order by p limit 5", "ldd": "select k,count(*) from (select distinct k,s from {t}) group by k"}
    return out


def sources(s):
    """Few rows and many, and what is made of them."""
    s.sql("create or replace temp view vals as select * from values " + ",".join(f"({i % 4},'p{i}',{i % 3},array('a{i % 3}','b{i}'),'s{i % 5}',{i * 0.5}D)" for i in range(24)) + " as t(k,p,a,xs,s,d)")
    s.sql("select cast(id%50 as int) k, concat('p',id) p, cast(id%3 as int) a, array(concat('a',id%3),concat('b',id%40)) xs, concat('s',id%5) s, id*0.5D d from range(0,3000,1,1)").createOrReplaceTempView("big")
    rows = [(i % 4, f"p{i}", i % 3, [f"a{i % 3}", f"b{i}"], f"s{i % 5}", i * .5) for i in range(24)]
    s.createDataFrame(rows, "k int,p string,a int,xs array<string>,s string,d double").createOrReplaceTempView("df")
    at, out = tempfile.mkdtemp(), ["vals", "df", "big", "file_vals", "file_big"]
    for b in ("vals", "big"):
        s.table(b).coalesce(1).write.parquet(f"{at}/{b}")
        s.read.parquet(f"{at}/{b}").createOrReplaceTempView("file_" + b)
    for b in ("vals", "big"):
        for name, q in OVER.items():
            s.sql(q.format(b=b)).createOrReplaceTempView(f"{name}_{b}")
            out.append(f"{name}_{b}")
    return out


def questions(s, thirds):
    """Each reader meets every third source, and the other way round."""
    of, over = readers(), sources(s)
    assert (len(of), len(over)) == (READERS, SOURCES), f"{len(of)} readers and {len(over)} sources, and not {READERS} and {SOURCES}"
    for i, (reader, q) in enumerate(of.items()):
        for j, source in enumerate(over):
            if (i + j) % 3 in thirds: yield f"{reader} {source}", q.replace("{t}", source)


def answers(s, thirds):
    """The digest of the rows, whatever their order is, or the error."""
    for name, q in questions(s, thirds):
        try: yield name, hashlib.md5("".join(sorted(map(str, s.sql(q).collect()))).encode()).hexdigest()[:10], ""
        except Exception as e: yield name, "", " ".join(str(e).split())


def kept():
    """name -> what Spark answered, the state, the reason"""
    return {name: row for name, *row in (l.rstrip("\n").split("\t") for l in open(KEPT))} if os.path.exists(KEPT) else {}


def write(rows):
    with open(KEPT, "w") as f: f.writelines("\t".join((name, *row)) + "\n" for name, row in rows.items())


def state_of(name, digest, error, spark):
    return ("answered" if digest == spark or name in CHANCE else "other") if digest else "refused" if is_refusal(error) else "other"


def what_of(error):
    """What ferrorod said that it cannot do."""
    return error.split("cannot do this yet: ")[-1].split(", and there is no recording of it")[0][:160]


def keep(s, reason):
    """Spark's answers stay. What is refused now and was not before needs a reason."""
    old, new, missing = kept(), {}, 0
    for name, digest, error in answers(s, WAYS.values()):
        spark, was, why = old[name]
        state = state_of(name, digest, error, spark)
        if state == was: new[name] = [spark, was, why]; continue
        if state != "answered" and not reason: missing += 1; print(f"needs a reason: {name} was {was} and is {state}: {error[:200]}")
        new[name] = [spark, state, "" if state == "answered" else ": ".join(filter(None, (reason, what_of(error))))]
    if missing: print("readers: nothing is written"); return 1
    write(new); print(f"readers: {len(new)} questions kept"); return 0


def main():
    from pyspark.sql import SparkSession
    s, how = SparkSession.builder.master("local[10]").getOrCreate(), sys.argv[1]
    if how == "--record":
        old = kept()
        write({name: [digest or "error", *old.get(name, ["", "unasked", ""])[1:]] for name, digest, _ in answers(s, WAYS.values())})
        return 0
    if how == "--keep": return keep(s, " ".join(sys.argv[2:]))
    want, asked, wrong, lost, freed, known = kept(), 0, 0, 0, 0, 0
    if len(want) != sum((i + j) % 3 in WAYS.values() for i in range(READERS) for j in range(SOURCES)): wrong += 1; print(f"WRONG tests/readers.txt has {len(want)} questions")
    for name, digest, error in answers(s, [WAYS[how]]):
        asked += 1
        if name not in want: wrong += 1; print(f"WRONG {name} is not in tests/readers.txt"); continue
        spark, was, _ = want[name]
        state = state_of(name, digest, error, spark)
        if state == was: known += was == "other"
        elif state == "refused" and was == "answered": lost += 1; print(f"WRONG {name} was answered and is refused now: {error[:300]}")
        elif state == "other": wrong += 1; print(f"WRONG {name}: Spark {spark}, ours {digest or error[:300]}")
        else: freed += 1
    should = sum((i + j) % 3 == WAYS[how] for i in range(READERS) for j in range(SOURCES))
    if asked != should: wrong += 1; print(f"WRONG {asked} questions were asked, and not {should}")
    if freed: print(f"{freed} are better than tests/readers.txt says: run readers.py --keep, so that they stay so")
    if known: print(f"{known} are KNOWN to be other than in Spark, see `other` in tests/readers.txt")
    print(f"readers: {asked} questions, {lost} newly refused, {wrong} wrong")
    return 1 if wrong or lost else 0


if __name__ == "__main__": sys.exit(main())
