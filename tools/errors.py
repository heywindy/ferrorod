"""Writes src/connect/errors_of_spark.blood: the texts and SQLSTATEs of Spark's errors that the source names.
usage: tools/errors.py error-conditions.json   (common/utils/src/main/resources/error/ of Spark 4.0.1)"""
import glob, json, re, sys

known = json.load(open(sys.argv[1]))
used = set()
for f in glob.glob("src/**/*.blood", recursive=True):
    if not f.endswith("errors_of_spark.blood"): used |= set(re.findall(r'"([A-Z_][A-Z_0-9]{5,}(?:\.[A-Z_0-9]+)?)"', open(f).read()))
lines = []
for name in sorted(used):
    main, _, sub = name.partition(".")
    e = known.get(main)
    if not e or sub and sub not in e.get("subClass", {}): continue
    text = "\n".join(e["message"]) + (" " + "\n".join(e["subClass"][sub]["message"]) if sub else "")
    lines.append("%s\t%s\t%s" % (name, e.get("sqlState", ""), text.replace("\n", "\x01")))
text = "\n" + "\n".join(lines) + "\n"
assert "\t" not in text.replace("\t", "", 2 * len(lines))
text = text.replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$").replace("\t", "\\t").replace("\x01", "\\r").replace("\n", "\\n")
open("src/connect/errors_of_spark.blood", "w").write('''/// What Spark 4.0.1 says for each of its errors that ferrorod knows: the class, the SQLSTATE and the text with its gaps. Made by tools/errors.py.
namespace ferrorod

/// One in each line, with tabs between the parts. `\\r` is a new line in the text.
const ERRORS_OF_SPARK: str = "''' + text + '''"
''')
print(len(lines), "errors,", len(text), "bytes")
