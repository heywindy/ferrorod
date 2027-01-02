"""Keeps THIRD-PARTY-NOTICES.md whole and puts it into the program, as src/generated/notices.blood.
usage: tools/notices.py [--check]   (from the folder of the project, with blood in the PATH)

The first half of the file is written by hand. The second is taken from the notices that come with Blood: those for its standard
library and for the packages in package.lock. --check writes nothing. It fails when something is old, and when a file that was made or
copied is in no table of the first half."""
import fnmatch, os, re, shutil, subprocess, sys

FILE, MARK = "THIRD-PARTY-NOTICES.md", "<!-- From here on tools/notices.py writes this file. -->\n"
MADE = re.compile(r"@generated|\bMade (by \S+\.py|from the)\b|fdlibm|StrictMath|commons-math", re.I)


def packages(): return re.findall(r'path: "(pkg/[^"]+)"', open("package.lock").read())


def of_blood():
    """The parts of Blood's notices about what is in our program, with the licenses that they name."""
    blood = os.path.realpath(shutil.which("blood") or sys.exit("blood is not in the PATH"))
    # A stand-in of mise has no notices beside it, and mise knows where the real one is.
    if os.path.basename(blood) == "mise": blood = os.path.realpath(subprocess.run([blood, "which", "blood"], capture_output=True, text=True, check=True).stdout.strip())
    home = os.path.dirname(blood)
    read = lambda name: open(os.path.join(home, name), encoding="utf-8").read().strip()
    whole = read("THIRD-PARTY-NOTICES.md")
    parts = [p.strip() for p in re.split(r"(?m)^(?=## )", whole)[1:]]
    ours = ("std/", *(p + "/" for p in packages()))
    works = [p for p in parts if any(f.startswith(ours) and not f.endswith("_tests.blood") for f in re.findall(r"`((?:std|pkg)/[^`]*)`", p))]
    # What is left are the texts of the licenses: their titles have no dash, and no work of their own in it that we lack.
    texts = [p for p in parts if not re.search(r" [\u2014-] ", p.split("\n")[0]) and p not in works and "jsdiff" not in p.split("\n")[0]]
    version = re.search(r'toolchain: "([^"]+)"', open("package.blood").read()).group(1)
    return "\n\n".join(["# Notices of Blood %s" % version, "Blood:", "```text\n" + read("LICENSE") + "\n```", *works, *texts, "## Unicode License V3, the text", "```text\n" + read("UNICODE-LICENSE.txt") + "\n```"]) + "\n"


def in_blood(text):
    text = text.replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$").replace("\t", "\\t").replace("\n", "\\n")
    return '''/// LICENSE and THIRD-PARTY-NOTICES.md, for `ferrorod --licenses`. Made by tools/notices.py.
namespace ferrorod

const NOTICES: str = "''' + text + '''"
'''


def unnamed(by_hand):
    """Files that were made or copied and are in no table, and names in the tables that fit no file."""
    files = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"], capture_output=True, text=True, check=True).stdout.split("\n")
    files = [f for f in files if f and os.path.exists(f)]
    names = [n for line in by_hand.split("\n") if line.startswith("| `") for n in re.findall(r"`([^`]+)`", line.split("|")[1])]
    def made(f):
        if f.startswith("src/generated/") or re.fullmatch(r"(tests|docs)/.*\.(txt|json|svg|png)", f): return True
        if not f.startswith(("src/", "python/")): return False
        return bool(MADE.search("".join(open(f, encoding="utf-8").readlines()[:5])))
    return ["%s was made or copied, and %s does not say from what" % (f, FILE) for f in files if made(f) and not any(fnmatch.fnmatch(f, n) for n in names)] + \
           ["%s names %s, and there is no such file" % (FILE, n) for n in names if not any(fnmatch.fnmatch(f, n) for f in files)]


by_hand = open(FILE, encoding="utf-8").read().split(MARK)[0]
want = {FILE: by_hand + MARK + "\n" + of_blood()}
want["src/generated/notices.blood"] = in_blood(open("LICENSE", encoding="utf-8").read() + "\n" + want[FILE])
if "--check" in sys.argv: bad = [f + " is old: run tools/notices.py" for f, text in want.items() if not os.path.exists(f) or open(f, encoding="utf-8").read() != text]
else:
    bad = []
    for f, text in want.items(): open(f, "w", encoding="utf-8").write(text)
bad += unnamed(by_hand)
for b in bad: print("WRONG", b)
print("notices: %d wrong" % len(bad))
sys.exit(bool(bad))
