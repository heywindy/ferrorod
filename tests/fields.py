"""Fields of the protocol that no code here reads. What a client says must be obeyed or refused, never passed over.

usage: fields.py [--all]   Fails when there is one that tests/fields.txt does not explain.
"""
import fnmatch, glob, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "src")

# Text of the program without comments.
# Two of them hold Python for the other side, which is no reading.
code = "\n".join(re.sub(r"//.*", "", open(f).read()) for f in glob.glob(ROOT + "/**/*.blood", recursive=True) if "/generated/" not in f and not f.endswith(("beside.blood", "worker.blood")))
used_messages = set(re.findall(r"spark\.connect\.(\w+)", code))
explained = {}
for line in open(os.path.join(HERE, "fields.txt")):
    if line.strip() and not line.startswith("#"):
        name, why = line.rstrip("\n").split(None, 1)
        explained[name] = why

missing = []
for f in sorted(glob.glob(ROOT + "/generated/**/*.pb.blood", recursive=True)):
    for name, body in re.findall(r"^pub struct (?:spark\.connect\.)?(\w+) \{\n(.*?)^\}", open(f).read(), re.S | re.M):
        for field in re.findall(r"^    pub (?:r#)?(\w+):", body, re.M):
            if field in ("unknown", "unknown_fields") or "Response" in name: continue
            if not re.search(r"\b" + field + r"\b", code): missing.append(f"{name}.{field}")
why = lambda m: next((e for e in explained if fnmatch.fnmatchcase(m, e)), None)
new = [m for m in missing if not why(m)]
gone = [e for e in explained if not fnmatch.filter(missing, e)]
for m in missing if "--all" in sys.argv else new: print(m, explained.get(why(m), ""))
for g in gone: print("no longer needed in fields.txt:", g)
print(f"fields: {len(missing)} not read, {len(new)} not explained")
sys.exit(1 if new or gone else 0)
