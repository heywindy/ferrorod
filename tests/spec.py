"""Everything in spec/ has to be proved: Lean reads each file, and takes no `sorry` and no axiom of our own.

usage: spec.py   Without Lean it says so and passes. It installs nothing. LEAN=path names one.
"""
import glob, os, re, shutil, subprocess, sys, tempfile

SPEC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spec")
OWN = {"propext", "Classical.choice", "Quot.sound"}


def lean():
    """A Lean that is here already. The `lean` of elan would fetch one, so the toolchains are looked at first."""
    there = sorted(glob.glob(os.path.expanduser("~/.elan/toolchains/*/bin/lean")))
    found = os.environ.get("LEAN") or (there[-1] if there else shutil.which("lean"))
    return None if found and "/.elan/bin/" in os.path.realpath(found) + found else found


def run(own, *args, **how):
    return subprocess.run([lean(), *args], cwd=SPEC, env={**os.environ, "LEAN_PATH": own}, capture_output=True, text=True, **how)


def built(own, names):
    """Reads these files in turn, and keeps them in the folder `own` for those that import them. Gives what Lean said against one."""
    bad = []
    for n in names:
        r = run(own, "-o", f"{own}/{n}.olean", f"{n}.lean")
        if r.returncode or "sorry" in r.stdout or "warning" in r.stdout: bad.append((r.stdout + r.stderr).strip()[:1500])
    return bad


def main():
    if not lean(): print("spec: SKIPPED, there is no Lean here. Nothing in spec/ was looked at"); return 0
    names = [os.path.basename(f)[:-5] for f in glob.glob(f"{SPEC}/*.lean")]
    text = {n: open(f"{SPEC}/{n}.lean").read() for n in names}
    # Those that are imported come first.
    line = []
    while len(line) < len(names):
        line += [n for n in sorted(names) if n not in line and all(i in line or i not in names for i in re.findall(r"^import (\S+)", text[n], re.M))]
    with tempfile.TemporaryDirectory() as own:
        bad = built(own, line)
        laws = [(n, (re.search(r"^namespace (\S+)", text[n], re.M) or [0, ""])[1], t) for n in line for t in re.findall(r"^theorem (\S+)", text[n], re.M)]
        if not bad:
            for n in {n for n, _, _ in laws}:
                ask = f"import {n}\n" + "".join(f"#print axioms {space}.{t}\n" for m, space, t in laws if m == n)
                r = run(own, "--stdin", input=ask)
                used = {a.strip() for g in re.findall(r"depends on axioms: \[([^\]]*)\]", r.stdout) for a in g.split(",")}
                if r.returncode or used - OWN: bad.append(f"{n}: {r.stdout[:600]}{r.stderr[:300]}")
    for b in bad: print("WRONG", b)
    print(f"spec: {len(line)} files with {len(laws)} theorems, {len(bad)} wrong")
    return 1 if bad else 0


if __name__ == "__main__": sys.exit(main())
