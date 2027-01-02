"""Runs commands and draws what they print as docs/run-light.svg and docs/run-dark.svg.
usage: tools/picture.py [--to folder] 'command shown' 'command run' ['command shown' 'command run' ...]"""
import html, re, subprocess, sys, time

given = sys.argv[1:]
to = "docs"
if given[0] == "--to": to, given = given[1], given[2:]
lines = []
for shown, run in zip(given[::2], given[1::2]):
    started = time.time()
    done = subprocess.run(run, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if done.returncode: sys.exit("%s ended with %d:\n%s" % (run, done.returncode, done.stdout[-2000:]))
    lines += [("ask", "$ " + shown)] + [("say", l) for l in re.sub(r"\x1b\[[0-9;]*m", "", done.stdout).rstrip().split("\n") if l.strip()]
    lines += [("time", "%.1f s from start to end" % (time.time() - started)), ("say", "")]
lines.pop()
wide, high = 760, 36 + 22 * len(lines)
for name, back, edge, ink, dim, good in (("light", "#f6f8fa", "#d0d7de", "#24292f", "#57606a", "#1a7f37"), ("dark", "#161b22", "#30363d", "#f0f6fc", "#8b949e", "#3fb950")):
    out = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-label="%s">' % (wide, high, wide, high, html.escape("; ".join(t for _, t in lines if t), True)),
           '<rect x=".5" y=".5" width="%d" height="%d" rx="8" fill="%s" stroke="%s"/>' % (wide - 1, high - 1, back, edge),
           '<g font-family="ui-monospace,SFMono-Regular,Menlo,Consolas,monospace" font-size="14" xml:space="preserve">']
    for i, (kind, text) in enumerate(lines):
        colour = good if " passed" in text else dim if kind == "time" else ink
        out.append('<text x="18" y="%d" fill="%s"%s>%s</text>' % (32 + 22 * i, colour, ' font-weight="600"' if kind == "ask" else "", html.escape(text)))
    open("%s/run-%s.svg" % (to, name), "w").write("\n".join(out + ["</g></svg>"]) + "\n")
print("\n".join(t for _, t in lines))
