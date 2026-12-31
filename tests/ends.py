"""How `ferrorod run` ends: with the code of its program, and leaving neither the program nor a folder behind.
usage: tests/ends.py ferrorod"""
import os, signal, subprocess, sys, tempfile, time

ferrorod, wrong = sys.argv[1], 0


def check(name, got, want):
    global wrong
    if got != want: wrong += 1; print("WRONG %s: %r, and not %r" % (name, got, want))


def alive(pid):
    try: os.kill(pid, 0); return True
    except ProcessLookupError: return False


def ended(name, code, sent, want, group=False):
    """Runs Python code that prints its process id once it is ready, and sends a signal then."""
    with tempfile.TemporaryDirectory() as folder:
        p = subprocess.Popen([ferrorod, "run", sys.executable, "-c", "import os, sys, time\nprint(os.getpid(), flush=True)\n" + code],
                             stdout=subprocess.PIPE, text=True, start_new_session=True, env=dict(os.environ, TMPDIR=folder),
                             # `&` in a shell and `nohup` have signals ignored, and that is handed down.
                             preexec_fn=lambda: [signal.signal(s, signal.SIG_DFL) for s in (signal.SIGINT, signal.SIGHUP)])
        pid = int(p.stdout.readline())
        if sent: (os.killpg if group else os.kill)(p.pid, sent)
        said = p.communicate(timeout=20)[0].strip()
        check(name, (p.returncode, said, alive(pid), os.listdir(folder)), (*want, False, []))


ended("a code", "sys.exit(7)", None, (7, ""))
ended("a signal of the program's own", "os.kill(os.getpid(), 9)", None, (137, ""))
ended("asked to end", "time.sleep(15)", signal.SIGTERM, (143, ""))
ended("the terminal closed", "time.sleep(15)", signal.SIGHUP, (129, ""))
ended("an interrupt from the terminal", "try: time.sleep(15)\nexcept KeyboardInterrupt: print('told'); sys.exit(5)", signal.SIGINT, (5, "told"), group=True)
for flag, start in (("--help", "usage: ferrorod"), ("--version", "ferrorod ")):
    p = subprocess.run([ferrorod, flag], capture_output=True, text=True)
    check(flag, (p.returncode, p.stdout.startswith(start), p.stderr), (0, True, ""))
check("a wrong port", subprocess.run([ferrorod, "x"], capture_output=True).returncode, 2)
print("ends: 8 ways, %d wrong" % wrong)
sys.exit(wrong > 0)
