"""How `ferrorod run` ends: with the code of its program, and leaving neither the program nor a folder behind. The program hears of each
signal one time, whether its whole group was told, as by Ctrl-C, or `ferrorod run` alone.
usage: tests/ends.py ferrorod"""
import concurrent.futures, os, signal, subprocess, sys, tempfile, time

ferrorod, wrong = sys.argv[1], 0


def check(name, got, want):
    global wrong
    if got != want: wrong += 1; print("WRONG %s: %r, and not %r" % (name, got, want))


def alive(pid):
    try: os.kill(pid, 0); return True
    except ProcessLookupError: return False


WAYS = 0


def ended(name, code, sent, want, group=False):
    """Runs Python code and sends a signal once it is ready, which it says by printing its process id: before the code, or at READY."""
    global WAYS; WAYS += 1
    ready = "print(os.getpid(), flush=True)"
    code = code.replace("READY", ready) if "READY" in code else ready + "\n" + code
    with tempfile.TemporaryDirectory() as folder:
        p = subprocess.Popen([ferrorod, "run", sys.executable, "-c", "import os, sys, time\n" + code],
                             stdout=subprocess.PIPE, text=True, start_new_session=True, env=dict(os.environ, TMPDIR=folder),
                             # `&` in a shell and `nohup` have signals ignored, and that is handed down.
                             preexec_fn=lambda: [signal.signal(s, signal.SIG_DFL) for s in (signal.SIGINT, signal.SIGHUP)])
        pid = int(p.stdout.readline())
        if sent: (os.killpg if group else os.kill)(p.pid, sent)
        said = p.communicate(timeout=20)[0].strip()
        if sent == signal.SIGKILL:
            # Nobody waits for the two that are left.
            for _ in range(200):
                if not alive(pid) and not os.listdir(folder): break
                time.sleep(0.05)
        check(name, (p.returncode, said, alive(pid), os.listdir(folder)), (*want, False, []))


ended("a code", "sys.exit(7)", None, (7, ""))
ended("a signal of the program's own", "os.kill(os.getpid(), 9)", None, (137, ""))
ended("asked to end", "time.sleep(15)", signal.SIGTERM, (143, ""))
ended("the terminal closed", "time.sleep(15)", signal.SIGHUP, (129, ""))
ended("an interrupt from the terminal", "try: READY; time.sleep(15)\nexcept KeyboardInterrupt: print('told'); sys.exit(5)", signal.SIGINT, (5, "told"), group=True)
# The first signal starts the clock, and what comes after it is counted.
COUNT = """import signal
heard = []
for s in (2, 15, 1): signal.signal(s, lambda n, _: heard.append(n))
READY
while not heard: time.sleep(0.01)
time.sleep(0.5); print(*heard)"""
for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    ended("signal %d for the group" % s, COUNT, s, (0, str(int(s))), group=True)
    ended("signal %d for ferrorod alone" % s, COUNT, s, (0, str(int(s))))
ended("an interrupt for ferrorod alone", "try: READY; time.sleep(15)\nexcept KeyboardInterrupt: print('told'); sys.exit(5)", signal.SIGINT, (5, "told"))
ended("ferrorod killed", "time.sleep(15)", signal.SIGKILL, (-9, ""))
ended("ferrorod killed, and a program that takes its time", "import signal\nsignal.signal(15, lambda *_: (time.sleep(0.3), print('end', flush=True), os._exit(0)))\nREADY\ntime.sleep(15)", signal.SIGKILL, (-9, "end"))
# A suite closes its session when it is interrupted, as the server is still there.
SESSION = """from pyspark.sql import SparkSession
s = SparkSession.builder.master('local[1]').getOrCreate(); s.sql('SELECT 1').collect()
try: READY; time.sleep(15)
except KeyboardInterrupt: print(s.sql('SELECT 7 a').collect()[0].a); s.stop(); sys.exit(5)"""
# Which thread of a process hears a signal is chance, so these are asked several times.
for _ in range(8):
    ended("a session after an interrupt for the group", SESSION, signal.SIGINT, (5, "7"), group=True)
    ended("an interrupt from the terminal, again", "try: READY; time.sleep(15)\nexcept KeyboardInterrupt: print('told'); sys.exit(5)", signal.SIGINT, (5, "told"), group=True)
ended("a session after an interrupt for ferrorod alone", SESSION, signal.SIGINT, (5, "7"))
# A program that ferrorod did not get into says so, and nobody else does.
MAKES = "from pyspark.sql import SparkSession\nSparkSession.builder.master('local[1]').getOrCreate()"
for name, args, says in (("-I", ["-I", "-c", MAKES], "PYTHONPATH"), ("-E", ["-E", "-c", MAKES], "PYTHONPATH"), ("no session and a failure", ["-c", "import sys; sys.exit(1)"], "no session with a master was made"),
                         ("no session", ["-c", "pass"], ""), ("a session", ["-c", MAKES + "; import sys; sys.exit(1)"], "")):
    WAYS += 1
    said = [l for l in subprocess.run([ferrorod, "run", sys.executable, *args], capture_output=True, text=True).stderr.split("\n") if l.startswith("ferrorod: ")]
    check(name, (len(said), says in "".join(said)), (1 if says else 0, True))
# Many at once, so that the guard of each is sometimes the faster one: what a program left is looked at before its folder goes.
def quiet(_):
    p = subprocess.run([ferrorod, "run", sys.executable, "-c", "pass"], capture_output=True, text=True)
    return p.returncode, p.stderr
with concurrent.futures.ThreadPoolExecutor(40) as many: check("many without a session", set(many.map(quiet, range(600))), {(0, "")})
for flag, start in (("--help", "usage: ferrorod"), ("--version", "ferrorod "), ("--licenses", "MIT License")):
    p = subprocess.run([ferrorod, flag], capture_output=True, text=True)
    check(flag, (p.returncode, p.stdout.startswith(start), p.stderr), (0, True, ""))
for args, says in ((["x"], "x is neither"), (["70000"], "70000 is no port"), (["--port", "15002"], "ferrorod 15002"), (["--wrong"], "no option --wrong"), (["run"], "needs a program"), (["15002", "y"], "here is y")):
    p = subprocess.run([ferrorod, *args], capture_output=True, text=True)
    check(" ".join(args), (p.returncode, p.stdout, says in p.stderr.split("\n")[0]), (2, "", True))
print("ends: %d ways, %d wrong" % (WAYS + 10, wrong))
sys.exit(wrong > 0)
