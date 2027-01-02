"""Starts a program of its own beside the suite."""
import os
import subprocess
import sys


def run(program, folder=None, timeout=120, **more):
    """The program knows nothing of the session of these tests, nor of a real Spark that started them. `more`: what its environment has besides.

    With `close_fds=False` and without `cwd` Python starts it with `posix_spawn`. Otherwise it forks, and gRPC, which some tests use, then starts its threads again in the new process
    before that has become the program. On a Mac they end it now and then: with the signal 5 or 6 and without a word."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PYSPARK_GATEWAY", "SPARK_", "FERROROD_CORES", "FERROROD_TIES"))}
    at = f"import os; os.chdir({str(folder)!r})\n" if folder else ""
    done = subprocess.run([sys.executable, "-W", "ignore", "-c", at + program], capture_output=True, text=True, timeout=timeout, env={**env, **more}, close_fds=False)
    assert done.returncode >= 0, f"signal {-done.returncode} ended the program: {done.stderr[-2000:]}"
    return done
