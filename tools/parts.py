"""Runs the parts of a check, as many at a time as the computer has room for.

usage: parts.py FOLDER SECONDS      FOLDER/list has a part in each line: its name, a tab, and its command as sh has it, in the order in which they start

What a part says goes to FOLDER/<name>.txt and .err, and the names of those that failed to FOLDER/bad. How many run at a time is `jobs` in spec/Checks.lean. What a part needs
is what those needed that have ended, measured here and now: nobody has to write down how many cores a computer should use. So it begins with one. spec/Parts.tla is this loop.
"""
import os, shlex, subprocess, sys, time


def cores(): return len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()


def room(): return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")


def jobs(cores, need, room, holds): return max(1, min(int(cores / need), int(room / holds)))


def main():
    folder, limit = sys.argv[1:3]
    waiting = [l.rstrip("\n").split("\t", 1) for l in open(os.path.join(folder, "list"))]
    names = [n for n, _ in waiting]; assert len(set(names)) == len(names), "two parts have one name"
    running, bad, worked, lasted, largest, may = {}, [], 0.0, 0.0, 1, 1
    while waiting or running:
        if waiting and len(running) < may:
            name, command = waiting.pop(0)
            with open(os.path.join(folder, name + ".txt"), "w") as out, open(os.path.join(folder, name + ".err"), "w") as err:
                p = subprocess.Popen(["perl", "-e", "alarm shift; exec @ARGV", limit, *shlex.split(command)], stdin=subprocess.DEVNULL, stdout=out, stderr=err)
            running[p.pid] = name, time.monotonic(), p
            continue
        pid, status, used = os.wait4(-1, 0)
        name, began, p = running.pop(pid)
        p.returncode = code = os.waitstatus_to_exitcode(status)
        if code:
            bad.append(name)
            if code in (-14, 142):
                with open(os.path.join(folder, name + ".err"), "a") as err: err.write(f"{name} was stopped after {limit} s\n")
        worked += used.ru_utime + used.ru_stime; lasted += time.monotonic() - began
        # Linux counts in kilobytes. A program and its server are two processes, and this is the larger of them.
        largest = max(largest, 2 * used.ru_maxrss * (1 if sys.platform == "darwin" else 1024))
        # One core at least: a part that had to wait for one looks as if it needed less.
        may = jobs(cores(), max(1, worked / lasted), room(), largest)
    with open(os.path.join(folder, "bad"), "w") as f: f.writelines(n + "\n" for n in bad)
    print(f"parts: {len(names)}, {worked:.0f} s of processor; each needed {worked / lasted:.1f} cores and up to {largest / 2**30:.1f} GB, so {may} at a time on {cores()} cores")


if __name__ == "__main__": main()
