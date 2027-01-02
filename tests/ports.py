"""Ports for the servers of the tests, of which many run at the same time.

A port that the system gives for 0 and that is closed again is free for everybody until the server listens there: another program may get it in between, and a
client of Spark that comes to a program which is no server waits without an end. So these ports are none that the system gives by itself, and whoever has one
holds a lock on its number until the process ends.
"""
import errno, fcntl, os, random, socket, subprocess, sys, tempfile

HELD = []


def given_by_the_system():
    """The first port that the system gives by itself."""
    if sys.platform == "darwin": return int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "net.inet.ip.portrange.first"]))
    return int(open("/proc/sys/net/ipv4/ip_local_port_range").read().split()[0])


def free_port():
    below = given_by_the_system(); own = socket.IPPORT_RESERVED if hasattr(socket, "IPPORT_RESERVED") else 1024
    for port in random.sample(range(own, below), min(1000, below - own)):
        f = open(os.path.join(tempfile.gettempdir(), f"ferrorod-test-port-{port}"), "w")
        try: fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError: f.close(); continue
        try:
            for kind, host in ((socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")):
                with socket.socket(kind) as s:
                    try: s.bind((host, port))
                    except OSError as e:
                        if e.errno == errno.EADDRINUSE or kind == socket.AF_INET: raise
        except OSError: f.close(); continue
        HELD.append(f)
        return port
    raise SystemExit("no port is free")
