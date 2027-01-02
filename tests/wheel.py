"""Makes a wheel of the program, installs it into a new folder without a network, and runs a session with what came out.
usage: wheel.py build/ferrorod"""
import importlib.util, os, shutil, subprocess, sys, tempfile

ferrorod, tool = os.path.abspath(sys.argv[1]), os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tools", "wheel.py")
said = lambda *command: subprocess.run(command, stdout=subprocess.PIPE, text=True, check=True).stdout.strip()
with tempfile.TemporaryDirectory() as new:
    wheel, again = said(sys.executable, tool, ferrorod, new + "/a"), said(sys.executable, tool, ferrorod, new + "/b")
    if open(wheel, "rb").read() != open(again, "rb").read(): sys.exit("WRONG two wheels of one program differ")
    if importlib.util.find_spec("pip"): pip = [sys.executable, "-m", "pip"]
    elif shutil.which("uv"): pip = ["uv", "pip"]
    else: sys.exit("neither pip nor uv is there to install the wheel")
    said(*pip, "install", "--quiet", "--no-index", "--no-deps", "--target", new + "/there", wheel)
    program = new + "/there/bin/ferrorod"
    if said(program, "--version") != said(ferrorod, "--version"): sys.exit("WRONG the program in the wheel is another one")
    use = "from pyspark.sql import SparkSession; print(SparkSession.builder.master('local[1]').getOrCreate().range(3).count())"
    counted = said(program, "run", sys.executable, "-W", "ignore", "-c", use)
    if counted != "3": sys.exit("WRONG the installed program counts " + counted)
    about = [f for f in os.listdir(new + "/there") if f.endswith(".dist-info")][0]
    if sorted(os.listdir("%s/there/%s/licenses" % (new, about))) != ["LICENSE", "THIRD-PARTY-NOTICES.md"]: sys.exit("WRONG the licenses are not in the wheel")
    print("wheel: %s, %.1f MB, installed and used, 0 wrong" % (os.path.basename(wheel), os.path.getsize(wheel) / 1e6))
