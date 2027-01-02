"""Puts a built ferrorod into a wheel, so that `pip install` can bring it. Nothing is published.
usage: wheel.py build/ferrorod folder    for a Mac with Apple silicon or for Linux on x86-64, told from the file"""
import base64, hashlib, os, re, struct, sys, zipfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
text = lambda name: open(os.path.join(ROOT, name), encoding="utf-8").read()


def platform_of(program):
    """The oldest system that the program says it runs on, as a wheel names it."""
    if program[:8] == struct.pack("<II", 0xFEEDFACF, 0x0100000C):
        at = 32
        for _ in range(struct.unpack_from("<I", program, 16)[0]):
            kind, size = struct.unpack_from("<II", program, at)
            if kind == 0x32:  # LC_BUILD_VERSION
                oldest = struct.unpack_from("<I", program, at + 12)[0]
                # From macOS 11 on, a wheel names only the first number.
                return "macosx_%d_0_arm64" % ((oldest >> 16) + (1 if oldest & 0xFFFF else 0))
            at += size
        sys.exit("the program does not say which macOS it needs")
    if program[:5] == b"\x7fELF\x02" and struct.unpack_from("<H", program, 18)[0] == 62:
        needs = [tuple(map(int, v.split(b"."))) for v in re.findall(rb"\0GLIBC_(\d+\.\d+)", program)]
        if not needs: sys.exit("the program does not say which glibc it needs")
        return "manylinux_%d_%d_x86_64" % max(needs)
    sys.exit("neither for a Mac with Apple silicon nor for Linux on x86-64")


def main(path, folder):
    program = open(path, "rb").read()
    version = re.search(r'version: "([\d.]+)"', text("package.blood"))[1]
    tag = "py3-none-" + platform_of(program)
    about = "ferrorod-%s.dist-info" % version
    files = {
        "ferrorod-%s.data/scripts/ferrorod" % version: program,
        about + "/METADATA": "\n".join([
            "Metadata-Version: 2.4", "Name: ferrorod", "Version: " + version, "Summary: Runs PySpark tests without a JVM: one small program that speaks Spark Connect",
            "License-Expression: MIT", "License-File: LICENSE", "License-File: THIRD-PARTY-NOTICES.md", "Project-URL: Source, https://github.com/heywindy/ferrorod", "Project-URL: Changes, https://github.com/heywindy/ferrorod/blob/main/CHANGELOG.md",
            "Requires-Python: >=3.9", "Description-Content-Type: text/markdown", "",
            "`ferrorod run pytest tests` runs tests that make a session with `master(\"local[1]\")` as they are, without Java. PySpark is needed and not brought along.", "",
            "What works, and what does not: https://github.com/heywindy/ferrorod/blob/main/docs/support.md", "",
            "Apache Spark is a trademark of the Apache Software Foundation, which has nothing to do with this project.", ""]).encode(),
        about + "/WHEEL": ("Wheel-Version: 1.0\nGenerator: tools/wheel.py\nRoot-Is-Purelib: false\nTag: %s\n" % tag).encode(),
        about + "/licenses/LICENSE": text("LICENSE").encode(), about + "/licenses/THIRD-PARTY-NOTICES.md": text("THIRD-PARTY-NOTICES.md").encode()}
    record = "".join("%s,sha256=%s,%d\n" % (n, base64.urlsafe_b64encode(hashlib.sha256(b).digest()).rstrip(b"=").decode(), len(b)) for n, b in files.items())
    files[about + "/RECORD"] = (record + about + "/RECORD,,\n").encode()
    os.makedirs(folder, exist_ok=True)
    out = os.path.join(folder, "ferrorod-%s-%s.whl" % (version, tag))
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for n, b in files.items():
            # One date for all, so that the same program gives the same wheel.
            i = zipfile.ZipInfo(n, (2020, 1, 1, 0, 0, 0))
            i.compress_type, i.create_system = zipfile.ZIP_DEFLATED, 3
            i.external_attr = (0o100755 if "/scripts/" in n else 0o100644) << 16
            z.writestr(i, b)
    print(out)


if len(sys.argv) != 3: sys.exit(__doc__)
main(*sys.argv[1:])
