"""The processes that help with slow Python functions: they rest when nobody needs them, never in the middle of work, and all
programs on one machine share a limited number of them.
"""
import os
import pathlib
import sys
import threading
import time

import pytest

SOURCE = pathlib.Path(__file__).parents[2] / "python" / "worker.py"


@pytest.fixture
def worker(tmp_path, monkeypatch):
    if not SOURCE.exists() or os.name != "posix": pytest.skip("only beside the source")
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    text = SOURCE.read_text()
    code = text[text.index("code = r'''") + 11:]
    space = {"__name__": "worker"}
    exec(code[:code.index("if sys.argv[-1] == 'worker'")], space)

    class Alive:
        def poll(self): return self.code
        code = None

    class Fake:
        busy, since, watched, gone = 0, 0.0, False, 0

        def __init__(self, at=None): self.p, self.open = Alive(), True

        def close(self): self.open = False

        def ask(self, ask, command, data):
            for _ in range(10):
                time.sleep(0.03)
                if not self.open: raise ValueError("write to closed file")
            if ask.get("dies") and not Fake.gone:
                Fake.gone, self.p.code = 1, -9
                raise space["Gone"]()
            return b"there"

    def here(ask, command, data): time.sleep(0.03); return b"here"
    space.update(Helper=Fake, AT_ONCE=4, REST=0.2, run=here, stream_of=lambda rows: rows, slot=lambda: 99)
    return space


def test_work_that_is_longer_than_the_rest(worker):
    for _ in range(3):
        assert set(worker["all_of"]([({}, b"", b"")] * 40, True)) == {b"here", b"there"}
        time.sleep(0.15)
    # The timer may come late, but it comes.
    until = time.monotonic() + 30
    while worker["HELPERS"] and time.monotonic() < until: time.sleep(0.05)
    assert worker["HELPERS"] == []


def test_a_helper_that_dies(worker):
    assert None not in worker["all_of"]([({"dies": True}, b"", b"")] * 12, True)


def test_many_runs_leave_no_threads(worker):
    """One thread waits to send the helpers home, whatever the number of runs, and also after runs that fail."""
    worker["REST"] = 0.5
    # Another test may have left one that still waits.
    before = set(threading.enumerate())
    def more(): return [t for t in threading.enumerate() if t not in before]

    def fails(ask, command, data): raise worker["Refused"]("A", "b")
    for i in range(10):
        worker["run"] = fails if i % 2 else (lambda ask, command, data: b"here")
        jobs = [({}, b"", b"")] * 8
        if i % 2:
            with pytest.raises(worker["Refused"]): worker["all_of"](jobs, True)
        else: worker["all_of"](jobs, True)
        assert len(more()) <= 1
    until = time.monotonic() + 30
    while more() and time.monotonic() < until: time.sleep(0.05)
    assert not more() and worker["HELPERS"] == [] and worker["Helper"].busy == 0


def test_programs_share_the_places(worker, tmp_path):
    space = {}
    text = SOURCE.read_text()
    code = text[text.index("code = r'''") + 11:]
    exec(code[:code.index("if sys.argv[-1] == 'worker'")], space)
    assert 1 <= space["PLACES"] <= max(1, (os.cpu_count() or 1) - 1)
    held = [space["slot"]() for _ in range(space["PLACES"])]
    assert None not in held and space["slot"]() is None
    os.close(held.pop())
    again = space["slot"]()
    assert again is not None
    for fd in held + [again]: os.close(fd)
