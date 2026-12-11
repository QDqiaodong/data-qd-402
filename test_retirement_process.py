"""Cross-process acceptance scenario for page retirement.

Mirrors the mandated six-page, endurance-three scenario: a suspended business
batch keeps its returned page numbers while a maintenance process reopens the
image, registers a retirement group and moves pages; both the commit and the
process-termination endings are exercised.
"""
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from flash import Flash, WornOut

HELPER = r'''
import sys
import time
from pathlib import Path

from flash import Flash, PAGE_SIZE, WornOut


def pay(value):
    return bytes([value]) * PAGE_SIZE


def flag(directory, name, text="ok"):
    (Path(directory) / name).write_text(text)


def suspend(path, out):
    area = Flash(path)
    with area.batch() as writer:
        assert writer.write(10, pay(20)) == 0
        assert writer.write(99, pay(99)) == 3
        flag(out, "paused")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if (Path(out) / "continue").exists():
                break
            time.sleep(0.02)
        else:
            raise RuntimeError("never resumed")
        assert writer.write(11, pay(11)) == 5          # same value, migrated page
        try:
            writer.write(100, pay(100))
            flag(out, "done", "fail: no WornOut")
            return
        except WornOut:
            pass
        assert writer.write(11, pay(31)) == 5
        assert writer.write(12, pay(21)) == 2
    flag(out, "done", "ok")


def restart(path, out):
    area = Flash(path)
    try:
        assert area.read(10) == pay(10)
        area.read(99)
        flag(out, "done", "fail: 99 still visible")
        return
    except KeyError:
        pass
    with area.batch() as writer:
        writer.write(12, pay(12))
    flag(out, "done", "ok")


if __name__ == "__main__":
    mode, path, out = sys.argv[1], sys.argv[2], sys.argv[3]
    if mode == "suspend":
        suspend(path, out)
    else:
        restart(path, out)
'''


def _python(image, helper, mode, out):
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parent))
    return subprocess.Popen(
        [sys.executable, '-B', str(helper), mode, str(image), str(out)], env=env)


def pay(value):
    from flash import PAGE_SIZE
    return bytes([value]) * PAGE_SIZE


def wait_for(directory, name, timeout=15):
    deadline = time.monotonic() + timeout
    path = Path(directory) / name
    while time.monotonic() < deadline:
        if path.exists():
            return path.read_text()
        time.sleep(0.02)
    raise TimeoutError(name)


class RetirementProcessTests(unittest.TestCase):
    def _run_scenario(self, terminate_old):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            image = tmp / 'flash.sqlite'
            helper = tmp / 'helper.py'
            helper.write_text(HELPER)
            out = tmp / 'out'
            out.mkdir()

            area = Flash(image, physical=6, endurance=3)
            with area.batch() as writer:
                self.assertEqual(writer.write(10, pay(10)), 0)
                self.assertEqual(writer.write(11, pay(11)), 1)
                self.assertEqual(writer.write(12, pay(12)), 2)

            child = _python(image, helper, 'suspend', out)
            maintenance_done = False
            try:
                self.assertEqual(wait_for(out, 'paused'), 'ok')
                # maintenance reopen, register pages 0 and 1, retire one within 2 seconds
                started = time.monotonic()
                maintenance = Flash(image)
                self.assertEqual(maintenance.start_retirement([0, 1]), ((0, 1), ()))
                self.assertEqual(maintenance.retire_one(), ((0,), (1,)))
                self.assertLess(time.monotonic() - started, 2.0)

                layout = maintenance.layout()
                self.assertEqual(layout[1], (1, 1, None))       # page 1 retired
                self.assertEqual(layout[5], (5, 1, 11))         # bytes moved to spare
                self.assertEqual(maintenance.read(11), pay(11))
                self.assertEqual(maintenance.read(10), pay(10))
                with self.assertRaises(KeyError):
                    maintenance.read(99)
                import sqlite3
                with sqlite3.connect(image) as db:
                    self.assertEqual(
                        dict(db.execute('SELECT page,spare FROM retirement')), {0: 4})

                if terminate_old:
                    child.terminate()
                    child.wait()
                maintenance_done = True
            finally:
                # Only clean up on an unexpected failure; the happy path resumes below.
                if not maintenance_done and child.poll() is None:
                    child.terminate()
                    child.wait()

            # maintenance process gone: reopen keeps retirement progress and bytes
            del maintenance
            area = Flash(image)
            self.assertEqual(area.retirement(), ((0,), (1,)))
            self.assertEqual(area.read(11), pay(11))
            self.assertEqual(area.read(10), pay(10))

            if not terminate_old:
                (out / 'continue').write_text('go')
                done_dir = out
                waiter = child
            else:
                done_dir = tmp / 'restart'
                done_dir.mkdir()
                waiter = _python(image, helper, 'restart', done_dir)
            self.assertEqual(wait_for(done_dir, 'done'), 'ok')
            waiter.wait()
            self.assertEqual(waiter.returncode, 0)

            if not terminate_old:
                self.assertEqual(area.read(11), pay(31))
                self.assertEqual(area.read(99), pay(99))
                self.assertEqual(
                    next(pid for pid, _, logical in area.layout() if logical == 99), 3)
                with self.assertRaises(WornOut):
                    with area.batch() as writer:
                        writer.write(100, pay(100))
            else:
                self.assertEqual(area.read(10), pay(10))
                with self.assertRaises(KeyError):
                    area.read(99)
                with area.batch() as writer:
                    self.assertEqual(writer.write(100, pay(100)), 3)

            # rewriting logical 10 must consume its reserved spare and finish retirement
            with area.batch() as writer:
                self.assertEqual(writer.write(10, pay(30)), 4)
            self.assertEqual(area.retirement(), ((), (0, 1)))
            layout = area.layout()
            self.assertIsNone(layout[0][2])
            self.assertIsNone(layout[1][2])
            with self.assertRaises(WornOut):
                with area.batch() as writer:
                    writer.write(200, pay(200))

    def test_suspended_batch_commits_after_maintenance(self):
        self._run_scenario(False)

    def test_suspended_batch_terminated_then_recovered(self):
        self._run_scenario(True)


if __name__ == '__main__':
    unittest.main()
