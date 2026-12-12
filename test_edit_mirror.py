"""Acceptance mirror for concurrent begin_edit()/commit() semantics.

Reproduces the mandated five-physical-page, endurance-two scenario: a suspended
edit merges with another caller's ordinary batches, rejects a touched byte that
changed and was restored, and reports WornOut without a trace when the merged
pages cannot both be carried.
"""
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from flash import (
    Flash, PAGE_SIZE, EditConflict, EditBusy, WornOut,
)


def pay(value):
    return bytes([value & 0xFF]) * PAGE_SIZE


def base_image(path):
    area = Flash(path, physical=5, endurance=2)
    with area.batch() as writer:
        for logical in (10, 11, 12):
            writer.write(logical, pay(0))
    return area


class EditAcceptanceMirror(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    # -- mandated merge beat ---------------------------------------------

    def test_hanging_edit_merges_independent_concurrent_changes(self):
        image = self.dir / 'image.sqlite'
        area = base_image(image)
        edit = area.begin_edit()
        edit.write(10, 0, b'\xAA')
        edit.write(11, 0, b'\xBB')

        # Another caller reopens and confirms two ordinary batches touching
        # other bytes of page 10, so its carrier is swapped.
        other = Flash(image)
        started = time.monotonic()
        with other.batch() as writer:
            writer.write(10, bytes(4) + b'\x11' + bytes(27))
        with other.batch() as writer:
            writer.write(10, bytes(4) + b'\x22' + bytes(27))
        with sqlite3.connect(image) as db:
            with db:
                mode, _, _ = db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        self.assertLess(time.monotonic() - started, 2.0)

        # The suspended edit still sees its start-of-edit view of page 10,
        # overlaid with its own staged leading byte.
        self.assertEqual(edit.read(10, 0, 9), b'\xAA' + bytes(8))

        before = dict((page, (writes, logical)) for page, writes, logical in
                      area.layout())
        edit.commit()

        # Page 10 keeps the concurrent value at bytes 4; the edit's byte 0 wins.
        self.assertEqual(area.read(10), b'\xAA' + bytes(3) + b'\x22' + bytes(27))
        self.assertEqual(edit.closed if hasattr(edit, 'closed') else True, True)
        self.assertEqual(area.read(11)[:2], b'\xBB\x00')
        after = dict((page, (writes, logical)) for page, writes, logical in
                     area.layout())
        for logical in (10, 11):
            carrier = next(page for page, (_, carried) in after.items()
                           if carried == logical)
            self.assertEqual(after[carrier][0], before[carrier][0] + 1)

    # -- mandated conflict beat ------------------------------------------

    def test_restored_touched_byte_conflicts_and_leaves_no_trace(self):
        image = self.dir / 'image.sqlite'
        area = base_image(image)
        before_layout = area.layout()

        edit = area.begin_edit()
        edit.write(10, 0, b'\xAA')
        edit.write(11, 0, b'\xBB')

        other = Flash(image)
        with other.batch() as writer:
            writer.write(12, b'\x07' + bytes(31))    # change logical 12 byte 0
        # The suspended edit's first read of logical 12 returns the original zero.
        self.assertEqual(edit.read(12, 0, 1), b'\x00')
        with other.batch() as writer:
            writer.write(12, pay(0))                 # restore the byte to zero

        after_other = area.layout()
        with self.assertRaises(EditConflict):
            edit.commit()

        # The edit left nothing behind; the other caller's carrier swap stands.
        self.assertEqual(area.layout(), after_other)
        self.assertEqual(area.read(10), pay(0))
        self.assertEqual(area.read(11), pay(0))
        self.assertEqual(area.read(12), pay(0))

    # -- mandated capacity beat ------------------------------------------

    def test_capacity_failure_does_not_touch_either_page(self):
        image = self.dir / 'image.sqlite'
        area = Flash(image, physical=2, endurance=2)
        with area.batch() as writer:
            writer.write(10, pay(0))
            writer.write(11, pay(0))
        # Page 1 is exhausted; page 0 still has budget. Two rewrites already on
        # full carriers cannot share the single spare life that remains.
        with sqlite3.connect(image) as db:
            with db:
                db.execute('UPDATE pages SET writes=2 WHERE id=1')
        before_layout = area.layout()
        before_10, before_11 = area.read(10), area.read(11)

        edit = area.begin_edit()
        edit.write(10, 0, b'\x01')
        edit.write(11, 0, b'\x02')
        with self.assertRaises(WornOut):
            edit.commit()

        self.assertEqual(area.layout(), before_layout)
        self.assertEqual(area.read(10), before_10)
        self.assertEqual(area.read(11), before_11)

    # -- interface --------------------------------------------------------

    def test_validation_and_lifecycle(self):
        area = base_image(self.dir / 'image.sqlite')
        edit = area.begin_edit()
        for offset, length in ((-1, 1), (0, 0), (0, -1), (32, 1), (31, 2)):
            with self.assertRaises(ValueError):
                edit.read(10, offset, length)
        for offset, data in ((0, b''), (0, bytearray(b'x')), (32, b'x'), (-1, b'x')):
            with self.assertRaises(ValueError):
                edit.write(10, offset, data)
        with self.assertRaises(KeyError):
            edit.read(99, 0, 1)
        edit.abort()
        edit.abort()
        for call in (lambda: edit.read(10, 0, 1),
                     lambda: edit.write(10, 0, b'x'),
                     lambda: edit.commit()):
            with self.assertRaises(RuntimeError):
                call()

    def test_sixty_four_page_limit(self):
        image = self.dir / 'wide.sqlite'
        area = Flash(image, physical=70, endurance=2)
        with area.batch() as writer:
            for logical in range(70):
                writer.write(logical, pay(0))
        edit = area.begin_edit()
        for logical in range(64):
            edit.write(logical, 0, b'x')
        with self.assertRaises(ValueError):
            edit.write(64, 0, b'x')
        edit.abort()

    def test_overlapping_writes_last_wins_and_are_hidden(self):
        area = base_image(self.dir / 'image.sqlite')
        edit = area.begin_edit()
        edit.write(10, 0, b'AAAAAAAA')
        edit.write(10, 4, b'BB')
        edit.write(10, 2, b'C')
        self.assertEqual(edit.read(10, 0, 10), b'AACABBAA\x00\x00')
        # Ordinary readers never see staged bytes.
        self.assertEqual(area.read(10), pay(0))
        self.assertEqual(area.layout()[0][2], 10)
        edit.abort()
        self.assertEqual(area.read(10), pay(0))

    def test_two_edits_merge_each_other(self):
        area = base_image(self.dir / 'image.sqlite')
        left = area.begin_edit()
        right = area.begin_edit()
        left.write(10, 0, b'\x01')
        right.write(10, 1, b'\x02')
        left.write(11, 0, b'\x05')
        right.write(12, 0, b'\x07')
        left.commit()
        right.commit()
        self.assertEqual(area.read(10)[:3], b'\x01\x02\x00')
        self.assertEqual(area.read(11)[:1], b'\x05')
        self.assertEqual(area.read(12)[:1], b'\x07')

    def test_untouched_byte_change_is_merged(self):
        area = base_image(self.dir / 'image.sqlite')
        edit = area.begin_edit()
        edit.read(10, 0, 1)
        edit.write(11, 0, b'\x02')
        with area.batch() as writer:
            writer.write(10, bytes(5) + b'\x01' + bytes(26))
        edit.commit()
        self.assertEqual(area.read(10), bytes(5) + b'\x01' + bytes(26))
        self.assertEqual(area.read(11)[0], 2)

    def test_read_only_edit_conflicts_on_changed_touched_byte(self):
        area = base_image(self.dir / 'image.sqlite')
        edit = area.begin_edit()
        edit.read(10, 0, 1)
        with area.batch() as writer:
            writer.write(10, b'\x09' + bytes(31))
        with self.assertRaises(EditConflict):
            edit.commit()

    def test_open_batch_still_holds_a_rewritten_page(self):
        area = base_image(self.dir / 'image.sqlite')
        edit = area.begin_edit()
        edit.write(10, 0, b'\x09')
        from flash import Writer
        writer = Writer(area)
        writer._begin()
        try:
            writer.write(10, bytes(4) + b'\x05' + bytes(27))
            with self.assertRaises(EditBusy):
                edit.commit()
        finally:
            writer._commit()
            writer._close()
        # The old batch still finished by its original page number.
        self.assertEqual(area.read(10)[:5], bytes(4) + b'\x05')
        # The aborted edit left nothing behind.
        self.assertEqual(area.read(11), pay(0))

    def test_identical_content_commit_spends_no_wear(self):
        area = base_image(self.dir / 'image.sqlite')
        before = area.layout()
        edit = area.begin_edit()
        edit.read(10, 0, 4)
        edit.commit()
        self.assertEqual(area.layout(), before)

    def test_block_mode_rejects_begin_edit(self):
        from test_block_mode import Device

        class Medium(Device):
            pass
        image = self.dir / 'block.sqlite'
        device = self.dir / 'device.sqlite'
        area = Flash(image, physical=4, endurance=2, medium=Medium(device, 4))
        with self.assertRaises(NotImplementedError):
            area.begin_edit()


HELPER = r'''
import sys
import time
from pathlib import Path

from flash import Flash

image, out = sys.argv[1], Path(sys.argv[2])
area = Flash(image)
edit = area.begin_edit()
edit.write(10, 0, b"\xAA")
edit.write(11, 0, b"\xBB")
(out / "paused").write_text("ok")
while not (out / "continue").exists():
    time.sleep(0.01)
edit.commit()
(out / "done").write_text("ok")
'''


class EditProcessMirror(unittest.TestCase):
    """A hanging edit in another process, checkpointed while it holds its view."""

    def test_foreign_edit_hangs_across_checkpoint_then_merges(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            image = tmp / 'image.sqlite'
            out = tmp / 'out'
            out.mkdir()
            helper = tmp / 'helper.py'
            helper.write_text(HELPER)
            area = base_image(image)

            import os
            env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parent))
            child = subprocess.Popen([sys.executable, '-B', str(helper),
                                      str(image), str(out)], env=env)
            try:
                deadline = time.monotonic() + 15
                while not (out / 'paused').exists():
                    if time.monotonic() > deadline or child.poll() is not None:
                        self.fail('edit process never paused')
                    time.sleep(0.01)

                started = time.monotonic()
                other = Flash(image)
                with other.batch() as writer:
                    writer.write(10, bytes(3) + b'\x01' + bytes(28))
                with other.batch() as writer:
                    writer.write(10, bytes(3) + b'\x02' + bytes(28))
                with sqlite3.connect(image) as db:
                    with db:
                        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                self.assertLess(time.monotonic() - started, 2.0)

                (out / 'continue').write_text('go')
                child.wait(15)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()

            self.assertEqual(child.returncode, 0)
            self.assertEqual((out / 'done').read_text(), 'ok')
            self.assertEqual(area.read(10), b'\xAA' + bytes(2) + b'\x02' + bytes(28))
            self.assertEqual(area.read(11)[:2], b'\xBB\x00')


if __name__ == '__main__':
    unittest.main()
