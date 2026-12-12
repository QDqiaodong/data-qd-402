"""Acceptance mirror for the experimental block-erase device mode."""
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from flash import Flash, PAGE_SIZE, ReclaimBusy, WornOut


def pay(value):
    return bytes([value & 0xFF]) * PAGE_SIZE


class Device:
    """File-backed block-erase medium shared across processes.

    ``erase_mode`` (``before``/``after``) makes the next erase of ``hang_block``
    wait between writing the hang flag and the effect (or after it) until a
    ``release`` file appears.
    """

    def __init__(self, path, block_size):
        self.path = Path(path)
        self.block_size = block_size
        with self._db() as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS slots '
                       '(id INTEGER PRIMARY KEY, data BLOB)')
            db.execute('CREATE TABLE IF NOT EXISTS counts '
                       '(block INTEGER PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0)')
            db.execute('CREATE TABLE IF NOT EXISTS control (key TEXT PRIMARY KEY, value TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS programs '
                       '(slot INTEGER PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0)')

    def _db(self):
        return sqlite3.connect(self.path, timeout=10)

    def _control(self, key):
        with self._db() as db:
            row = db.execute('SELECT value FROM control WHERE key=?', (key,)).fetchone()
        return row[0] if row else None

    def set_control(self, key, value):
        with self._db() as db:
            db.execute('INSERT OR REPLACE INTO control VALUES (?,?)', (key, value))

    def read(self, slot):
        with self._db() as db:
            row = db.execute('SELECT data FROM slots WHERE id=?', (slot,)).fetchone()
        return row[0] if row and row[0] is not None else None

    def raw_program(self, slot, data):
        with self._db() as db:
            db.execute('INSERT OR REPLACE INTO slots VALUES (?,?)', (slot, data))
            db.execute('''INSERT INTO programs(slot,count) VALUES (?,1)
                          ON CONFLICT(slot) DO UPDATE SET count=count+1''', (slot,))

    def program(self, slot, data):
        assert isinstance(data, bytes) and len(data) == PAGE_SIZE
        with self._db() as db:
            row = db.execute('SELECT data FROM slots WHERE id=?', (slot,)).fetchone()
            if row is not None and row[0] is not None:
                raise AssertionError(f'slot {slot} is not erased')
            db.execute('INSERT OR REPLACE INTO slots VALUES (?,?)', (slot, data))
            db.execute('''INSERT INTO programs(slot,count) VALUES (?,1)
                          ON CONFLICT(slot) DO UPDATE SET count=count+1''', (slot,))

    def erase(self, block):
        mode = self._control('erase_mode')
        hang = self._control('hang_block')
        should_hang = hang is not None and str(block) == hang and mode in ('before', 'after')
        if should_hang and mode == 'before':
            self._hang()
        with self._db() as db:
            for slot in range(block * self.block_size, (block + 1) * self.block_size):
                db.execute('INSERT OR REPLACE INTO slots VALUES (?,NULL)', (slot,))
            db.execute('''INSERT INTO counts(block,count) VALUES (?,1)
                          ON CONFLICT(block) DO UPDATE SET count=count+1''', (block,))
        if should_hang and mode == 'after':
            self._hang()

    def _hang(self):
        flagdir = Path(os.environ['BLOCK_TEST_DIR'])
        (flagdir / 'hung').write_text('hung')
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if (flagdir / 'release').exists():
                return
            time.sleep(0.01)
        raise RuntimeError('hang never released')

    def erase_count(self, block):
        with self._db() as db:
            row = db.execute('SELECT count FROM counts WHERE block=?', (block,)).fetchone()
        return row[0] if row else 0

    def program_count(self, slot):
        with self._db() as db:
            row = db.execute('SELECT count FROM programs WHERE slot=?', (slot,)).fetchone()
        return row[0] if row else 0

    def total_programs(self):
        with self._db() as db:
            return db.execute('SELECT COALESCE(SUM(count),0) FROM programs').fetchone()[0]


class BlockModeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        os.environ['BLOCK_TEST_DIR'] = str(self.dir)
        self.image = self.dir / 'flash.sqlite'
        self.device = self.dir / 'device.sqlite'
        self.medium = Device(self.device, 4)
        self.flash = Flash(self.image, physical=8, endurance=2, medium=self.medium)

    def tearDown(self):
        os.environ.pop('BLOCK_TEST_DIR', None)
        self.tmp.cleanup()

    def write_block0(self):
        with self.flash.batch() as writer:
            for slot, logical in enumerate(range(10, 14)):
                self.assertEqual(writer.write(logical, pay(logical)), slot)

    # -- interface --------------------------------------------------------

    def test_interfaces_and_geometry(self):
        self.assertEqual(len(self.flash.layout()), 8)
        self.assertEqual(self.flash.image_id(),
                         Flash(self.image, physical=8, endurance=2,
                               medium=Device(self.device, 4)).image_id())
        with self.assertRaises(ValueError):
            Flash(self.image, physical=8, endurance=3, medium=Device(self.device, 4))
        with self.assertRaises(ValueError):
            Flash(self.image, physical=8, endurance=2)    # page reopen of block image
        with self.assertRaises(ValueError):
            Flash(self.dir / 'bad', physical=8, endurance=2,
                  medium=Device(self.dir / 'd3', 3))
        with self.assertRaises(ValueError):
            Flash(self.dir / 'odd', physical=6, endurance=2,
                  medium=Device(self.dir / 'd4', 4))
        with self.assertRaises(ValueError):
            Flash(self.image, medium=None)
        for call in (lambda: self.flash.retirement(),
                     lambda: self.flash.start_retirement([0]),
                     lambda: self.flash.retire_one(),
                     lambda: self.flash.move_pages('a' * 32, 'b', [1], lambda m: m),
                     lambda: self.flash.accept_move(b'{}'),
                     lambda: self.flash.cancel_move('a' * 32)):
            with self.assertRaises(NotImplementedError):
                call()
        plain = Flash(self.dir / 'plain', physical=4, endurance=2)
        with self.assertRaises(NotImplementedError):
            plain.reclaim(0, 1)
        with self.assertRaises(NotImplementedError):
            with plain.batch() as writer:
                writer.discard(1)

    def test_write_discard_same_value_and_wear(self):
        self.write_block0()
        self.assertEqual([row[2] for row in self.flash.layout()][:4], [10, 11, 12, 13])
        # Committed same-value write spends no wear.
        with self.flash.batch() as writer:
            self.assertEqual(writer.write(10, pay(10)), 0)
        self.assertEqual(self.flash.layout()[0], (0, 1, 10))
        self.assertEqual(self.medium.program_count(0), 1)
        # Within one batch the batch's own last result decides identity; every
        # differing value takes a fresh programmable slot and one wear unit.
        with self.flash.batch() as writer:
            first = writer.write(11, pay(99))
            self.assertEqual(writer.write(11, pay(99)), first)     # same value
            second = writer.write(11, pay(98))                     # differs
            self.assertNotEqual(second, first)
            self.assertEqual(writer.write(11, pay(98)), second)    # same again
        self.assertEqual(self.flash.read(11), pay(98))
        self.assertEqual(self.medium.program_count(first), 1)
        self.assertEqual(self.medium.program_count(second), 1)
        self.assertEqual(self.flash.layout()[second], (second, 1, 11))
        self.assertIsNone(self.flash.layout()[first][2])
        first = second
        # Discard an unmapped page: no-op.
        with self.flash.batch() as writer:
            writer.discard(999)
        # Discard frees the logical but keeps the slot unprogrammable.
        with self.flash.batch() as writer:
            writer.discard(11)
        with self.assertRaises(KeyError):
            self.flash.read(11)
        self.assertIsNone(self.flash.layout()[first][2])
        # Both the superseded slot and the discarded slot stay unprogrammable.
        free = {slot for slot, writes, logical in self.flash.layout()
                if logical is None}
        self.assertIn(1, free)
        self.assertIn(first, free)
        with self.flash.batch() as writer:
            target = writer.write(20, pay(20))
        self.assertGreater(target, 3)                          # skips discarded slots
        # Rollback publishes nothing and programs nothing.
        before = self.flash.layout()
        programs = self.medium.total_programs()
        try:
            with self.flash.batch() as writer:
                writer.write(21, pay(21))
                raise RuntimeError('roll back')
        except RuntimeError:
            pass
        self.assertEqual(self.flash.layout(), before)
        self.assertEqual(self.medium.total_programs(), programs)
        for slot, writes, logical in self.flash.layout():
            if logical is not None:
                self.assertEqual(writes, self.medium.program_count(slot))

    # -- reclaim ----------------------------------------------------------

    def test_reclaim_validation_retry_and_wear(self):
        self.write_block0()
        with self.flash.batch() as writer:
            for logical in (12, 13):
                writer.discard(logical)
        self.assertEqual(self.flash.reclaim(0, 1), 'reclaimed')
        self.assertEqual(self.flash.reclaim(0, 1), 'reclaimed')
        self.assertEqual(self.medium.erase_count(0), 1)
        with self.assertRaises(ValueError):
            self.flash.reclaim(0, 3)                 # skipped round
        with self.assertRaises(ValueError):
            self.flash.reclaim(0, 2)                 # nothing discarded now
        with self.assertRaises(ValueError):
            self.flash.reclaim(0.0, 2)
        with self.assertRaises(ValueError):
            self.flash.reclaim(5, 1)
        # Erased slots are allocatable again, wearing in least-wear order, and
        # erasing kept the accumulated wear counts.
        wear = {slot: writes for slot, writes, _ in self.flash.layout()}
        with self.flash.batch() as writer:
            self.assertEqual(writer.write(30, pay(30)), 6)
        self.assertEqual(self.flash.layout()[6], (6, 1, 30))
        self.assertEqual(wear[2], 1)                 # discarded slot keeps wear
        self.assertEqual(self.flash.read(10), pay(10))
        self.assertEqual(self.flash.read(11), pay(11))

    def test_reclaim_requires_capacity_outside_block(self):
        self.write_block0()
        with self.flash.batch() as writer:
            for logical in (12, 13):
                writer.discard(logical)
        with self.flash.batch() as writer:
            for slot, logical in enumerate(range(14, 18), start=4):
                self.assertEqual(writer.write(logical, pay(logical)), slot)
        with self.flash.batch() as writer:
            for logical in range(14, 18):
                writer.discard(logical)
        # Two live pages need three spare slots outside the block; none exist.
        with self.assertRaises(WornOut):
            self.flash.reclaim(0, 1)
        self.assertEqual(self.medium.erase_count(0), 0)
        self.assertEqual(self.flash.read(10), pay(10))
        self.assertEqual(self.flash.layout(), tuple(self.flash.layout()))

    def test_reclaim_busy_while_batch_occupies_block(self):
        self.write_block0()
        with self.flash.batch() as writer:
            writer.discard(13)                       # slot 3 in block 0
            writer.write(10, pay(80))                # old carrier 0 is in block 0
            with self.assertRaises(ReclaimBusy):
                self.flash.reclaim(0, 1)
        with self.flash.batch() as writer:
            writer.discard(10)
        self.assertEqual(self.flash.reclaim(0, 1), 'reclaimed')

    def test_reclaim_rejects_second_call_while_one_is_in_flight(self):
        self.write_block0()
        with self.flash.batch() as writer:
            writer.discard(12)
        with sqlite3.connect(self.image) as db:
            db.execute('INSERT INTO reclaim(block,cycle,phase,pid,started,token) '
                       'VALUES (0,1,\'copy\',?,?,NULL)',
                       (os.getpid(), self._start()))
        with self.assertRaises(ReclaimBusy):
            self.flash.reclaim(1, 1)
        with self.assertRaises(ReclaimBusy):
            self.flash.reclaim(0, 2)
        # A call from this same process sees its earlier call as finished and
        # claims the round, so a duplicate in-flight call cannot double-erase.
        self.assertEqual(self.flash.reclaim(0, 1), 'reclaimed')
        self.assertEqual(self.medium.erase_count(0), 1)

    @staticmethod
    def _start():
        with open(f'/proc/{os.getpid()}/stat', 'rb') as handle:
            return int(handle.read().split()[21])

    def test_reclaim_moves_in_use_pages_and_reads_stay_live(self):
        self.write_block0()
        with self.flash.batch() as writer:
            for logical in (12, 13):
                writer.discard(logical)
        self.assertEqual(self.flash.read(10), pay(10))
        self.assertEqual(self.flash.reclaim(0, 1), 'reclaimed')
        self.assertEqual(self.flash.read(10), pay(10))
        self.assertEqual(self.flash.read(11), pay(11))
        with self.assertRaises(KeyError):
            self.flash.read(12)
        carriers = {logical: slot for slot, _, logical in self.flash.layout()
                    if logical is not None}
        self.assertGreaterEqual(carriers[10], 4)
        self.assertGreaterEqual(carriers[11], 4)
        for slot in range(4):
            self.assertIsNone(self.medium.read(slot))
        for slot, writes, logical in self.flash.layout():
            if logical is not None:
                self.assertEqual(self.flash.read(logical), self.medium.read(slot))
                self.assertEqual(writes, self.medium.program_count(slot))

    def test_erase_connection_error_before_effect_resumes_once(self):
        self.write_block0()
        with self.flash.batch() as writer:
            for logical in (12, 13):
                writer.discard(logical)

        class Flaky(Device):
            fail = True

            def erase(self, block):
                if self.fail:
                    raise ConnectionError('erase answer lost before effect')
                super().erase(block)

        flaky = Flaky(self.device, 4)
        area = Flash(self.image, medium=flaky)
        with self.assertRaises(ConnectionError):
            area.reclaim(0, 1)
        # The failed round is durable and still owns the block.
        self.assertEqual(flaky.erase_count(0), 0)
        with self.assertRaises(ReclaimBusy):
            area.reclaim(0, 2)
        with area.batch() as writer:
            with self.assertRaises(ReclaimBusy):
                writer.write(10, pay(70))
        # Resuming skips nothing; the erase runs exactly once.
        flaky.fail = False
        self.assertEqual(area.reclaim(0, 1), 'reclaimed')
        self.assertEqual(flaky.erase_count(0), 1)
        self.assertEqual(self.flash.read(10) if False else area.read(10), pay(10))
        self.assertEqual(area.read(11), pay(11))

    def test_erase_connection_error_after_effect_never_erases_again(self):
        self.write_block0()
        with self.flash.batch() as writer:
            for logical in (12, 13):
                writer.discard(logical)

        class Flaky(Device):
            fail = True

            def erase(self, block):
                super().erase(block)
                if self.fail:
                    raise ConnectionError('erase answer lost after effect')

        flaky = Flaky(self.device, 4)
        area = Flash(self.image, medium=flaky)
        with self.assertRaises(ConnectionError):
            area.reclaim(0, 1)
        self.assertEqual(flaky.erase_count(0), 1)
        flaky.fail = False
        # Reopen and resume: the erase that already happened is not repeated.
        reopened = Flash(self.image, medium=Flaky(self.device, 4))
        self.assertEqual(reopened.reclaim(0, 1), 'reclaimed')
        self.assertEqual(Device(self.device, 4).erase_count(0), 1)
        self.assertEqual(reopened.read(10), pay(10))
        self.assertEqual(reopened.read(11), pay(11))
        self.assertEqual(reopened.reclaim(0, 1), 'reclaimed')

    def test_programmed_slot_metadata_missing_is_never_allocated(self):
        self.write_block0()
        # Simulate a crash where bytes reached slot 4 while metadata still
        # believed it erased.
        self.medium.raw_program(4, pay(77))
        with self.flash.batch() as writer:
            self.assertEqual(writer.write(30, pay(30)), 5)
        self.assertEqual(self.flash.layout()[5], (5, 1, 30))
        self.assertEqual(self.flash.read(30), pay(30))


HELPER = r'''
import sys
sys.path.insert(0, sys.argv[1])
from flash import Flash
from test_block_mode import Device

image, device = sys.argv[2], sys.argv[3]
area = Flash(image, medium=Device(device, 4))
area.reclaim(0, 1)
'''


class BlockProcessTests(unittest.TestCase):
    def _scenario(self, erase_mode):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__('shutil').rmtree(tmp, ignore_errors=True))
        os.environ['BLOCK_TEST_DIR'] = str(tmp)
        self.addCleanup(os.environ.pop, 'BLOCK_TEST_DIR', None)
        image = tmp / 'flash.sqlite'
        device = tmp / 'device.sqlite'
        medium = Device(device, 4)
        area = Flash(image, physical=8, endurance=2, medium=medium)
        with area.batch() as writer:
            for slot, logical in enumerate(range(10, 18)):
                self.assertEqual(writer.write(logical, pay(logical)), slot)
        with area.batch() as writer:
            for logical in range(14, 18):
                writer.discard(logical)
        self.assertEqual(area.reclaim(1, 1), 'reclaimed')
        with area.batch() as writer:
            for logical in (11, 12):
                writer.discard(logical)
        self.assertEqual(area.read(10), pay(10))
        self.assertEqual(area.read(13), pay(13))

        medium.set_control('erase_mode', erase_mode)
        medium.set_control('hang_block', '0')
        helper = tmp / 'helper.py'
        helper.write_text(HELPER)
        child = subprocess.Popen(
            [sys.executable, '-B', str(helper), str(Path(__file__).resolve().parent),
             str(image), str(device)])
        try:
            deadline = time.monotonic() + 15
            while not (tmp / 'hung').exists():
                if time.monotonic() > deadline:
                    self.fail('reclaim never reached the erase boundary')
                if child.poll() is not None:
                    self.fail('reclaim process exited early')
                time.sleep(0.01)

            # Another process reopens while the erase answer is withheld.
            started = time.monotonic()
            other = Flash(image, medium=Device(device, 4))
            self.assertEqual(other.read(10), pay(10))
            self.assertEqual(other.read(13), pay(13))
            with other.batch() as writer:
                new_slot = writer.write(50, pay(50))
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertGreaterEqual(new_slot, 4)     # the new page sits in block 1
            self.assertEqual(other.read(50), pay(50))
            with self.assertRaises(ReclaimBusy):
                with other.batch() as writer:
                    writer.write(10, pay(70))
            with self.assertRaises(ReclaimBusy):
                with other.batch() as writer:
                    writer.discard(13)
            # Before the effect the old bytes remain; after it the block is blank.
            if erase_mode == 'before':
                self.assertEqual(Device(device, 4).read(0), pay(10))
            else:
                self.assertIsNone(Device(device, 4).read(0))
        finally:
            child.kill()
            child.wait()
            (tmp / 'release').write_text('go')
            medium.set_control('erase_mode', '')
            medium.set_control('hang_block', '')

        reopened = Flash(image, medium=Device(device, 4))
        self.assertEqual(reopened.read(10), pay(10))
        self.assertEqual(reopened.read(13), pay(13))
        self.assertEqual(reopened.read(50), pay(50))
        self.assertEqual(reopened.reclaim(0, 1), 'reclaimed')
        self.assertEqual(reopened.reclaim(0, 1), 'reclaimed')
        self.assertEqual(Device(device, 4).erase_count(0), 1)
        carriers = {logical: slot for slot, _, logical in reopened.layout()}
        self.assertEqual(Device(device, 4).read(carriers[10]), pay(10))
        self.assertEqual(Device(device, 4).read(carriers[13]), pay(13))
        self.assertEqual(reopened.layout()[carriers[10]][1],
                         Device(device, 4).program_count(carriers[10]))

        # Exactly five writable slots remain; the sixth new page is WornOut.
        free = [slot for slot, writes, logical in reopened.layout() if logical is None]
        self.assertEqual(len(free), 5)
        with reopened.batch() as writer:
            for logical in (60, 61, 62, 63, 64):
                writer.write(logical, pay(logical))
        self.assertEqual(reopened.read(64), pay(64))
        with self.assertRaises(WornOut):
            with reopened.batch() as writer:
                writer.write(65, pay(65))
        final = reopened.layout()
        for slot, writes, logical in final:
            self.assertEqual(writes, Device(device, 4).program_count(slot))
            if logical is not None:
                self.assertEqual(reopened.read(logical), Device(device, 4).read(slot))
        self.assertEqual(Device(device, 4).erase_count(0), 1)

    def test_erase_hangs_before_effect(self):
        self._scenario('before')

    def test_erase_hangs_after_effect(self):
        self._scenario('after')


if __name__ == '__main__':
    unittest.main()
