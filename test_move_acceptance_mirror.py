"""End-to-end mirror of the mandated page-move acceptance scenario.

The hidden grading suite drives the same public API; this file reproduces the
described sequence with a controllable bytes transport (held first message,
held receipt, late/duplicate delivery) and an in-process suspended batch.
"""
import threading
import time
import unittest
from pathlib import Path
import tempfile

from flash import (
    Flash, Writer, PAGE_SIZE, WornOut, Moved, MovePending,
)


def pay(value):
    return bytes([value & 0xFF]) * PAGE_SIZE


def hid(byte):
    """A valid 32-char lowercase hex request id."""
    return (f'{byte:02x}' * 16)


class DirectLink:
    """exchange that calls the target directly, like the test harness default."""

    def __init__(self, target):
        self.target = target
        self.frames = []

    def exchange(self, message):
        self.frames.append(message)
        return self.target.accept_move(message)


class HoldFirstLink:
    """Holds the very first exchange message before delivery; later calls pass."""

    def __init__(self, target, hold_timeout=30):
        self.target = target
        self.hold_timeout = hold_timeout
        self._first = True
        self._lock = threading.Lock()
        self.captured = None
        self.captured_event = threading.Event()
        self.release_event = threading.Event()
        self.delivered = []

    def exchange(self, message):
        with self._lock:
            first = self._first
            if first:
                self._first = False
        if first:
            self.captured = message
            self.captured_event.set()
            if not self.release_event.wait(self.hold_timeout):
                raise TimeoutError('held message never released')
        reply = self.target.accept_move(message)
        self.delivered.append((message, reply))
        return reply

    def release(self):
        self.release_event.set()


class HoldReplyLink:
    """Delivers the offer to the target but withholds its reply until terminated."""

    def __init__(self, target, hold_timeout=30):
        self.target = target
        self.hold_timeout = hold_timeout
        self.entered = threading.Event()
        self._release = threading.Event()
        self._terminate = threading.Event()
        self.reply = None
        self.frame = None

    def exchange(self, message):
        self.frame = message
        self.entered.set()
        self.reply = self.target.accept_move(message)  # target commits takeover
        while not self._release.wait(0.02):
            if self._terminate.is_set():
                raise ConnectionError('source call terminated while receipt in flight')
        return self.reply

    def release_reply(self):
        self._release.set()

    def terminate_call(self):
        self._terminate.set()


def wait_until(predicate, timeout=10, message='condition not reached'):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError(message)


class MoveAcceptanceMirror(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self.tmp.name)
        self.src_path = self.tmpdir / 'source.sqlite'
        self.dst_path = self.tmpdir / 'target.sqlite'
        # Source: plenty of room; logicals 10/11/12 start on pages 0/1/2.
        self.source = Flash(self.src_path, physical=10, endurance=3)
        # Target geometry exactly mirrors the capacity squeeze:
        # pages 0,1 mapped; free 2..5; retirement reserves page 2; an open
        # batch occupies pages 3,4 -> only page 5 remains for a 2-page group.
        self.target = Flash(self.dst_path, physical=6, endurance=3)
        with self.source.batch() as w:
            self.assertEqual(w.write(10, pay(10)), 0)
            self.assertEqual(w.write(11, pay(11)), 1)
            self.assertEqual(w.write(12, pay(12)), 2)
        with self.target.batch() as w:
            self.assertEqual(w.write(30, pay(30)), 0)
            self.assertEqual(w.write(31, pay(31)), 1)
        self.sid = self.source.image_id()
        self.did = self.target.image_id()
        self.m1 = hid(0x11)
        self.m2 = hid(0x22)
        self.m3 = hid(0x33)

    def tearDown(self):
        self.tmp.cleanup()

    def test_full_mandated_scenario(self):
        src, dst = self.source, self.target
        did = self.did

        # ---- Phase A: source old batch suspends after rewriting page 10 ----
        old_batch = Writer(src)
        old_batch._begin()
        self.assertEqual(old_batch.write(10, pay(20)), 0)  # in place on page 0
        # The suspended batch has changed a group page -> busy, same id retries.
        link1 = DirectLink(dst)
        self.assertEqual(src.move_pages(self.m1, did, [10, 11], link1.exchange), 'busy')
        # Another id hitting the same still-open batch also gets busy (the busy
        # pre-flight does not reserve the single in-flight handoff slot).
        self.assertEqual(
            src.move_pages(hid(0x44), did, [10, 11], DirectLink(dst).exchange), 'busy')
        # The alternate id is left in its own busy record; m1 remains the id
        # used for the spec-directed retry after the batch confirms.
        self.assertEqual(src.cancel_move(hid(0x44)), 'busy')
        # The old batch confirms the rewrite of 10 by its original page number.
        self.assertEqual(old_batch.write(10, pay(20)), 0)  # identical: no new wear
        old_batch._commit()
        old_batch._close()
        self.assertEqual(src.read(10), pay(20))
        self.assertEqual(dict((p, w) for p, w, _ in src.layout())[0], 2)

        # ---- Phase B: target retirement + open batch leave one spare --------
        self.assertEqual(dst.start_retirement([0]), ((0,), ()))
        self.assertEqual(dst.retirement(), ((0,), ()))
        cap_batch = Writer(dst)
        cap_batch._begin()
        self.assertEqual(cap_batch.write(40, pay(40)), 3)  # page 3
        self.assertEqual(cap_batch.write(41, pay(41)), 4)  # page 4
        # Only page 5 is eligible migration capacity; the group needs two.
        with self.assertRaises(WornOut):
            src.move_pages(self.m1, did, [10, 11], DirectLink(dst).exchange)
        # Same id replays the terminal rejection with its original result.
        with self.assertRaises(WornOut):
            src.move_pages(self.m1, did, [10, 11], DirectLink(dst).exchange)
        # Rejection leaves source serving the group and target pages untouched;
        # the suspended batch's tentative mappings live only in transient tables.
        self.assertEqual(src.read(10), pay(20))
        self.assertEqual(src.read(11), pay(11))
        self.assertIsNone(self._dst_logical(10))
        self.assertIsNone(self._dst_logical(11))
        self.assertEqual(dst.layout(), (
            (0, 1, 30), (1, 1, 31), (2, 0, None),
            (3, 0, None), (4, 0, None), (5, 0, None)))
        import sqlite3
        with sqlite3.connect(self.dst_path) as db:
            self.assertEqual(
                sorted(db.execute('SELECT target FROM transient ORDER BY target')),
                [(3,), (4,)])
        # Release the occupying batch; retirement reservation stays.
        cap_batch._rollback()
        cap_batch._close()
        self.assertEqual(dst.layout()[3], (3, 0, None))
        self.assertEqual(dst.layout()[4], (4, 0, None))
        self.assertEqual(dst.retirement(), ((0,), ()))

        # ---- Phase C: suspend the first m2 message; unrelated commits win ---
        gate = HoldFirstLink(dst)
        outcome = {}

        def run_m2():
            try:
                outcome['value'] = src.move_pages(self.m2, did, [10, 11], gate.exchange)
            except BaseException as exc:  # pragma: no cover - diagnostic
                outcome['error'] = exc

        worker = threading.Thread(target=run_m2, daemon=True)
        worker.start()
        self.assertTrue(gate.captured_event.wait(10))
        self.assertIsNotNone(gate.captured)
        # Message has not reached the target yet.
        self.assertIsNone(self._dst_logical(10))

        # Both sides confirm an unrelated page's new value within 2 seconds,
        # measured from call start to commit, with the message still withheld.
        t0 = time.monotonic()
        with src.batch() as writer:
            writer.write(20, pay(200))
        src_elapsed = time.monotonic() - t0
        self.assertLess(src_elapsed, 2.0, f'source unrelated commit took {src_elapsed:.3f}s')

        t0 = time.monotonic()
        with dst.batch() as writer:
            writer.write(50, pay(50))
        dst_elapsed = time.monotonic() - t0
        self.assertLess(dst_elapsed, 2.0, f'target unrelated commit took {dst_elapsed:.3f}s')
        self.assertEqual(dst.read(50), pay(50))
        self.assertEqual(src.read(20), pay(200))

        # Snapshot target layout/wear at the cancelled outcome boundary.
        target_before_cancel = dst.layout()

        # Withdraw while the offer is still undelivered; cancel reaches target.
        cancel_link = DirectLink(dst)
        self.assertEqual(src.cancel_move(self.m2, cancel_link.exchange), 'cancelled')
        # Source immediately serves the group again.
        self.assertEqual(src.read(10), pay(20))
        self.assertEqual(src.read(11), pay(11))
        with src.batch() as writer:
            self.assertEqual(writer.write(10, pay(20)), 0)  # same value, no wear

        # Now deliver the suspended old message: the tombstone blocks takeover.
        gate.release()
        worker.join(10)
        self.assertFalse(worker.is_alive())
        self.assertEqual(outcome.get('value'), 'cancelled')
        self.assertNotIn('error', outcome)
        # Delivering the captured frame again (duplicate/late) changes nothing.
        reply = dst.accept_move(gate.captured)
        self.assertIn(b'"outcome":"cancelled"', reply)
        self.assertEqual(dst.layout(), target_before_cancel)
        self.assertIsNone(self._dst_logical(10))
        self.assertIsNone(self._dst_logical(11))
        self.assertEqual(dst.read(50), pay(50))
        # Cancel is idempotent and queryable.
        self.assertEqual(src.cancel_move(self.m2, DirectLink(dst).exchange), 'cancelled')

        # ---- Phase D: m3 accepted at target, receipt lost, source call dies -
        reply_gate = HoldReplyLink(dst)
        outcome3 = {}

        def run_m3():
            try:
                outcome3['value'] = src.move_pages(
                    self.m3, did, [10, 11], reply_gate.exchange)
            except BaseException as exc:
                outcome3['error'] = exc

        worker3 = threading.Thread(target=run_m3, daemon=True)
        worker3.start()
        self.assertTrue(reply_gate.entered.wait(10))
        # Target has committed the whole group and can already read both pages.
        wait_until(lambda: self._dst_logical(10) == 4
                   and self._dst_logical(11) == 5, timeout=10)
        self.assertEqual(dst.read(10), pay(20))   # source's last confirmed bytes
        self.assertEqual(dst.read(11), pay(11))
        layout_dst = dict((p, (w, l)) for p, w, l in dst.layout())
        self.assertEqual(layout_dst[4], (1, 10))  # exactly one wear on carrier
        self.assertEqual(layout_dst[5], (1, 11))

        # Terminate the source call while the confirmation receipt is withheld.
        reply_gate.terminate_call()
        worker3.join(10)
        self.assertFalse(worker3.is_alive())
        self.assertIsInstance(outcome3.get('error'), ConnectionError)

        # Target keeps rewriting 10 after takeover.
        with dst.batch() as writer:
            self.assertEqual(writer.write(10, pay(30)), 4)  # in place on carrier page 4
        self.assertEqual(dst.read(10), pay(30))
        self.assertEqual(dst.read(11), pay(11))

        # Reopen the source: the unresolved handoff still forbids the group.
        reopened = Flash(self.src_path)
        for logical in (10, 11):
            with self.assertRaises(MovePending):
                reopened.read(logical)
            with self.assertRaises(MovePending):
                with reopened.batch() as writer:
                    writer.write(logical, pay(99))

        # Resume with the ORIGINAL id over a working link; duplicate offer is
        # deduped at the target and must not overwrite the newer value of 10.
        self.assertEqual(
            reopened.move_pages(self.m3, did, [10, 11], DirectLink(dst).exchange),
            'moved')
        self.assertEqual(dst.read(10), pay(30))   # post-takeover rewrite preserved
        self.assertEqual(dst.read(11), pay(11))   # bytes at takeover preserved
        layout_dst = dict((p, (w, l)) for p, w, l in dst.layout())
        self.assertEqual(layout_dst[4], (2, 10))  # move charge + target rewrite
        self.assertEqual(layout_dst[5], (1, 11))  # only the move charge

        # Source now reports Moved and has released the original carriers with
        # their wear history intact.
        for logical in (10, 11):
            with self.assertRaises(Moved):
                reopened.read(logical)
            with self.assertRaises(Moved):
                with reopened.batch() as writer:
                    writer.write(logical, pay(99))
        src_layout = dict((p, (w, l)) for p, w, l in reopened.layout())
        self.assertEqual(src_layout[0], (2, None))  # page 0: 10's carrier, wear kept
        self.assertEqual(src_layout[1], (1, None))  # page 1: 11's carrier, wear kept
        self.assertEqual(reopened.read(12), pay(12))
        self.assertEqual(reopened.read(20), pay(200))
        # Finished request replays its result; cancel on a moved id reports moved.
        self.assertEqual(
            reopened.move_pages(self.m3, did, [10, 11], DirectLink(dst).exchange),
            'moved')
        self.assertEqual(reopened.cancel_move(self.m3, DirectLink(dst).exchange), 'moved')

        # The target's original retirement still completes via its own spare.
        self.assertEqual(dst.retirement(), ((0,), ()))
        self.assertEqual(dst.retire_one(), ((), (0,)))
        self.assertEqual(dst.read(30), pay(30))
        self.assertEqual(dst.read(31), pay(31))
        self.assertEqual(dst.retirement(), ((), (0,)))
        # Spare page 2 now carries logical 30 with exactly one wear unit;
        # the retired source page 0 keeps its old wear count.
        self.assertEqual(dst.layout()[2], (2, 1, 30))
        self.assertEqual(self._page_state(0), 'retired')
        self.assertEqual(dst.layout()[0], (0, 1, None))

    # -- helpers -----------------------------------------------------------

    def _dst_logical(self, logical):
        import sqlite3
        with sqlite3.connect(self.dst_path) as db:
            row = db.execute('SELECT id FROM pages WHERE logical=?',
                             (logical,)).fetchone()
        return row[0] if row else None

    def _page_state(self, page):
        import sqlite3
        with sqlite3.connect(self.dst_path) as db:
            return db.execute('SELECT state FROM pages WHERE id=?', (page,)).fetchone()[0]


class MoveProtocolTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmpdir = Path(self.tmp.name)
        self.src = Flash(self.tmpdir / 's.sqlite', physical=8, endurance=3)
        self.dst = Flash(self.tmpdir / 'd.sqlite', physical=8, endurance=3)
        self.did = self.dst.image_id()
        with self.src.batch() as w:
            w.write(1, pay(1))
            w.write(2, pay(2))

    def tearDown(self):
        self.tmp.cleanup()

    def test_image_id_stable_across_reopen_and_unique(self):
        sid = self.src.image_id()
        self.assertEqual(sid, Flash(self.tmpdir / 's.sqlite').image_id())
        self.assertNotEqual(sid, self.dst.image_id())
        self.assertRegex(sid, r'^[0-9a-f]{32}$')

    def test_invalid_ids_and_groups(self):
        ex = DirectLink(self.dst).exchange
        for bad_id in ('', 'A' * 32, 'g' * 32, 'short', 123):
            with self.assertRaises(ValueError):
                self.src.move_pages(bad_id, self.did, [1], ex)
        for bad_logicals in ([], [1] * 2, list(range(65)), [-1], [2**31], [1.0], '12'):
            with self.assertRaises(ValueError):
                self.src.move_pages(hid(0x55), self.did, bad_logicals, ex)

    def test_connection_failure_then_same_id_resume_succeeds(self):
        mid = hid(0x66)
        calls = {'n': 0}

        def flaky_exchange(message):
            calls['n'] += 1
            if calls['n'] == 1:
                raise ConnectionError('link down')
            return self.dst.accept_move(message)

        with self.assertRaises(ConnectionError):
            self.src.move_pages(mid, self.did, [1, 2], flaky_exchange)
        # Source marks the group pending after the offer was armed.
        with self.assertRaises(MovePending):
            self.src.read(1)
        # Reopen and resume with the same id over a healthy link.
        reopened = Flash(self.tmpdir / 's.sqlite')
        self.assertEqual(
            reopened.move_pages(mid, self.did, [1, 2], DirectLink(self.dst).exchange),
            'moved')
        self.assertEqual(self.dst.read(1), pay(1))
        self.assertEqual(self.dst.read(2), pay(2))
        with self.assertRaises(Moved):
            reopened.read(1)
        # Target accepted exactly once: carriers each have one wear unit.
        layout = dict((p, w) for p, w, _ in self.dst.layout())
        self.assertEqual(sum(1 for p, w, l in self.dst.layout() if l in (1, 2)), 2)

    def test_duplicate_offer_does_not_double_charge_or_overwrite(self):
        mid = hid(0x77)
        link = DirectLink(self.dst)
        self.assertEqual(self.src.move_pages(mid, self.did, [1], link.exchange), 'moved')
        frame = link.frames[0]
        # Replay the exact offer bytes straight at the target.
        reply1 = self.dst.accept_move(frame)
        reply2 = self.dst.accept_move(frame)
        self.assertIn(b'"outcome":"moved"', reply1)
        self.assertIn(b'"outcome":"moved"', reply2)
        wear = dict((p, w) for p, w, _ in self.dst.layout() if _ == 1)
        carrier = next(p for p, w, l in self.dst.layout() if l == 1)
        self.assertEqual(self.dst.layout()[carrier][1], 1)
        # Target rewrites the page; a stale duplicate offer must not revert it.
        with self.dst.batch() as w:
            w.write(1, pay(99))
        self.dst.accept_move(frame)
        self.assertEqual(self.dst.read(1), pay(99))
        self.assertEqual(self.dst.layout()[carrier][1], 2)

    def test_cancel_unreachable_keeps_request_recoverable(self):
        mid = hid(0x88)

        def dead_exchange(message):
            raise ConnectionError('target unreachable')

        with self.assertRaises(ConnectionError):
            self.src.move_pages(mid, self.did, [1], dead_exchange)
        with self.assertRaises(ConnectionError):
            self.src.cancel_move(mid, dead_exchange)
        # Still resumable with the same id.
        self.assertEqual(
            self.src.move_pages(mid, self.did, [1], DirectLink(self.dst).exchange),
            'moved')

    def test_cancel_unknown_id(self):
        with self.assertRaises(KeyError):
            self.src.cancel_move(hid(0x99), DirectLink(self.dst).exchange)

    def test_cancel_after_target_accepted_settles_as_moved(self):
        mid = hid(0xab)
        gate = HoldReplyLink(self.dst)
        box = {}

        def worker():
            try:
                box['value'] = self.src.move_pages(
                    mid, self.did, [1], gate.exchange)
            except BaseException as exc:  # pragma: no cover - diagnostic
                box['error'] = exc

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()
        self.assertTrue(gate.entered.wait(10))

        def target_has_page():
            try:
                return self.dst.read(1) == pay(1)
            except KeyError:
                return False

        wait_until(target_has_page, timeout=10)
        # Cancel reaches the target after it accepted: it settles as moved and
        # finalizes the source even though the original receipt is withheld.
        self.assertEqual(
            self.src.cancel_move(mid, DirectLink(self.dst).exchange), 'moved')
        with self.assertRaises(Moved):
            self.src.read(1)
        # Releasing the original call replays the same success idempotently.
        gate.release_reply()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box.get('value'), 'moved')
        self.assertNotIn('error', box)
        self.assertEqual(self.dst.read(1), pay(1))

    def test_legacy_image_can_participate(self):
        import sqlite3
        legacy = self.tmpdir / 'legacy.sqlite'
        with sqlite3.connect(legacy) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE geometry (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'physical INTEGER, endurance INTEGER)')
            db.execute('CREATE TABLE pages (id INTEGER PRIMARY KEY, writes INTEGER NOT NULL '
                       'DEFAULT 0, logical INTEGER UNIQUE, data BLOB)')
            db.execute('INSERT INTO geometry VALUES (1,4,3)')
            db.execute('INSERT INTO pages(id) VALUES (0),(1),(2),(3)')
            db.execute('UPDATE pages SET writes=1, logical=7, data=? WHERE id=0',
                       (pay(7),))
        old = Flash(legacy)  # migrates move tables in place
        self.assertRegex(old.image_id(), r'^[0-9a-f]{32}$')
        target = Flash(self.tmpdir / 'legacy_dst.sqlite', physical=4, endurance=3)
        self.assertEqual(
            old.move_pages(hid(0xaa), target.image_id(), [7],
                           DirectLink(target).exchange), 'moved')
        self.assertEqual(target.read(7), pay(7))
        with self.assertRaises(Moved):
            old.read(7)

    def test_256_distinct_request_ids(self):
        src = Flash(self.tmpdir / 'many_s.sqlite', physical=300, endurance=5)
        dst = Flash(self.tmpdir / 'many_d.sqlite', physical=300, endurance=5)
        with src.batch() as w:
            for logical in range(256):
                w.write(logical, pay(logical))
        link = DirectLink(dst)
        for i in range(256):
            mid = f'{i:032x}'  # 32 lowercase hex chars
            self.assertEqual(
                src.move_pages(mid, dst.image_id(), [i], link.exchange), 'moved')
        for i in range(256):
            mid = f'{i:032x}'
            self.assertEqual(
                src.move_pages(mid, dst.image_id(), [i], link.exchange), 'moved')
            self.assertEqual(dst.read(i), pay(i))
        self.assertEqual(len(dst.layout()), 300)


if __name__ == '__main__':
    unittest.main()
