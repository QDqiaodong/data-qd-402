"""Cross-process mirror of the move crash-recovery acceptance beat.

A source call runs in a helper process and reaches the target only through a
pipe transport (the test harness's exchange). The parent pumps frames into the
local target image; when the target has committed but the receipt is withheld,
the source call process is terminated exactly as in the acceptance scenario.
"""
import multiprocessing as mp
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from flash import Flash, PAGE_SIZE, Moved, MovePending


def pay(value):
    return bytes([value & 0xFF]) * PAGE_SIZE


def source_worker(image_path, target_id, logicals, move_id, pipe, result_q):
    try:
        area = Flash(image_path)

        def exchange(message):
            pipe.send(message)
            reply = pipe.recv()
            return reply

        result = area.move_pages(move_id, target_id, logicals, exchange)
        result_q.put(('ok', result))
    except BaseException as exc:  # report any failure back to the parent
        result_q.put(('err', type(exc).__name__, str(exc)))


class MoveProcessMirrorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.src_path = self.dir / 'source.sqlite'
        self.dst_path = self.dir / 'target.sqlite'
        self.source = Flash(self.src_path, physical=8, endurance=3)
        self.target = Flash(self.dst_path, physical=8, endurance=3)
        with self.source.batch() as w:
            w.write(10, pay(10))
            w.write(11, pay(11))
        self.did = self.target.image_id()
        self.mid = 'c' * 32
        self.ctx = mp.get_context('fork')
        self._procs = []

    def tearDown(self):
        for proc in self._procs:
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
        self.tmp.cleanup()

    def _start_worker(self):
        parent_conn, child_conn = self.ctx.Pipe(duplex=True)
        result_q = self.ctx.Queue()
        proc = self.ctx.Process(
            target=source_worker,
            args=(str(self.src_path), self.did, [10, 11], self.mid,
                  child_conn, result_q))
        proc.start()
        self._procs.append(proc)
        return proc, parent_conn, result_q

    def _pump_one(self, conn, deliver_reply=True):
        if not conn.poll(15):
            raise AssertionError('source worker sent no move message')
        message = conn.recv()
        reply = self.target.accept_move(message)
        if deliver_reply:
            conn.send(reply)
        return message, reply

    def test_happy_path_over_pipe_returns_moved(self):
        proc, conn, result_q = self._start_worker()
        self._pump_one(conn, deliver_reply=True)
        kind, *payload = result_q.get(timeout=15)
        self.assertEqual(kind, 'ok')
        self.assertEqual(payload[0], 'moved')
        proc.join(10)
        self.assertEqual(proc.exitcode, 0)
        self.assertEqual(self.target.read(10), pay(10))
        self.assertEqual(self.target.read(11), pay(11))
        reopened = Flash(self.src_path)
        with self.assertRaises(Moved):
            reopened.read(10)
        with self.assertRaises(Moved):
            reopened.read(11)

    def test_target_accepts_then_source_call_killed_recover_with_same_id(self):
        proc, conn, result_q = self._start_worker()
        # Target commits the group and can read both pages before the receipt.
        self._pump_one(conn, deliver_reply=False)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self._logical_page(10) is not None and self._logical_page(11) is not None:
                break
            time.sleep(0.01)
        self.assertEqual(self.target.read(10), pay(10))
        self.assertEqual(self.target.read(11), pay(11))
        carriers = {l: p for p, w, l in self.target.layout() if l in (10, 11)}
        self.assertEqual(set(carriers), {10, 11})
        for logical, page in carriers.items():
            self.assertEqual(self.target.layout()[page][1], 1)  # one wear each

        # Terminate the source call while the confirmation receipt is in flight.
        proc.terminate()
        proc.join(10)
        self.assertNotEqual(proc.exitcode, 0)
        conn.close()

        # Target keeps modifying logical 10 after takeover.
        with self.target.batch() as w:
            self.assertEqual(w.write(10, pay(30)), carriers[10])
        self.assertEqual(self.target.read(10), pay(30))

        # Reopen the source in the test process: unresolved handoff still blocks.
        reopened = Flash(self.src_path)
        with self.assertRaises(MovePending):
            reopened.read(10)
        with self.assertRaises(MovePending):
            reopened.read(11)
        with self.assertRaises(MovePending):
            with reopened.batch() as w:
                w.write(10, pay(99))

        # Resume with the original id over an in-process link; duplicate offer
        # is deduped and must not revert the target's newer value.
        def direct_exchange(message):
            return self.target.accept_move(message)

        self.assertEqual(
            reopened.move_pages(self.mid, self.did, [10, 11], direct_exchange),
            'moved')
        self.assertEqual(self.target.read(10), pay(30))
        self.assertEqual(self.target.read(11), pay(11))
        with self.assertRaises(Moved):
            reopened.read(10)
        with self.assertRaises(Moved):
            reopened.read(11)
        src_layout = dict((p, (w, l)) for p, w, l in reopened.layout())
        self.assertEqual(src_layout[0], (1, None))
        self.assertEqual(src_layout[1], (1, None))
        # Replaying the id after recovery returns the original result.
        self.assertEqual(
            reopened.move_pages(self.mid, self.did, [10, 11], direct_exchange),
            'moved')

    def _logical_page(self, logical):
        with sqlite3.connect(self.dst_path) as db:
            row = db.execute('SELECT id FROM pages WHERE logical=?',
                              (logical,)).fetchone()
        return row[0] if row else None


if __name__ == '__main__':
    unittest.main()
