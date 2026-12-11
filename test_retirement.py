import sqlite3
import tempfile
import unittest
from pathlib import Path

from flash import Flash, WornOut, PAGE_SIZE


def pay(value):
    return bytes([value]) * PAGE_SIZE


class RetirementTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'flash.sqlite'
        self.area = Flash(self.path, physical=6, endurance=3)
        with self.area.batch() as w:
            w.write(10, pay(10))
            w.write(11, pay(11))
            w.write(12, pay(12))

    def tearDown(self):
        self.tmp.cleanup()

    def table(self, query):
        with sqlite3.connect(self.path) as db:
            return db.execute(query).fetchall()

    # -- registration -----------------------------------------------------

    def test_start_returns_sorted_pending_and_empty_retired(self):
        self.assertEqual(self.area.start_retirement([2, 0]), ((0, 2), ()))
        self.assertEqual(self.area.retirement(), ((0, 2), ()))

    def test_start_rejects_empty_duplicate_and_invalid_ids(self):
        for bad in ([], [0, 0], [1, 2, 1], [-1], [6], [0.0]):
            with self.assertRaises(ValueError):
                self.area.start_retirement(bad)

    def test_start_rejects_unmapped_or_retired_pages(self):
        with self.assertRaises(ValueError):
            self.area.start_retirement([3])          # free page, no mapping
        self.area.start_retirement([0])
        self.area.retire_one()                        # page 0 now retired
        with self.assertRaises(ValueError):
            self.area.start_retirement([0, 2])        # mixes a retired page in
        # a group made entirely of already-retired pages only reports state
        self.assertEqual(self.area.start_retirement([0]), ((), (0,)))

    def test_only_one_group_at_a_time_but_replay_reports_state(self):
        self.area.start_retirement([0, 1])
        with self.assertRaises(ValueError):
            self.area.start_retirement([2])
        # replaying the whole in-flight group is a pure status query
        self.assertEqual(self.area.start_retirement([1, 0]), ((0, 1), ()))

    def test_worn_out_when_spares_are_insufficient_leaves_state_unchanged(self):
        small = Flash(self.path.parent / 'small', physical=4, endurance=3)
        with small.batch() as w:
            w.write(1, pay(1))
            w.write(2, pay(2))
            w.write(3, pay(3))
        with self.assertRaises(WornOut):
            small.start_retirement([0, 1])            # only one free page exists
        self.assertEqual(small.retirement(), ((), ()))
        self.assertEqual(small.layout()[0][2], 1)     # mapping untouched

    def test_page_occupied_by_open_batch_cannot_be_reserved(self):
        area = Flash(self.path.parent / 'occ_area', physical=4, endurance=3)
        with area.batch() as w:
            w.write(1, pay(1))
            w.write(2, pay(2))                        # pages 0,1 mapped; 2,3 free
        try:
            with area.batch() as w:
                w.write(3, pay(3))                    # occupies page 2
                w.write(4, pay(4))                    # occupies page 3, the last free page
                with self.assertRaises(WornOut):
                    area.start_retirement([0])        # no unoccupied writable spare
                raise RuntimeError('roll the batch back')
        except RuntimeError:
            pass
        # rollback freed both pages again, so reservation now succeeds
        self.assertEqual(area.start_retirement([0]), ((0,), ()))

    def test_pending_page_whose_mapping_moves_elsewhere_retires_and_releases_reserve(self):
        area = Flash(self.path.parent / 'redirect', physical=6, endurance=1)
        with area.batch() as w:
            w.write(10, pay(10))                       # page 0 now at its endurance limit
            w.write(11, pay(11))
            w.write(12, pay(12))
        with area.batch() as w:
            chosen = w.write(10, pay(40))              # relocates to a free page before retirement
            self.assertNotEqual(chosen, 0)
            self.area_like = area
            area.start_retirement([0])                 # reserves a different spare for page 0
            reserve = self._reserve(area, 0)
            self.assertNotIn(reserve, (0, chosen))
        # confirmation moved logical 10 elsewhere without touching the reserve: page 0
        # retires directly and the unused reserve is released back into the free pool.
        self.assertEqual(area.retirement(), ((), (0,)))
        self.assertEqual(area.read(10), pay(40))
        free_ids = [pid for pid, _, logical in area.layout() if logical is None
                    and self._page_state(area, pid) == 'live']
        self.assertIn(reserve, free_ids)

    def test_same_page_confirmation_keeps_page_pending_until_a_real_change(self):
        with self.area.batch() as w:
            self.assertEqual(w.write(10, pay(40)), 0)   # in-place, page 0 has wear budget
            self.area.start_retirement([0])
        # the mapping never left page 0, so it remains pending with its reserve intact
        self.assertEqual(self.area.retirement(), ((0,), ()))
        reserve = self._reserve(self.area, 0)
        with self.area.batch() as w:
            target = w.write(10, pay(50))               # now the reserve must be used
        self.assertEqual(target, reserve)
        self.assertEqual(self.area.retirement(), ((), (0,)))

    @staticmethod
    def _page_state(area, page):
        with sqlite3.connect(area.path) as db:
            return db.execute('SELECT state FROM pages WHERE id=?', (page,)).fetchone()[0]

    # -- retire_one -------------------------------------------------------

    def test_retire_one_copies_bytes_and_charges_target_once(self):
        self.area.start_retirement([1])               # page 1 holds logical 11
        pending, retired = self.area.retire_one()
        self.assertEqual((pending, retired), ((), (1,)))
        layout = dict((pid, (writes, logical)) for pid, writes, logical in self.area.layout())
        self.assertEqual(layout[1], (1, None))        # source free, retired (keeps old wear)
        target = next(pid for pid, (_, logical) in layout.items() if logical == 11)
        self.assertEqual(self.area.read(11), pay(11))
        self.assertEqual(layout[target][0], 1)        # exactly one wear on the target
        self.assertEqual(self.table('SELECT state FROM pages WHERE id=%d' % target),
                         [('live',)])

    def test_retire_one_skips_occupied_pages_and_moves_another(self):
        with self.area.batch() as w:
            w.write(10, pay(40))                     # occupies logical 10 / page 0
            self.assertEqual(self.area.start_retirement([0, 1]), ((0, 1), ()))
            self.assertEqual(self.area.retire_one(), ((0,), (1,)))   # only page 1 moves
            self.assertEqual(self.area.retire_one(), ((0,), (1,)))   # still blocked
        self.assertEqual(self.area.read(10), pay(40))                # now the batch confirmed

    def test_retire_one_drains_group_in_id_order(self):
        self.area.start_retirement([2, 1])
        self.assertEqual(self.area.retire_one(), ((2,), (1,)))
        self.assertEqual(self.area.retire_one(), ((), (1, 2)))
        self.assertEqual(self.area.retire_one(), ((), (1, 2)))      # nothing pending

    def reserve_for(self, page):
        return self.table('SELECT spare FROM retirement WHERE page=%d' % page)[0][0]

    # -- write routing ----------------------------------------------------

    def test_ordinary_writes_never_take_reserved_spares(self):
        area = Flash(self.path.parent / 'three', physical=3, endurance=3)
        with area.batch() as w:
            self.assertEqual(w.write(1, pay(1)), 0)
        area.start_retirement([0])                    # reserves page 1
        with area.batch() as w:
            self.assertEqual(w.write(2, pay(2)), 2)  # skips reserved page 1
        with self.assertRaises(WornOut):
            with area.batch() as w:
                w.write(3, pay(3))                    # only the reserved page remains

    def test_same_value_write_returns_live_page_without_wear(self):
        self.area.start_retirement([0])
        before = dict((pid, writes) for pid, writes, _ in self.area.layout())
        with self.area.batch() as w:
            self.assertEqual(w.write(10, pay(10)), 0)
        after = dict((pid, writes) for pid, writes, _ in self.area.layout())
        self.assertEqual(before, after)

    def test_change_write_on_pending_page_uses_its_reserve_and_completes_retirement(self):
        self.area.start_retirement([0])
        reserve = self.reserve_for(0)
        with self.area.batch() as w:
            self.assertEqual(w.write(10, pay(40)), reserve)   # the reserved spare
        self.assertEqual(self.area.read(10), pay(40))
        self.assertEqual(self.area.retirement(), ((), (0,)))
        self.assertEqual(self.area.layout()[0], (0, 1, None))

    def test_pending_write_fails_when_reserve_reached_endurance(self):
        area = Flash(self.path.parent / 'e1', physical=3, endurance=1)
        with area.batch() as w:
            w.write(1, pay(1))                        # page 0 holds logical 1, at its limit
        area.start_retirement([0])                    # reserves the lowest free page
        reserve = self._reserve(area, 0)
        # burn the reserve's single unit of life
        with sqlite3.connect(area.path) as db:
            db.execute('UPDATE pages SET writes=1 WHERE id=?', (reserve,))
        with self.assertRaises(WornOut):
            with area.batch() as w:
                w.write(1, pay(9))                   # needs the reserve, which is exhausted
        # state unchanged after the rejected write
        self.assertEqual(area.retirement(), ((0,), ()))
        self.assertEqual(area.read(1), pay(1))

    @staticmethod
    def _reserve(area, page):
        with sqlite3.connect(area.path) as db:
            return db.execute('SELECT spare FROM retirement WHERE page=?',
                              (page,)).fetchone()[0]

    # -- rollback and crash semantics -------------------------------------

    def test_rollback_leaves_no_mapping_content_or_wear(self):
        self.area.start_retirement([0])
        reserve = self.table('SELECT spare FROM retirement')[0][0]
        try:
            with self.area.batch() as w:
                w.write(10, pay(40))                 # would land on the reserve
                w.write(99, pay(99))                 # occupies another free page
                raise RuntimeError('abort')
        except RuntimeError:
            pass
        self.assertEqual(self.area.read(10), pay(10))
        with self.assertRaises(KeyError):
            self.area.read(99)
        self.assertEqual(self.area.retirement(), ((0,), ()))
        layout = dict((pid, writes) for pid, writes, _ in self.area.layout())
        self.assertEqual(layout[reserve], 0)         # reserve never spent wear
        self.assertEqual(layout[0], 1)               # source wear unchanged

    def test_retirement_state_and_bytes_survive_reopen(self):
        self.area.start_retirement([0, 1])
        self.area.retire_one()                        # lowest id (page 0) moves first
        reopened = Flash(self.path)
        self.assertEqual(reopened.retirement(), ((1,), (0,)))
        self.assertEqual(reopened.read(10), pay(10))
        self.assertEqual(reopened.read(11), pay(11))
        # retired pages never come back into allocation
        with self.assertRaises(WornOut):
            with reopened.batch() as w:
                for logical in range(90, 96):
                    w.write(logical, pay(logical & 0xFF))

    # -- reader / layout guarantees ---------------------------------------

    def test_readers_see_only_committed_content(self):
        with self.area.batch() as w:
            w.write(10, pay(40))
            w.write(99, pay(99))
            self.assertEqual(self.area.read(10), pay(10))
            with self.assertRaises(KeyError):
                self.area.read(99)
        self.assertEqual(self.area.read(10), pay(40))
        self.assertEqual(self.area.read(99), pay(99))

    def test_layout_shape_is_unchanged(self):
        for row in self.area.layout():
            self.assertEqual(len(row), 3)
            pid, writes, logical = row
            self.assertIsInstance(pid, int)
            self.assertIsInstance(writes, int)

    def test_mid_batch_relocation_charges_each_physical_page_separately(self):
        area = Flash(self.path.parent / 'reloc', physical=3, endurance=2)
        with area.batch() as w:
            w.write(1, pay(1))                          # page 0, one unit of wear
        with area.batch() as w:
            self.assertEqual(w.write(1, pay(2)), 0)    # still fits on page 0
            self.assertEqual(w.write(1, pay(3)), 1)    # page 0 full: relocate to page 1
        layout = dict((pid, (writes, logical)) for pid, writes, logical in area.layout())
        self.assertEqual(layout[0], (2, None))          # page 0 spent two units, now free
        self.assertEqual(layout[1], (1, 1))             # page 1 spent only one unit
        self.assertEqual(area.read(1), pay(3))

    def test_batch_sees_its_own_transient_and_a_maintenance_move(self):
        with self.area.batch() as w:
            w.write(10, pay(40))
            # the batch observes its own uncommitted rewrite, not the confirmed bytes
            self.assertEqual(w.write(10, pay(40)), 0)  # same value, no extra wear
            self.area.start_retirement([1])
            self.area.retire_one()                      # maintenance moves logical 11 away
            target11 = next(pid for pid, _, logical in self.area.layout() if logical == 11)
            self.assertNotEqual(target11, 1)
            # the batch recognizes the migrated page for a same-value write
            self.assertEqual(w.write(11, pay(11)), target11)
        self.assertEqual(self.area.read(10), pay(40))
        self.assertEqual(self.area.read(11), pay(11))

    def test_legacy_image_without_retirement_tables_opens_and_works(self):
        import sqlite3
        legacy = self.path.parent / 'legacy.sqlite'
        with sqlite3.connect(legacy) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE geometry (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'physical INTEGER, endurance INTEGER)')
            db.execute('CREATE TABLE pages (id INTEGER PRIMARY KEY, writes INTEGER NOT NULL '
                       'DEFAULT 0, logical INTEGER UNIQUE, data BLOB)')
            db.execute('INSERT INTO geometry VALUES (1,2,2)')
            db.execute('INSERT INTO pages(id) VALUES (0),(1)')
            db.execute('UPDATE pages SET writes=1, logical=7, data=? WHERE id=0', (pay(7),))
        reopened = Flash(legacy)                        # migrates the schema in place
        self.assertEqual(reopened.read(7), pay(7))
        with reopened.batch() as w:
            self.assertEqual(w.write(7, pay(8)), 0)   # page 0 still has wear budget
        self.assertEqual(reopened.layout()[0], (0, 2, 7))
        # retirement works on the migrated image and the retired page never returns
        self.assertEqual(reopened.start_retirement([0]), ((0,), ()))
        self.assertEqual(reopened.retire_one(), ((), (0,)))
        with reopened.batch() as w:
            self.assertEqual(w.write(7, pay(9)), 1)   # the remaining healthy page
        with self.assertRaises(WornOut):
            with reopened.batch() as w:
                w.write(8, pay(8))                     # no free healthy page remains


if __name__ == '__main__':
    unittest.main()
