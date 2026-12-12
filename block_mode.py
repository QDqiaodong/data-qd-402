"""Experimental block-erase device model for the flash image.

Metadata (mapping, wear, reclaim progress) stays in SQLite; page bytes are
programmed into a caller-supplied medium whose slots start erased.  A slot may
be programmed only while the device reports it erased, and erasing always
clears a whole block.  Wear is never reset by an erase.
"""

import os
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager

from flash import Flash, ReclaimBusy, PAGE_SIZE, WornOut, _owner_alive, _proc_start

_BUSY_TIMEOUT = 5.0

# Tokens of reclaim calls executing right now in this process.  A row whose
# owner is alive but whose token is absent is either an in-flight call in
# another process or a call that already returned; only process liveness can
# tell those apart, so same-process tokens are tracked explicitly.
_INFLIGHT = set()


class SlotWriter:
    """Tentative writes inside one batch, addressing physical slots directly."""

    def __init__(self, flash):
        self.flash = flash
        self.endurance = flash.endurance
        self.db = flash.connect()
        self.batch_id = uuid.uuid4().hex

    # -- lifecycle --------------------------------------------------------

    def _begin(self):
        deadline = time.monotonic() + _BUSY_TIMEOUT
        while True:
            db = self.db
            db.execute('BEGIN IMMEDIATE')
            try:
                self.flash._recover(db)
                try:
                    db.execute(
                        'INSERT INTO batches(id,pid,started) VALUES (?,?,?)',
                        (self.batch_id, os.getpid(), _proc_start(os.getpid())))
                except sqlite3.IntegrityError:
                    db.execute('ROLLBACK')
                    if time.monotonic() >= deadline:
                        raise sqlite3.OperationalError('database is locked')
                    time.sleep(0.05)
                    continue
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK')
                raise
            return

    def _close(self):
        self.db.close()

    def _commit(self):
        self.flash._commit_batch(self.db, self.batch_id)

    def _rollback(self):
        self.flash._rollback_batch(self.db, self.batch_id)

    # -- writes -----------------------------------------------------------

    def write(self, logical, data):
        if type(logical) is not int or not 0 <= logical < 2**31:
            raise ValueError('invalid logical page')
        if type(data) is not bytes or len(data) != PAGE_SIZE:
            raise ValueError(f'expected {PAGE_SIZE} payload bytes')
        return self.flash._write(self, logical, data)

    def discard(self, logical):
        if type(logical) is not int or not 0 <= logical < 2**31:
            raise ValueError('invalid logical page')
        self.flash._discard(self, logical)


class BlockFlash(Flash):
    """Image whose page bytes live in a block-erase medium device."""

    def __init__(self, path, *, physical=None, endurance=None, medium=None):
        if medium is None:
            raise ValueError('block mode requires a medium device')
        block_size = getattr(medium, 'block_size', None)
        if type(block_size) is not int or not 2 <= block_size <= 64:
            raise ValueError('medium.block_size must be an integer between 2 and 64')
        for name in ('read', 'program', 'erase', 'erase_count'):
            if not callable(getattr(medium, name, None)):
                raise ValueError(f'medium must provide a callable {name}()')
        self.medium = medium
        self.block_size = block_size
        self.path = path
        with closing(self.connect()) as db, db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS geometry (
                    id INTEGER PRIMARY KEY CHECK(id=1), physical INTEGER,
                    endurance INTEGER, image_id TEXT, mode TEXT,
                    block_size INTEGER);
                CREATE TABLE IF NOT EXISTS slots (
                    id INTEGER PRIMARY KEY, writes INTEGER NOT NULL DEFAULT 0,
                    logical INTEGER UNIQUE, data BLOB,
                    state TEXT NOT NULL DEFAULT 'erased');
                CREATE TABLE IF NOT EXISTS batches (
                    id TEXT PRIMARY KEY, pid INTEGER NOT NULL, started INTEGER);
                CREATE TABLE IF NOT EXISTS transient (
                    batch TEXT NOT NULL, logical INTEGER NOT NULL,
                    target INTEGER NOT NULL, old_page INTEGER, data BLOB NOT NULL,
                    PRIMARY KEY (batch, logical));
                CREATE TABLE IF NOT EXISTS batch_discard (
                    batch TEXT NOT NULL, logical INTEGER NOT NULL,
                    old_slot INTEGER, PRIMARY KEY (batch, logical));
                CREATE TABLE IF NOT EXISTS batch_write (
                    batch TEXT NOT NULL, seq INTEGER NOT NULL,
                    logical INTEGER NOT NULL, slot INTEGER NOT NULL,
                    data BLOB NOT NULL, PRIMARY KEY (batch, seq));
                CREATE TABLE IF NOT EXISTS reclaim (
                    block INTEGER PRIMARY KEY, cycle INTEGER NOT NULL,
                    phase TEXT NOT NULL, pid INTEGER, started INTEGER,
                    token TEXT);
                CREATE TABLE IF NOT EXISTS reclaim_move (
                    block INTEGER NOT NULL, logical INTEGER NOT NULL,
                    source INTEGER NOT NULL, target INTEGER NOT NULL,
                    data BLOB NOT NULL, PRIMARY KEY (block, logical));
                CREATE TABLE IF NOT EXISTS reclaim_pages (
                    block INTEGER NOT NULL, logical INTEGER NOT NULL,
                    PRIMARY KEY (block, logical));
                CREATE TABLE IF NOT EXISTS reclaim_done (
                    block INTEGER NOT NULL, cycle INTEGER NOT NULL,
                    PRIMARY KEY (block, cycle));
            ''')
            db.execute('BEGIN IMMEDIATE')
            expected = db.execute(
                'SELECT physical,endurance,image_id,mode,block_size FROM geometry'
            ).fetchone()
            if expected is not None and expected[3] != 'blocks':
                raise ValueError('this image does not use the block-erase device')
            if physical is not None and (type(physical) is not int
                                         or not 2 <= physical <= 4096):
                raise ValueError('invalid flash geometry')
            if endurance is not None and (type(endurance) is not int
                                          or not 1 <= endurance <= 65535):
                raise ValueError('invalid flash geometry')
            if expected is None:
                if physical is None or endurance is None:
                    raise ValueError('missing flash geometry')
                if physical % block_size:
                    raise ValueError('slot count must be a multiple of the block size')
                image_id = uuid.uuid4().hex
                db.execute('''INSERT INTO geometry(
                                id, physical, endurance, image_id, mode, block_size)
                              VALUES (1,?,?,?, 'blocks', ?)''',
                           (physical, endurance, image_id, block_size))
                db.executemany('INSERT INTO slots(id) VALUES (?)',
                               ((n,) for n in range(physical)))
            else:
                stored_physical, stored_endurance, image_id, _, stored_block = expected
                if stored_block != block_size:
                    raise ValueError('medium block size does not match the image')
                if physical is not None and physical != stored_physical:
                    raise ValueError('flash geometry is immutable')
                if endurance is not None and endurance != stored_endurance:
                    raise ValueError('flash geometry is immutable')
                physical, endurance = stored_physical, stored_endurance
                if not image_id:
                    image_id = uuid.uuid4().hex
                    db.execute('UPDATE geometry SET image_id=? WHERE id=1',
                               (image_id,))
            self.physical, self.endurance = physical, endurance
            if self.physical % block_size:
                raise ValueError('slot count must be a multiple of the block size')
            self.blocks = self.physical // block_size
            self._image_id = image_id
            self._recover(db)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=_BUSY_TIMEOUT)
        db.execute('PRAGMA synchronous=FULL')
        return db

    def image_id(self):
        return self._image_id

    # -- recovery ---------------------------------------------------------

    def _recover(self, db):
        stale = [(row[0],) for row in db.execute('SELECT id,pid,started FROM batches')
                 if not _owner_alive(row[1], row[2])]
        if stale:
            db.executemany('DELETE FROM transient WHERE batch=?', stale)
            db.executemany('DELETE FROM batch_discard WHERE batch=?', stale)
            db.executemany('DELETE FROM batch_write WHERE batch=?', stale)
            db.executemany('DELETE FROM batches WHERE id=?', stale)

    # -- batches ----------------------------------------------------------

    @contextmanager
    def batch(self):
        writer = SlotWriter(self)
        writer._begin()
        try:
            yield writer
            writer._commit()
        except BaseException:
            writer._rollback()
            raise
        finally:
            writer._close()

    # -- reads / layout ---------------------------------------------------

    def begin_edit(self):
        raise NotImplementedError('edits are not available in block mode')

    def read(self, logical):
        with closing(self.connect()) as db:
            row = db.execute('SELECT id FROM slots WHERE logical=?',
                             (logical,)).fetchone()
        if row is None:
            raise KeyError(logical)
        data = self.medium.read(row[0])
        if data is None:
            raise KeyError(logical)
        return bytes(data)

    def layout(self):
        with closing(self.connect()) as db:
            return tuple(db.execute(
                'SELECT id,writes,logical FROM slots ORDER BY id'))

    def _block_slots(self, block):
        return range(block * self.block_size, (block + 1) * self.block_size)

    # -- allocation -------------------------------------------------------

    def _free_slot(self, db):
        """Lowest-wear-then-id erased, writable slot outside an active reclaim."""
        rows = db.execute('''
            SELECT id FROM slots
            WHERE state='erased' AND logical IS NULL AND writes < ?
              AND id NOT IN (SELECT target FROM transient)
              AND id NOT IN (SELECT slot FROM batch_write)
              AND id NOT IN (SELECT target FROM reclaim_move)
              AND id NOT IN (SELECT source FROM reclaim_move)
              AND (id / ?) NOT IN (SELECT block FROM reclaim)
            ORDER BY writes, id
        ''', (self.endurance, self.block_size)).fetchall()
        for (slot,) in rows:
            if self.medium.read(slot) is None:
                return slot
            # The device holds bytes our metadata called erased (a crashed
            # commit): never program it, and remember the truth.
            db.execute("UPDATE slots SET state='programmed' WHERE id=?", (slot,))
        raise WornOut('no writable erased slot')

    # -- change and discard writes ---------------------------------------

    def _reclaim_gate(self, db, logical):
        return db.execute('SELECT 1 FROM reclaim_pages WHERE logical=? LIMIT 1',
                          (logical,)).fetchone() is not None

    def _write(self, writer, logical, data):
        db = writer.db
        db.execute('BEGIN IMMEDIATE')
        try:
            if self._reclaim_gate(db, logical):
                raise ReclaimBusy(f'logical page {logical} is being reclaimed')
            # A reclaim that already moved this page rewrote its bytes on the
            # device; retire the stale pending programme before deciding.
            db.execute('''DELETE FROM batch_write
                          WHERE batch=? AND logical=? AND slot IN
                                (SELECT source FROM reclaim_move)''',
                       (writer.batch_id, logical))
            if db.execute('SELECT 1 FROM batch_write WHERE batch=? AND logical=?',
                          (writer.batch_id, logical)).fetchone() is None:
                db.execute('DELETE FROM transient WHERE batch=? AND logical=?',
                           (writer.batch_id, logical))
            mine = db.execute(
                'SELECT slot,data FROM batch_write WHERE batch=? AND logical=? '
                'ORDER BY seq DESC LIMIT 1', (writer.batch_id, logical)).fetchone()
            if mine is not None:
                target, old_data = mine
                if old_data == data:
                    # The batch's own last result decides identity: no new slot,
                    # no program, no wear.
                    db.execute('COMMIT')
                    return target
            else:
                pending_discard = db.execute(
                    'SELECT 1 FROM batch_discard WHERE batch=? AND logical=?',
                    (writer.batch_id, logical)).fetchone()
                current = db.execute('SELECT id,data FROM slots WHERE logical=?',
                                     (logical,)).fetchone()
                if (pending_discard is None and current is not None
                        and bytes(current[1]) == data):
                    db.execute('COMMIT')
                    return current[0]
            # A write after a discard supersedes that discard.
            db.execute('DELETE FROM batch_discard WHERE batch=? AND logical=?',
                       (writer.batch_id, logical))
            target = self._free_slot(db)
            if mine is None:
                current = db.execute('SELECT id FROM slots WHERE logical=?',
                                     (logical,)).fetchone()
                old_page = current[0] if current is not None else None
                db.execute('INSERT INTO transient(batch,logical,target,old_page,data)'
                           ' VALUES (?,?,?,?,?)',
                           (writer.batch_id, logical, target, old_page, data))
            else:
                db.execute('UPDATE transient SET target=?, data=? '
                           'WHERE batch=? AND logical=?',
                           (target, data, writer.batch_id, logical))
            seq = db.execute('SELECT COALESCE(MAX(seq),0)+1 FROM batch_write '
                             'WHERE batch=?', (writer.batch_id,)).fetchone()[0]
            db.execute('INSERT INTO batch_write(batch,seq,logical,slot,data) '
                       'VALUES (?,?,?,?,?)',
                       (writer.batch_id, seq, logical, target, data))
            db.execute('COMMIT')
            return target
        except BaseException:
            db.execute('ROLLBACK')
            raise

    def _discard(self, writer, logical):
        db = writer.db
        db.execute('BEGIN IMMEDIATE')
        try:
            if self._reclaim_gate(db, logical):
                raise ReclaimBusy(f'logical page {logical} is being reclaimed')
            # A discard supersedes tentative writes of the same batch; their
            # recorded slots are never programmed.
            db.execute('DELETE FROM batch_write WHERE batch=? AND logical=?',
                       (writer.batch_id, logical))
            db.execute('DELETE FROM transient WHERE batch=? AND logical=?',
                       (writer.batch_id, logical))
            current = db.execute('SELECT id FROM slots WHERE logical=?',
                                 (logical,)).fetchone()
            if current is None:
                db.execute('COMMIT')          # discarding an unmapped page: no-op
                return
            db.execute('''INSERT INTO batch_discard(batch,logical,old_slot)
                          VALUES (?,?,?)
                          ON CONFLICT(batch,logical)
                          DO UPDATE SET old_slot=excluded.old_slot''',
                       (writer.batch_id, logical, current[0]))
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK')
            raise

    # -- batch confirmation ----------------------------------------------

    def _commit_batch(self, db, batch_id):
        writes = db.execute(
            'SELECT logical,slot,data FROM batch_write WHERE batch=? ORDER BY seq',
            (batch_id,)).fetchall()
        discards = db.execute(
            'SELECT logical,old_slot FROM batch_discard WHERE batch=?',
            (batch_id,)).fetchall()

        programmed = []
        try:
            for logical, slot, data in writes:
                if self.medium.read(slot) is not None:
                    raise RuntimeError(f'batch slot {slot} is no longer erased')
                self.medium.program(slot, data)
                programmed.append(slot)
        except BaseException:
            # Keep wear truthful for slots whose bytes did reach the device;
            # they are unmapped and stay unallocatable until a block erase.
            db.execute('BEGIN IMMEDIATE')
            for slot in programmed:
                db.execute("UPDATE slots SET state='programmed', writes=writes+1 "
                           "WHERE id=?", (slot,))
            db.execute('DELETE FROM transient WHERE batch=?', (batch_id,))
            db.execute('DELETE FROM batch_write WHERE batch=?', (batch_id,))
            db.execute('DELETE FROM batch_discard WHERE batch=?', (batch_id,))
            db.execute('DELETE FROM batches WHERE id=?', (batch_id,))
            db.execute('COMMIT')
            raise

        db.execute('BEGIN IMMEDIATE')
        try:
            # Every programmed slot is charged once; intermediate slots of a
            # repeatedly rewritten logical keep their bytes but no mapping and
            # stay unprogrammable until a block erase.
            for logical, slot, data in writes:
                db.execute("UPDATE slots SET writes=writes+1, state='programmed' "
                           "WHERE id=?", (slot,))
            final = {}
            for logical, slot, data in writes:
                final[logical] = (slot, data)
            final_slots = {slot for slot, _ in final.values()}
            for logical, (slot, data) in final.items():
                old = db.execute('SELECT id FROM slots WHERE logical=?',
                                 (logical,)).fetchone()
                if old is not None and old[0] != slot:
                    db.execute("UPDATE slots SET logical=NULL, data=NULL, "
                               "state='discarded' WHERE id=?", (old[0],))
                db.execute('UPDATE slots SET logical=?, data=? WHERE id=?',
                           (logical, data, slot))
            for logical, slot, data in writes:
                if slot not in final_slots:
                    db.execute("UPDATE slots SET logical=NULL, data=NULL, "
                               "state='discarded' WHERE id=?", (slot,))
            for logical, old_slot in discards:
                current = db.execute('SELECT id FROM slots WHERE logical=?',
                                     (logical,)).fetchone()
                if current is not None:
                    db.execute("UPDATE slots SET logical=NULL, data=NULL, "
                               "state='discarded' WHERE id=?", (current[0],))
            db.execute('DELETE FROM transient WHERE batch=?', (batch_id,))
            db.execute('DELETE FROM batch_write WHERE batch=?', (batch_id,))
            db.execute('DELETE FROM batch_discard WHERE batch=?', (batch_id,))
            db.execute('DELETE FROM batches WHERE id=?', (batch_id,))
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK')
            raise

    def _rollback_batch(self, db, batch_id):
        db.execute('BEGIN IMMEDIATE')
        db.execute('DELETE FROM transient WHERE batch=?', (batch_id,))
        db.execute('DELETE FROM batch_write WHERE batch=?', (batch_id,))
        db.execute('DELETE FROM batch_discard WHERE batch=?', (batch_id,))
        db.execute('DELETE FROM batches WHERE id=?', (batch_id,))
        db.execute('COMMIT')

    # -- reclaim ----------------------------------------------------------

    def _active_reclaim(self, db):
        return db.execute(
            'SELECT block,cycle,phase,pid,started,token FROM reclaim').fetchone()

    @staticmethod
    def _reclaim_resumable(active):
        """True when no live call still owns this in-doubt reclaim."""
        _, _, _, pid, started, token = active
        if token in _INFLIGHT:
            return False
        if pid is None:
            return True
        if pid == os.getpid() and started == _proc_start(os.getpid()):
            # Same process: the owning call is gone if its token is absent.
            return True
        return not _owner_alive(pid, started)

    def _done_cycle(self, db, block):
        row = db.execute('SELECT MAX(cycle) FROM reclaim_done WHERE block=?',
                         (block,)).fetchone()
        return row[0] or 0

    def _batch_occupies(self, db, block):
        first = block * self.block_size
        last = (block + 1) * self.block_size
        row = db.execute('''
            SELECT 1 FROM transient
            WHERE (target >= ? AND target < ?) OR (old_page >= ? AND old_page < ?)
            UNION ALL
            SELECT 1 FROM batch_write
            WHERE slot >= ? AND slot < ?
            UNION ALL
            SELECT 1 FROM batch_discard
            WHERE old_slot >= ? AND old_slot < ?
            LIMIT 1
        ''', (first, last, first, last, first, last, first, last)).fetchone()
        return row is not None

    def reclaim(self, block, cycle):
        """Erase one block as its ``cycle``-th erase, preserving in-use pages."""
        if type(block) is not int or not 0 <= block < self.blocks:
            raise ValueError('invalid block')
        if type(cycle) is not int or cycle < 1:
            raise ValueError('invalid reclaim cycle')

        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            done = self._done_cycle(db, block)
            if cycle <= done:
                # Retrying an already completed round is a pure status query.
                return 'reclaimed'
            active = self._active_reclaim(db)
            if active is not None:
                if (active[0], active[1]) != (block, cycle):
                    raise ReclaimBusy('a block reclaim is already in flight')
                if not self._reclaim_resumable(active):
                    raise ReclaimBusy(
                        'the same reclaim call is still in flight elsewhere')
                # Take exclusive ownership of the in-doubt round.  Two processes
                # that both see a dead owner cannot both resume it.
                new_token = uuid.uuid4().hex
                if active[5] is None:
                    claimed = db.execute(
                        'UPDATE reclaim SET token=?, pid=?, started=? '
                        'WHERE block=? AND cycle=? AND token IS NULL',
                        (new_token, os.getpid(), _proc_start(os.getpid()),
                         block, cycle))
                else:
                    claimed = db.execute(
                        'UPDATE reclaim SET token=?, pid=?, started=? '
                        'WHERE block=? AND cycle=? AND token=?',
                        (new_token, os.getpid(), _proc_start(os.getpid()),
                         block, cycle, active[5]))
                if not claimed.rowcount:
                    raise ReclaimBusy('another call claimed this reclaim round')
                token = new_token
                resume = True
            else:
                resume = False
            if cycle != done + 1:
                raise ValueError(
                    f'block {block} expects reclaim cycle {done + 1}, not {cycle}')
            if not resume:
                if self._batch_occupies(db, block):
                    raise ReclaimBusy(f'block {block} is occupied by an open batch')
                first, last = block * self.block_size, (block + 1) * self.block_size
                discarded = db.execute(
                    "SELECT COUNT(*) FROM slots WHERE state='discarded' "
                    "AND id >= ? AND id < ?", (first, last)).fetchone()[0]
                if not discarded:
                    raise ValueError(
                        f'block {block} has no slots awaiting reclamation')
                live = db.execute(
                    "SELECT id,logical,data FROM slots WHERE logical IS NOT NULL "
                    "AND id >= ? AND id < ? ORDER BY id", (first, last)).fetchall()
                candidates = []
                if live:
                    # Opening the reclaim requires room outside the block for
                    # every in-use page plus one more writable slot.
                    rows = db.execute('''
                        SELECT s.id FROM slots s
                        WHERE s.state='erased' AND s.logical IS NULL
                          AND s.writes < ?
                          AND (s.id / ?) != ?
                          AND s.id NOT IN (SELECT target FROM transient)
                          AND s.id NOT IN (SELECT old_page FROM transient
                                           WHERE old_page IS NOT NULL)
                          AND s.id NOT IN (SELECT target FROM reclaim_move)
                          AND s.id NOT IN (SELECT source FROM reclaim_move)
                          AND s.id NOT IN (SELECT slot FROM batch_write)
                          AND s.id NOT IN (SELECT old_slot FROM batch_discard
                                           WHERE old_slot IS NOT NULL)
                        ORDER BY s.writes, s.id
                    ''', (self.endurance, self.block_size, block)).fetchall()
                    candidates = [slot for (slot,) in rows
                                  if self.medium.read(slot) is None]
                    if len(candidates) < len(live) + 1:
                        raise WornOut(
                            f'block {block} needs {len(live) + 1} spare slot(s) '
                            f'outside it, {len(candidates)} available')
                token = uuid.uuid4().hex
                db.execute('INSERT INTO reclaim(block, cycle, phase, pid, started, '
                           'token) VALUES (?,?,?,?,?,?)',
                           (block, cycle, 'copy', os.getpid(),
                            _proc_start(os.getpid()), token))
                for (source, logical, data), target in zip(live, candidates):
                    db.execute('''INSERT INTO reclaim_move(block, logical, source,
                                                           target, data)
                                  VALUES (?,?,?,?,?)''',
                               (block, logical, source, target, data))
                    db.execute('INSERT INTO reclaim_pages(block, logical) '
                               'VALUES (?,?)', (block, logical))
                db.execute('COMMIT')

        _INFLIGHT.add(token)
        try:
            return self._run_reclaim(block, cycle)
        finally:
            _INFLIGHT.discard(token)

    def _run_reclaim(self, block, cycle):
        with closing(self.connect()) as db:
            active = self._active_reclaim(db)
            if active is None or active[0] != block or active[1] != cycle:
                return 'reclaimed'
            phase = active[2]
            moves = db.execute(
                'SELECT logical,source,target,data FROM reclaim_move WHERE block=? '
                'ORDER BY logical', (block,)).fetchall()

        if phase == 'copy':
            for logical, source, target, data in moves:
                current = self.medium.read(target)
                if current is None:
                    self.medium.program(target, data)
                elif bytes(current) != bytes(data):
                    raise RuntimeError(
                        f'reclaim target slot {target} holds unexpected bytes')
            with closing(self.connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                moved = db.execute(
                    "UPDATE reclaim SET phase='erase' WHERE block=? AND cycle=? "
                    "AND phase='copy'", (block, cycle))
                if moved.rowcount:
                    for logical, source, target, data in moves:
                        db.execute("UPDATE slots SET logical=NULL, data=NULL, "
                                   "state='discarded' WHERE id=?", (source,))
                        db.execute('''UPDATE slots SET logical=?, data=?,
                                             writes=writes+1, state='programmed'
                                      WHERE id=?''',
                                   (logical, data, target))
                    db.execute('DELETE FROM reclaim_move WHERE block=?', (block,))
                db.execute('COMMIT')

        # A lost erase answer leaves the reclaim row in place: the block is
        # never allocated, and a resumed round skips an erase that already
        # happened.
        if self.medium.erase_count(block) < cycle:
            self.medium.erase(block)
        self._finish_reclaim(block, cycle)
        return 'reclaimed'

    def _finish_reclaim(self, block, cycle):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT phase FROM reclaim WHERE block=? AND cycle=?',
                             (block, cycle)).fetchone()
            if row is not None and row[0] == 'erase':
                db.execute("UPDATE slots SET logical=NULL, data=NULL, state='erased' "
                           "WHERE id >= ? AND id < ?",
                           (block * self.block_size, (block + 1) * self.block_size))
                db.execute('DELETE FROM reclaim_move WHERE block=?', (block,))
                db.execute('DELETE FROM reclaim_pages WHERE block=?', (block,))
                db.execute('INSERT OR IGNORE INTO reclaim_done(block, cycle) '
                           'VALUES (?,?)', (block, cycle))
                db.execute('DELETE FROM reclaim WHERE block=?', (block,))

    # -- unimplemented block-mode entry points ---------------------------

    def retirement(self):
        raise NotImplementedError('retirement is not available in block mode')

    def start_retirement(self, ids):
        raise NotImplementedError('retirement is not available in block mode')

    def retire_one(self):
        raise NotImplementedError('retirement is not available in block mode')

    def move_pages(self, move_id, target_id, logicals, exchange):
        raise NotImplementedError('page moves are not available in block mode')

    def accept_move(self, message):
        raise NotImplementedError('page moves are not available in block mode')

    def cancel_move(self, move_id, exchange=None):
        raise NotImplementedError('page moves are not available in block mode')
