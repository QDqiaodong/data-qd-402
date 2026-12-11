"""Transactional wear accounting, remapping and page retirement for a flash image."""

import os
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager

PAGE_SIZE = 32
_BUSY_TIMEOUT = 5.0


class WornOut(ValueError):
    pass


def _proc_start(pid):
    """Process start tick (field 22 of /proc/<pid>/stat); None when unavailable."""
    try:
        with open(f'/proc/{pid}/stat', 'rb') as handle:
            return int(handle.read().split()[21])
    except OSError:
        return None


def _owner_alive(pid, start):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    if start is not None:
        try:
            with open(f'/proc/{pid}/stat', 'rb') as handle:
                if int(handle.read().split()[21]) != start:
                    return False
        except OSError:
            return False
    return True


class Flash:
    def __init__(self, path, *, physical=None, endurance=None):
        self.path = path
        with closing(self.connect()) as db, db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS geometry (id INTEGER PRIMARY KEY CHECK(id=1), physical INTEGER, endurance INTEGER);
                CREATE TABLE IF NOT EXISTS pages (
                    id INTEGER PRIMARY KEY, writes INTEGER NOT NULL DEFAULT 0,
                    logical INTEGER UNIQUE, data BLOB,
                    state TEXT NOT NULL DEFAULT 'live' CHECK(state IN ('live','retired'))
                );
                CREATE TABLE IF NOT EXISTS batches (
                    id TEXT PRIMARY KEY, pid INTEGER NOT NULL, started INTEGER
                );
                CREATE TABLE IF NOT EXISTS transient (
                    batch TEXT NOT NULL, logical INTEGER NOT NULL,
                    target INTEGER NOT NULL, old_page INTEGER, data BLOB NOT NULL,
                    PRIMARY KEY (batch, logical)
                );
                CREATE TABLE IF NOT EXISTS batch_wear (
                    batch TEXT NOT NULL, page INTEGER NOT NULL, writes INTEGER NOT NULL,
                    PRIMARY KEY (batch, page)
                );
                CREATE TABLE IF NOT EXISTS retirement (
                    page INTEGER PRIMARY KEY, spare INTEGER NOT NULL
                );
            ''')
            # Migrate images created before retirement support.
            columns = {row[1] for row in db.execute('PRAGMA table_info(pages)')}
            if 'state' not in columns:
                db.execute("ALTER TABLE pages ADD COLUMN state TEXT NOT NULL DEFAULT 'live'")
            transient_cols = {row[1] for row in db.execute('PRAGMA table_info(transient)')}
            if transient_cols and 'writes' in transient_cols:
                if db.execute('SELECT COUNT(*) FROM transient').fetchone()[0]:
                    raise RuntimeError('cannot upgrade an image with an open legacy batch')
                db.execute('DROP TABLE transient')
                db.execute('''CREATE TABLE transient (
                    batch TEXT NOT NULL, logical INTEGER NOT NULL,
                    target INTEGER NOT NULL, old_page INTEGER, data BLOB NOT NULL,
                    PRIMARY KEY (batch, logical))''')
            db.execute('BEGIN IMMEDIATE')
            expected = db.execute('SELECT physical,endurance FROM geometry').fetchone()
            if physical is None and endurance is None:
                if expected is None:
                    raise ValueError('missing flash geometry')
            elif (type(physical) is not int or not 2 <= physical <= 4096
                  or type(endurance) is not int or not 1 <= endurance <= 65535):
                raise ValueError('invalid flash geometry')
            elif expected is None:
                expected = physical, endurance
                db.execute('INSERT INTO geometry VALUES (1,?,?)', expected)
                db.executemany('INSERT INTO pages(id) VALUES (?)', ((n,) for n in range(physical)))
            elif expected != (physical, endurance):
                raise ValueError('flash geometry is immutable')
            self.physical, self.endurance = expected
            self._recover(db)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=_BUSY_TIMEOUT)
        db.execute('PRAGMA synchronous=FULL')
        return db

    # -- recovery ---------------------------------------------------------

    def _recover(self, db):
        """Roll back batches whose owner process no longer exists."""
        stale = [(row[0],) for row in db.execute('SELECT id,pid,started FROM batches')
                 if not _owner_alive(row[1], row[2])]
        if stale:
            db.executemany('DELETE FROM transient WHERE batch=?', stale)
            db.executemany('DELETE FROM batch_wear WHERE batch=?', stale)
            db.executemany('DELETE FROM batches WHERE id=?', stale)

    # -- batches ----------------------------------------------------------

    @contextmanager
    def batch(self):
        writer = Writer(self)
        writer._begin()
        try:
            yield writer
            writer._commit()
        except BaseException:
            writer._rollback()
            raise
        finally:
            writer._close()

    # -- reads ------------------------------------------------------------

    def read(self, logical):
        with closing(self.connect()) as db:
            row = db.execute('SELECT data FROM pages WHERE logical=?', (logical,)).fetchone()
        if row is None:
            raise KeyError(logical)
        return row[0]

    def layout(self):
        with closing(self.connect()) as db:
            return tuple(db.execute('SELECT id,writes,logical FROM pages ORDER BY id'))

    # -- retirement -------------------------------------------------------

    def _retirement_status(self, db):
        pending = tuple(row[0] for row in db.execute(
            'SELECT page FROM retirement ORDER BY page'))
        retired = tuple(row[0] for row in db.execute(
            "SELECT id FROM pages WHERE state='retired' ORDER BY id"))
        return pending, retired

    def retirement(self):
        with closing(self.connect()) as db:
            return self._retirement_status(db)

    def start_retirement(self, ids):
        pages = list(ids)
        if not pages:
            raise ValueError('retirement group must be non-empty')
        if any(type(page) is not int for page in pages) or len(set(pages)) != len(pages):
            raise ValueError('retirement group must contain unique physical page ids')
        if any(not 0 <= page < self.physical for page in pages):
            raise ValueError('retirement group contains an invalid physical page id')
        ordered = sorted(pages)
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            in_flight = [row[0] for row in db.execute('SELECT page FROM retirement')]
            if in_flight:
                # Replaying the whole in-flight group only reports the state; no second group.
                if ordered == sorted(in_flight):
                    return self._retirement_status(db)
                raise ValueError('a retirement group is already in progress')
            placeholders = ','.join('?' for _ in ordered)
            states = dict(db.execute(
                f'SELECT id, state FROM pages WHERE id IN ({placeholders})', ordered).fetchall())
            if any(states.get(page) != 'live' for page in ordered):
                # A group made entirely of already-retired pages simply reports state.
                if all(states.get(page) == 'retired' for page in ordered):
                    return self._retirement_status(db)
                raise ValueError('every retirement page must still hold a confirmed mapping')
            mapped = dict(db.execute(
                f'SELECT id, logical FROM pages WHERE id IN ({placeholders})', ordered).fetchall())
            if any(logical is None for logical in mapped.values()):
                raise ValueError('every retirement page must still hold a confirmed mapping')
            spares = [row[0] for row in db.execute('''
                SELECT id FROM pages
                WHERE state='live' AND logical IS NULL AND writes < ?
                  AND id NOT IN (SELECT target FROM transient)
                  AND id NOT IN (SELECT page FROM batch_wear)
                  AND id NOT IN (SELECT page FROM retirement)
                  AND id NOT IN (SELECT spare FROM retirement)
                ORDER BY writes, id
            ''', (self.endurance,)).fetchall()]
            if len(spares) < len(ordered):
                raise WornOut('not enough writable spare pages for retirement')
            db.executemany('INSERT INTO retirement(page,spare) VALUES (?,?)',
                           tuple(zip(ordered, spares)))
            return self._retirement_status(db)

    def retire_one(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            visible = db.execute('''
                WITH visible AS (
                    SELECT r.page AS page, r.spare AS spare,
                           p.logical AS logical, p.data AS data,
                           EXISTS (SELECT 1 FROM transient t
                                   WHERE t.logical = p.logical
                                      OR t.target = r.page
                                      OR t.target = r.spare
                                      OR t.old_page = r.page)
                              OR EXISTS (SELECT 1 FROM batch_wear b
                                         WHERE b.page IN (r.page, r.spare)) AS occupied
                    FROM retirement r JOIN pages p ON p.id = r.page
                )
                SELECT page, spare, logical, data, occupied FROM visible ORDER BY page
            ''').fetchall()
            for page, spare, logical, data, occupied in visible:
                if logical is None:
                    # Mapping already gone: retire directly, the unused spare is released.
                    db.execute("UPDATE pages SET state='retired' WHERE id=?", (page,))
                    db.execute('DELETE FROM retirement WHERE page=?', (page,))
                    continue
                if occupied:
                    continue
                # Clear the source first: pages.logical carries a UNIQUE constraint.
                db.execute('''UPDATE pages SET logical=NULL, data=NULL, state='retired'
                              WHERE id=?''', (page,))
                db.execute('''UPDATE pages SET logical=?, data=?, writes=writes+1
                              WHERE id=? AND writes < ?''',
                           (logical, data, spare, self.endurance))
                db.execute('DELETE FROM retirement WHERE page=?', (page,))
                break
            return self._retirement_status(db)


class Writer:
    def __init__(self, flash):
        self.flash = flash
        self.endurance = flash.endurance
        self.db = flash.connect()
        self.batch_id = uuid.uuid4().hex

    # -- batch lifecycle --------------------------------------------------

    def _begin(self):
        deadline = time.monotonic() + _BUSY_TIMEOUT
        while True:
            db = self.db
            db.execute('BEGIN IMMEDIATE')
            try:
                self.flash._recover(db)
                try:
                    db.execute('INSERT INTO batches(id,pid,started) VALUES (?,?,?)',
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

    def _charge(self, page):
        """Accumulate one unit of wear on a physical page for this batch."""
        self.db.execute('''
            INSERT INTO batch_wear(batch,page,writes) VALUES (?,?,1)
            ON CONFLICT(batch,page) DO UPDATE SET writes=writes+1
        ''', (self.batch_id, page))

    def _committed_writes(self, page):
        row = self.db.execute('SELECT writes FROM pages WHERE id=?', (page,)).fetchone()
        return row[0] if row is not None else 0

    def _pending_writes(self, page):
        row = self.db.execute(
            'SELECT writes FROM batch_wear WHERE batch=? AND page=?',
            (self.batch_id, page)).fetchone()
        return row[0] if row is not None else 0

    def _commit(self):
        db = self.db
        db.execute('BEGIN IMMEDIATE')
        try:
            # Apply the wear this batch accumulated on each physical page.
            for page, writes in db.execute(
                    'SELECT page,writes FROM batch_wear WHERE batch=?', (self.batch_id,)):
                db.execute('UPDATE pages SET writes=writes+? WHERE id=?', (writes, page))
            # Publish the final logical mappings.
            for logical, target, old_page, data in db.execute(
                    'SELECT logical,target,old_page,data FROM transient WHERE batch=?',
                    (self.batch_id,)):
                if old_page is not None and old_page != target:
                    db.execute('UPDATE pages SET logical=NULL, data=NULL WHERE id=?', (old_page,))
                db.execute('UPDATE pages SET logical=?, data=? WHERE id=?',
                           (logical, data, target))
                if old_page is not None and old_page != target:
                    reserve = db.execute(
                        'SELECT 1 FROM retirement WHERE page=? AND spare=?',
                        (old_page, target)).fetchone()
                    if reserve is not None:
                        # A confirmed change write onto the reserved spare retires that page.
                        db.execute("UPDATE pages SET state='retired' WHERE id=?", (old_page,))
                        db.execute('DELETE FROM retirement WHERE page=?', (old_page,))
            # A pending page left without a confirmed mapping retires directly and releases
            # its unused reserved spare back into the ordinary free-page pool.
            db.execute("""UPDATE pages SET state='retired'
                          WHERE id IN (SELECT page FROM retirement) AND logical IS NULL""")
            db.execute("DELETE FROM retirement WHERE page IN "
                       "(SELECT id FROM pages WHERE state='retired')")
            db.execute('DELETE FROM transient WHERE batch=?', (self.batch_id,))
            db.execute('DELETE FROM batch_wear WHERE batch=?', (self.batch_id,))
            db.execute('DELETE FROM batches WHERE id=?', (self.batch_id,))
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK')
            raise

    def _rollback(self):
        db = self.db
        db.execute('BEGIN IMMEDIATE')
        db.execute('DELETE FROM transient WHERE batch=?', (self.batch_id,))
        db.execute('DELETE FROM batch_wear WHERE batch=?', (self.batch_id,))
        db.execute('DELETE FROM batches WHERE id=?', (self.batch_id,))
        db.execute('COMMIT')

    def _close(self):
        self.db.close()

    # -- writes -----------------------------------------------------------

    def _free_spare(self):
        row = self.db.execute('''
            SELECT id FROM pages
            WHERE state='live' AND logical IS NULL AND writes < ?
              AND id NOT IN (SELECT target FROM transient)
              AND id NOT IN (SELECT page FROM batch_wear)
              AND id NOT IN (SELECT page FROM retirement)
              AND id NOT IN (SELECT spare FROM retirement)
            ORDER BY writes, id LIMIT 1
        ''', (self.endurance,)).fetchone()
        if row is None:
            raise WornOut('no writable spare page')
        return row[0]

    def write(self, logical, data):
        if type(logical) is not int or not 0 <= logical < 2**31:
            raise ValueError('invalid logical page')
        if type(data) is not bytes or len(data) != PAGE_SIZE:
            raise ValueError(f'expected {PAGE_SIZE} payload bytes')
        db = self.db
        db.execute('BEGIN IMMEDIATE')
        try:
            mine = db.execute(
                'SELECT target,data FROM transient WHERE batch=? AND logical=?',
                (self.batch_id, logical)).fetchone()
            if mine is not None:
                target, old_data = mine
                if old_data == data:
                    db.execute('ROLLBACK')
                    return target
                if (self._committed_writes(target) + self._pending_writes(target)
                        < self.endurance):
                    db.execute(
                        'UPDATE transient SET data=? WHERE batch=? AND logical=?',
                        (data, self.batch_id, logical))
                    self._charge(target)
                    db.execute('COMMIT')
                    return target
                # The batch's own working page reached its limit: relocate to a fresh spare.
                spare = self._free_spare()
                db.execute(
                    'UPDATE transient SET target=?, data=? WHERE batch=? AND logical=?',
                    (spare, data, self.batch_id, logical))
                self._charge(spare)
                db.execute('COMMIT')
                return spare
            current = db.execute(
                'SELECT id,writes,data FROM pages WHERE logical=?', (logical,)).fetchone()
            if current is not None and current[2] == data:
                db.execute('ROLLBACK')
                return current[0]
            if current is not None:
                reserve = db.execute(
                    "SELECT r.spare, q.writes FROM retirement r JOIN pages q ON q.id=r.spare "
                    "WHERE r.page=?", (current[0],)).fetchone()
                if reserve is not None:
                    # From registration on, a change write on this page must use its reserve;
                    # an exhausted reserve cannot be bypassed, so the write fails as WornOut.
                    if reserve[1] >= self.endurance:
                        raise WornOut('reserved spare page reached its endurance limit')
                    target = reserve[0]
                elif current[1] < self.endurance:
                    target = current[0]
                else:
                    target = self._free_spare()
                old_page = current[0]
            else:
                # A brand-new logical never touches reserved spares.
                target = self._free_spare()
                old_page = None
            db.execute('INSERT INTO transient(batch,logical,target,old_page,data)'
                       ' VALUES (?,?,?,?,?)',
                       (self.batch_id, logical, target, old_page, data))
            self._charge(target)
            db.execute('COMMIT')
            return target
        except BaseException:
            db.execute('ROLLBACK')
            raise
