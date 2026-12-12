"""Transactional wear accounting, remapping and page retirement for a flash image."""

import json
import os
import re
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager

PAGE_SIZE = 32
_BUSY_TIMEOUT = 5.0

MOVE_PROTOCOL = 'flash-move/1'
MOVE_ID_RE = re.compile(r'^[0-9a-f]{32}$')
MOVE_PAGE_LIMIT = 64
EDIT_PAGE_LIMIT = 64


class WornOut(ValueError):
    pass


class ReclaimBusy(RuntimeError):
    """A block reclaim is in flight, or its block is occupied by a batch."""


class MovePending(RuntimeError):
    """A group logical is inside a handoff whose ownership is not settled yet."""

    def __init__(self, logical=None, request_id=None):
        self.logical = logical
        self.request_id = request_id
        super().__init__(
            f'logical page {logical} is move-pending (request {request_id})')


class Moved(KeyError):
    """A group logical has been handed to another image; this image no longer serves it."""

    def __init__(self, logical=None, request_id=None, target_id=None):
        self.logical = logical
        self.request_id = request_id
        self.target_id = target_id
        super().__init__(logical)


class EditConflict(RuntimeError):
    """A concurrently confirmed batch changed bytes this edit touched."""


class EditBusy(RuntimeError):
    """An older open batch still has tentative writes for a page this edit wants."""


def _zero_diff(value):
    """Little-endian integer where bit i is set iff byte i of ``value`` is non-zero."""
    number = int.from_bytes(value, 'little')
    bits = 0
    while number:
        low = number & -number
        bits |= 1 << (low.bit_length() - 1)
        number ^= low
    return bits


def _byte_mask_diff(old, new):
    """Bitmask of bytes that differ between two confirmed page images."""
    if old is None:
        return (1 << PAGE_SIZE) - 1
    old, new = bytes(old), bytes(new)
    return _zero_diff(bytes(a ^ b for a, b in zip(old, new)))


def _prune_history(db):
    """Keep only change records a still-open edit could need."""
    row = db.execute('SELECT MIN(start_seq) FROM edits').fetchone()
    floor = row[0] if row else None
    if floor is None:
        db.execute('DELETE FROM page_history')
    else:
        db.execute('DELETE FROM page_history WHERE seq <= ?', (floor,))


def _record_history(db, changes):
    """Record one confirmed-change event for a set of (logical, old, new) images.

    Batches that end where they started (or rewrite identical bytes) record
    nothing, so only genuine confirmed byte changes become conflict evidence.
    """
    rows = []
    for logical, old, new in changes:
        mask = _byte_mask_diff(old, new)
        if mask:
            rows.append((logical, mask))
    if rows:
        seq = db.execute('SELECT value FROM history_seq WHERE id=1').fetchone()[0] + 1
        db.execute('UPDATE history_seq SET value=? WHERE id=1', (seq,))
        db.executemany(
            'INSERT INTO page_history(seq,logical,mask) VALUES (?,?,?)',
            [(seq, logical, mask.to_bytes(PAGE_SIZE, 'little'))
             for logical, mask in rows])
    _prune_history(db)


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
    def __new__(cls, path, *, physical=None, endurance=None, medium=None):
        # A medium selects the experimental block-erase device model.  The
        # plain image implementation stays a separate class so neither mode
        # ever shares the other's recovery or allocation rules.
        if cls is Flash and medium is not None:
            from block_mode import BlockFlash
            return object.__new__(BlockFlash)
        return super().__new__(cls)

    def __init__(self, path, *, physical=None, endurance=None, medium=None):
        if medium is not None:
            raise ValueError('a medium requires the block-mode image')
        self.path = path
        with closing(self.connect()) as db, db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS geometry (id INTEGER PRIMARY KEY CHECK(id=1), physical INTEGER, endurance INTEGER, image_id TEXT, mode TEXT, block_size INTEGER);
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
                CREATE TABLE IF NOT EXISTS move_requests (
                    id TEXT PRIMARY KEY,
                    target_id TEXT NOT NULL,
                    logicals TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('busy','offered','moved','cancelled','failed')),
                    result TEXT,
                    error_type TEXT,
                    error_message TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS move_logicals (
                    request_id TEXT NOT NULL REFERENCES move_requests(id),
                    logical INTEGER NOT NULL,
                    phase TEXT NOT NULL CHECK(phase IN ('pending','done')),
                    PRIMARY KEY (request_id, logical)
                );
                CREATE TABLE IF NOT EXISTS move_inbound (
                    id TEXT PRIMARY KEY,
                    source_id TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    logicals TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('accepted','cancelled')),
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS edits (
                    id TEXT PRIMARY KEY, pid INTEGER NOT NULL,
                    started INTEGER, start_seq INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS page_history (
                    seq INTEGER NOT NULL, logical INTEGER NOT NULL,
                    mask BLOB NOT NULL, PRIMARY KEY (seq, logical)
                );
                CREATE TABLE IF NOT EXISTS history_seq (
                    id INTEGER PRIMARY KEY CHECK(id=1), value INTEGER NOT NULL
                );
            ''')
            # Migrate images created before move support.
            columns = {row[1] for row in db.execute('PRAGMA table_info(pages)')}
            if 'state' not in columns:
                db.execute("ALTER TABLE pages ADD COLUMN state TEXT NOT NULL DEFAULT 'live'")
            geometry_columns = {row[1] for row in db.execute('PRAGMA table_info(geometry)')}
            if 'image_id' not in geometry_columns:
                db.execute('ALTER TABLE geometry ADD COLUMN image_id TEXT')
            if 'mode' not in geometry_columns:
                db.execute("ALTER TABLE geometry ADD COLUMN mode TEXT NOT NULL DEFAULT 'pages'")
            if 'block_size' not in geometry_columns:
                db.execute('ALTER TABLE geometry ADD COLUMN block_size INTEGER')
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
            expected = db.execute(
                'SELECT physical,endurance,mode,block_size FROM geometry').fetchone()
            if physical is None and endurance is None:
                if expected is None:
                    raise ValueError('missing flash geometry')
                if expected[2] != 'pages':
                    raise ValueError('this image uses the block-erase device mode')
            elif (type(physical) is not int or not 2 <= physical <= 4096
                  or type(endurance) is not int or not 1 <= endurance <= 65535):
                raise ValueError('invalid flash geometry')
            elif expected is None:
                expected = physical, endurance, 'pages', None
                db.execute('INSERT INTO geometry(id, physical, endurance, mode) '
                           'VALUES (1,?,?,?)', expected[:3])
                db.executemany('INSERT INTO pages(id) VALUES (?)', ((n,) for n in range(physical)))
            elif expected[:2] != (physical, endurance):
                raise ValueError('flash geometry is immutable')
            elif expected[2] != 'pages':
                raise ValueError('this image uses the block-erase device mode')
            self.physical, self.endurance = expected[:2]
            image_id = db.execute('SELECT image_id FROM geometry WHERE id=1').fetchone()[0]
            if not image_id:
                image_id = uuid.uuid4().hex
                db.execute('UPDATE geometry SET image_id=? WHERE id=1', (image_id,))
            self._image_id = image_id
            db.execute('INSERT OR IGNORE INTO history_seq(id,value) VALUES (1,0)')
            self._recover(db)

    def image_id(self):
        """Stable identifier of this image file, unchanged by reopen."""
        return self._image_id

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
        # Edits are process-local views: a dead owner's baseline simply
        # vanishes, so its commit can never publish anything.
        stale = [(row[0],) for row in db.execute('SELECT id,pid,started FROM edits')
                 if not _owner_alive(row[1], row[2])]
        if stale:
            db.executemany('DELETE FROM edits WHERE id=?', stale)
            _prune_history(db)

    # -- reads ------------------------------------------------------------

    def _read_state(self, db, logical):
        """('ok', data) | ('moved', request_id) | ('pending', request_id).

        A page without a confirmed mapping raises the usual ``KeyError``.
        """
        gate = self._move_gate(db, logical)
        if gate is not None:
            return gate
        row = db.execute('SELECT data FROM pages WHERE logical=?',
                         (logical,)).fetchone()
        if row is None:
            raise KeyError(logical)
        return ('ok', row[0])

    def begin_edit(self):
        """Open a process-local edit with a stable, conflict-checked view."""
        edit = Edit(self)
        edit._begin()
        return edit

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

    def _move_gate(self, db, logical):
        """Return ('moved'|'pending', request_id) when a move owns the logical."""
        row = db.execute('''
            SELECT r.state, ml.request_id, ml.phase
            FROM move_logicals ml
            JOIN move_requests r ON r.id = ml.request_id
            WHERE ml.logical = ?
        ''', (logical,)).fetchone()
        if row is None:
            return None
        state, request_id, phase = row
        if state == 'moved' or phase == 'done':
            return ('moved', request_id)
        return ('pending', request_id)

    def read(self, logical):
        with closing(self.connect()) as db:
            state = self._read_state(db, logical)
            if state[0] != 'ok':
                kind, request_id = state
                if kind == 'moved':
                    raise Moved(logical, request_id, self._move_target(db, request_id))
                raise MovePending(logical, request_id)
            return state[1]

    def _move_target(self, db, request_id):
        row = db.execute('SELECT target_id FROM move_requests WHERE id=?', (request_id,)).fetchone()
        return row[0] if row else None

    def layout(self):
        with closing(self.connect()) as db:
            return tuple(db.execute('SELECT id,writes,logical FROM pages ORDER BY id'))

    def reclaim(self, block, cycle):
        raise NotImplementedError('block reclamation requires a block-mode image')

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

    # -- page move (one-way handoff between two images) -------------------

    @staticmethod
    def _validate_logicals(logicals):
        if isinstance(logicals, (str, bytes)):
            raise ValueError('logicals must be a sequence of 1..64 logical page ids')
        try:
            items = list(logicals)
        except TypeError as exc:
            raise ValueError('logicals must be a sequence of 1..64 logical page ids') from exc
        if not 1 <= len(items) <= MOVE_PAGE_LIMIT:
            raise ValueError('a move group must contain between 1 and 64 logical pages')
        ordered, seen = [], set()
        for logical in items:
            if type(logical) is not int or not 0 <= logical < 2**31:
                raise ValueError(f'invalid logical page id: {logical!r}')
            if logical in seen:
                raise ValueError(f'move group contains duplicate logical page {logical}')
            seen.add(logical)
            ordered.append(logical)
        return sorted(ordered)

    @staticmethod
    def _frame(payload):
        return json.dumps(payload, separators=(',', ':')).encode('utf-8')

    @staticmethod
    def _decode_frame(message):
        try:
            if isinstance(message, str):
                message = message.encode('utf-8')
            return json.loads(bytes(message).decode('utf-8'))
        except (ValueError, UnicodeDecodeError) as exc:
            raise ValueError('invalid move message') from exc

    @staticmethod
    def _stored_error(error_type, message):
        if error_type == 'WornOut':
            return WornOut(message or 'target reported WornOut')
        if error_type == 'ValueError':
            return ValueError(message or 'target rejected the move')
        return RuntimeError(message or error_type or 'move failed')

    def _move_busy(self, db, logicals):
        """True when a live batch has already changed a page of the group."""
        marks = ','.join('?' for _ in logicals)
        carrier = f'SELECT id FROM pages WHERE logical IN ({marks})'
        row = db.execute(f'''
            SELECT 1 FROM transient
            WHERE logical IN ({marks})
               OR target IN ({carrier})
               OR old_page IN ({carrier})
            LIMIT 1
        ''', logicals + logicals + logicals).fetchone()
        if row is not None:
            return True
        row = db.execute(f'''
            SELECT 1 FROM batch_wear bw
            WHERE bw.page IN ({carrier})
            LIMIT 1
        ''', logicals).fetchone()
        return row is not None

    def _prepare_offer(self, move_id, target_id, logicals):
        """Bind/resume the request and arm the source-side pending markers.

        Returns (status, payload): status is 'busy' or 'send'; payload is the
        {logical: bytes} confirmed image when status is 'send'.
        """
        now = time.time()
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            record = db.execute(
                'SELECT target_id, logicals, state, error_type, error_message '
                'FROM move_requests WHERE id=?', (move_id,)).fetchone()
            if record is not None:
                bound_target, bound_logicals, state, error_type, error_message = record
                if bound_target != target_id or json.loads(bound_logicals) != logicals:
                    raise ValueError(
                        f'request id {move_id} is already bound to a different '
                        'target or page set')
                if state == 'moved':
                    return ('terminal', 'moved')
                if state == 'cancelled':
                    return ('terminal', 'cancelled')
                if state == 'failed':
                    raise self._stored_error(error_type, error_message)
                if state == 'offered':
                    # Continuation after a lost receipt / reopened call: the
                    # markers are already armed; re-send the offer (the target
                    # dedupes by id) and refresh the confirmed bytes.
                    pass
                # state == 'busy': re-check whether the blocking batch ended.
            else:
                # Only a request that has actually entered the protocol (offer
                # armed and about to be / already exchanged) occupies the single
                # pending-handoff slot. A 'busy' pre-flight result holds no
                # occupancy and its id remains retryable.
                pending = db.execute(
                    "SELECT id FROM move_requests WHERE state='offered' LIMIT 1").fetchone()
                if pending is not None:
                    raise ValueError(
                        f'another move request {pending[0]} is still pending on this image')
                for logical in logicals:
                    if db.execute('SELECT 1 FROM pages WHERE logical=?',
                                  (logical,)).fetchone() is None:
                        raise KeyError(logical)
                db.execute('''INSERT INTO move_requests(
                               id, target_id, logicals, state, created_at, updated_at)
                               VALUES (?,?,?,?,?,?)''',
                           (move_id, target_id, json.dumps(logicals), 'busy', now, now))
                state = 'busy'

            if state == 'busy' and self._move_busy(db, logicals):
                db.execute("UPDATE move_requests SET state='busy', updated_at=? WHERE id=?",
                           (now, move_id))
                return ('busy', None)

            payload = {}
            for logical in logicals:
                row = db.execute('SELECT data FROM pages WHERE logical=?',
                                 (logical,)).fetchone()
                if row is None:
                    raise KeyError(logical)
                payload[logical] = row[0]

            db.execute("UPDATE move_requests SET state='offered', updated_at=? WHERE id=?",
                       (now, move_id))
            for logical in logicals:
                db.execute('''INSERT INTO move_logicals(request_id, logical, phase)
                              VALUES (?,?, 'pending')
                              ON CONFLICT(request_id, logical)
                              DO UPDATE SET phase='pending' ''',
                           (move_id, logical))
            return ('send', payload)

    def _source_complete(self, move_id):
        """Confirm the handoff on the source: report Moved and release carriers."""
        now = time.time()
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            record = db.execute('SELECT logicals, state FROM move_requests WHERE id=?',
                                (move_id,)).fetchone()
            if record is None:
                return
            logicals = json.loads(record[0])
            for logical in logicals:
                row = db.execute('SELECT id FROM pages WHERE logical=?',
                                 (logical,)).fetchone()
                if row is not None:
                    page = row[0]
                    retirement = db.execute(
                        'SELECT spare FROM retirement WHERE page=?', (page,)).fetchone()
                    if retirement is not None:
                        # The original carrier was awaiting permanent retirement:
                        # honour it now and drop the registration so its unused
                        # reserved spare returns to the free pool.
                        db.execute('''UPDATE pages SET logical=NULL, data=NULL,
                                             state='retired' WHERE id=?''', (page,))
                        db.execute('DELETE FROM retirement WHERE page=?', (page,))
                    else:
                        # Release the carrier for reuse; accumulated wear stays.
                        db.execute('UPDATE pages SET logical=NULL, data=NULL WHERE id=?',
                                   (page,))
                db.execute('''INSERT INTO move_logicals(request_id, logical, phase)
                              VALUES (?,?, 'done')
                              ON CONFLICT(request_id, logical)
                              DO UPDATE SET phase='done' ''', (move_id, logical))
            db.execute('''UPDATE move_requests SET state='moved', result='moved',
                          error_type=NULL, error_message=NULL, updated_at=? WHERE id=?''',
                       (now, move_id))

    def _source_cancel(self, move_id):
        now = time.time()
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('DELETE FROM move_logicals WHERE request_id=?', (move_id,))
            db.execute("""UPDATE move_requests SET state='cancelled', result='cancelled',
                          error_type=NULL, error_message=NULL, updated_at=? WHERE id=?""",
                       (now, move_id))

    def _source_fail(self, move_id, error_type, message):
        now = time.time()
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('DELETE FROM move_logicals WHERE request_id=?', (move_id,))
            db.execute("""UPDATE move_requests SET state='failed', result=NULL,
                          error_type=?, error_message=?, updated_at=? WHERE id=?""",
                       (error_type, message, now, move_id))

    def move_pages(self, move_id, target_id, logicals, exchange):
        """Initiate or resume the one-way handoff of ``logicals`` to target.

        ``exchange`` delivers a protocol frame to the target's
        :meth:`accept_move` and returns its byte reply; it may raise
        ``ConnectionError``. Frames and replies may be late or duplicated.
        Returns ``"busy"`` when an open batch has touched the group (retry with
        the same id) or ``"moved"`` on completion / replay of a finished request.
        Target rejections are re-raised as ``WornOut`` or ``ValueError``.
        """
        if not isinstance(move_id, str) or not MOVE_ID_RE.fullmatch(move_id):
            raise ValueError('move request id must be 32 lowercase hex characters')
        if not isinstance(target_id, str) or not target_id:
            raise ValueError('target image id is required')
        if not callable(exchange):
            raise TypeError('exchange must be callable')
        logical_list = self._validate_logicals(logicals)

        status, value = self._prepare_offer(move_id, target_id, logical_list)
        if status == 'terminal':
            return value
        if status == 'busy':
            return 'busy'
        payload = value

        message = self._frame({
            'proto': MOVE_PROTOCOL,
            'kind': 'offer',
            'id': move_id,
            'src': self._image_id,
            'dst': target_id,
            'logicals': logical_list,
            'data': {str(logical): payload[logical].hex() for logical in logical_list},
        })
        reply = exchange(message)
        response = self._decode_frame(reply)
        if response.get('id') != move_id:
            raise ValueError('move response does not match the request id')
        if response.get('ok'):
            outcome = response.get('outcome')
            if outcome == 'moved':
                self._source_complete(move_id)
                return 'moved'
            if outcome == 'cancelled':
                self._source_cancel(move_id)
                return 'cancelled'
            raise ValueError(f'unknown move outcome: {outcome!r}')
        error_type = response.get('error') or 'RuntimeError'
        error_message = response.get('message') or 'target rejected the move'
        self._source_fail(move_id, error_type, error_message)
        raise self._stored_error(error_type, error_message)

    def accept_move(self, message):
        """Process one inbound move frame and return the byte answer frame."""
        try:
            frame = self._decode_frame(message)
        except ValueError:
            raise
        kind = frame.get('kind')
        move_id = frame.get('id')
        if not isinstance(move_id, str) or not MOVE_ID_RE.fullmatch(move_id):
            raise ValueError('invalid move request id in message')
        if frame.get('dst') != self._image_id:
            return self._frame({'proto': MOVE_PROTOCOL, 'id': move_id, 'ok': False,
                                 'error': 'ValueError',
                                 'message': 'move message is addressed to another image'})
        if kind == 'offer':
            try:
                return self._accept_offer(frame)
            except WornOut as exc:
                return self._frame({'proto': MOVE_PROTOCOL, 'id': move_id, 'ok': False,
                                     'error': 'WornOut', 'message': str(exc)})
            except ValueError as exc:
                return self._frame({'proto': MOVE_PROTOCOL, 'id': move_id, 'ok': False,
                                     'error': 'ValueError', 'message': str(exc)})
        if kind == 'cancel':
            return self._accept_cancel(frame)
        raise ValueError(f'unknown move message kind: {kind!r}')

    def _accept_offer(self, frame):
        move_id = frame['id']
        logicals = self._validate_logicals(frame.get('logicals'))
        raw_data = frame.get('data')
        if not isinstance(raw_data, dict) or set(raw_data) != {str(l) for l in logicals}:
            raise ValueError('move offer data does not cover exactly the group logicals')
        data = {}
        for logical in logicals:
            try:
                blob = bytes.fromhex(raw_data[str(logical)])
            except (TypeError, ValueError) as exc:
                raise ValueError('move offer carries invalid page bytes') from exc
            if len(blob) != PAGE_SIZE:
                raise ValueError(f'move offer page {logical} has {len(blob)} bytes')
            data[logical] = blob

        now = time.time()
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            inbound = db.execute(
                'SELECT state FROM move_inbound WHERE id=?', (move_id,)).fetchone()
            if inbound is not None:
                # Duplicate/late replay of the same request: replay the original
                # verdict and never re-apply bytes (the target may have rewritten
                # the pages after taking ownership).
                outcome = 'moved' if inbound[0] == 'accepted' else 'cancelled'
                return self._frame({'proto': MOVE_PROTOCOL, 'id': move_id,
                                    'ok': True, 'outcome': outcome})

            marks = ','.join('?' for _ in logicals)
            mapped = db.execute(
                f'SELECT logical FROM pages WHERE logical IN ({marks}) '
                'ORDER BY logical', logicals).fetchall()
            if mapped:
                raise ValueError(
                    f'target already maps logical page {mapped[0][0]}')
            clash = db.execute(
                f'SELECT 1 FROM transient WHERE logical IN ({marks}) LIMIT 1',
                logicals).fetchone()
            if clash is not None:
                raise ValueError('target has an open batch writing a move group page')

            candidates = [row[0] for row in db.execute('''
                SELECT id FROM pages
                WHERE state='live' AND logical IS NULL AND writes < ?
                  AND id NOT IN (SELECT target FROM transient)
                  AND id NOT IN (SELECT page FROM batch_wear)
                  AND id NOT IN (SELECT page FROM retirement)
                  AND id NOT IN (SELECT spare FROM retirement)
                ORDER BY writes, id
            ''', (self.endurance,)).fetchall()]
            if len(candidates) < len(logicals):
                raise WornOut(
                    f'target has {len(candidates)} writable spare page(s) for '
                    f'{len(logicals)} moving page(s)')
            carriers = candidates[:len(logicals)]
            for logical, page in zip(logicals, carriers):
                db.execute('''UPDATE pages SET logical=?, data=?, writes=writes+1
                              WHERE id=? AND writes < ?''',
                           (logical, data[logical], page, self.endurance))
            db.execute('''INSERT INTO move_inbound(id, source_id, target_id, logicals,
                                                    state, created_at)
                          VALUES (?,?,?,?, 'accepted', ?)''',
                       (move_id, frame.get('src'), self._image_id,
                        json.dumps(logicals), now))
            return self._frame({'proto': MOVE_PROTOCOL, 'id': move_id,
                                'ok': True, 'outcome': 'moved'})

    def _accept_cancel(self, frame):
        move_id = frame['id']
        logicals = frame.get('logicals')
        if not isinstance(logicals, list):
            logicals = []
        now = time.time()
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self._recover(db)
            inbound = db.execute(
                'SELECT state FROM move_inbound WHERE id=?', (move_id,)).fetchone()
            if inbound is None:
                # Durable tombstone: any offer arriving afterwards (however late
                # or duplicated) can never make this target take the group.
                db.execute('''INSERT INTO move_inbound(id, source_id, target_id,
                                                        logicals, state, created_at)
                              VALUES (?,?,?,?, 'cancelled', ?)''',
                           (move_id, frame.get('src'), self._image_id,
                            json.dumps(logicals), now))
                outcome = 'cancelled'
            else:
                outcome = 'moved' if inbound[0] == 'accepted' else 'cancelled'
            return self._frame({'proto': MOVE_PROTOCOL, 'id': move_id,
                                'ok': True, 'outcome': outcome})

    def cancel_move(self, move_id, exchange=None):
        """Withdraw an initiated handoff, or query it when ``exchange`` is None.

        With a reachable peer the cancel frame is delivered first: a target that
        has not accepted plants a cancellation tombstone and both sides release
        the request's occupancy; a target that already accepted settles the
        handoff as ``"moved"``. Returns ``"cancelled"`` or ``"moved"``; terminal
        requests replay their original result.
        """
        if not isinstance(move_id, str) or not MOVE_ID_RE.fullmatch(move_id):
            raise ValueError('move request id must be 32 lowercase hex characters')
        with closing(self.connect()) as db:
            self._recover(db)
            record = db.execute(
                'SELECT target_id, logicals, state, error_type, error_message '
                'FROM move_requests WHERE id=?', (move_id,)).fetchone()
        if record is None:
            raise KeyError(move_id)
        target_id, logicals_json, state, error_type, error_message = record
        if state == 'moved':
            return 'moved'
        if state == 'cancelled':
            return 'cancelled'
        if state == 'failed':
            raise self._stored_error(error_type, error_message)
        if exchange is None:
            return state
        if not callable(exchange):
            raise TypeError('exchange must be callable')

        message = self._frame({
            'proto': MOVE_PROTOCOL,
            'kind': 'cancel',
            'id': move_id,
            'src': self._image_id,
            'dst': target_id,
            'logicals': json.loads(logicals_json),
        })
        reply = exchange(message)
        response = self._decode_frame(reply)
        if response.get('id') != move_id:
            raise ValueError('move response does not match the request id')
        if not response.get('ok'):
            raise self._stored_error(response.get('error') or 'RuntimeError',
                                     response.get('message') or 'cancel rejected')
        outcome = response.get('outcome')
        if outcome == 'moved':
            # The target committed ownership first; cancellation cannot undo it,
            # so the source settles the transfer exactly like a success receipt.
            self._source_complete(move_id)
            return 'moved'
        if outcome == 'cancelled':
            self._source_cancel(move_id)
            return 'cancelled'
        raise ValueError(f'unknown cancel outcome: {outcome!r}')


class Writer:
    def __new__(cls, flash):
        # A Writer bound to a block-mode image uses slot-addressed batches; the
        # slot writer has its own lifecycle so it never runs page-mode recovery.
        from block_mode import BlockFlash, SlotWriter
        if cls is Writer and isinstance(flash, BlockFlash):
            writer = object.__new__(SlotWriter)
            writer.__init__(flash)
            return writer
        return super().__new__(cls)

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
            history = []
            for logical, target, old_page, data in db.execute(
                    'SELECT logical,target,old_page,data FROM transient WHERE batch=?',
                    (self.batch_id,)):
                if old_page is not None and old_page != target:
                    before = db.execute('SELECT data FROM pages WHERE id=?',
                                        (old_page,)).fetchone()[0]
                    db.execute('UPDATE pages SET logical=NULL, data=NULL WHERE id=?', (old_page,))
                elif old_page is not None:
                    before = db.execute('SELECT data FROM pages WHERE id=?',
                                        (old_page,)).fetchone()[0]
                else:
                    before = None
                history.append((logical, before, bytes(data)))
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
            _record_history(db, history)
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

    def discard(self, logical):
        raise NotImplementedError('discard requires a block-mode image')

    def write(self, logical, data):
        if type(logical) is not int or not 0 <= logical < 2**31:
            raise ValueError('invalid logical page')
        if type(data) is not bytes or len(data) != PAGE_SIZE:
            raise ValueError(f'expected {PAGE_SIZE} payload bytes')
        db = self.db
        db.execute('BEGIN IMMEDIATE')
        try:
            gate = self.flash._move_gate(db, logical)
            if gate is not None:
                kind, request_id = gate
                if kind == 'moved':
                    raise Moved(logical, request_id,
                                self.flash._move_target(db, request_id))
                raise MovePending(logical, request_id)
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


class Edit:
    """A process-local, conflict-checked view of a page-mode flash image.

    Opening an edit freezes the confirmed image as it stands: every page the
    edit may touch is snapshotted, and later confirmed batches cannot change
    what this edit reads.  Staged writes live only in this process, so ordinary
    reads and ``layout`` never see them.  ``commit`` merges the edit's own
    writes over the latest confirmed bytes of untouched ranges, but refuses the
    whole edit if any byte it read or wrote has changed since it opened.
    """

    def __init__(self, flash):
        self.flash = flash
        self.endurance = flash.endurance
        self.db = None
        self.edit_id = uuid.uuid4().hex
        self.opened = False
        self.closed = False
        # logical -> confirmed bytes captured when the edit opened
        self.snapshot = {}
        # logical -> ('moved'|'pending', request_id, target_id)
        self.gates = {}
        # logical -> {'base': bytes, 'touched': int bitmask, 'writes': [(offset, bytes)]}
        self.pages = {}

    # -- lifecycle --------------------------------------------------------

    def _begin(self):
        self.db = self.flash.connect()
        deadline = time.monotonic() + _BUSY_TIMEOUT
        while True:
            db = self.db
            db.execute('BEGIN IMMEDIATE')
            try:
                self.flash._recover(db)
                start_seq = db.execute(
                    'SELECT value FROM history_seq WHERE id=1').fetchone()[0]
                try:
                    db.execute(
                        'INSERT INTO edits(id,pid,started,start_seq) VALUES (?,?,?,?)',
                        (self.edit_id, os.getpid(), _proc_start(os.getpid()),
                         start_seq))
                except sqlite3.IntegrityError:
                    db.execute('ROLLBACK')
                    if time.monotonic() >= deadline:
                        raise sqlite3.OperationalError('database is locked')
                    time.sleep(0.05)
                    continue
                self._start_seq = start_seq
                self._capture(db)
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK')
                raise
            self.opened = True
            return

    def _capture(self, db):
        """Freeze the readable confirmed image and the move gates it sees."""
        for logical, state, phase, request_id, target in db.execute('''
                SELECT ml.logical, r.state, ml.phase, r.id, r.target_id
                FROM move_logicals ml JOIN move_requests r ON r.id = ml.request_id
        '''):
            kind = 'moved' if (state == 'moved' or phase == 'done') else 'pending'
            self.gates[logical] = (kind, request_id, target)
        for logical, data in db.execute(
                "SELECT logical, data FROM pages WHERE logical IS NOT NULL "
                "AND data IS NOT NULL"):
            if logical not in self.gates:
                self.snapshot[logical] = bytes(data)

    def _ensure_open(self):
        if self.closed:
            raise RuntimeError('this edit is already closed')

    def _close(self):
        if self.closed:
            return
        self.closed = True
        if self.opened:
            try:
                with closing(self.flash.connect()) as db, db:
                    db.execute('BEGIN IMMEDIATE')
                    db.execute('DELETE FROM edits WHERE id=?', (self.edit_id,))
                    _prune_history(db)
            except sqlite3.Error:
                # Closing only drops process-local bookkeeping; a transient
                # lock must not mask the outcome the caller already saw.
                pass
        if self.db is not None:
            self.db.close()

    # -- validation -------------------------------------------------------

    @staticmethod
    def _check_logical(logical):
        if type(logical) is not int or not 0 <= logical < 2**31:
            raise ValueError('invalid logical page')

    def _page_view(self, logical):
        """An editable page view, or raise the read error this edit froze."""
        gate = self.gates.get(logical)
        if gate is not None:
            kind, request_id, target = gate
            if kind == 'moved':
                raise Moved(logical, request_id, target)
            raise MovePending(logical, request_id)
        if logical not in self.snapshot:
            raise KeyError(logical)
        return self.pages.get(logical)

    def _new_page(self, logical):
        if len(self.pages) >= EDIT_PAGE_LIMIT:
            raise ValueError(
                f'an edit may touch at most {EDIT_PAGE_LIMIT} logical pages')
        view = {'base': self.snapshot[logical], 'touched': 0, 'writes': []}
        self.pages[logical] = view
        return view

    def _materialize(self, view):
        data = bytearray(view['base'])
        for offset, chunk in view['writes']:
            data[offset:offset + len(chunk)] = chunk
        return bytes(data)

    # -- public operations ------------------------------------------------

    def read(self, logical, offset, length):
        """Read through the start-of-edit view, never a later batch's bytes."""
        self._ensure_open()
        self._check_logical(logical)
        if type(offset) is not int or type(length) is not int or length < 1:
            raise ValueError('offset and length must be integers with length >= 1')
        if offset < 0 or offset + length > PAGE_SIZE:
            raise ValueError(f'read range exceeds the {PAGE_SIZE}-byte page')
        view = self._page_view(logical)
        if view is None:
            view = self._new_page(logical)
        view['touched'] |= ((1 << length) - 1) << offset
        return self._materialize(view)[offset:offset + length]

    def write(self, logical, offset, data):
        """Stage ``data`` at ``offset``; a later overlapping write wins."""
        self._ensure_open()
        self._check_logical(logical)
        if type(data) is not bytes or not data:
            raise ValueError('write data must be a non-empty bytes object')
        if type(offset) is not int or offset < 0 or offset + len(data) > PAGE_SIZE:
            raise ValueError(f'write range exceeds the {PAGE_SIZE}-byte page')
        view = self._page_view(logical)
        if view is None:
            view = self._new_page(logical)
        view['writes'].append((offset, data))
        view['touched'] |= ((1 << len(data)) - 1) << offset

    def abort(self):
        """Discard every staged change; safe to call more than once."""
        self._close()

    # -- commit -----------------------------------------------------------

    def commit(self):
        """Publish the merged edit atomically, or raise leaving no trace."""
        self._ensure_open()
        db = self.db
        db.execute('BEGIN IMMEDIATE')
        try:
            self.flash._recover(db)
            record = db.execute('SELECT start_seq FROM edits WHERE id=?',
                                (self.edit_id,)).fetchone()
            if record is None:
                raise RuntimeError('this edit is no longer open on this image')
            start_seq = record[0]

            # 1. Conflicts: any byte this edit touched that a confirmed batch
            #    changed (even transiently) since the edit opened.
            changed = []
            for logical, view in self.pages.items():
                try:
                    state = self.flash._read_state(db, logical)
                except KeyError:
                    raise EditConflict(
                        f'logical page {logical} is no longer serviceable') from None
                if state[0] != 'ok':
                    raise EditConflict(
                        f'logical page {logical} is no longer serviceable')
                current = bytes(state[1])
                if self._touched_since(db, logical, view['touched'], start_seq):
                    raise EditConflict(
                        f'logical page {logical} changed under this edit')
                candidate = bytearray(current)
                for offset, chunk in view['writes']:
                    candidate[offset:offset + len(chunk)] = chunk
                candidate = bytes(candidate)
                if candidate != current:
                    changed.append((logical, current, candidate))

            # 2. Busy: an older open batch still holds tentative writes for any
            #    logical this edit staged a write on, whether or not the merged
            #    candidate happens to differ from the current bytes.
            busy_logicals = {logical for logical, view in self.pages.items()
                             if view['writes']}
            for logical in busy_logicals:
                carrier = db.execute('SELECT id FROM pages WHERE logical=?',
                                     (logical,)).fetchone()[0]
                clash = db.execute('''
                    SELECT 1 FROM transient
                    WHERE logical=? OR target=? OR old_page=?
                    UNION ALL
                    SELECT 1 FROM batch_wear WHERE page=? LIMIT 1
                ''', (logical, carrier, carrier, carrier)).fetchone()
                if clash is not None:
                    raise EditBusy(
                        f'an open batch still holds logical page {logical}')

            # 3. Capacity and publication.
            self._allocate_and_publish(db, changed)
            db.execute('DELETE FROM edits WHERE id=?', (self.edit_id,))
            _prune_history(db)
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK')
            self._close()
            raise
        self._close()
        return None

    @staticmethod
    def _touched_since(db, logical, touched, start_seq):
        if not touched:
            return False
        for (mask,) in db.execute(
                'SELECT mask FROM page_history WHERE logical=? AND seq>?',
                (logical, start_seq)).fetchall():
            if int.from_bytes(mask, 'little') & touched:
                return True
        return False

    def _allocate_and_publish(self, db, changed):
        """Apply the ordinary allocation rules to every actually changed page."""
        endurance = self.endurance
        plans = []          # (logical, before, candidate, old_page, target)
        booked = set()
        for logical, before, candidate in changed:
            old_page, writes = db.execute(
                'SELECT id,writes FROM pages WHERE logical=?', (logical,)).fetchone()
            reserve = db.execute(
                'SELECT r.spare, q.writes FROM retirement r JOIN pages q ON q.id=r.spare '
                'WHERE r.page=?', (old_page,)).fetchone()
            if reserve is not None:
                if reserve[1] >= endurance:
                    raise WornOut('reserved spare page reached its endurance limit')
                target = reserve[0]
            elif writes < endurance:
                target = old_page
            else:
                target = self._free_spare(db, booked)
            booked.add(target)
            plans.append((logical, before, candidate, old_page, target))

        # Nothing has been written yet: only now that capacity is proven do we
        # charge one wear per actually changed logical page.
        for _, _, _, _, target in plans:
            db.execute('UPDATE pages SET writes=writes+1 WHERE id=?', (target,))

        history = []
        for logical, before, candidate, old_page, target in plans:
            history.append((logical, before, candidate))
            if old_page != target:
                db.execute('UPDATE pages SET logical=NULL, data=NULL WHERE id=?',
                           (old_page,))
                reserve = db.execute(
                    'SELECT 1 FROM retirement WHERE page=? AND spare=?',
                    (old_page, target)).fetchone()
                if reserve is not None:
                    # A confirmed change write onto the reserved spare retires it.
                    db.execute("UPDATE pages SET state='retired' WHERE id=?", (old_page,))
                    db.execute('DELETE FROM retirement WHERE page=?', (old_page,))
            db.execute('UPDATE pages SET logical=?, data=? WHERE id=?',
                       (logical, candidate, target))
        # A pending page left without a confirmed mapping retires directly and
        # releases its unused reserved spare back into the free-page pool.
        db.execute("""UPDATE pages SET state='retired'
                      WHERE id IN (SELECT page FROM retirement) AND logical IS NULL""")
        db.execute('DELETE FROM retirement WHERE page IN '
                   "(SELECT id FROM pages WHERE state='retired')")
        _record_history(db, history)

    def _free_spare(self, db, booked):
        excluded = tuple(booked) or (-1,)
        marks = ','.join('?' for _ in excluded)
        row = db.execute(f'''
            SELECT id FROM pages
            WHERE state='live' AND logical IS NULL AND writes < ?
              AND id NOT IN (SELECT target FROM transient)
              AND id NOT IN (SELECT page FROM batch_wear)
              AND id NOT IN (SELECT page FROM retirement)
              AND id NOT IN (SELECT spare FROM retirement)
              AND id NOT IN ({marks})
            ORDER BY writes, id LIMIT 1
        ''', (self.endurance,) + excluded).fetchone()
        if row is None:
            raise WornOut('no writable spare page')
        return row[0]
