"""Transactional wear accounting and remapping for a small flash image."""

import sqlite3
from contextlib import closing, contextmanager

PAGE_SIZE = 32


class WornOut(ValueError):
    pass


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
                    logical INTEGER UNIQUE, data BLOB
                );
            ''')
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

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def batch(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield Writer(db, self.endurance)

    def read(self, logical):
        with closing(self.connect()) as db:
            row = db.execute('SELECT data FROM pages WHERE logical=?', (logical,)).fetchone()
        if row is None:
            raise KeyError(logical)
        return row[0]

    def layout(self):
        with closing(self.connect()) as db:
            return tuple(db.execute('SELECT id,writes,logical FROM pages ORDER BY id'))


class Writer:
    def __init__(self, db, endurance):
        self.db = db
        self.endurance = endurance

    def write(self, logical, data):
        if type(logical) is not int or not 0 <= logical < 2**31:
            raise ValueError('invalid logical page')
        if type(data) is not bytes or len(data) != PAGE_SIZE:
            raise ValueError(f'expected {PAGE_SIZE} payload bytes')
        current = self.db.execute('SELECT id,writes,data FROM pages WHERE logical=?', (logical,)).fetchone()
        if current and current[2] == data:
            return current[0]
        if current and current[1] < self.endurance:
            chosen = current[0]
        else:
            spare = self.db.execute('''SELECT id FROM pages WHERE logical IS NULL AND writes < ?
                                       ORDER BY writes,id LIMIT 1''', (self.endurance,)).fetchone()
            if spare is None:
                raise WornOut('no writable spare page')
            chosen = spare[0]
            if current:
                self.db.execute('UPDATE pages SET logical=NULL,data=NULL WHERE id=?', (current[0],))
        self.db.execute('UPDATE pages SET logical=?,data=?,writes=writes+1 WHERE id=?', (logical, data, chosen))
        return chosen
