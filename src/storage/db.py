import sqlite3

from .object import ObjectStore, check_range


def _range_query(start, end):
    """ build a SQLite query and parameters for get_range semantics.
    SQLite's substr() works on BLOBs, is 1-based, accepts a negative start
    for suffixes, and clamps to the bounds of the data. It returns NULL for an
    empty BLOB, hence the coalesce. """
    start, end = check_range(start, end)
    if start < 0:
        return "SELECT coalesce(substr(data, ?), x'') FROM objects WHERE key = ?", (start,)
    if end is None:
        return "SELECT coalesce(substr(data, ?), x'') FROM objects WHERE key = ?", (start + 1,)
    return "SELECT coalesce(substr(data, ?, ?), x'') FROM objects WHERE key = ?", (start + 1, max(end - start, 0))


class SqliteStore(ObjectStore):
    def __init__(self, db_path):
        self.db_path = db_path

    def open(self):
        self.conn = sqlite3.connect(self.db_path)

    def close(self):
        self.conn.close()

    def __enter__(self):
        self.open()
        self.conn.execute('CREATE TABLE IF NOT EXISTS objects (key TEXT PRIMARY KEY, data BLOB)')
        return self
    
    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def put(self, key, data):
        self.conn.execute('INSERT OR REPLACE INTO objects (key, data) VALUES (?, ?)', (key, data))
        self.conn.commit()

    def get(self, key):
        cursor = self.conn.execute('SELECT data FROM objects WHERE key = ?', (key,))
        row = cursor.fetchone()
        if row is None:
            raise KeyError(key)
        return row[0]
    
    def exists(self, key):
        cursor = self.conn.execute('SELECT 1 FROM objects WHERE key = ?', (key,))
        return cursor.fetchone() is not None
    
    def delete(self, key):
        cursor = self.conn.execute('DELETE FROM objects WHERE key = ?', (key,))
        self.conn.commit()
        if cursor.rowcount == 0:
            raise KeyError(key)

    def keys(self, **kwargs):
        # SqliteStore ignores kwargs - returns all keys
        cursor = self.conn.execute('SELECT key FROM objects')
        return [row[0] for row in cursor.fetchall()]

    def get_range(self, key, start, end=None):
        query, params = _range_query(start, end)
        row = self.conn.execute(query, params + (key,)).fetchone()
        if row is None:
            raise KeyError(key)
        return row[0]

    def size(self, key):
        row = self.conn.execute('SELECT length(data) FROM objects WHERE key = ?', (key,)).fetchone()
        if row is None:
            raise KeyError(key)
        return row[0]
