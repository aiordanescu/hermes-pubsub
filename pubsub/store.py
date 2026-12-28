"""Which requests were already started, and replies not delivered yet. SQLite, so it survives a restart.

A row is written right before the first model call of a turn and is never started again. Request text is not stored; a
reply is stored only until it has been delivered.
"""

import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any, Optional

# Pub/Sub keeps a message for at most 31 days, also an acknowledged one that a seek can bring back. The adapter drops
# anything published longer ago, so an id that was forgotten here cannot run again.
KEEP_SECONDS = 32 * 86400


class RequestStore:
    """Every call opens its own connection: calls come from worker threads."""

    def __init__(self, directory: Path):
        self._path = Path(directory) / "requests.db"

    def _connect(self) -> closing:
        conn = sqlite3.connect(self._path, timeout=5, isolation_level=None)
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA secure_delete=ON")  # overwrite a delivered reply, not only unlink it
        return closing(conn)

    def open(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.close(os.open(self._path, os.O_CREAT | os.O_RDWR, 0o600))
        with self._connect() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS requests (request_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL,"
                " state TEXT NOT NULL CHECK (state IN ('running', 'unsent', 'done')), reply TEXT,"
                " updated_at INTEGER NOT NULL)")
            conn.execute("CREATE TABLE IF NOT EXISTS attempts (request_id TEXT PRIMARY KEY, count INTEGER NOT NULL,"
                         " updated_at INTEGER NOT NULL)")

    def attempt(self, request_id: str) -> int:
        """Count one more try to start a request, also across restarts. Pub/Sub's own count stays 0 unless the
        subscription has a dead-letter policy."""
        with self._connect() as conn:
            return conn.execute(
                "INSERT INTO attempts VALUES (?, 1, ?) ON CONFLICT (request_id) DO UPDATE"
                " SET count = count + 1, updated_at = excluded.updated_at RETURNING count",
                (request_id, int(time.time()))).fetchone()[0]

    def known(self, request_id: str) -> bool:
        """Whether the request was claimed before."""
        with self._connect() as conn:
            return conn.execute("SELECT 1 FROM requests WHERE request_id = ?", (request_id,)).fetchone() is not None

    def claim(self, request_id: str, conversation_id: str) -> bool:
        """Durably take a request. False when it was taken before, by this process or an earlier one."""
        now = int(time.time())
        with self._connect() as conn:
            conn.execute("DELETE FROM requests WHERE state = 'done' AND updated_at < ?", (now - KEEP_SECONDS,))
            conn.execute("DELETE FROM attempts WHERE request_id = ? OR updated_at < ?", (request_id, now - KEEP_SECONDS))
            return conn.execute("INSERT OR IGNORE INTO requests VALUES (?, ?, 'running', NULL, ?)",
                                (request_id, conversation_id, now)).rowcount == 1

    def finish(self, request_id: str, reply: Optional[dict[str, Any]]) -> None:
        """Record the outcome of a running request; the first one stands. ``reply`` waits here until
        :meth:`sent`. None: there is nothing to send."""
        with self._connect() as conn:
            conn.execute("UPDATE requests SET state = ?, reply = ?, updated_at = ?"
                         " WHERE request_id = ? AND state = 'running'",
                         ("unsent" if reply else "done", json.dumps(reply) if reply else None,
                          int(time.time()), request_id))

    def sent(self, request_id: str) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE requests SET state = 'done', reply = NULL, updated_at = ? WHERE request_id = ?",
                         (int(time.time()), request_id))

    def unsent(self) -> list[str]:
        """Ids of finished requests whose reply was not delivered, oldest first."""
        with self._connect() as conn:
            return [row[0] for row in conn.execute(
                "SELECT request_id FROM requests WHERE state = 'unsent' ORDER BY updated_at, rowid")]

    def reply(self, request_id: str) -> Optional[dict[str, Any]]:
        """The reply that still waits for delivery, if any."""
        with self._connect() as conn:
            row = conn.execute("SELECT reply FROM requests WHERE request_id = ? AND state = 'unsent'",
                               (request_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def running(self) -> list[tuple[str, str]]:
        """``(request_id, conversation_id)`` of started requests without an outcome."""
        with self._connect() as conn:
            return conn.execute("SELECT request_id, conversation_id FROM requests WHERE state = 'running'").fetchall()
