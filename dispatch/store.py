"""Durable dispatch persistence."""

import sqlite3
from contextlib import closing
from os import PathLike

DatabasePath = str | PathLike[str]


def initialize(db_path: DatabasePath) -> None:
    """Create the dispatch store if necessary."""
    with closing(sqlite3.connect(db_path, timeout=10)) as connection:
        with connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_requests (
                    id INTEGER PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    order_id TEXT NOT NULL
                )
                """
            )


def record_dispatch(
    db_path: DatabasePath, tenant_id: str, event_id: str, order_id: str
) -> int:
    """Persist a dispatch request and return its durable identifier."""
    if not all((tenant_id, event_id, order_id)):
        raise ValueError("tenant_id, event_id and order_id are required")

    with closing(sqlite3.connect(db_path, timeout=10, isolation_level=None)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        try:
            # Return the earliest existing dispatch ID for the same tenant and event
            cursor = connection.execute(
                """
                SELECT id FROM dispatch_requests
                WHERE tenant_id = ? AND event_id = ?
                ORDER BY id ASC
                LIMIT 1
                """,
                (tenant_id, event_id),
            )
            row = cursor.fetchone()
            if row:
                dispatch_id = int(row[0])
                connection.execute("COMMIT")
                return dispatch_id

            # Otherwise, create a new record
            cursor = connection.execute(
                """
                INSERT INTO dispatch_requests (tenant_id, event_id, order_id)
                VALUES (?, ?, ?)
                """,
                (tenant_id, event_id, order_id),
            )
            dispatch_id = int(cursor.lastrowid)
            connection.execute("COMMIT")
            return dispatch_id
        except Exception:
            connection.execute("ROLLBACK")
            raise
