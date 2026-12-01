"""Database persistence layer for DeskFlow.

Supports MySQL via ``mysql-connector-python`` when MySQL environment variables
are configured, and automatically falls back to SQLite otherwise.
"""

from __future__ import annotations

import logging
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

logger = logging.getLogger("deskflow.db")

VALID_PRIORITIES = ("CRITICAL", "HIGH", "MEDIUM", "LOW")
VALID_STATUSES = ("OPEN", "IN PROGRESS", "RESOLVED")


def utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def format_utc(dt: datetime) -> str:
    """Format a datetime as a canonical ISO-8601 UTC string."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(value: str) -> datetime:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime."""
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def mysql_env_configured() -> bool:
    """Return True when required MySQL environment variables are present."""
    required = ("MYSQL_HOST", "MYSQL_USER", "MYSQL_DATABASE")
    return all(bool(os.getenv(key, "").strip()) for key in required)


class TicketDatabase:
    """Thread-safe repository supporting MySQL with automatic SQLite fallback."""

    def __init__(
        self,
        sqlite_path: str | None = None,
        force_sqlite: bool = False,
    ) -> None:
        self._lock = threading.Lock()
        self._memory_conn: sqlite3.Connection | None = None

        if not force_sqlite and mysql_env_configured():
            self.backend = "mysql"
            self._mysql_config = {
                "host": os.environ["MYSQL_HOST"].strip(),
                "port": int(os.getenv("MYSQL_PORT", "3306")),
                "user": os.environ["MYSQL_USER"].strip(),
                "password": os.getenv("MYSQL_PASSWORD", ""),
                "database": os.environ["MYSQL_DATABASE"].strip(),
            }
            self.sqlite_path = None
            logger.info(
                "Configured MySQL database backend (%s:%s/%s).",
                self._mysql_config["host"],
                self._mysql_config["port"],
                self._mysql_config["database"],
            )
        else:
            self.backend = "sqlite"
            self._mysql_config = None
            default_sqlite = os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "deskflow.db"
            )
            self.sqlite_path = (
                sqlite_path
                if sqlite_path is not None
                else os.getenv("SQLITE_DB_PATH", default_sqlite)
            )
            logger.info("Configured SQLite fallback backend (%s).", self.sqlite_path)

    @property
    def _placeholder(self) -> str:
        return "%s" if self.backend == "mysql" else "?"

    def _adapt_sql(self, query: str) -> str:
        if self.backend == "mysql":
            return query.replace("?", "%s")
        return query

    @contextmanager
    def _get_cursor(self, commit: bool = False) -> Iterator[Any]:
        if self.backend == "mysql":
            import mysql.connector

            conn = mysql.connector.connect(**self._mysql_config)
            cursor = conn.cursor(dictionary=True)
            try:
                yield cursor
                if commit:
                    conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                cursor.close()
                conn.close()
        else:
            if self.sqlite_path == ":memory:":
                with self._lock:
                    if self._memory_conn is None:
                        self._memory_conn = sqlite3.connect(
                            ":memory:", check_same_thread=False
                        )
                        self._memory_conn.row_factory = sqlite3.Row
                    conn = self._memory_conn
                    cursor = conn.cursor()
                    try:
                        yield cursor
                        if commit:
                            conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
                    finally:
                        cursor.close()
            else:
                conn = sqlite3.connect(
                    self.sqlite_path, timeout=10.0, check_same_thread=False
                )
                conn.row_factory = sqlite3.Row
                cursor = conn.cursor()
                try:
                    yield cursor
                    if commit:
                        conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                finally:
                    cursor.close()
                    conn.close()

    @staticmethod
    def _serialize_row(row: Any) -> dict[str, Any]:
        record = dict(row)
        record["id"] = int(record["id"])
        record["escalated"] = bool(record["escalated"])
        return record

    def init_db(self) -> None:
        """Create the tickets table and indexes if they do not exist."""
        if self.backend == "mysql":
            ddl = """
            CREATE TABLE IF NOT EXISTS tickets (
                id INT AUTO_INCREMENT PRIMARY KEY,
                title VARCHAR(255) NOT NULL,
                description TEXT NOT NULL,
                requester_email VARCHAR(255) NOT NULL,
                priority VARCHAR(16) NOT NULL,
                status VARCHAR(16) NOT NULL,
                sla_due_at VARCHAR(32) NOT NULL,
                escalated TINYINT(1) NOT NULL DEFAULT 0,
                last_escalated_at VARCHAR(32) NULL,
                created_at VARCHAR(32) NOT NULL,
                updated_at VARCHAR(32) NOT NULL,
                resolved_at VARCHAR(32) NULL,
                INDEX idx_tickets_status_priority (status, priority),
                INDEX idx_tickets_sla_due_at (sla_due_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
            with self._get_cursor(commit=True) as cursor:
                cursor.execute(ddl)
        else:
            with self._get_cursor(commit=True) as cursor:
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS tickets (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        title VARCHAR(255) NOT NULL,
                        description TEXT NOT NULL DEFAULT '',
                        requester_email VARCHAR(255) NOT NULL,
                        priority VARCHAR(16) NOT NULL,
                        status VARCHAR(16) NOT NULL,
                        sla_due_at VARCHAR(32) NOT NULL,
                        escalated INTEGER NOT NULL DEFAULT 0,
                        last_escalated_at VARCHAR(32) NULL,
                        created_at VARCHAR(32) NOT NULL,
                        updated_at VARCHAR(32) NOT NULL,
                        resolved_at VARCHAR(32) NULL
                    )
                    """
                )
                cursor.execute(
                    "CREATE INDEX IF NOT EXISTS idx_tickets_status_priority "
                    "ON tickets (status, priority)"
                )
                cursor.execute(
                    "CREATE INDEX IF NOT EXISTS idx_tickets_sla_due_at "
                    "ON tickets (sla_due_at)"
                )

    def create_ticket(
        self,
        title: str,
        description: str,
        requester_email: str,
        priority: str,
        sla_due_at: str,
        created_at: str | None = None,
    ) -> dict[str, Any]:
        """Insert a new OPEN ticket and return its stored representation."""
        now_iso = created_at or format_utc(utc_now())
        query = self._adapt_sql(
            """
            INSERT INTO tickets (
                title, description, requester_email, priority, status,
                sla_due_at, escalated, last_escalated_at,
                created_at, updated_at, resolved_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        params = (
            title,
            description,
            requester_email,
            priority,
            "OPEN",
            sla_due_at,
            0,
            None,
            now_iso,
            now_iso,
            None,
        )
        with self._get_cursor(commit=True) as cursor:
            cursor.execute(query, params)
            ticket_id = int(cursor.lastrowid)

        created = self.get_ticket(ticket_id)
        assert created is not None
        return created

    def get_ticket(self, ticket_id: int) -> dict[str, Any] | None:
        """Fetch a single ticket by ID, or return None if not found."""
        query = self._adapt_sql("SELECT * FROM tickets WHERE id = ?")
        with self._get_cursor() as cursor:
            cursor.execute(query, (ticket_id,))
            row = cursor.fetchone()
        return self._serialize_row(row) if row is not None else None

    def list_tickets(
        self,
        page: int = 1,
        limit: int = 10,
        status: str | None = None,
        priority: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return a paginated list of tickets and total matching count."""
        clauses: list[str] = []
        params: list[Any] = []

        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if priority is not None:
            clauses.append("priority = ?")
            params.append(priority)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        offset = (page - 1) * limit

        count_query = self._adapt_sql(
            f"SELECT COUNT(*) AS total FROM tickets {where_sql}"
        )
        data_query = self._adapt_sql(
            f"SELECT * FROM tickets {where_sql} "
            "ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?"
        )

        with self._get_cursor() as cursor:
            cursor.execute(count_query, tuple(params))
            count_row = cursor.fetchone()
            total = int(dict(count_row)["total"])

            cursor.execute(data_query, tuple(params + [limit, offset]))
            rows = cursor.fetchall()

        return [self._serialize_row(r) for r in rows], total

    def list_open_tickets(self) -> list[dict[str, Any]]:
        """Return all currently OPEN tickets for scheduler initialization."""
        query = self._adapt_sql(
            "SELECT * FROM tickets WHERE status = ? ORDER BY sla_due_at ASC, id ASC"
        )
        with self._get_cursor() as cursor:
            cursor.execute(query, ("OPEN",))
            rows = cursor.fetchall()
        return [self._serialize_row(r) for r in rows]

    def claim_next_ticket(self, ticket_id: int) -> dict[str, Any] | None:
        """Atomically transition an OPEN ticket to IN PROGRESS when popped."""
        now_iso = format_utc(utc_now())
        query = self._adapt_sql(
            "UPDATE tickets SET status = ?, updated_at = ? "
            "WHERE id = ? AND status = ?"
        )
        with self._get_cursor(commit=True) as cursor:
            cursor.execute(query, ("IN PROGRESS", now_iso, ticket_id, "OPEN"))
            if cursor.rowcount == 0:
                return None
        return self.get_ticket(ticket_id)

    def update_ticket_status(
        self, ticket_id: int, new_status: str
    ) -> dict[str, Any] | None:
        """Update a ticket's status and return the updated record, or None."""
        existing = self.get_ticket(ticket_id)
        if existing is None:
            return None

        now_iso = format_utc(utc_now())
        resolved_at = now_iso if new_status == "RESOLVED" else None
        query = self._adapt_sql(
            "UPDATE tickets SET status = ?, updated_at = ?, resolved_at = ? "
            "WHERE id = ?"
        )
        with self._get_cursor(commit=True) as cursor:
            cursor.execute(query, (new_status, now_iso, resolved_at, ticket_id))
        return self.get_ticket(ticket_id)

    def get_overdue_tickets(
        self,
        now_iso: str | None = None,
        include_escalated: bool = False,
    ) -> list[dict[str, Any]]:
        """Fetch unresolved tickets whose SLA deadline has passed."""
        cutoff = now_iso or format_utc(utc_now())
        if include_escalated:
            query = self._adapt_sql(
                "SELECT * FROM tickets WHERE status != ? AND sla_due_at < ? "
                "ORDER BY sla_due_at ASC, id ASC"
            )
            params: tuple[Any, ...] = ("RESOLVED", cutoff)
        else:
            query = self._adapt_sql(
                "SELECT * FROM tickets "
                "WHERE status != ? AND sla_due_at < ? AND escalated = 0 "
                "ORDER BY sla_due_at ASC, id ASC"
            )
            params = ("RESOLVED", cutoff)

        with self._get_cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()
        return [self._serialize_row(r) for r in rows]

    def mark_ticket_escalated(
        self, ticket_id: int, escalated_at_iso: str | None = None
    ) -> dict[str, Any] | None:
        """Mark a ticket as escalated so duplicate alerts are suppressed."""
        timestamp = escalated_at_iso or format_utc(utc_now())
        query = self._adapt_sql(
            "UPDATE tickets SET escalated = 1, last_escalated_at = ?, updated_at = ? "
            "WHERE id = ?"
        )
        with self._get_cursor(commit=True) as cursor:
            cursor.execute(query, (timestamp, timestamp, ticket_id))
            if cursor.rowcount == 0:
                return None
        return self.get_ticket(ticket_id)

    def close(self) -> None:
        """Release any held in-memory SQLite connection."""
        with self._lock:
            if self._memory_conn is not None:
                self._memory_conn.close()
                self._memory_conn = None
