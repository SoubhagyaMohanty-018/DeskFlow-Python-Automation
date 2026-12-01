"""DeskFlow – Automated SLA Ticket Triage & Escalation Engine.

Flask REST API backed by MySQL (with automatic SQLite fallback), a thread-safe
``heapq`` Min-Heap priority scheduler, and automated SLA breach alerting.
"""

from __future__ import annotations

import heapq
import logging
import math
import os
import re
import threading
from datetime import timedelta
from typing import Any

from flask import Flask, jsonify, request
from werkzeug.exceptions import HTTPException

from alerts import (
    SLAEscalationMonitor,
    SMTPConfig,
    check_and_escalate_overdue_tickets,
    configure_logging,
)
from db import (
    VALID_PRIORITIES,
    VALID_STATUSES,
    TicketDatabase,
    format_utc,
    parse_utc,
    utc_now,
)

logger = logging.getLogger("deskflow.app")

PRIORITY_WEIGHTS: dict[str, int] = {
    "CRITICAL": 1,
    "HIGH": 2,
    "MEDIUM": 3,
    "LOW": 4,
}

DEFAULT_SLA_MINUTES: dict[str, int] = {
    "CRITICAL": 15,
    "HIGH": 60,
    "MEDIUM": 240,
    "LOW": 1440,
}

EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class APIError(Exception):
    """Structured application error serialized to JSON by Flask error handlers."""

    def __init__(
        self,
        status_code: int,
        message: str,
        error_type: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.error_type = error_type or {
            400: "Bad Request",
            404: "Not Found",
            500: "Internal Server Error",
        }.get(status_code, "Error")


class TicketPriorityQueue:
    """Thread-safe Min-Heap scheduler ordering OPEN tickets by SLA priority.

    Heap entries are tuples of:
        ``(priority_rank, sla_due_epoch, created_epoch, ticket_id, version)``
    Ensuring CRITICAL (1) and HIGH (2) always pop before MEDIUM (3) and LOW (4),
    with earliest SLA deadline and FIFO creation order breaking ties.
    """

    def __init__(self) -> None:
        self._heap: list[tuple[int, float, float, int, int]] = []
        self._versions: dict[int, int] = {}
        self._active_ids: set[int] = set()
        self._lock = threading.Lock()

    def load_tickets(self, tickets: list[dict[str, Any]]) -> None:
        """Hydrate the heap from persisted OPEN tickets on startup."""
        with self._lock:
            self._heap.clear()
            self._versions.clear()
            self._active_ids.clear()
            for ticket in tickets:
                self._push_unlocked(ticket)

    def push(self, ticket: dict[str, Any]) -> None:
        """Insert or re-enqueue an OPEN ticket into the Min-Heap."""
        with self._lock:
            self._push_unlocked(ticket)

    def _push_unlocked(self, ticket: dict[str, Any]) -> None:
        ticket_id = int(ticket["id"])
        version = self._versions.get(ticket_id, 0) + 1
        self._versions[ticket_id] = version
        self._active_ids.add(ticket_id)

        priority_rank = PRIORITY_WEIGHTS[ticket["priority"]]
        sla_due_ts = parse_utc(ticket["sla_due_at"]).timestamp()
        created_ts = parse_utc(ticket["created_at"]).timestamp()

        heapq.heappush(
            self._heap,
            (priority_rank, sla_due_ts, created_ts, ticket_id, version),
        )

    def invalidate(self, ticket_id: int) -> None:
        """Lazily remove a ticket from active scheduling when no longer OPEN."""
        with self._lock:
            self._versions[ticket_id] = self._versions.get(ticket_id, 0) + 1
            self._active_ids.discard(ticket_id)

    def pop_next(self, db: TicketDatabase) -> dict[str, Any] | None:
        """Pop the highest-priority OPEN ticket and claim it as IN PROGRESS."""
        with self._lock:
            while self._heap:
                _, _, _, ticket_id, version = heapq.heappop(self._heap)
                if version != self._versions.get(ticket_id):
                    continue
                self._active_ids.discard(ticket_id)
                claimed = db.claim_next_ticket(ticket_id)
                if claimed is not None:
                    return claimed
        return None

    def pending_count(self) -> int:
        """Return the number of currently queued OPEN tickets."""
        with self._lock:
            return len(self._active_ids)


def _error_response(status_code: int, error_type: str, message: str):
    return (
        jsonify(
            {
                "error": {
                    "code": status_code,
                    "type": error_type,
                    "message": message,
                }
            }
        ),
        status_code,
    )


def _parse_json_object() -> dict[str, Any]:
    if not request.data:
        raise APIError(400, "Request body must not be empty.")
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        raise APIError(400, "Request body must be a valid JSON object.")
    return payload


def _parse_positive_int_query(
    name: str, default: int, minimum: int = 1, maximum: int | None = None
) -> int:
    raw = request.args.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise APIError(400, f"Query parameter '{name}' must be an integer.") from exc

    if value < minimum:
        raise APIError(
            400, f"Query parameter '{name}' must be greater than or equal to {minimum}."
        )
    if maximum is not None and value > maximum:
        raise APIError(
            400, f"Query parameter '{name}' must be less than or equal to {maximum}."
        )
    return value


def _validate_create_payload(payload: dict[str, Any]) -> dict[str, Any]:
    title = payload.get("title")
    if not isinstance(title, str) or not title.strip():
        raise APIError(400, "Field 'title' is required and must be a non-empty string.")
    title = title.strip()
    if len(title) > 255:
        raise APIError(400, "Field 'title' must not exceed 255 characters.")

    description = payload.get("description", "")
    if description is None:
        description = ""
    if not isinstance(description, str):
        raise APIError(400, "Field 'description' must be a string.")

    requester_email = payload.get("requester_email")
    if not isinstance(requester_email, str) or not EMAIL_PATTERN.match(
        requester_email.strip()
    ):
        raise APIError(
            400, "Field 'requester_email' is required and must be a valid email address."
        )
    requester_email = requester_email.strip()
    if len(requester_email) > 255:
        raise APIError(400, "Field 'requester_email' must not exceed 255 characters.")

    raw_priority = payload.get("priority", "MEDIUM")
    if not isinstance(raw_priority, str):
        raise APIError(400, "Field 'priority' must be a string.")
    priority = raw_priority.strip().upper()
    if priority not in VALID_PRIORITIES:
        raise APIError(
            400,
            f"Field 'priority' must be one of: {', '.join(VALID_PRIORITIES)}.",
        )

    has_sla_due = "sla_due_at" in payload and payload["sla_due_at"] is not None
    has_sla_minutes = "sla_minutes" in payload and payload["sla_minutes"] is not None
    if has_sla_due and has_sla_minutes:
        raise APIError(
            400, "Provide either 'sla_due_at' or 'sla_minutes', not both."
        )

    now = utc_now()
    if has_sla_due:
        raw_due = payload["sla_due_at"]
        if not isinstance(raw_due, str) or not raw_due.strip():
            raise APIError(
                400, "Field 'sla_due_at' must be a valid ISO-8601 timestamp string."
            )
        try:
            due_dt = parse_utc(raw_due)
        except ValueError as exc:
            raise APIError(
                400, "Field 'sla_due_at' must be a valid ISO-8601 timestamp string."
            ) from exc
    elif has_sla_minutes:
        raw_minutes = payload["sla_minutes"]
        if isinstance(raw_minutes, bool) or not isinstance(raw_minutes, (int, float)):
            raise APIError(400, "Field 'sla_minutes' must be a positive number.")
        if math.isnan(raw_minutes) or math.isinf(raw_minutes) or raw_minutes <= 0:
            raise APIError(400, "Field 'sla_minutes' must be greater than 0.")
        due_dt = now + timedelta(minutes=float(raw_minutes))
    else:
        due_dt = now + timedelta(minutes=DEFAULT_SLA_MINUTES[priority])

    return {
        "title": title,
        "description": description.strip(),
        "requester_email": requester_email,
        "priority": priority,
        "sla_due_at": format_utc(due_dt),
        "created_at": format_utc(now),
    }


def create_app(config: dict[str, Any] | None = None) -> Flask:
    """Application factory creating and wiring the DeskFlow Flask service."""
    configure_logging()
    flask_app = Flask(__name__)

    if config:
        flask_app.config.update(config)

    sqlite_path = flask_app.config.get("SQLITE_DB_PATH")
    force_sqlite = bool(flask_app.config.get("FORCE_SQLITE", False))
    db = TicketDatabase(sqlite_path=sqlite_path, force_sqlite=force_sqlite)
    db.init_db()

    scheduler = TicketPriorityQueue()
    scheduler.load_tickets(db.list_open_tickets())

    smtp_config: SMTPConfig | None = flask_app.config.get("SMTP_CONFIG")
    monitor_interval = float(
        flask_app.config.get(
            "SLA_CHECK_INTERVAL_SECONDS",
            os.getenv("SLA_CHECK_INTERVAL_SECONDS", "60"),
        )
    )
    monitor = SLAEscalationMonitor(
        db=db,
        interval_seconds=monitor_interval,
        smtp_config=smtp_config,
    )

    flask_app.extensions["deskflow"] = {
        "db": db,
        "scheduler": scheduler,
        "monitor": monitor,
    }

    enable_monitor = flask_app.config.get(
        "ENABLE_SLA_MONITOR",
        os.getenv("ENABLE_SLA_MONITOR", "false").strip().lower()
        in {"1", "true", "yes", "on"},
    )
    if enable_monitor and not flask_app.config.get("TESTING", False):
        monitor.start()

    @flask_app.get("/health")
    def health_check():
        return (
            jsonify(
                {
                    "status": "ok",
                    "database_backend": db.backend,
                    "queued_open_tickets": scheduler.pending_count(),
                }
            ),
            200,
        )

    @flask_app.post("/tickets")
    def create_ticket():
        payload = _parse_json_object()
        validated = _validate_create_payload(payload)
        ticket = db.create_ticket(**validated)
        scheduler.push(ticket)
        logger.info(
            "Created ticket #%s (priority=%s, sla_due_at=%s).",
            ticket["id"],
            ticket["priority"],
            ticket["sla_due_at"],
        )
        return jsonify(ticket), 201

    @flask_app.get("/tickets")
    def list_tickets():
        page = _parse_positive_int_query("page", default=1, minimum=1)
        limit = _parse_positive_int_query("limit", default=10, minimum=1, maximum=100)

        status_filter: str | None = None
        if "status" in request.args and request.args["status"].strip():
            status_filter = request.args["status"].strip().upper()
            if status_filter not in VALID_STATUSES:
                raise APIError(
                    400,
                    f"Query parameter 'status' must be one of: {', '.join(VALID_STATUSES)}.",
                )

        priority_filter: str | None = None
        if "priority" in request.args and request.args["priority"].strip():
            priority_filter = request.args["priority"].strip().upper()
            if priority_filter not in VALID_PRIORITIES:
                raise APIError(
                    400,
                    f"Query parameter 'priority' must be one of: {', '.join(VALID_PRIORITIES)}.",
                )

        tickets, total_items = db.list_tickets(
            page=page,
            limit=limit,
            status=status_filter,
            priority=priority_filter,
        )
        total_pages = math.ceil(total_items / limit) if total_items > 0 else 0

        return (
            jsonify(
                {
                    "data": tickets,
                    "pagination": {
                        "page": page,
                        "limit": limit,
                        "total_items": total_items,
                        "total_pages": total_pages,
                        "has_next": page < total_pages,
                        "has_prev": page > 1 and total_pages > 0,
                    },
                }
            ),
            200,
        )

    @flask_app.get("/tickets/next")
    def get_next_ticket():
        ticket = scheduler.pop_next(db)
        if ticket is None:
            raise APIError(404, "No OPEN tickets available in the triage queue.")
        logger.info(
            "Dispatched ticket #%s (priority=%s) to IN PROGRESS.",
            ticket["id"],
            ticket["priority"],
        )
        return jsonify(ticket), 200

    @flask_app.patch("/tickets/<int:ticket_id>/status")
    def update_ticket_status(ticket_id: int):
        payload = _parse_json_object()
        raw_status = payload.get("status")
        if not isinstance(raw_status, str) or not raw_status.strip():
            raise APIError(
                400,
                f"Field 'status' is required and must be one of: {', '.join(VALID_STATUSES)}.",
            )

        new_status = raw_status.strip().upper()
        if new_status not in VALID_STATUSES:
            raise APIError(
                400,
                f"Field 'status' must be one of: {', '.join(VALID_STATUSES)}.",
            )

        updated = db.update_ticket_status(ticket_id, new_status)
        if updated is None:
            raise APIError(404, f"Ticket #{ticket_id} was not found.")

        if new_status == "OPEN":
            scheduler.push(updated)
        else:
            scheduler.invalidate(ticket_id)

        logger.info("Updated ticket #%s status to %s.", ticket_id, new_status)
        return jsonify(updated), 200

    @flask_app.post("/alerts/check")
    def trigger_sla_check():
        cfg = flask_app.config.get("SMTP_CONFIG") or SMTPConfig.from_env()
        escalations = check_and_escalate_overdue_tickets(db, smtp_config=cfg)
        return (
            jsonify(
                {
                    "checked_at": format_utc(utc_now()),
                    "escalated_count": len(escalations),
                    "escalated_tickets": escalations,
                }
            ),
            200,
        )

    @flask_app.errorhandler(APIError)
    def handle_api_error(exc: APIError):
        return _error_response(exc.status_code, exc.error_type, exc.message)

    @flask_app.errorhandler(400)
    def handle_bad_request(exc: HTTPException):
        return _error_response(
            400, "Bad Request", exc.description or "Invalid request payload."
        )

    @flask_app.errorhandler(404)
    def handle_not_found(exc: HTTPException):
        return _error_response(
            404, "Not Found", exc.description or "The requested resource was not found."
        )

    @flask_app.errorhandler(405)
    def handle_method_not_allowed(exc: HTTPException):
        return _error_response(
            405,
            "Method Not Allowed",
            exc.description or "HTTP method is not allowed for this endpoint.",
        )

    @flask_app.errorhandler(500)
    def handle_internal_error(exc: Exception):
        logger.exception("Unhandled internal server error: %s", exc)
        return _error_response(
            500,
            "Internal Server Error",
            "An unexpected internal server error occurred.",
        )

    @flask_app.errorhandler(Exception)
    def handle_unexpected_exception(exc: Exception):
        if isinstance(exc, HTTPException):
            code = exc.code or 500
            return _error_response(code, exc.name, exc.description or str(exc))
        logger.exception("Unhandled exception: %s", exc)
        return _error_response(
            500,
            "Internal Server Error",
            "An unexpected internal server error occurred.",
        )

    return flask_app


app = create_app()


if __name__ == "__main__":
    host = os.getenv("FLASK_HOST", "127.0.0.1")
    port = int(os.getenv("FLASK_PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    if not debug or os.getenv("WERKZEUG_RUN_MAIN") == "true":
        app.extensions["deskflow"]["monitor"].start()
    try:
        app.run(host=host, port=port, debug=debug)
    finally:
        app.extensions["deskflow"]["monitor"].stop()
