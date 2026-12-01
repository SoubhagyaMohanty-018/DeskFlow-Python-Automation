"""Comprehensive pytest suite for DeskFlow SLA Ticket Triage & Escalation Engine."""

from __future__ import annotations

import logging
import os
import smtplib
import sys
from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from alerts import (
    SMTPConfig,
    check_and_escalate_overdue_tickets,
)
from app import create_app
from db import TicketDatabase, format_utc, utc_now


@pytest.fixture()
def app_instance(tmp_path):
    """Create an isolated Flask app backed by a temporary SQLite database."""
    db_file = tmp_path / "test_deskflow.db"
    application = create_app(
        {
            "TESTING": True,
            "FORCE_SQLITE": True,
            "SQLITE_DB_PATH": str(db_file),
            "ENABLE_SLA_MONITOR": False,
        }
    )
    yield application
    application.extensions["deskflow"]["db"].close()


@pytest.fixture()
def client(app_instance):
    """Flask test client for HTTP endpoint tests."""
    return app_instance.test_client()


def _create_ticket(client, **overrides):
    payload = {
        "title": "Database connection timeout",
        "description": "Checkout service cannot connect to primary DB.",
        "requester_email": "ops@example.com",
        "priority": "MEDIUM",
    }
    payload.update(overrides)
    return client.post("/tickets", json=payload)


# ---------------------------------------------------------------------------
# Database Backend & Fallback Tests
# ---------------------------------------------------------------------------


def test_sqlite_automatic_fallback_when_mysql_env_missing(monkeypatch, tmp_path):
    for key in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_DATABASE", "MYSQL_PASSWORD"):
        monkeypatch.delenv(key, raising=False)

    db_path = tmp_path / "fallback.db"
    db = TicketDatabase(sqlite_path=str(db_path))
    assert db.backend == "sqlite"
    db.init_db()
    ticket = db.create_ticket(
        title="Fallback test",
        description="Testing SQLite fallback",
        requester_email="dev@example.com",
        priority="LOW",
        sla_due_at=format_utc(utc_now() + timedelta(hours=1)),
    )
    assert ticket["id"] == 1
    assert ticket["status"] == "OPEN"


def test_mysql_backend_selected_when_env_vars_set(monkeypatch):
    monkeypatch.setenv("MYSQL_HOST", "127.0.0.1")
    monkeypatch.setenv("MYSQL_PORT", "3306")
    monkeypatch.setenv("MYSQL_USER", "deskflow")
    monkeypatch.setenv("MYSQL_PASSWORD", "secret")
    monkeypatch.setenv("MYSQL_DATABASE", "deskflow_db")

    mock_cursor = MagicMock()
    mock_cursor.lastrowid = 42
    mock_cursor.fetchone.return_value = {
        "id": 42,
        "title": "MySQL ticket",
        "description": "Created via MySQL driver",
        "requester_email": "dba@example.com",
        "priority": "HIGH",
        "status": "OPEN",
        "sla_due_at": "2026-12-01T15:00:00Z",
        "escalated": 0,
        "last_escalated_at": None,
        "created_at": "2026-12-01T14:00:00Z",
        "updated_at": "2026-12-01T14:00:00Z",
        "resolved_at": None,
    }
    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    with patch("mysql.connector.connect", return_value=mock_conn) as mock_connect:
        db = TicketDatabase()
        assert db.backend == "mysql"
        db.init_db()
        created = db.create_ticket(
            title="MySQL ticket",
            description="Created via MySQL driver",
            requester_email="dba@example.com",
            priority="HIGH",
            sla_due_at="2026-12-01T15:00:00Z",
        )

    assert mock_connect.called
    assert created["id"] == 42
    assert created["escalated"] is False
    # Verify %s placeholders were used in MySQL queries
    executed_queries = [call.args[0] for call in mock_cursor.execute.call_args_list]
    assert any("%s" in q for q in executed_queries)


# ---------------------------------------------------------------------------
# Ticket Creation & Validation Tests
# ---------------------------------------------------------------------------


def test_create_ticket_success(client):
    resp = _create_ticket(
        client,
        title="Payment gateway 502",
        priority="critical",
        sla_minutes=10,
    )
    assert resp.status_code == 201
    data = resp.get_json()
    assert data["id"] == 1
    assert data["title"] == "Payment gateway 502"
    assert data["priority"] == "CRITICAL"
    assert data["status"] == "OPEN"
    assert data["escalated"] is False
    assert data["resolved_at"] is None


@pytest.mark.parametrize(
    "bad_payload",
    [
        {},
        {"title": "   ", "requester_email": "a@b.com"},
        {"title": "Missing email"},
        {"title": "Bad email", "requester_email": "not-an-email"},
        {"title": "Bad priority", "requester_email": "a@b.com", "priority": "URGENT"},
        {"title": "Bad SLA", "requester_email": "a@b.com", "sla_minutes": -5},
        {"title": "Bool SLA", "requester_email": "a@b.com", "sla_minutes": True},
        {
            "title": "Both SLAs",
            "requester_email": "a@b.com",
            "sla_minutes": 10,
            "sla_due_at": "2026-12-01T15:00:00Z",
        },
        {
            "title": "Invalid timestamp",
            "requester_email": "a@b.com",
            "sla_due_at": "not-a-timestamp",
        },
    ],
)
def test_create_ticket_validation_errors(client, bad_payload):
    resp = client.post("/tickets", json=bad_payload)
    assert resp.status_code == 400
    body = resp.get_json()
    assert body["error"]["code"] == 400
    assert body["error"]["type"] == "Bad Request"
    assert isinstance(body["error"]["message"], str) and body["error"]["message"]


def test_create_ticket_rejects_malformed_json(client):
    resp = client.post(
        "/tickets",
        data="{not-json",
        content_type="application/json",
    )
    assert resp.status_code == 400
    assert resp.get_json()["error"]["code"] == 400


# ---------------------------------------------------------------------------
# Priority Min-Heap (heapq) Scheduling Engine Tests
# ---------------------------------------------------------------------------


def test_heap_pops_critical_and_high_before_medium_and_low(client):
    now = utc_now()
    # Give LOW and MEDIUM much earlier SLA deadlines than CRITICAL/HIGH to prove
    # priority tier always takes precedence over SLA timestamp across tiers.
    _create_ticket(
        client,
        title="Low ticket (very old SLA)",
        priority="LOW",
        sla_due_at=format_utc(now - timedelta(hours=10)),
    )
    _create_ticket(
        client,
        title="Medium ticket (overdue SLA)",
        priority="MEDIUM",
        sla_due_at=format_utc(now - timedelta(hours=5)),
    )
    _create_ticket(
        client,
        title="High ticket",
        priority="HIGH",
        sla_due_at=format_utc(now + timedelta(minutes=30)),
    )
    _create_ticket(
        client,
        title="Critical ticket",
        priority="CRITICAL",
        sla_due_at=format_utc(now + timedelta(minutes=60)),
    )

    popped_priorities = []
    for _ in range(4):
        resp = client.get("/tickets/next")
        assert resp.status_code == 200
        ticket = resp.get_json()
        assert ticket["status"] == "IN PROGRESS"
        popped_priorities.append(ticket["priority"])

    assert popped_priorities == ["CRITICAL", "HIGH", "MEDIUM", "LOW"]

    # Queue is now empty -> 404 structured JSON
    empty_resp = client.get("/tickets/next")
    assert empty_resp.status_code == 404
    assert empty_resp.get_json()["error"]["code"] == 404


def test_heap_tie_breaks_same_priority_by_earliest_sla_due_at(client):
    now = utc_now()
    _create_ticket(
        client,
        title="High later SLA",
        priority="HIGH",
        sla_due_at=format_utc(now + timedelta(minutes=90)),
    )
    _create_ticket(
        client,
        title="High earliest SLA",
        priority="HIGH",
        sla_due_at=format_utc(now + timedelta(minutes=10)),
    )
    _create_ticket(
        client,
        title="High middle SLA",
        priority="HIGH",
        sla_due_at=format_utc(now + timedelta(minutes=45)),
    )

    titles = [client.get("/tickets/next").get_json()["title"] for _ in range(3)]
    assert titles == ["High earliest SLA", "High middle SLA", "High later SLA"]


def test_heap_rehydrates_open_tickets_on_app_restart(tmp_path):
    db_file = tmp_path / "restart.db"
    app1 = create_app(
        {
            "TESTING": True,
            "FORCE_SQLITE": True,
            "SQLITE_DB_PATH": str(db_file),
        }
    )
    client1 = app1.test_client()
    _create_ticket(client1, title="Low persisted", priority="LOW")
    _create_ticket(client1, title="Critical persisted", priority="CRITICAL")
    app1.extensions["deskflow"]["db"].close()

    # Simulate process restart with a brand new Flask app + fresh heap
    app2 = create_app(
        {
            "TESTING": True,
            "FORCE_SQLITE": True,
            "SQLITE_DB_PATH": str(db_file),
        }
    )
    client2 = app2.test_client()
    first = client2.get("/tickets/next").get_json()
    second = client2.get("/tickets/next").get_json()
    assert first["priority"] == "CRITICAL"
    assert second["priority"] == "LOW"
    app2.extensions["deskflow"]["db"].close()


# ---------------------------------------------------------------------------
# Status Transitions & Lazy Heap Invalidation Tests
# ---------------------------------------------------------------------------


def test_status_lifecycle_and_lazy_heap_invalidation(client):
    t1 = _create_ticket(client, title="Critical outage", priority="CRITICAL").get_json()
    t2 = _create_ticket(client, title="High issue", priority="HIGH").get_json()

    # Resolve t1 directly before /tickets/next is called
    res = client.patch(f"/tickets/{t1['id']}/status", json={"status": "RESOLVED"})
    assert res.status_code == 200
    resolved_body = res.get_json()
    assert resolved_body["status"] == "RESOLVED"
    assert resolved_body["resolved_at"] is not None

    # /tickets/next must skip resolved t1 and pop t2 instead
    next_ticket = client.get("/tickets/next").get_json()
    assert next_ticket["id"] == t2["id"]
    assert next_ticket["status"] == "IN PROGRESS"

    # Reopening t1 puts it back into the Min-Heap
    reopened = client.patch(f"/tickets/{t1['id']}/status", json={"status": "OPEN"})
    assert reopened.status_code == 200
    assert reopened.get_json()["status"] == "OPEN"
    assert reopened.get_json()["resolved_at"] is None

    popped_again = client.get("/tickets/next").get_json()
    assert popped_again["id"] == t1["id"]
    assert popped_again["status"] == "IN PROGRESS"


def test_update_status_errors(client):
    t = _create_ticket(client).get_json()

    invalid_status = client.patch(
        f"/tickets/{t['id']}/status", json={"status": "ARCHIVED"}
    )
    assert invalid_status.status_code == 400
    assert invalid_status.get_json()["error"]["code"] == 400

    missing_ticket = client.patch("/tickets/99999/status", json={"status": "RESOLVED"})
    assert missing_ticket.status_code == 404
    assert missing_ticket.get_json()["error"]["code"] == 404


# ---------------------------------------------------------------------------
# Server-Side Pagination & Filtering Tests
# ---------------------------------------------------------------------------


def test_server_side_pagination_and_filters(client):
    for i in range(15):
        priority = "CRITICAL" if i < 3 else "LOW"
        resp = _create_ticket(client, title=f"Ticket {i + 1}", priority=priority)
        assert resp.status_code == 201

    page1 = client.get("/tickets?page=1&limit=6").get_json()
    assert len(page1["data"]) == 6
    assert page1["pagination"] == {
        "page": 1,
        "limit": 6,
        "total_items": 15,
        "total_pages": 3,
        "has_next": True,
        "has_prev": False,
    }

    page3 = client.get("/tickets?page=3&limit=6").get_json()
    assert len(page3["data"]) == 3
    assert page3["pagination"]["has_next"] is False
    assert page3["pagination"]["has_prev"] is True

    filtered = client.get("/tickets?priority=CRITICAL&status=OPEN").get_json()
    assert filtered["pagination"]["total_items"] == 3
    assert all(item["priority"] == "CRITICAL" for item in filtered["data"])


@pytest.mark.parametrize(
    "query",
    [
        "?page=0",
        "?page=abc",
        "?limit=0",
        "?limit=101",
        "?status=CLOSED",
        "?priority=SUPER_HIGH",
    ],
)
def test_list_tickets_invalid_query_params(client, query):
    resp = client.get(f"/tickets{query}")
    assert resp.status_code == 400
    assert resp.get_json()["error"]["code"] == 400


# ---------------------------------------------------------------------------
# Structured JSON Error Handlers (404 & 500)
# ---------------------------------------------------------------------------


def test_structured_404_and_500_error_handlers(app_instance, client):
    not_found = client.get("/nonexistent-endpoint")
    assert not_found.status_code == 404
    assert not_found.get_json()["error"]["code"] == 404

    app_instance.config["PROPAGATE_EXCEPTIONS"] = False
    with patch.object(
        app_instance.extensions["deskflow"]["db"],
        "list_tickets",
        side_effect=RuntimeError("Simulated DB crash"),
    ):
        server_err = client.get("/tickets")

    assert server_err.status_code == 500
    body = server_err.get_json()
    assert body["error"]["code"] == 500
    assert body["error"]["type"] == "Internal Server Error"
    assert "Simulated DB crash" not in body["error"]["message"]


# ---------------------------------------------------------------------------
# Automated Logging & SMTP SLA Alert Tests
# ---------------------------------------------------------------------------


def test_overdue_sla_triggers_log_and_smtp_alert_once(app_instance, client, caplog):
    now = utc_now()
    # 1. Overdue OPEN ticket -> should escalate
    overdue_open = _create_ticket(
        client,
        title="Overdue outage",
        priority="CRITICAL",
        sla_due_at=format_utc(now - timedelta(minutes=25)),
    ).get_json()

    # 2. Overdue RESOLVED ticket -> must NOT escalate
    overdue_resolved = _create_ticket(
        client,
        title="Already resolved",
        priority="HIGH",
        sla_due_at=format_utc(now - timedelta(minutes=40)),
    ).get_json()
    client.patch(f"/tickets/{overdue_resolved['id']}/status", json={"status": "RESOLVED"})

    # 3. Future SLA ticket -> must NOT escalate
    _create_ticket(
        client,
        title="Within SLA",
        priority="MEDIUM",
        sla_due_at=format_utc(now + timedelta(hours=2)),
    )

    smtp_cfg = SMTPConfig(
        host="smtp.example.com",
        port=587,
        username="bot@example.com",
        password="app-password",
        use_tls=True,
        sender="alerts@deskflow.local",
        recipients=("oncall@example.com", "manager@example.com"),
    )
    db = app_instance.extensions["deskflow"]["db"]

    mock_smtp_server = MagicMock()
    mock_smtp_ctx = MagicMock()
    mock_smtp_ctx.__enter__.return_value = mock_smtp_server
    mock_smtp_ctx.__exit__.return_value = False

    with caplog.at_level(logging.WARNING, logger="deskflow.alerts"):
        with patch("alerts.smtplib.SMTP", return_value=mock_smtp_ctx) as smtp_cls:
            results = check_and_escalate_overdue_tickets(
                db=db, smtp_config=smtp_cfg, now=now
            )

    assert len(results) == 1
    assert results[0]["ticket"]["id"] == overdue_open["id"]
    assert results[0]["ticket"]["escalated"] is True
    assert results[0]["email_sent"] is True
    assert results[0]["overdue_minutes"] == pytest.approx(25.0, abs=0.5)

    # Verify logging alert
    assert any("SLA BREACH DETECTED" in rec.message for rec in caplog.records)
    assert any(f"ticket_id={overdue_open['id']}" in rec.message for rec in caplog.records)

    # Verify SMTP interaction
    smtp_cls.assert_called_once_with("smtp.example.com", 587, timeout=10)
    mock_smtp_server.starttls.assert_called_once()
    mock_smtp_server.login.assert_called_once_with("bot@example.com", "app-password")
    mock_smtp_server.send_message.assert_called_once()
    sent_email = mock_smtp_server.send_message.call_args.args[0]
    assert f"#{overdue_open['id']}" in sent_email["Subject"]
    assert "oncall@example.com" in sent_email["To"]

    # Second run must suppress duplicate alert for already-escalated ticket
    with patch("alerts.smtplib.SMTP", return_value=mock_smtp_ctx) as smtp_cls_2:
        second_results = check_and_escalate_overdue_tickets(
            db=db, smtp_config=smtp_cfg, now=now
        )
    assert second_results == []
    smtp_cls_2.assert_not_called()


def test_smtp_failure_is_logged_gracefully_and_endpoint_works(client, caplog):
    now = utc_now()
    _create_ticket(
        client,
        title="SMTP outage test",
        priority="HIGH",
        sla_due_at=format_utc(now - timedelta(minutes=10)),
    )

    client.application.config["SMTP_CONFIG"] = SMTPConfig(
        host="smtp.invalid",
        port=587,
        use_tls=False,
        sender="alerts@deskflow.local",
        recipients=("oncall@example.com",),
    )

    with caplog.at_level(logging.ERROR, logger="deskflow.alerts"):
        with patch("alerts.smtplib.SMTP", side_effect=smtplib.SMTPConnectError(421, "Down")):
            resp = client.post("/alerts/check")

    assert resp.status_code == 200
    data = resp.get_json()
    assert data["escalated_count"] == 1
    assert data["escalated_tickets"][0]["email_sent"] is False
    assert any("Failed to send SLA escalation email" in r.message for r in caplog.records)
