# DeskFlow – Automated SLA Ticket Triage & Escalation Engine

DeskFlow is a lightweight, production-structured support ticket triage and SLA escalation service built with **Python**, **Flask**, **MySQL** (with automatic **SQLite** fallback), Python's **`heapq`** Min-Heap, **`smtplib`**, **`logging`**, and **`pytest`**.

## Key Features

- **Priority Triage Engine (`heapq` Min-Heap)**: Orders `OPEN` tickets by `(priority_rank, sla_due_at, created_at, ticket_id)` so `CRITICAL` and `HIGH` tickets always pop before `MEDIUM` and `LOW` tickets, with thread-safe lazy invalidation and startup hydration from the database.
- **Dual Database Backend (`db.py`)**: Uses `mysql-connector-python` when `MYSQL_HOST`, `MYSQL_USER`, and `MYSQL_DATABASE` are set, and automatically falls back to SQLite when MySQL environment variables are omitted.
- **REST API (`app.py`)**: Full ticket lifecycle (`OPEN` → `IN PROGRESS` → `RESOLVED`), server-side pagination (`page`, `limit`), status/priority filtering, and structured JSON error responses (`400`, `404`, `405`, `500`).
- **Automated SLA Escalation (`alerts.py`)**: Detects overdue unresolved tickets, emits structured logs via Python `logging`, dispatches SMTP alert emails via `smtplib`, and suppresses duplicate alerts per ticket.

## Project Structure

```text
deskflow/
├── app.py                  # Flask REST API, heapq Min-Heap scheduler, JSON error handlers
├── db.py                   # MySQL / SQLite repository & schema initialization
├── alerts.py               # Structured logging, SMTP alert delivery, SLA monitor
├── tests/
│   └── test_tickets.py     # Unit & integration tests (pytest)
├── requirements.txt        # Pinned project dependencies
├── .env.example            # Environment configuration template
└── README.md
```

## Quickstart

```bash
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell:
# .\.venv\Scripts\Activate.ps1

pip install -r requirements.txt
python app.py
```

By default (with MySQL environment variables unset), DeskFlow automatically initializes a local SQLite database (`deskflow.db`) and serves the API at `http://127.0.0.1:5000`.

## API Reference

### `POST /tickets`
Create a new `OPEN` support ticket and enqueue it in the Min-Heap scheduler.

**Request Body**
```json
{
  "title": "Checkout API returning 502",
  "description": "Primary EU gateway timing out",
  "requester_email": "sre@example.com",
  "priority": "CRITICAL",
  "sla_minutes": 15
}
```
- `priority`: `CRITICAL` (15m default SLA), `HIGH` (60m), `MEDIUM` (240m, default), `LOW` (1440m).
- Optional SLA override: supply either `sla_minutes` (positive number) or `sla_due_at` (ISO-8601 UTC string).

### `GET /tickets`
List tickets with server-side pagination and optional filtering.

**Query Parameters**
- `page` (default `1`, min `1`)
- `limit` (default `10`, min `1`, max `100`)
- `status` (optional: `OPEN`, `IN PROGRESS`, `RESOLVED`)
- `priority` (optional: `CRITICAL`, `HIGH`, `MEDIUM`, `LOW`)

### `GET /tickets/next`
Pop the highest-priority `OPEN` ticket from the `heapq` Min-Heap, atomically transition it to `IN PROGRESS`, and return it. Returns `404` JSON if no `OPEN` tickets are queued.

### `PATCH /tickets/<id>/status`
Transition a ticket's status (`OPEN`, `IN PROGRESS`, or `RESOLVED`). Reopening a ticket to `OPEN` re-enqueues it in the Min-Heap; moving it out of `OPEN` lazily invalidates stale heap entries.

```json
{
  "status": "RESOLVED"
}
```

### `POST /alerts/check` & `GET /health`
- `POST /alerts/check`: Manually trigger an overdue SLA scan (logs breaches and sends SMTP alerts).
- `GET /health`: Returns active database backend (`mysql` or `sqlite`) and queued `OPEN` ticket count.

## Running Tests

```bash
pytest -v
```
