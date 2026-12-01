#DeskFlow-Python-Automation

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


