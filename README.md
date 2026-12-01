# DeskFlow-Python-Automation

An automated support ticket backend built with Python, Flask, and MySQL that logs, categorizes, and prioritizes incoming issues across `OPEN`, `IN PROGRESS`, and `RESOLVED` states using a Min-Heap SLA scheduler.

## Tech Stack
- **Language:** Python 3.10+
- **Framework:** Flask (REST API)
- **Database:** MySQL (with SQLite fallback for local testing)
- **Data Structures & Tools:** `heapq` (Min-Heap), `smtplib` (Email Alerts), JSON, Postman

## Key Features
- **Ticket Lifecycle Management:** RESTful endpoints to create, update, filter, and resolve tickets across `OPEN`, `IN PROGRESS`, and `RESOLVED` states.
- **SLA Priority Scheduling:** Uses Python's `heapq` (Min-Heap) module to automatically surface and escalate critical SLA tickets ahead of low-severity requests.
- **Structured Error Handling & Pagination:** Consistent JSON error responses and server-side pagination (`?page=1&limit=10`) for ticket listing endpoints.
- **Automated Overdue Alerts:** Triggers structured log alerts and optional email notifications when high-severity tickets breach SLA thresholds.

## Project Structure
```text
DeskFlow-Ticket-Triage-API/
├── app.py                  # Flask REST API & Min-Heap SLA scheduler
├── db.py                   # MySQL schema initialization & connection helper
├── alerts.py               # Overdue SLA log & email alert handler
├── tests/
│   └── test_tickets.py     # Automated API & heap priority tests
├── requirements.txt
└── .env.example
```

python app.py
```
