"""Automated SLA breach detection, structured logging, and SMTP alerting."""

from __future__ import annotations

import logging
import os
import smtplib
import threading
from dataclasses import dataclass
from datetime import datetime
from email.message import EmailMessage
from typing import Any

from db import TicketDatabase, format_utc, parse_utc, utc_now

logger = logging.getLogger("deskflow.alerts")


def configure_logging(
    level: str | None = None,
    log_file: str | None = None,
) -> logging.Logger:
    """Configure structured application logging for the deskflow namespace."""
    deskflow_logger = logging.getLogger("deskflow")
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    deskflow_logger.setLevel(getattr(logging, resolved_level, logging.INFO))

    if not deskflow_logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        deskflow_logger.addHandler(stream_handler)

        resolved_log_file = log_file or os.getenv("LOG_FILE", "").strip()
        if resolved_log_file:
            file_handler = logging.FileHandler(resolved_log_file, encoding="utf-8")
            file_handler.setFormatter(formatter)
            deskflow_logger.addHandler(file_handler)

    return deskflow_logger


@dataclass(frozen=True)
class SMTPConfig:
    """SMTP configuration for outbound SLA breach email notifications."""

    host: str = ""
    port: int = 587
    username: str = ""
    password: str = ""
    use_tls: bool = True
    sender: str = "alerts@deskflow.local"
    recipients: tuple[str, ...] = ()

    @classmethod
    def from_env(cls) -> "SMTPConfig":
        """Load SMTP configuration from environment variables."""
        raw_recipients = os.getenv("ALERT_RECIPIENTS", "")
        recipients = tuple(
            addr.strip() for addr in raw_recipients.split(",") if addr.strip()
        )
        return cls(
            host=os.getenv("SMTP_HOST", "").strip(),
            port=int(os.getenv("SMTP_PORT", "587")),
            username=os.getenv("SMTP_USERNAME", "").strip(),
            password=os.getenv("SMTP_PASSWORD", ""),
            use_tls=os.getenv("SMTP_USE_TLS", "true").strip().lower()
            in {"1", "true", "yes", "on"},
            sender=os.getenv("SMTP_SENDER", "alerts@deskflow.local").strip(),
            recipients=recipients,
        )

    def is_configured(self) -> bool:
        """Return True when SMTP host and at least one recipient are configured."""
        return bool(self.host and self.recipients)


def build_sla_alert_email(
    ticket: dict[str, Any],
    overdue_minutes: float,
    sender: str,
    recipients: tuple[str, ...],
) -> EmailMessage:
    """Build a formatted EmailMessage for an overdue SLA ticket."""
    msg = EmailMessage()
    msg["Subject"] = (
        f"[DeskFlow SLA Breach] #{ticket['id']} "
        f"[{ticket['priority']}] {ticket['title']}"
    )
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg.set_content(
        "\n".join(
            [
                "DeskFlow Automated SLA Escalation Alert",
                "=" * 42,
                f"Ticket ID:       #{ticket['id']}",
                f"Title:           {ticket['title']}",
                f"Priority:        {ticket['priority']}",
                f"Status:          {ticket['status']}",
                f"Requester:       {ticket['requester_email']}",
                f"SLA Due (UTC):   {ticket['sla_due_at']}",
                f"Overdue By:      {overdue_minutes:.2f} minutes",
                f"Created (UTC):   {ticket['created_at']}",
                "",
                "Description:",
                ticket.get("description") or "(none)",
            ]
        )
    )
    return msg


def send_smtp_alert(
    ticket: dict[str, Any],
    overdue_minutes: float,
    smtp_config: SMTPConfig,
) -> bool:
    """Send an SLA escalation email via smtplib. Returns True on success."""
    if not smtp_config.is_configured():
        logger.info(
            "SMTP delivery skipped for ticket #%s (SMTP_HOST or ALERT_RECIPIENTS not configured).",
            ticket["id"],
        )
        return False

    msg = build_sla_alert_email(
        ticket=ticket,
        overdue_minutes=overdue_minutes,
        sender=smtp_config.sender,
        recipients=smtp_config.recipients,
    )

    try:
        with smtplib.SMTP(smtp_config.host, smtp_config.port, timeout=10) as server:
            server.ehlo()
            if smtp_config.use_tls:
                server.starttls()
                server.ehlo()
            if smtp_config.username and smtp_config.password:
                server.login(smtp_config.username, smtp_config.password)
            server.send_message(msg)
        logger.info(
            "Sent SLA escalation email for ticket #%s to %s.",
            ticket["id"],
            ", ".join(smtp_config.recipients),
        )
        return True
    except (smtplib.SMTPException, OSError) as exc:
        logger.error(
            "Failed to send SLA escalation email for ticket #%s: %s",
            ticket["id"],
            exc,
        )
        return False


def check_and_escalate_overdue_tickets(
    db: TicketDatabase,
    smtp_config: SMTPConfig | None = None,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Detect overdue unresolved tickets, log alerts, send emails, and mark escalated."""
    current_time = now or utc_now()
    now_iso = format_utc(current_time)
    cfg = smtp_config or SMTPConfig.from_env()

    overdue_tickets = db.get_overdue_tickets(
        now_iso=now_iso, include_escalated=False
    )
    escalated_results: list[dict[str, Any]] = []

    for ticket in overdue_tickets:
        due_dt = parse_utc(ticket["sla_due_at"])
        overdue_minutes = max(
            0.0, round((current_time - due_dt).total_seconds() / 60.0, 2)
        )

        logger.warning(
            "SLA BREACH DETECTED | ticket_id=%s priority=%s status=%s "
            "sla_due_at=%s overdue_minutes=%.2f requester=%s title=%r",
            ticket["id"],
            ticket["priority"],
            ticket["status"],
            ticket["sla_due_at"],
            overdue_minutes,
            ticket["requester_email"],
            ticket["title"],
        )

        email_sent = send_smtp_alert(
            ticket=ticket,
            overdue_minutes=overdue_minutes,
            smtp_config=cfg,
        )
        updated_ticket = db.mark_ticket_escalated(ticket["id"], now_iso)
        escalated_results.append(
            {
                "ticket": updated_ticket or ticket,
                "overdue_minutes": overdue_minutes,
                "email_sent": email_sent,
            }
        )

    return escalated_results


class SLAEscalationMonitor:
    """Periodic background thread that checks for overdue SLA tickets."""

    def __init__(
        self,
        db: TicketDatabase,
        interval_seconds: float = 60.0,
        smtp_config: SMTPConfig | None = None,
    ) -> None:
        self._db = db
        self._interval_seconds = max(1.0, float(interval_seconds))
        self._smtp_config = smtp_config
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        """Start the background SLA monitor daemon thread if not running."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="deskflow-sla-monitor",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "Started SLA escalation monitor (interval=%.1fs).",
            self._interval_seconds,
        )

    def stop(self, timeout: float = 2.0) -> None:
        """Signal the background monitor to stop and wait briefly for exit."""
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None

    def _run_loop(self) -> None:
        while not self._stop_event.wait(self._interval_seconds):
            try:
                check_and_escalate_overdue_tickets(
                    self._db, smtp_config=self._smtp_config
                )
            except Exception:
                logger.exception("Unhandled error in SLA escalation monitor loop.")
