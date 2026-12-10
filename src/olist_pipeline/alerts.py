"""Lean alerting (R13): one small sink interface, three sinks.

* LogSink     - always on: a structured `alert` log line (greppable, shippable to any log stack)
* WebhookSink - only when ALERT_WEBHOOK_URL is set: POST a compact JSON summary (Slack/Teams
                incoming webhooks, PagerDuty Events, a Logic App/Azure Function...).
* EmailSink   - only when ALERT_SMTP_HOST is set: a plain-text email over SMTP. No TLS/auth:
                it targets a local catcher (Mailpit, `make alerts-demo`); a real relay would
                add STARTTLS and credentials.

Alerts fire on a failed run and on active quarantine. A sink failure is logged and never
fails the run.
"""

from __future__ import annotations

import json
import smtplib
import urllib.request
from dataclasses import asdict, dataclass, field
from email.message import EmailMessage
from typing import TYPE_CHECKING, Protocol

from olist_pipeline.config import Settings
from olist_pipeline.logs import get_logger

if TYPE_CHECKING:
    from olist_pipeline.pipeline import RunReport

log = get_logger("alerts")


@dataclass(frozen=True)
class Alert:
    severity: str  # "critical" (run failed) | "warning" (data quarantined)
    title: str
    run_id: int
    status: str
    delivery_id: str | None
    details: dict = field(default_factory=dict)


class AlertSink(Protocol):
    def send(self, alert: Alert) -> None: ...


class LogSink:
    def send(self, alert: Alert) -> None:
        log.warning("alert", extra={"alert": asdict(alert)})


class WebhookSink:
    def __init__(self, url: str, timeout: float = 5.0) -> None:
        self.url, self.timeout = url, timeout

    def send(self, alert: Alert) -> None:
        body = json.dumps({"text": f"[{alert.severity}] {alert.title}", **asdict(alert)},
                          default=str).encode()  # fmt: skip
        request = urllib.request.Request(
            self.url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        with urllib.request.urlopen(request, timeout=self.timeout):
            pass


class EmailSink:
    def __init__(self, host: str, port: int, sender: str, recipient: str,
                 timeout: float = 5.0) -> None:  # fmt: skip
        self.host, self.port, self.timeout = host, port, timeout
        self.sender, self.recipient = sender, recipient

    def send(self, alert: Alert) -> None:
        message = EmailMessage()
        message["Subject"] = f"[{alert.severity.upper()}] {alert.title}"
        message["From"], message["To"] = self.sender, self.recipient
        message.set_content(email_body(alert))
        with smtplib.SMTP(self.host, self.port, timeout=self.timeout) as smtp:
            smtp.send_message(message)


def email_body(alert: Alert) -> str:
    details = json.dumps(alert.details, indent=2, ensure_ascii=False, default=str)
    return (
        f"{alert.title}\n\n"
        f"severity : {alert.severity}\n"
        f"run      : #{alert.run_id} ({alert.status})\n"
        f"delivery : {alert.delivery_id or '-'}\n\n"
        f"details:\n{details}\n\n"
        "Investigate:\n"
        f"  SELECT * FROM meta.pipeline_runs WHERE run_id = {alert.run_id};\n"
        f"  SELECT * FROM quality.check_results WHERE run_id = {alert.run_id} "
        "AND status <> 'pass';\n"
        "  SELECT entity, rule, business_key, payload FROM quality.quarantine WHERE is_active;\n"
    )


def build_alerts(report: RunReport) -> list[Alert]:
    alerts: list[Alert] = []
    if report.status == "failed":
        alerts.append(Alert("critical", f"Olist pipeline run #{report.run_id} failed",
                            report.run_id, report.status, report.delivery_id,
                            {"error": report.error, "outcome": report.outcome}))  # fmt: skip
    if report.active_quarantine:
        per_entity = {e["entity"]: e["rows_quarantined"] for e in report.entities
                      if e["rows_quarantined"]}  # fmt: skip
        alerts.append(Alert("warning",
                            f"{report.active_quarantine} quarantine record(s) after run "
                            f"#{report.run_id}", report.run_id, report.status,
                            report.delivery_id, {"quarantined_rows_by_entity": per_entity}))  # fmt: skip
    return alerts


def sinks_for(settings: Settings) -> list[AlertSink]:
    sinks: list[AlertSink] = [LogSink()]
    if settings.alert_webhook_url:
        sinks.append(WebhookSink(settings.alert_webhook_url))
    if settings.alert_smtp_host:
        sinks.append(EmailSink(settings.alert_smtp_host, settings.alert_smtp_port,
                               settings.alert_email_from, settings.alert_email_to))  # fmt: skip
    return sinks


def emit_run_alerts(settings: Settings, report: RunReport) -> int:
    sent = 0
    for alert in build_alerts(report):
        for sink in sinks_for(settings):
            try:
                sink.send(alert)
                sent += 1
            except Exception as exc:
                log.warning("alert sink failed",
                            extra={"sink": type(sink).__name__, "error": str(exc)})  # fmt: skip
    return sent
