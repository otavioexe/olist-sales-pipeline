"""Lean alerting (R13): one small sink interface, two sinks.

* LogSink     - always on: a structured `alert` log line (greppable, shippable to any log stack)
* WebhookSink - only when ALERT_WEBHOOK_URL is set: POST a compact JSON summary (Slack/Teams
                incoming webhooks, PagerDuty Events, a Logic App/Azure Function...).

Alerts fire on a failed run and on active quarantine. A sink failure is logged and never
fails the run.
"""

from __future__ import annotations

import json
import urllib.request
from dataclasses import asdict, dataclass, field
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
