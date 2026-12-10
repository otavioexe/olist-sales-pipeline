"""R13: alert content, the optional webhook, and that alerting never breaks a run."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from olist_pipeline import alerts as alerts_module
from olist_pipeline.alerts import build_alerts, emit_run_alerts, sinks_for
from olist_pipeline.config import get_settings
from olist_pipeline.pipeline import RunReport


def report(**kw) -> RunReport:
    r = RunReport(run_id=7, status=kw.pop("status", "success"), delivery_id="abc")
    for k, v in kw.items():
        setattr(r, k, v)
    return r


def test_clean_successful_run_emits_nothing():
    assert build_alerts(report()) == []


def test_failed_run_and_quarantine_produce_alerts():
    r = report(status="failed", error="missing input file(s)", active_quarantine=2,
               entities=[{"entity": "order_items", "rows_quarantined": 2}])  # fmt: skip
    alerts = build_alerts(r)
    assert [a.severity for a in alerts] == ["critical", "warning"]
    assert alerts[1].details == {"quarantined_rows_by_entity": {"order_items": 2}}


def test_webhook_and_email_are_off_by_default():
    settings = get_settings(alert_webhook_url=None, alert_smtp_host=None)
    assert [type(s).__name__ for s in sinks_for(settings)] == ["LogSink"]


def test_email_is_sent_when_smtp_host_is_set(monkeypatch):
    sent = []

    class FakeSMTP:
        def __init__(self, host, port, timeout):
            self.address = (host, port)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def send_message(self, message):
            sent.append((self.address, message))

    monkeypatch.setattr(alerts_module.smtplib, "SMTP", FakeSMTP)
    settings = get_settings(alert_webhook_url=None, alert_smtp_host="mail.local",
                            alert_smtp_port=2525, alert_email_to="team@example.test")  # fmt: skip
    assert [type(s).__name__ for s in sinks_for(settings)] == ["LogSink", "EmailSink"]
    assert emit_run_alerts(settings, report(status="failed", error="boom")) == 2
    ((address, message),) = sent
    assert address == ("mail.local", 2525)
    assert message["To"] == "team@example.test"
    assert message["Subject"] == "[CRITICAL] Olist pipeline run #7 failed"
    assert "boom" in message.get_content() and "run_id = 7" in message.get_content()


def test_unreachable_smtp_never_raises():
    settings = get_settings(alert_webhook_url=None, alert_smtp_host="127.0.0.1",
                            alert_smtp_port=9)  # fmt: skip
    assert emit_run_alerts(settings, report(status="failed", error="x")) == 1  # log sink only


def test_webhook_receives_json_summary():
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.handle_request, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/hook"
    settings = get_settings(alert_webhook_url=url, alert_smtp_host=None)
    emit_run_alerts(settings, report(status="failed", error="boom"))
    server.server_close()
    assert received and received[0]["severity"] == "critical"
    assert received[0]["run_id"] == 7 and "boom" in json.dumps(received[0])


def test_unreachable_webhook_never_raises():
    settings = get_settings(
        alert_webhook_url="http://127.0.0.1:9/unreachable", alert_smtp_host=None
    )
    assert emit_run_alerts(settings, report(status="failed", error="x")) == 1  # log sink only
