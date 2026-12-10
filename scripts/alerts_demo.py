"""Alert demo: five scenarios that do (or deliberately do not) raise alerts, through all sinks.

    make alerts-demo        # starts Mailpit, runs this script, inbox at http://localhost:8025

Every scenario is a real pipeline run on small fictitious deliveries, against the TEST database
(TEST_DATABASE_URL, reset first) and a temporary landing folder: the main database, data/ and
results/ are never touched. Alerts go to the three sinks:

* log      - the structured `alert` line (captured here and summarised)
* webhook  - a receiver started by this script on a free local port
* email    - SMTP to Mailpit (localhost:1025); counted through Mailpit's API
"""

from __future__ import annotations

import csv
import json
import logging
import os
import tempfile
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import psycopg

from olist_pipeline.config import get_settings
from olist_pipeline.db import apply_migrations, reset_database
from olist_pipeline.logs import configure_logging
from olist_pipeline.pipeline import RunOptions, run_pipeline
from olist_pipeline.runlog import RUN_LOCK_ID
from olist_pipeline.sources import ENTITY_BY_NAME

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL", "postgresql://olist:olist@localhost:5433/olist_test"
)
MAILPIT_API = os.getenv("MAILPIT_API", "http://localhost:8025/api/v1/messages")
SMTP_HOST = os.getenv("ALERT_DEMO_SMTP_HOST", "localhost")
SMTP_PORT = int(os.getenv("ALERT_DEMO_SMTP_PORT", "1025"))
ORDERS = 150  # above the mass-delete guard's minimum (100 active rows)


# --- fictitious deliveries --------------------------------------------------------------


def delivery(n_orders: int = ORDERS, *, dirty: bool = False) -> dict[str, list[dict]]:
    rows: dict[str, list[dict]] = {name: [] for name in ENTITY_BY_NAME}
    for p in range(5):
        rows["products"].append({"product_id": f"p{p}", "product_category_name": f"cat_{p}",
                                 "product_photos_qty": "1"})  # fmt: skip
    for i in range(1, n_orders + 1):
        oid, cid = f"order-{i:04d}", f"cust-{i:04d}"
        rows["customers"].append({"customer_id": cid, "customer_unique_id": f"u-{cid}",
                                  "customer_state": "SP"})  # fmt: skip
        rows["orders"].append({"order_id": oid, "customer_id": cid, "order_status": "delivered",
                               "order_purchase_timestamp": "2018-01-15 10:00:00",
                               "order_delivered_customer_date": "2018-01-20 15:00:00"})  # fmt: skip
        rows["order_items"].append({"order_id": oid, "order_item_id": "1", "product_id": f"p{i % 5}",
                                    "seller_id": "s1", "price": "50.00", "freight_value": "5.00"})  # fmt: skip
        rows["order_payments"].append({"order_id": oid, "payment_sequential": "1",
                                       "payment_type": "credit_card",
                                       "payment_installments": "1", "payment_value": "55.00"})  # fmt: skip
    if dirty:  # two bad items and one unparseable payment -> quarantine, the rest still loads
        rows["order_items"][0]["price"] = "-50.00"
        rows["order_items"][1]["freight_value"] = "abc"
        rows["order_payments"][2]["payment_value"] = "fifty-five"
    return rows


def write(rows: dict[str, list[dict]], folder: Path, *, skip: tuple[str, ...] = ()) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for name, spec in ENTITY_BY_NAME.items():
        if name in skip:
            continue
        with (folder / spec.file_name).open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(spec.columns)
            for row in rows[name]:
                writer.writerow([row.get(c) or "" for c in spec.columns])
    return folder


# --- sinks observed from the outside -----------------------------------------------------


class WebhookReceiver:
    def __init__(self) -> None:
        self.received: list[dict] = []
        received = self.received

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *args: object) -> None:
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/hook"


class AlertLogCapture(logging.Handler):
    """Keeps the `alert` log records and silences the rest of the JSON log for readability."""

    def __init__(self) -> None:
        super().__init__()
        self.alerts: list[dict] = []
        self.sink_failures: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.getMessage() == "alert":
            self.alerts.append(record.alert)  # type: ignore[attr-defined]
        elif record.getMessage() == "alert sink failed":
            self.sink_failures.append(f"{record.sink}: {record.error}")  # type: ignore[attr-defined]


def mailpit(method: str = "GET") -> dict | None:
    try:
        request = urllib.request.Request(MAILPIT_API, method=method)
        with urllib.request.urlopen(request, timeout=3) as response:
            body = response.read()
            return json.loads(body) if body and method == "GET" else {}
    except Exception:
        return None


# --- scenarios ---------------------------------------------------------------------------


def main() -> None:
    configure_logging()
    root = logging.getLogger("olist_pipeline")
    for handler in root.handlers:
        handler.addFilter(lambda _record: False)  # the capture below summarises instead
    capture = AlertLogCapture()
    root.addHandler(capture)

    webhook = WebhookReceiver()
    work = Path(tempfile.mkdtemp(prefix="olist-alerts-demo-"))
    settings = get_settings(
        database_url=TEST_DATABASE_URL, landing_dir=work / "landing",
        results_dir=work / "results", reports_dir=work / "reports",
        alert_webhook_url=webhook.url, alert_smtp_host=SMTP_HOST, alert_smtp_port=SMTP_PORT,
    )  # fmt: skip

    email_on = mailpit("DELETE") is not None
    print(f"database : {TEST_DATABASE_URL}  (reset for the demo; the main database is untouched)")
    print(f"webhook  : {webhook.url}")
    print("email    : " + ("Mailpit inbox at http://localhost:8025 (emptied)" if email_on else
                           "Mailpit not reachable: the email sink will fail and the runs will "
                           "carry on (that is the point). Start it with `make alerts-demo`."))  # fmt: skip
    reset_database(TEST_DATABASE_URL)
    apply_migrations(TEST_DATABASE_URL)

    def run(folder: Path) -> str:
        report = run_pipeline(settings, RunOptions(input_dir=folder, dashboard=False,
                                                   export=False))  # fmt: skip
        return f"run #{report.run_id} {report.status}" + (
            f" ({report.error})" if report.error else ""
        )

    def hold_lock_and_run(folder: Path) -> str:
        with psycopg.connect(TEST_DATABASE_URL, autocommit=True) as other:
            other.execute("SELECT pg_advisory_lock(%s)", (RUN_LOCK_ID,))  # "another run"
            return run(folder)

    scenarios = [
        ("1. Clean delivery", "no alert: a healthy run stays silent",
         lambda: run(write(delivery(), work / "d1_clean"))),
        ("2. Dirty rows", "WARNING: 3 rows quarantined, the other rows still load",
         lambda: run(write(delivery(dirty=True), work / "d2_dirty"))),
        ("3. Truncated file", "CRITICAL: mass-delete guard (40 of 150 orders delivered)",
         lambda: run(write(delivery(40), work / "d3_truncated"))),
        ("4. Missing file", "CRITICAL: payments file absent, nothing is loaded",
         lambda: run(write(delivery(), work / "d4_missing", skip=("order_payments",)))),
        ("5. Concurrent run", "CRITICAL: another run holds the lock, this one is refused",
         lambda: hold_lock_and_run(write(delivery(), work / "d5_concurrent"))),
    ]  # fmt: skip

    total_emails = 0
    for title, expected, scenario in scenarios:
        logs_before, hooks_before = len(capture.alerts), len(webhook.received)
        failures_before = len(capture.sink_failures)
        before = (mailpit() or {}).get("total", 0)
        outcome = scenario()
        after = (mailpit() or {}).get("total", 0)
        total_emails += after - before

        print(f"\n{title}\n   expected : {expected}\n   outcome  : {outcome}")
        new_alerts = capture.alerts[logs_before:]
        if not new_alerts:
            print("   alerts   : none")
        for alert in new_alerts:
            print(f"   alert    : [{alert['severity']}] {alert['title']}")
        print(f"   sinks    : log={len(new_alerts)}  "
              f"webhook={len(webhook.received) - hooks_before}  email={after - before}")  # fmt: skip
        for failure in capture.sink_failures[failures_before:]:
            print(f"   sink failed (run unaffected): {failure}")

    webhook.server.shutdown()
    print(
        f"\n{total_emails} email(s) in the Mailpit inbox: http://localhost:8025"
        if email_on
        else "\nEmail sink was not reachable; log and webhook still fired."
    )
    print(f"demo deliveries kept in {work}")


if __name__ == "__main__":
    main()
