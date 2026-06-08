"""Azure Functions (Python v2) bindings for the S3 poller.

Triggers:
  * Timer    — runs on POLL_CRON (default every 5 minutes).
  * HTTP     — POST /api/poll-now triggers an on-demand cycle (function key).
  * HTTP     — GET  /api/health returns {"status":"ok"}.

All real work lives in s3_poller.run_once() so both triggers share one path.
"""

from __future__ import annotations

import json
import logging
import os

import azure.functions as func

from s3_poller import Config, run_once

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)

_POLL_CRON = os.environ.get("POLL_CRON", "0 */5 * * * *")


@app.function_name(name="PollTimer")
@app.timer_trigger(schedule=_POLL_CRON, arg_name="timer", run_on_startup=False, use_monitor=True)
def poll_timer(timer: func.TimerRequest) -> None:  # noqa: ARG001
    try:
        summary = run_once()
        logging.info("poll-timer summary: %s", json.dumps({
            "processed": summary["processed"],
            "skipped": summary["skipped"],
            "failed": summary["failed"],
        }))
    except Exception:
        logging.exception("poll-timer failed")
        raise


@app.function_name(name="PollNow")
@app.route(route="poll-now", methods=["POST", "GET"])
def poll_now(req: func.HttpRequest) -> func.HttpResponse:  # noqa: ARG001
    try:
        cfg = Config.from_env()
        summary = run_once(cfg)
        return func.HttpResponse(
            body=json.dumps(summary, ensure_ascii=False),
            mimetype="application/json",
            status_code=200,
        )
    except Exception as ex:  # noqa: BLE001 — HTTP boundary
        logging.exception("poll-now failed")
        return func.HttpResponse(
            body=json.dumps({"error": str(ex)}),
            mimetype="application/json",
            status_code=500,
        )


@app.function_name(name="Health")
@app.route(route="health", methods=["GET"], auth_level=func.AuthLevel.ANONYMOUS)
def health(req: func.HttpRequest) -> func.HttpResponse:  # noqa: ARG001
    return func.HttpResponse(
        body=json.dumps({"status": "ok"}),
        mimetype="application/json",
        status_code=200,
    )
