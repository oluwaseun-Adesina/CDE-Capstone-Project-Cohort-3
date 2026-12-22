"""Failure notifications. Posts to Slack when SLACK_WEBHOOK_URL is set."""

from __future__ import annotations

import json
import logging
import os
import urllib.request

log = logging.getLogger(__name__)


def notify_failure(context: dict) -> None:
    ti = context.get("ti") or context.get("task_instance")
    exc = context.get("exception")
    text = (
        ":red_circle: *CDEBite pipeline failure*\n"
        f"*DAG:* {getattr(ti, 'dag_id', '?')}  *Task:* {getattr(ti, 'task_id', '?')}\n"
        f"*Run:* {getattr(ti, 'run_id', '?')}  *Try:* {getattr(ti, 'try_number', '?')}\n"
        f"*Error:* {str(exc)[:500] if exc else 'n/a'}"
    )
    log.error(text)
    url = os.getenv("SLACK_WEBHOOK_URL")
    if not url or not url.startswith("https://"):
        return
    req = urllib.request.Request(  # noqa: S310 - https-only, checked above
        url,
        data=json.dumps({"text": text}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        urllib.request.urlopen(req, timeout=10)  # noqa: S310 - fixed https webhook
    except Exception:  # never let alerting break the callback
        log.exception("Could not post failure alert to Slack")
