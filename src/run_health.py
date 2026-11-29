#!/usr/bin/env python3
"""Cron health checks for the Upwork scrapers.

Tracks consecutive failures per scraper (search / detail independently) in a
JSON state file and posts a distinct Slack alert when one of them fails
HEALTH_FAILURE_THRESHOLD times in a row (default 3). A single failure is
normal Cloudflare flakiness and self-heals; N in a row means something broke.

Also used to post the overlap warning when a run is skipped because the
previous hourly run is still in progress.

Usage:
  run_health.py record <search|detail|proposal> <exit_code>
  run_health.py alert "<message>"
  run_health.py backlog
"""
import json
import os
import sys
import urllib.request
from slack_audit import record_slack_payload

from dotenv import load_dotenv

load_dotenv()  # project-root .env (SLACK_WEBHOOK_URL)

try:
    THRESHOLD = max(1, int(os.environ.get("HEALTH_FAILURE_THRESHOLD", "3")))
except (TypeError, ValueError):
    THRESHOLD = 3

# State file lives next to this script unless overridden (used by tests).
STATE_FILE = os.environ.get(
    "HEALTH_STATE_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), ".health_state.json"),
)

SCRAPER_NAMES = {
    "search": "search scraper",
    "detail": "job-detail scraper",
    "proposal": "proposal generator",
}


def _load() -> dict:
    try:
        with open(STATE_FILE) as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _save(state: dict) -> None:
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, STATE_FILE)


def send_slack(text: str) -> None:
    """POST a message to the Slack webhook. Never raises."""
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        print(f"[health] SLACK_WEBHOOK_URL not set - would alert: {text}")
        return
    payload = json.dumps({"text": text}).encode("utf-8")
    req = urllib.request.Request(
        webhook, data=payload, headers={"Content-Type": "application/json"}
    )
    try:
        record_slack_payload(payload)
        with urllib.request.urlopen(req, timeout=10) as resp:
            print(f"[health] Slack alert sent (HTTP {resp.status}): {text}")
    except Exception as e:
        print(f"[health] Slack alert failed: {e}", file=sys.stderr)


def record(kind: str, exit_code: int) -> int:
    """Update the consecutive-failure counter for `kind`.

    Alerts (and resets) when the counter reaches THRESHOLD, so a bad streak
    produces exactly one warning rather than one per run. Returns 0 on success.
    """
    if kind not in SCRAPER_NAMES:
        print(f"unknown scraper kind: {kind}", file=sys.stderr)
        return 2
    key = f"{kind}_failures"
    state = _load()
    count = int(state.get(key, 0))
    if exit_code == 0:
        count = 0
    else:
        count += 1
        if count >= THRESHOLD:
            send_slack(
                f"⚠️ Upwork health: {SCRAPER_NAMES[kind]} failed "
                f"{count} consecutive runs - investigate."
            )
            count = 0  # reset so we only re-alert after another full streak
    state[key] = count
    _save(state)
    print(f"[health] {kind} exit={exit_code} consecutive_failures={count}")
    return 0


def _pending_count(url: str, token: str, max_retries: int) -> int:
    """Count job_search_results rows whose details are still missing."""
    from libsql_client import create_client_sync

    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    client = create_client_sync(url, auth_token=token or None)
    try:
        rs = client.execute(
            "SELECT COUNT(*) FROM job_search_results "
            "WHERE apply_link IS NOT NULL AND apply_link != '' "
            "AND job_id NOT IN (SELECT job_id FROM job_details) "
            "AND (retry_count IS NULL OR retry_count < ?)",
            (max_retries,),
        )
        return int(rs.rows[0][0]) if rs.rows else 0
    finally:
        client.close()


def backlog() -> int:
    """Warn once when the pending-detail backlog crosses a threshold.

    Alerts (with hysteresis) when the count of jobs waiting for details reaches
    BACKLOG_ALERT_THRESHOLD (default 50) - i.e. detail failures are outpacing
    retries. Never fails the run: a DB error is logged and skipped.
    """
    url = os.environ.get("TURSO_DATABASE_URL")
    token = os.environ.get("TURSO_AUTH_TOKEN")
    if not url:
        print("[health] TURSO_DATABASE_URL not set - skipping backlog check")
        return 0
    try:
        threshold = max(1, int(os.environ.get("BACKLOG_ALERT_THRESHOLD", "50")))
    except (TypeError, ValueError):
        threshold = 50
    try:
        max_retries = max(1, int(os.environ.get("DETAIL_MAX_RETRIES", "5")))
    except (TypeError, ValueError):
        max_retries = 5
    try:
        count = _pending_count(url, token, max_retries)
    except Exception as e:
        print(f"[health] backlog check failed: {e}", file=sys.stderr)
        return 0

    state = _load()
    over = count >= threshold
    if over and not state.get("backlog_alerted"):
        send_slack(
            f"⚠️ Upwork health: {count} jobs pending details "
            f"(threshold {threshold}) - failures may be outpacing retries."
        )
    state["backlog_alerted"] = over
    _save(state)
    print(f"[health] backlog pending={count} threshold={threshold} alerted={over}")
    return 0


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 1
    cmd = sys.argv[1]
    if cmd == "record":
        if len(sys.argv) != 4:
            print("usage: run_health.py record <search|detail> <exit_code>", file=sys.stderr)
            return 2
        return record(sys.argv[2], int(sys.argv[3]))
    if cmd == "alert":
        send_slack(" ".join(sys.argv[2:]))
        return 0
    if cmd == "backlog":
        return backlog()
    print(__doc__)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
