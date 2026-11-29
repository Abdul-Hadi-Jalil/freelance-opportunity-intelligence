#!/usr/bin/env python3
"""
Upwork search-page scraper -> Turso database (built for hourly cron).

Scrapes a set of Upwork search results pages (keyword/boolean queries),
transforms/filters the job tiles, and
writes *new* rows into a Turso (libsql) database. Designed to run from a cron
job every hour: it queries the DB for the freshly scraped job ids and only
INSERTs the ones not present yet, so re-runs are fast and duplicate-free.
There is no early-exit: Upwork's keyword feed is not strictly newest-first, so a
fresh job can appear below an older, already-known one.

Target pages (default): the original category-filtered page first, then a set
    of keyword/boolean searches sharing the same filters (min budget $1000 for
    fixed-price jobs, both job types, newest first, 50 per page):
        https://www.upwork.com/nx/search/jobs/?amount=1000-&category2_uid=...&...
        https://www.upwork.com/nx/search/jobs/?amount=1000-&per_page=50&q=<query>&sort=recency&t=0,1
    No hourly-rate filter is applied in the URL (it would hide jobs that list
    no rate); instead the SEARCH_MIN_HOURLY_RATE floor is applied after
    scraping to jobs that DO state a rate.
    Each SEARCH_QUERIES entry is a boolean query (<= 200 chars) covering the
    data-engineering / cloud / AI-automation skill set. Every query runs each
    hour; a batched already-in-DB lookup keeps re-runs duplicate-free.

Storage (Turso):
    Credentials are loaded from the project-root .env file:
        TURSO_DATABASE_URL
        TURSO_AUTH_TOKEN
    The table `job_search_results` is auto-created if it does not exist.
    (--db / --token override the env vars, handy for local testing with
    a file: URL.)

Filtering / transformation:
    * posted "yesterday" or "N day(s) ago"  -> job is skipped (too old for the feed)
    * "N minutes/hours ago", "just now"     -> parsed and subtracted from the
                                               current system time to produce
                                               estimated_posted_time (UTC, ISO)
    * ingested_at  = UTC now
    * weekday      = full weekday name of the estimated posted time
                     (fallback: weekday of ingestion when no time was parsed)
    * description is not stored (per requirements).

Networking / anti-bot:
    * All browser traffic routes through the local Cloudflare WARP SOCKS5
      proxy (socks5://127.0.0.1:1080) so the box's native IP is never seen by
      Upwork. Override with SCRAPER_PROXY; set it empty to disable proxying.
      WARP must be running (proxy mode) - the server's SSH stays on the
      native IP because proxy mode never touches the routing table.
    * Cloudflare Turnstile: on this page it renders an interactive checkbox
      that needs a REAL pointer click (CDP-synthesized clicks never resolve).
      Run visible under Xvfb (cron does this via run_hourly.sh + xdotool) so
      the click is a genuine X11 event. Headless mode falls back to CDP
      clicks, which is less reliable.

Slack alerts:
    On every completed run (success or failure) a short message is POSTed to
    the webhook in SLACK_WEBHOOK_URL (.env). If unset, alerts are skipped.
    Uses only the standard library (urllib) - no extra dependency.

Exit codes (cron-friendly):
    0   = success (new rows inserted, or nothing new to insert)
    1   = fatal error (no tiles, DB unreachable, launch failure, ...)
    130 = interrupted

Usage:
    python upwork_search_scraper.py                     # headless -> Turso
    python upwork_search_scraper.py --visible           # window (Xvfb) -> Turso
    python upwork_search_scraper.py --db "file:test.db" # local libsql test
    python upwork_search_scraper.py --url "<search-url>"  # override to one URL
"""

import argparse
import json
import logging
import math
import os
import random
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request
from slack_audit import record_slack_payload
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlparse

import gsheet_matcher
import undetected_chromedriver as uc
from dotenv import load_dotenv
from libsql_client import create_client_sync
from selenium.common.exceptions import TimeoutException, WebDriverException
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

APPLY_PREFIX = "https://www.upwork.com/freelance-jobs/apply/"

# Shared search filters applied to every keyword query (min budget $1000
# for fixed-price jobs; both job types; newest first). Note there is NO
# hourly_rate filter in the URL: filtering by rate in the URL makes Upwork
# drop jobs that list no hourly rate, which we want to capture. Instead the
# hourly-rate floor is applied after scraping (see SEARCH_MIN_HOURLY_RATE),
# only to jobs that actually state a rate.
SEARCH_BASE = (
    "https://www.upwork.com/nx/search/jobs/"
    "?amount=1000-&per_page=50&sort=recency&t=0,1"
)

# The original category-filtered search. Kept as the FIRST target because a job
# can land in this category without matching any keyword query - the keyword
# queries alone would miss it.
CATEGORY_URL = (
    "https://www.upwork.com/nx/search/jobs/"
    "?amount=1000-&category2_uid=531770282580668420&per_page=50&sort=recency&t=0,1"
)

# Minimum hourly rate floor applied AFTER scraping. Previously enforced by the
# removed hourly_rate=15- URL filter, which made Upwork hide jobs without a
# stated rate. Now we scrape those jobs too and only discard ones that DO state
# a rate below this floor. Jobs without any rate are always kept.
try:
    SEARCH_MIN_HOURLY_RATE = float(os.environ.get("SEARCH_MIN_HOURLY_RATE", "15"))
except (TypeError, ValueError):
    SEARCH_MIN_HOURLY_RATE = 15.0

# Boolean keyword queries (each <= 200 chars) that together cover the target
# skill set: data engineering, cloud data platforms, BI, databases, and
# AI/LLM/automation. Upwork's `q` supports OR / AND / NOT and quoted phrases;
# a job matching several queries is deduped by job_id, so overlap is harmless.
SEARCH_QUERIES = [
    # Core data engineering roles + concepts
    '("data engineer" OR "data engineering" OR "data pipeline" OR "data warehouse" OR "data architecture" OR "data modelling" OR "data modeling" OR "data mining" OR "big data" OR ETL)',
    # Data science / ML / analytics
    '("data science" OR "machine learning" OR "ML engineer" OR "data scientist" OR "data analytics" OR "data visualization" OR "Artificial Intelligence" OR "data analysis")',
    # Big-data / streaming frameworks & warehouses
    '("Apache Spark" OR "Apache Hadoop" OR "Apache Kafka" OR "Apache Airflow" OR "Apache Hive" OR Snowflake OR Databricks)',
    # AWS data services
    '("Amazon Redshift" OR "Amazon S3" OR "Amazon Glue" OR "Amazon RDS" OR "Amazon EMR" OR "AWS Data Pipeline" OR "AWS Lambda" OR "Amazon Athena")',
    # AWS analytics / ML / orchestration
    '("AWS Glue DataBrew" OR "AWS Lake Formation" OR "Amazon QuickSight" OR "AWS Step Functions" OR "Amazon Aurora")',
    # Azure data platform (services)
    '("Azure Data Factory" OR "Azure Databricks" OR "Azure Synapse" OR "Azure Data Lake" OR "Azure HDInsight" OR "Azure Data Engineer")',
    # Azure data platform (analytics / ML)
    '("Azure SQL" OR "Azure Cosmos DB" OR "Azure Event Hubs" OR "Azure Stream Analytics" OR "Azure Data Explorer" OR "Azure Logic Apps" OR "Azure Machine Learning" OR "Azure Data Catalog")',
    # Google Cloud data services
    '(BigQuery OR Dataflow OR Dataproc OR "Pub/Sub" OR "Cloud Storage" OR "Cloud Composer" OR "Data Catalog" OR "Data Fusion")',
    # Google Cloud ML / databases
    '("Vertex AI" OR "AI Platform" OR AutoML OR BigTable OR Firestore OR "Google Cloud SQL" OR "Cloud Dataflow" OR "Data Studio")',
    # BI / visualization tools
    '(Tableau OR "Power BI" OR QlikView OR "Google Data Studio" OR Domo OR Looker OR Superset OR "Microsoft Excel")',
    # Databases
    '(MySQL OR PostgreSQL OR "SQL Server" OR Oracle OR SQLite OR MongoDB OR "Amazon Aurora" OR "Google Cloud SQL" OR "Azure SQL Database")',
    # Scripting / orchestration in a data context
    '("data pipeline" OR "data engineer" OR ETL OR "data warehouse") AND (Python OR SQL OR Bash OR Airflow OR "shell scripting" OR Rundeck OR Django OR Flask)',
    # Generative AI / LLMs
    '("generative AI" OR "large language model" OR "LLM" OR "prompt engineering" OR "RAG" OR LangChain OR "vector database" OR "semantic search" OR Claude OR "conversational AI" OR "AI model")',
    # AI agents / automation
    '("AI agent" OR "agentic AI" OR "AI workflow" OR "intelligent automation" OR "AI automation" OR "workflow automation" OR "business automation" OR "automated workflow")',
    # LLM application development / integration
    '("LLM application" OR "LLM integration" OR "OpenAI API" OR "ChatGPT" OR "AI chatbot" OR Chatbot OR "AI bot" OR "AI assistant" OR "AI integration" OR "AI SaaS")',
    # No-code / low-code automation tools
    '(Zapier OR "Make.com" OR n8n OR Airtable OR "Slack automation" OR "Google Sheets automation" OR "API integration" OR "CRM automation" OR "marketing automation" OR "webhook automation")',
    # Document / enterprise AI
    '("document AI" OR "enterprise AI" OR "AI-powered" OR "AI platform" OR "business process automation" OR "SaaS integration" OR "AI tools")',
    # Cloud data engineering (general)
    '("cloud data engineer" OR "AWS data engineer" OR "Azure data engineer" OR "GCP data engineer" OR "cloud data warehouse" OR "cloud ETL")',
    # Data integration / transformation / lakehouse
    '("data integration" OR "data extraction" OR "data transformation" OR "data preprocessing" OR "data lake" OR dbt)',
]


def build_search_urls(single_url=None) -> list:
    """Return the list of search URLs to scrape.

    With `single_url` (the --url override) returns just that one; otherwise
    every SEARCH_QUERIES entry, URL-encoded onto SEARCH_BASE.
    """
    if single_url:
        return [single_url]
    for q in SEARCH_QUERIES:
        if len(q) > 200:
            logging.warning("Search query exceeds 200 chars (%d): %s", len(q), q)
    return [CATEGORY_URL] + [f"{SEARCH_BASE}&q={quote(q, safe='')}" for q in SEARCH_QUERIES]


# Backward-compatible single-URL alias (used by the dev captcha test scripts).
DEFAULT_URL = CATEGORY_URL
TABLE = "job_search_results"

# Route all browser traffic through the local Cloudflare WARP SOCKS5 proxy.
# Override via the SCRAPER_PROXY env var (set it empty to disable proxying).
PROXY = os.environ.get("SCRAPER_PROXY", "socks5://127.0.0.1:1080")

TILE_SELECTOR = "article[data-test='JobTile']"
TILE_TIMEOUT_S = 45
CLOUDFLARE_TIMEOUT_S = 90
# Max page-load attempts within a single run. On a bad Cloudflare day the
# challenge can reset a few times before passing; retry up to SEARCH_MAX_RETRIES
# (default 5 - the same ceiling the detail scraper uses) before reporting
# failure. Override via the SEARCH_MAX_RETRIES env var.
try:
    SEARCH_MAX_RETRIES = max(1, int(os.environ.get("SEARCH_MAX_RETRIES", "5")))
except (TypeError, ValueError):
    SEARCH_MAX_RETRIES = 5
WINDOW_SIZES = [(1366, 768), (1440, 900), (1536, 864), (1280, 800), (1920, 1080)]

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    job_id                TEXT PRIMARY KEY,
    title                 TEXT,
    posted_time           TEXT,
    estimated_posted_time TIMESTAMP,
    job_type              TEXT,
    hourly_rate           TEXT,
    budget                TEXT,
    experience_level      TEXT,
    duration              TEXT,
    skills                TEXT,
    apply_link            TEXT,
    ingested_at           TIMESTAMP,
    weekday               TEXT,
    retry_count           INTEGER NOT NULL DEFAULT 0  -- detail-scraper retry ceiling
)
"""

INSERT_SQL = f"""
INSERT OR IGNORE INTO {TABLE}
    (job_id, title, posted_time, estimated_posted_time, job_type, hourly_rate,
     budget, experience_level, duration, skills, apply_link, ingested_at, weekday)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        # The cron wrapper redirects stdout/stderr to cron.log; keep one sink.
        handlers=[logging.StreamHandler(sys.stdout)],
    )


# ---------------------------------------------------------------------------
# Slack alerts (stdlib only - no new dependency)
# ---------------------------------------------------------------------------
def _sort_new_jobs(jobs: list) -> list:
    """Return new jobs newest-first by estimated posted time.

    ISO timestamps sort chronologically as strings; jobs without a parseable
    time sort last (they carry no recency signal).
    """
    return sorted(
        jobs,
        key=lambda j: (j.get("estimated_posted_time") or "") or "0000-01-01T00:00:00Z",
        reverse=True,
    )


def _format_job_line(job: dict) -> str:
    """One alert line for a new job, e.g.:

        Posted 2 hours ago [Senior Azure Data Engineer](<apply-link>) - Rate $40.00 - $60.00

    The title text carries the apply link; the rate is the hourly rate range
    (or the fixed budget, marked as such, when there is no hourly rate).
    """
    posted = (job.get("posted_time") or "").strip()
    title = (job.get("title") or "").strip()
    link = (job.get("apply_link") or "").strip()
    rate = (job.get("hourly_rate") or "").strip()
    # Upwork may return either "17 minutes ago" or "Posted 17 minutes ago".
    # Normalize both forms so the alert never says "Posted Posted ...".
    posted_label = posted if re.match(r"^posted\b", posted, re.IGNORECASE) else (
        f"Posted {posted}" if posted else ""
    )
    if not rate:
        budget = (job.get("budget") or "").strip()
        if budget:
            rate = f"{budget} (fixed)"
    bits = []
    if posted_label:
        bits.append(posted_label)
    if title and link:
        # Slack mrkdwn links use <url|label>; Markdown [label](url) is shown
        # literally by Slack instead of making the title clickable.
        bits.append(f"<{link}|{title}>")
    elif title:
        bits.append(title)
    elif link:
        bits.append(link)
    line = " ".join(bits)
    if rate:
        line += f" - Rate {rate}"
    line += _match_suffix(job)
    return line


def _match_suffix(job: dict) -> str:
    """Append the profile-match and applied suffix, e.g. ' - Usman Umer (75%) - Applied'.

    - Best profile with score:  - Usman Umer (75%)
    - Close second:             - Usman Umer (75%) or Mohsin I. (70%)
    - Below the relevancy floor: - No match
    - Applied within the lookback window: - Applied (appended last)
    - Otherwise:                 - Not Applied
    """
    bits = []
    name = (job.get("profile") or "").strip()
    if name:
        score = job.get("score")
        s = f"{name} ({score}%)" if score is not None else name
        second = (job.get("second_profile") or "").strip()
        if second:
            s2 = job.get("second_score")
            s += f" or {second} ({s2}%)" if s2 is not None else f" or {second}"
        bits.append(s)
    else:
        bits.append("No match")
    bits.append("Applied" if job.get("applied") else "Not Applied")
    return " - " + " - ".join(bits) if bits else ""


def _build_search_alert(stats: dict, exit_code: int, pipeline: bool = False) -> str:
    """Build the search alert, optionally using the pipeline wording.

    Pipeline mode is sent immediately after search completes, before the
    slower detail pass starts. The detail scraper then posts its own alert.
    """
    if pipeline:
        if exit_code != 0:
            return (
                "❌ Upwork scraper run\n"
                f"• Search: ❌ FAILED ({stats.get('error') or 'unknown error'})"
            )
        n = stats["inserted"]
        lines = [
            "✅ Upwork scraper run",
            (
                f"• Search: {n} new job{'s' if n != 1 else ''} scraped and inserted into the DB."
                if n
                else "• Search: no new jobs this run."
            ),
        ]
    else:
        if exit_code != 0:
            return f"❌ Upwork search scraper FAILED: {stats.get('error') or 'unknown error'}"
        n = stats["inserted"]
        lines = [
            (
                "✅ Upwork search scraper: No new jobs found this run."
                if n == 0
                else f"✅ Upwork search scraper: {n} new job{'s' if n != 1 else ''} scraped and inserted into the DB."
            )
        ]

    lines.extend(_format_job_line(j) for j in _sort_new_jobs(stats.get("new_jobs", [])))
    return "\n".join(lines)


def _slack_escape(value: str) -> str:
    """Escape text used inside a Slack mrkdwn block."""
    return (value or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _job_rate(job: dict) -> str:
    rate = (job.get("hourly_rate") or "").strip()
    if not rate:
        budget = (job.get("budget") or "").strip()
        if budget:
            rate = f"{budget} (fixed)"
    return rate or "Not specified"


def _job_profile_label(job: dict) -> str:
    name = (job.get("profile") or "").strip()
    if not name:
        return "No match"
    score = job.get("score")
    label = f"{name} ({score}%)" if score is not None else name
    second = (job.get("second_profile") or "").strip()
    if second:
        second_score = job.get("second_score")
        label += (
            f" or {second} ({second_score}%)"
            if second_score is not None else f" or {second}"
        )
    return label


def _build_search_blocks(stats: dict, exit_code: int) -> list:
    """Build a visual, table-like Block Kit alert while retaining text fallback.

    Slack webhooks do not support native tables. One section per job gives a
    readable row/card on desktop and mobile, while keeping the title link
    clickable and exposing Posted, Rate, Profile, and Applied as fields.
    """
    if exit_code != 0:
        return []
    jobs = _sort_new_jobs(stats.get("new_jobs", []))
    n = stats.get("inserted", 0)
    summary = (
        f"{n} new job{'s' if n != 1 else ''} scraped and inserted into the DB."
        if n else "No new jobs this run."
    )
    blocks = [{
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": f"*✅ Upwork scraper run*\n*Search:* {_slack_escape(summary)}",
        },
    }]
    for job in jobs[:49]:  # Slack limits a message to 50 blocks.
        title = _slack_escape((job.get("title") or "Untitled job").strip())
        link = (job.get("apply_link") or "").strip()
        title_text = f"<{link}|{title}>" if link else title
        posted = (job.get("posted_time") or "Not specified").strip()
        applied = "Yes" if job.get("applied") else "No"
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*{title_text}*"},
            "fields": [
                {"type": "mrkdwn", "text": f"*Posted*\n{_slack_escape(posted)}"},
                {"type": "mrkdwn", "text": f"*Rate*\n{_slack_escape(_job_rate(job))}"},
                {"type": "mrkdwn", "text": f"*Profile*\n{_slack_escape(_job_profile_label(job))}"},
                {"type": "mrkdwn", "text": f"*Applied*\n{applied}"},
            ],
        })
    if len(jobs) > 49:
        blocks.append({
            "type": "context",
            "elements": [{
                "type": "mrkdwn",
                "text": f"{len(jobs) - 49} additional jobs are included in the text fallback.",
            }],
        })
    return blocks


def send_slack_alert(stats: dict, exit_code: int, pipeline: bool = False) -> None:
    """POST a success/failure message to the Slack webhook. Never raises."""
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        logging.info("SLACK_WEBHOOK_URL not set - skipping Slack alert")
        return
    text = _build_search_alert(stats, exit_code, pipeline=pipeline)
    # Keep the compact text alert format. Slack's incoming webhook renders
    # this reliably and preserves the clickable title links.
    payload = json.dumps({"text": text}).encode("utf-8")
    req = urllib.request.Request(
        webhook, data=payload, headers={"Content-Type": "application/json"}
    )
    try:
        record_slack_payload(payload, stats.get("new_jobs") or [])
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                logging.warning("Slack webhook returned HTTP %s", resp.status)
            else:
                logging.info("Slack alert sent (exit %d)", exit_code)
    except Exception as e:
        logging.warning("Slack alert failed: %s", e)


def write_search_report(path: str, exit_code: int, stats: dict) -> None:
    """Write a JSON report for diagnostics and run inspection. Never raises.

    The hourly pipeline also sends the search Slack alert immediately; the
    report is retained as a small machine-readable record of that pass.
    """
    report = {
        "exit_code": exit_code,
        "inserted": stats.get("inserted", 0),
        "jobs": [j for j in stats.get("new_jobs", []) if j.get("job_id")],
        "error": stats.get("error", ""),
    }
    try:
        with open(path, "w") as f:
            json.dump(report, f)
    except OSError as e:
        logging.warning("Could not write search report %s: %s", path, e)


# ---------------------------------------------------------------------------
# Driver setup
#
# Visible mode: a stock UC launch passes the Cloudflare challenge in ~3s.
# Headless mode: the default headless fingerprint ("HeadlessChrome" UA and an
# 800x600 viewport) gets flagged and the challenge never resolves, so we send
# a real, platform-matched Chrome UA and a desktop-sized viewport - that
# combination passed live with all 50 tiles loading.
# ---------------------------------------------------------------------------
def chrome_major_version() -> str:
    """Return the installed Chrome major version, e.g. '151'."""
    try:
        exe = uc.find_chrome_executable()
        out = subprocess.run([exe, "--version"], capture_output=True, text=True, timeout=10)
        m = re.search(r"(\d+)\.\d+\.\d+\.\d+", (out.stdout or "") + (out.stderr or ""))
        if m:
            return m.group(1)
    except Exception:
        pass
    return "151"  # fallback - Chrome 151 (2026) current in this environment


def build_user_agent() -> str:
    """A real Chrome UA string matching this OS, with the installed major version."""
    ver = chrome_major_version()
    if sys.platform.startswith("linux"):
        plat = "X11; Linux x86_64"
    elif sys.platform == "darwin":
        plat = "Macintosh; Intel Mac OS X 10_15_7"
    else:
        plat = "Windows NT 10.0; Win64; x64"
    return f"Mozilla/5.0 ({plat}) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{ver}.0.0.0 Safari/537.36"


class _StealthOptions(uc.ChromeOptions):
    """ChromeOptions that never carries --no-sandbox.

    undetected-chromedriver 3.5.5 appends --no-sandbox unconditionally in
    Chrome.__init__ - a flag no real browser ever has, which makes Chrome show
    the 'You are using an unsupported command-line flag: --no-sandbox'
    infobar. We drop it here; create_driver() only re-enables it (as a real
    --no-sandbox launch) if Chrome refuses to start without it, e.g. when
    running as root or on a kernel without unprivileged user namespaces.
    """

    def add_argument(self, argument: str):
        if argument == "--no-sandbox":
            return self
        return super().add_argument(argument)


def _launch(headless: bool, with_no_sandbox: bool) -> uc.Chrome:
    opts = _StealthOptions()
    # Hide Chrome's AutomationControlled blink feature. Without it the browser
    # fingerprint reads as automated and Cloudflare's Turnstile rejects even
    # human-like clicks. Chrome shows an 'unsupported command-line flag'
    # infobar for this - that warning is cosmetic; the flag itself is required.
    opts.add_argument("--disable-blink-features=AutomationControlled")
    # Chrome renderer tabs can crash when /dev/shm is small (common on VPSes).
    # Keep the browser sandboxed by default; --no-sandbox is only supplied by
    # create_driver()'s explicit fallback below when the sandbox cannot start.
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--renderer-process-limit=2")
    opts.add_argument(f"--user-agent={build_user_agent()}")
    # Open the Default profile directly. On machines whose Chrome is managed by
    # an enterprise/cloud policy (e.g. ShowProfilePickerOnStartup), a fresh
    # launch otherwise opens the Chrome profile-selection page first, which can
    # stall automation - --profile-directory=Default bypasses it.
    opts.add_argument("--profile-directory=Default")
    opts.add_argument("--no-first-run")
    opts.add_argument("--no-default-browser-check")
    if PROXY:
        opts.add_argument(f"--proxy-server={PROXY}")
    # Optional localhost-only CDP port so a debugger can attach to the live
    # Chrome (e.g. SCRAPER_DEBUG_PORT=37749). Chrome binds remote debugging to
    # 127.0.0.1 by default, so nothing is exposed remotely.
    dbg = os.environ.get("SCRAPER_DEBUG_PORT")
    if dbg:
        opts.add_argument(f"--remote-debugging-port={dbg}")
    if headless:
        opts.add_argument("--window-size=1920,1080")  # headless default 800x600 is a tell
    # GPU-less servers: Upwork's Cloudflare Turnstile (2026) needs a WebGPU
    # adapter to mount its widget, and Chrome exposes none by default without a
    # hardware GPU. On Linux only, unlock the software adapters (SwiftShader /
    # Mesa llvmpipe) via Dawn's blocklist override so the widget can render.
    if sys.platform.startswith("linux"):
        for flag in (
            "--enable-unsafe-webgpu",
            "--enable-features=Vulkan",
            "--use-angle=vulkan",
            "--disable-vulkan-surface",
            "--ignore-gpu-blocklist",
            "--disable-gpu-sandbox",
            "--enable-dawn-features=allow_unsafe_apis,disable_adapter_blocklist",
            "--disable-dawn-features=disallow_unsafe_apis",
        ):
            opts.add_argument(flag)
    # Pin the chromedriver major to the installed Chrome major: uc's auto mode
    # grabs the *latest stable* driver (can be a milestone ahead of the
    # installed Chrome and refuse to launch), while version_main=<major>
    # fetches the matching minor via latest-versions-per-milestone.
    # no_sandbox=False stops uc from adding --no-sandbox/--test-type itself;
    # _StealthOptions above swallows the one uc 3.5.5 still injects blindly.
    driver = uc.Chrome(
        options=opts, headless=headless,
        version_main=int(chrome_major_version()), no_sandbox=with_no_sandbox,
    )
    driver.set_page_load_timeout(60)
    driver.implicitly_wait(2)
    if not headless:
        w, h = random.choice(WINDOW_SIZES)
        try:
            driver.set_window_size(w, h)  # after launch - not fingerprinttable
        except WebDriverException:
            pass
    return driver


def create_driver(headless: bool = True) -> uc.Chrome:
    """
    Launch Chrome as cleanly as possible, with a safe fallback.

    First try a stock sandboxed launch (no --no-sandbox - a real browser never
    runs with it, and it makes Chrome show the 'unsupported command-line flag'
    infobar). If the sandbox can't start (root user, container, restricted
    kernel), retry once with --no-sandbox so automation still works.
    """
    try:
        return _launch(headless, with_no_sandbox=False)
    except Exception as e:
        logging.warning(
            "Chrome refused to start with the sandbox enabled (%s) - "
            "retrying with --no-sandbox", e
        )
        return _launch(headless, with_no_sandbox=True)


def is_tab_crash_error(exc: BaseException) -> bool:
    """Return True for Chrome/WebDriver errors that invalidate the tab."""
    text = str(exc).lower()
    return "tab crashed" in text or "tab has crashed" in text


def _process_tree(pid: int) -> set[int]:
    """Return a Linux process tree rooted at pid without broad process kills."""
    if not sys.platform.startswith("linux") or pid <= 1:
        return set()
    pending = [pid]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen or current <= 1:
            continue
        seen.add(current)
        try:
            children = Path(f"/proc/{current}/task/{current}/children").read_text().split()
            pending.extend(int(child) for child in children)
        except (FileNotFoundError, PermissionError, ValueError, OSError):
            continue
    return seen


def close_driver(driver: uc.Chrome, reason: str = "") -> None:
    """Quit a driver and, only if needed, clean up its tracked process tree."""
    if driver is None:
        return
    service_pid = None
    try:
        process = getattr(getattr(driver, "service", None), "process", None)
        service_pid = getattr(process, "pid", None)
    except Exception:
        pass

    try:
        driver.quit()
    except Exception as exc:
        logging.warning("Chrome cleanup failed%s: %s", f" ({reason})" if reason else "", exc)

    if not service_pid or service_pid == os.getpid():
        return
    survivors = _process_tree(service_pid)
    if not survivors:
        return
    logging.warning("Cleaning %d tracked Chrome process(es)%s", len(survivors),
                    f" after {reason}" if reason else "")
    for pid in sorted(survivors, reverse=True):
        try:
            os.kill(pid, 15)
        except (ProcessLookupError, PermissionError, OSError):
            pass
    time.sleep(0.2)
    for pid in sorted(survivors, reverse=True):
        try:
            os.kill(pid, 9)
        except (ProcessLookupError, PermissionError, OSError):
            pass


CF_RESPONSE_SELECTOR = 'input[name="cf-turnstile-response"]'


def _cf_verified(driver: uc.Chrome) -> bool:
    """True once Cloudflare's hidden turnstile response input carries a token.

    The response input normally sits in the light DOM, but on some layouts it
    is behind a closed shadow root - fall back to piercing via CDP.
    """
    try:
        val = driver.execute_script(
            "var e = document.querySelector('%s'); return e ? e.value : '';" % CF_RESPONSE_SELECTOR
        )
        if val:
            return True
    except Exception:
        pass
    try:
        driver.execute_cdp_cmd("DOM.enable", {})
        doc = driver.execute_cdp_cmd("DOM.getDocument", {"depth": 1, "pierce": True})
        root_id = doc["root"]["nodeId"]
        q = driver.execute_cdp_cmd("DOM.querySelector", {
            "nodeId": root_id, "selector": CF_RESPONSE_SELECTOR, "pierce": True})
        node_id = q.get("nodeId")
        if node_id and node_id > 0:
            val = driver.execute_cdp_cmd("DOM.getAttribute", {
                "nodeId": node_id, "name": "value"})
            return bool(val.get("value"))
    except Exception:
        pass
    return False


_CF_FRAME_JS = """
(function(){
  const find = function(root){
    for (const el of root.querySelectorAll('*')) {
      const role = el.getAttribute && el.getAttribute('role');
      const cls = (el.className || '').toString();
      if (role === 'checkbox' || el.id === 'box' || /ctp-checkbox/.test(cls)) {
        const r = el.getBoundingClientRect();
        if (r && r.width > 0 && r.height > 0 && r.width <= 200) {
          return [Math.round(r.x + r.width / 2), Math.round(r.y + r.height / 2)];
        }
      }
      if (el.shadowRoot) { const p = find(el.shadowRoot); if (p) return p; }
    }
    return null;
  };
  return find(document);
})()
"""


def _cf_checkbox_position(driver: uc.Chrome):
    """Locate a rendered Cloudflare checkbox; returns [x, y] or None.

    On Upwork 2026 the Turnstile checkbox lives inside a *closed* shadow root
    inside a cross-origin iframe (challenges.cloudflare.com), so plain DOM
    walks and open-shadow traversal can't see it, and Selenium can't reach the
    cross-origin frame at all. We pierce closed shadow roots via CDP
    (DOM.getDocument + DOM.querySelector with pierce=True) to find the widget
    iframe, then return the checkbox area on the left of its ~300x65 bar.
    """
    # Strategy 1: plain DOM / open shadow roots (cheap, catches classic layouts)
    try:
        pos = driver.execute_script(_CF_FRAME_JS)
        if pos:
            return pos
    except Exception:
        pass

    # Strategy 2: accessibility tree -> Turnstile widget iframe rect.
    # DOM.getDocument(pierce=True) does NOT expose *closed* shadow roots (the
    # widget hides behind one), but the AX tree does: the widget iframe shows up
    # with name "Widget containing a Cloudflare security challenge" and its
    # backendDOMNodeId gives us its on-screen rect via DOM.getBoxModel. The
    # checkbox label sits ~1/3 across the ~300px widget bar.
    try:
        driver.execute_cdp_cmd("Accessibility.enable", {})
        tree = driver.execute_cdp_cmd("Accessibility.getFullAXTree", {})
        for node in tree.get("nodes", []):
            name = node.get("name", {}).get("value", "")
            if "security challenge" in name or "cf-chl-widget" in name:
                backend = node.get("backendDOMNodeId")
                if not backend:
                    continue
                box = driver.execute_cdp_cmd("DOM.getBoxModel", {"backendNodeId": backend})
                quad = box.get("model", {}).get("content")
                if not quad:
                    continue
                xs = [quad[0], quad[2], quad[4], quad[6]]
                ys = [quad[1], quad[3], quad[5], quad[7]]
                left, top = min(xs), min(ys)
                width, height = max(xs) - left, max(ys) - top
                # The checkbox square sits at the FAR LEFT of the ~300px widget
                # bar (~13px padding + ~28px box => center ~left+26). Clicking
                # left+0.33*width lands on the 'Verify you are human' label and
                # the challenge never resolves (verified empirically: the real
                # X-click that passed used screen (522,475) = viewport left+26).
                return [int(left + 26), int(top + height * 0.5)]
    except Exception as e:
        logging.debug("AX widget lookup failed: %s", e)

    # Strategy 3: legacy fallback - plain iframe lookup
    try:
        frames = driver.find_elements(By.TAG_NAME, "iframe")
        for frame in frames:
            fr = frame.get_attribute("src") or ""
            frect = frame.rect
            if "challenges.cloudflare.com" in fr or "turnstile" in fr:
                return [int(frect["x"] + 35), int(frect["y"] + frect["height"] / 2)]
    except Exception:
        pass
    return None


def _viewport_to_screen(driver, vx: int, vy: int):
    """Convert page-viewport coords to X11 screen coords for the current window.

    screen = window origin + browser chrome (tab bar, omnibox, infobar) +
    viewport. The chrome strip is measured live via outerHeight - innerHeight
    so it stays correct even when the 'unsupported flag' infobar toggles.
    """
    try:
        m = driver.execute_script(
            "return {sx: window.screenX, sy: window.screenY,"
            " chrome: window.outerHeight - window.innerHeight};"
        )
        return int(m["sx"] + vx), int(m["sy"] + m["chrome"] + vy)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Low-level X11 input via xdotool. A real mouse walks to the target in eased,
# slightly curved steps with jitter - never an instant teleport, which
# Turnstile's behaviour model flags as automation.
# ---------------------------------------------------------------------------
def _human_move_mouse(tx: int, ty: int) -> None:
    """Move the real X11 pointer to (tx, ty) like a person would.

    Reads the current cursor position and walks there in eased, slightly
    curved steps with jitter - never a teleport. Instant 1-step jumps are a
    classic automation tell and Turnstile's behaviour model picks up on them.
    """
    try:
        out = subprocess.run(["xdotool", "getmouselocation"],
                             check=False, capture_output=True, text=True, timeout=5)
        m = re.search(r"x:(-?\d+)\s+y:(-?\d+)", out.stdout or "")
        if not m:
            return
        cx, cy = int(m.group(1)), int(m.group(2))
    except Exception:
        return
    dx, dy = tx - cx, ty - cy
    dist = math.hypot(dx, dy)
    if dist < 3:
        return
    steps = max(5, min(16, int(dist / 35) + random.randint(1, 4)))
    amp = min(16.0, max(3.0, dist * 0.12))  # wobble scales with distance
    for i in range(1, steps + 1):
        t = i / steps
        eased = 1 - (1 - t) ** 2          # ease-out: glide in near the target
        wobble = math.sin(t * math.pi) * random.uniform(-amp, amp)
        x = int(cx + dx * eased + wobble)
        y = int(cy + dy * eased + random.uniform(-2, 2))
        try:
            subprocess.run(["xdotool", "mousemove", str(x), str(y)],
                           check=False, capture_output=True, timeout=5)
        except Exception:
            break
        time.sleep(random.uniform(0.02, 0.06))


def _human_click(tx: int, ty: int) -> bool:
    """One human-style click: travel there, hover, micro-aim, press."""
    _human_move_mouse(tx, ty)
    time.sleep(random.uniform(0.5, 1.2))  # rest the cursor on the box
    try:
        subprocess.run(["xdotool", "mousemove",
                        str(tx + random.randint(-3, 3)),
                        str(ty + random.randint(-3, 3))],
                       check=False, capture_output=True, timeout=5)
        time.sleep(random.uniform(0.15, 0.4))  # final aim adjust
        subprocess.run(["xdotool", "click", "1"],
                       check=False, capture_output=True, timeout=5)
        return True
    except Exception as e:
        logging.warning("xdotool click failed: %s", e)
        return False


def _click_cf_checkbox(driver: uc.Chrome, x: int, y: int) -> bool:
    """Click the Turnstile checkbox slowly, the way a person actually does.

    Returns True once Cloudflare's hidden cf-turnstile-response input is
    filled. When running visible on X11 we click with a REAL pointer via
    xdotool: Turnstile treats CDP-synthesized Input events as automation and
    never resolves (verified 2026-08 - CDP clicks failed at the exact same
    coordinates where a real X click passed). CDP Input is only the fallback
    for headless / no-display runs.

    Pacing matters more than coordinates: a burst of quick clicks reads as
    automation and Turnstile keeps re-challenging (observed manually: 3-4
    fast clicks did nothing, then a single click *after waiting* passed). So
    we click once, wait and watch like a person, and only re-aim after a
    patient pause. Never more than a few attempts per round - the outer
    wait_out_cloudflare loop retries later anyway.
    """
    if sys.platform.startswith("linux") and os.environ.get("DISPLAY"):
        pos = _viewport_to_screen(driver, x, y)
        if pos:
            # The widget mounts with a brief spinner - let it settle before
            # aiming. Verified: clicks fired instantly never resolved, a
            # delayed one did.
            time.sleep(random.uniform(3.0, 4.5))
            for attempt in range(3):
                if not _human_click(pos[0], pos[1]):
                    return False
                # A human clicks, then watches the box for a few seconds.
                # Give Turnstile the same patience before judging the result.
                time.sleep(random.uniform(3.5, 6.0))
                if _cf_verified(driver):
                    logging.info(
                        "Cloudflare verified after xdotool click (%d, %d)",
                        pos[0], pos[1])
                    return True
                # Not verified - move the cursor away and think, like a
                # person who needs to try again, then re-locate the box
                # (Turnstile may have re-rendered it).
                _human_move_mouse(pos[0] + random.randint(-90, 90),
                                  pos[1] + random.randint(-60, 60))
                time.sleep(random.uniform(1.5, 3.5))
                fresh = _cf_checkbox_position(driver)
                if fresh:
                    p2 = _viewport_to_screen(driver, *fresh)
                    if p2:
                        pos = p2
            return False
    # CDP fallback (headless / no X display): same patient cadence, one
    # click at a time with a real pause before judging.
    for attempt in range(3):
        for action in ("mousePressed", "mouseReleased"):
            try:
                driver.execute_cdp_cmd("Input.dispatchMouseEvent", {
                    "type": action, "x": x, "y": y,
                    "button": "left", "clickCount": 1,
                })
            except Exception:
                pass
            time.sleep(random.uniform(0.05, 0.12))
        time.sleep(random.uniform(3.0, 5.0))
        if _cf_verified(driver):
            logging.info("Cloudflare verified after clicking (%d, %d)", x, y)
            return True
        fresh = _cf_checkbox_position(driver)
        if fresh:
            x, y = fresh
        time.sleep(random.uniform(1.5, 3.5))
    return False


def wait_out_cloudflare(driver: uc.Chrome, timeout: int = CLOUDFLARE_TIMEOUT_S) -> None:
    """Resolve the 'Just a moment...' challenge.

    A clean browser auto-passes; when it does not, Turnstile may render an
    interactive checkbox (main DOM, shadow DOM, or cross-origin iframe). If it
    renders, click it and wait for the hidden cf-turnstile-response input to be
    filled. Falls back to polling the page title.
    """
    start = time.time()
    last_click_attempt = 0.0
    while time.time() - start < timeout:
        if _cf_verified(driver):
            return
        try:
            if "Just a moment" not in driver.title:
                return
        except WebDriverException as e:
            if is_tab_crash_error(e):
                raise
            return

        # The interactive checkbox mounts late and intermittently - re-look
        # for it every few seconds instead of clicking only once.
        if time.time() - last_click_attempt > 5:
            last_click_attempt = time.time()
            pos = _cf_checkbox_position(driver)
            if pos:
                logging.info("Cloudflare checkbox found at %s - clicking", pos)
                _click_cf_checkbox(driver, *pos)
        time.sleep(2)
    logging.warning("Cloudflare challenge did not auto-resolve within %ds", timeout)


def dismiss_cookie_banner(driver: uc.Chrome) -> None:
    try:
        selectors = [
            "button#onetrust-accept-btn-handler",
            "button[data-test='cookie-accept']",
            "//button[contains(text(), 'Accept')]",
            "//button[contains(text(), 'Allow')]",
        ]
        for selector in selectors:
            btns = (
                driver.find_elements(By.XPATH, selector)
                if selector.startswith("//")
                else driver.find_elements(By.CSS_SELECTOR, selector)
            )
            if btns:
                driver.execute_script("arguments[0].click();", btns[0])
                time.sleep(random.uniform(0.5, 1.0))
                return
    except WebDriverException:
        pass


# ---------------------------------------------------------------------------
# Text helpers
# ---------------------------------------------------------------------------
def normalize_ws(s: str) -> str:
    return re.sub(r"\s+", " ", s or "").strip()


def safe_text(el) -> str:
    try:
        return normalize_ws(el.text)
    except Exception:
        return ""


def text_content(el) -> str:
    try:
        return normalize_ws(el.get_attribute("textContent"))
    except Exception:
        return ""


# ---------------------------------------------------------------------------
# Time parsing & filtering (cron feed freshness)
# ---------------------------------------------------------------------------
REL_TIME_RE = re.compile(r"(\d+)\s+(second|minute|hour)s?\s+ago", re.IGNORECASE)
# Any unit coarser than "hour" is older than this hourly feed, so filter it out.
# Covers "yesterday", "N day(s) ago", "a day ago", "N week(s) ago", "last week",
# "N month(s) ago", "last month", "N quarter(s) ago", "last quarter",
# "N year(s) ago", "last year".
OLD_TIME_RE = re.compile(
    r"\b(?:a|an|one|\d+)\s+(?:day|week|month|quarter|year)s?\s+ago\b"
    r"|\b(?:day|week|month|quarter|year)s?\s+ago\b"
    r"|\blast\s+(?:week|month|quarter|year)\b"
    r"|\byesterday\b",
    re.IGNORECASE,
)


def parse_posted_time(posted_text: str, now: datetime) -> tuple:
    """
    Returns (keep: bool, estimated_dt: datetime|None).

    * 'yesterday' / 'N day(s)/week(s)/month(s)/quarter(s)/year(s) ago' /
      'last week/month/quarter/year' -> keep=False (job filtered out)
    * 'N second(s)/minute(s)/hour(s) ago' -> keep=True, estimated = now - delta
    * 'just now' / unparseable     -> keep=True, estimated = None or now
    """
    t = (posted_text or "").lower()
    if OLD_TIME_RE.search(t):
        return False, None
    m = REL_TIME_RE.search(t)
    if m:
        n = int(m.group(1))
        unit = m.group(2).lower()
        if unit.startswith("sec"):
            delta = timedelta(seconds=n)
        elif unit.startswith("min"):
            delta = timedelta(minutes=n)
        else:
            delta = timedelta(hours=n)
        return True, now - delta
    if "just now" in t or "moments ago" in t:
        return True, now
    # Unknown phrasing - keep the job but we can't estimate a time.
    return True, None


def transform_row(row: dict, now: datetime) -> dict | None:
    """Map a raw tile row onto the DB schema; return None if the job is filtered out."""
    keep, estimated = parse_posted_time(row["posted_time"], now)
    if not keep:
        logging.info("  SKIP (too old): %s | %s", row["title"], row["posted_time"])
        return None

    # Post-scrape hourly-rate floor. Applies ONLY to jobs that state an hourly
    # rate; jobs without a rate (or with a fixed budget) are always kept so we
    # don't miss the ones the old hourly_rate=15- URL filter used to hide.
    hourly = (row.get("hourly_rate") or "").strip()
    if hourly:
        rate_matches = [float(m) for m in re.findall(r"\d+(?:\.\d+)?", hourly)]
        if rate_matches and min(rate_matches) < SEARCH_MIN_HOURLY_RATE:
            logging.info(
                "  SKIP (rate below $%g): %s | %s",
                SEARCH_MIN_HOURLY_RATE, row["title"], hourly,
            )
            return None

    estimated_iso = estimated.strftime("%Y-%m-%dT%H:%M:%SZ") if estimated else None
    ingested = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    weekday = (estimated or now).strftime("%A")  # weekday of posting, else of ingestion

    return {
        "job_id": row["job_uid"],
        "title": row["title"],
        "posted_time": row["posted_time"],
        "estimated_posted_time": estimated_iso,
        "job_type": row["job_type"],
        "hourly_rate": row["hourly_rate"],
        "budget": row["budget"],
        "experience_level": row["experience_level"],
        "duration": row["duration"],
        "skills": row["skills"],
        "apply_link": row["apply_link"],
        "ingested_at": ingested,
        "weekday": weekday,
    }


# ---------------------------------------------------------------------------
# Tile extraction
# ---------------------------------------------------------------------------
def apply_link_from_tile(art) -> str:
    """
    Build the apply URL from the tile's numeric id token.

    Title-link href on a highlighted query looks like
        /jobs/span-class-highlight-span-Trading-Robot_~<JOB_ID>/?referrer_url_path=...
    The slug part is mangled by Upwork's slugifier (it slugifies the raw
    <span class="highlight"> markup) and 404s on the apply route, so use the
    trailing ~<numeric-id> token, which Upwork resolves fine:
        https://www.upwork.com/freelance-jobs/apply/~<JOB_ID>
    """
    href = ""
    try:
        href = art.find_element(By.CSS_SELECTOR, "h2.job-tile-title a").get_attribute("href") or ""
    except Exception:
        pass
    m = re.search(r"~(\d+)", href)
    if m:
        return f"{APPLY_PREFIX}~{m.group(1)}"
    # fallback: article[data-ev-job-uid] -> numeric token is "02" + uid
    uid = art.get_attribute("data-ev-job-uid") or ""
    if uid:
        return f"{APPLY_PREFIX}~02{uid}"
    return href.split("?")[0]


def extract_tile(art) -> dict:
    row = {c: "" for c in ("title", "apply_link", "job_uid", "posted_time", "job_type",
                           "hourly_rate", "budget", "experience_level", "duration", "skills")}

    # --- title (includes <span class="highlight"> fragments -> textContent) ---
    try:
        row["title"] = text_content(art.find_element(By.CSS_SELECTOR, "h2.job-tile-title a"))
    except Exception:
        pass

    row["apply_link"] = apply_link_from_tile(art)
    row["job_uid"] = art.get_attribute("data-ev-job-uid") or ""

    # --- posted time (note Upwork's typo: "job-pubilshed-date") ---
    try:
        row["posted_time"] = safe_text(
            art.find_element(By.CSS_SELECTOR, 'small[data-test="job-pubilshed-date"]')
        )
    except Exception:
        pass

    # --- job info list: type/rate | experience | duration | budget ---
    try:
        items = art.find_elements(By.CSS_SELECTOR, "ul[data-test='JobInfo'] li")
        info = {li.get_attribute("data-test") or "": li for li in items}

        if "job-type-label" in info:
            raw = text_content(info["job-type-label"])
            if ":" in raw:  # "Hourly: $20.00 - $20.00"
                jt, _, rate = raw.partition(":")
                row["job_type"] = jt.strip()
                row["hourly_rate"] = rate.strip()
            else:  # "Fixed price"
                row["job_type"] = raw

        if "is-fixed-price" in info:  # fixed-budget jobs
            row["budget"] = text_content(
                info["is-fixed-price"].find_element(By.CSS_SELECTOR, "strong.rr-mask")
            )

        if "experience-level" in info:
            row["experience_level"] = text_content(info["experience-level"])

        if "duration-label" in info:  # hourly jobs only
            row["duration"] = text_content(info["duration-label"]).replace("Est. time:", "").strip()
    except Exception as e:
        logging.warning("Job info parse issue: %s", e)

    # --- skills tokens (exclude the "+N more" counter token) ---
    try:
        tokens = [
            t
            for t in (text_content(s) for s in art.find_elements(By.CSS_SELECTOR, "button.air3-token span"))
            if t and not re.fullmatch(r"\+?\d+", t)
        ]
        row["skills"] = "; ".join(tokens)
    except Exception:
        pass

    return row


def scrape_tiles(driver: uc.Chrome, url: str) -> list:
    """Navigate to the search page and extract every job tile. Returns [] on failure."""
    for attempt in range(1, SEARCH_MAX_RETRIES + 1):
        logging.info("Opening search page (attempt %d/%d): %s", attempt, SEARCH_MAX_RETRIES, url)
        try:
            driver.get(url)
        except WebDriverException as e:
            if is_tab_crash_error(e):
                raise
            logging.warning("Navigation failed (attempt %d): %s", attempt, e)
            time.sleep(5)
            continue
        dismiss_cookie_banner(driver)
        wait_out_cloudflare(driver)
        time.sleep(random.uniform(2, 4))

        try:
            WebDriverWait(driver, TILE_TIMEOUT_S).until(
                EC.presence_of_element_located((By.CSS_SELECTOR, TILE_SELECTOR))
            )
        except TimeoutException:
            logging.warning("No job tiles within %ds (attempt %d) - Cloudflare block or page changed?",
                            TILE_TIMEOUT_S, attempt)
            continue

        articles = driver.find_elements(By.CSS_SELECTOR, TILE_SELECTOR)
        if len(articles) < 50:  # nudge lazy rendering, then re-query
            human_scroll(driver, steps=3)
            articles = driver.find_elements(By.CSS_SELECTOR, TILE_SELECTOR)

        if not articles:
            logging.warning("Tile selector matched but no articles found (attempt %d)", attempt)
            continue

        rows = []
        for i, art in enumerate(articles, 1):
            row = extract_tile(art)
            rows.append(row)
            logging.info("  [%d] %s | %s | %s", i, row["title"], row["job_type"], row["apply_link"])
        logging.info("Extracted %d tiles", len(rows))
        return rows

    logging.error("Failed to extract tiles after %d attempts", SEARCH_MAX_RETRIES)
    return []


def human_scroll(driver: uc.Chrome, steps: int = None) -> None:
    steps = steps or random.randint(1, 3)
    for _ in range(steps):
        try:
            driver.execute_script("window.scrollBy(0, arguments[0]);", random.randint(200, 600))
            time.sleep(random.uniform(0.3, 0.8))
        except WebDriverException:
            break


# ---------------------------------------------------------------------------
# Proxy health
# ---------------------------------------------------------------------------
def verify_proxy() -> bool:
    """Verify the configured proxy can reach the internet before Chrome starts."""
    if not PROXY:
        logging.info("SCRAPER_PROXY is empty - proxy check skipped")
        return True

    parsed = urlparse(PROXY)
    try:
        hostname, port = parsed.hostname, parsed.port
    except ValueError:
        hostname, port = None, None
    if not hostname or not port:
        logging.error("Configured scraper proxy is invalid - refusing to start")
        return False

    if parsed.scheme in ("socks5", "socks5h"):
        flag, value = "--socks5-hostname", f"{hostname}:{port}"
    elif parsed.scheme in ("http", "https"):
        flag, value = "--proxy", PROXY
    else:
        logging.error("Unsupported scraper proxy scheme - refusing to start")
        return False

    # Two independent endpoints: api.ipify.org rate-limits (HTTP 429) shared
    # Cloudflare WARP egress IPs, which made a healthy proxy look dead and
    # tripped the fail-closed gate. A 429 on one endpoint is not evidence the
    # proxy is down, so fall back to checkip.amazonaws.com before refusing.
    endpoints = ("https://api.ipify.org", "https://checkip.amazonaws.com")
    last_exc = None
    for endpoint in endpoints:
        command = [
            "curl", "-fsS", "--max-time", "10",
            flag, value,
            endpoint,
        ]
        try:
            result = subprocess.run(
                command, capture_output=True, text=True, timeout=15, check=False
            )
            if result.returncode == 0 and result.stdout.strip():
                logging.info("Proxy preflight passed (%s)", endpoint)
                return True
            logging.warning(
                "Proxy preflight probe failed (%s): curl exit %d%s",
                endpoint, result.returncode,
                f" - {result.stderr.strip()}" if result.stderr.strip() else "",
            )
        except (OSError, subprocess.SubprocessError) as exc:
            last_exc = exc
            logging.warning("Proxy preflight probe error (%s): %s", endpoint, exc)

    if last_exc is not None:
        logging.error("Proxy preflight failed: %s", last_exc)
    logging.error("Proxy preflight failed - refusing to launch Chrome")
    return False


# ---------------------------------------------------------------------------
# Turso / libsql persistence
# ---------------------------------------------------------------------------
def get_client(args):
    """Create a DB client and ensure the table exists. Raises RuntimeError on failure."""
    url = args.db or os.environ.get("TURSO_DATABASE_URL")
    token = args.token or os.environ.get("TURSO_AUTH_TOKEN")
    if not url:
        raise RuntimeError("TURSO_DATABASE_URL is not set (and no --db given)")
    # Turso serves HTTP now; libsql:// (websocket/hrana) gets a 400 handshake.
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    client = create_client_sync(url, auth_token=token or None)
    client.execute(CREATE_TABLE_SQL)
    return client


def fetch_existing_ids(client, ids: list) -> set:
    """Return the subset of ids already present in the table."""
    if not ids:
        return set()
    marks = ",".join("?" for _ in ids)
    rs = client.execute(f"SELECT job_id FROM {TABLE} WHERE job_id IN ({marks})", ids)
    return {r[0] for r in rs.rows}


def _process_rows(client, rows: list, now: datetime) -> tuple:
    """Dedup + transform one page of tiles; returns (kept, skipped, existing).

    Every tile is checked against a batched "already in DB" lookup. We
    deliberately do NOT stop at the first known job: Upwork's keyword feed is
    not strictly newest-first, so a fresh job can appear below an older,
    already-known one (and would be wrongly skipped by an early exit).
    """
    existing_ids = fetch_existing_ids(client, [r.get("job_uid") or "" for r in rows])
    kept, skipped, existing = [], 0, 0
    for r in rows:
        job_id = (r.get("job_uid") or "").strip()
        if job_id and job_id in existing_ids:
            existing += 1
            continue
        t = transform_row(r, now)
        if t is None:
            skipped += 1
        elif not t["job_id"]:
            logging.warning("SKIP (no job id): %s", r["title"])
            skipped += 1
        else:
            kept.append(t)
    return kept, skipped, existing


def insert_rows(client, rows: list) -> int:
    """Insert rows atomically; returns the number attempted (dedup was already done)."""
    if not rows:
        return 0
    # NOTE: libsql-client 0.3.1's TransactionSync.__exit__ closes WITHOUT
    # committing, so we use client.batch() (atomic) instead of a transaction.
    stmts = [
        (
            INSERT_SQL,
            (r["job_id"], r["title"], r["posted_time"], r["estimated_posted_time"],
             r["job_type"], r["hourly_rate"], r["budget"], r["experience_level"],
             r["duration"], r["skills"], r["apply_link"], r["ingested_at"], r["weekday"]),
        )
        for r in rows
    ]
    client.batch(stmts)
    return len(rows)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def _run(args) -> tuple:
    """Run one scrape cycle across all target URLs; returns (exit_code, stats)."""
    stats = {"scraped": 0, "processed": 0, "skipped": 0, "existing": 0,
             "inserted": 0, "new_jobs": [], "error": ""}
    driver = None
    client = None
    try:
        if not verify_proxy():
            stats["error"] = "Proxy preflight failed"
            return 1, stats

        try:
            client = get_client(args)
        except Exception as e:
            logging.error("Could not connect to Turso: %s", e)
            stats["error"] = f"Turso connection failed: {e}"
            return 1, stats

        urls = build_search_urls(args.url)
        now = datetime.now(timezone.utc)
        for i, url in enumerate(urls, 1):
            rows = []
            try:
                if driver is None:
                    driver = create_driver(headless=args.headless)
                    logging.info("Driver ready")
                rows = scrape_tiles(driver, url)
            except WebDriverException as exc:
                if is_tab_crash_error(exc):
                    logging.warning(
                        "Tab crash on query %d/%d - restarting browser and retrying once",
                        i, len(urls),
                    )
                    close_driver(driver, reason="tab crash recovery")
                    driver = create_driver(headless=args.headless)
                    try:
                        rows = scrape_tiles(driver, url)
                    except Exception as e2:
                        logging.warning("Retry failed for query %d: %s", i, e2)
                        rows = []
                else:
                    logging.warning("Scrape failed for query %d/%d: %s", i, len(urls), exc)
                    rows = []
            except Exception as exc:
                logging.warning("Scrape failed for query %d/%d: %s", i, len(urls), exc)
                rows = []

            if not rows:
                logging.warning("No tiles for query %d/%d - continuing", i, len(urls))
                continue

            stats["scraped"] += len(rows)
            kept, skipped, existing = _process_rows(client, rows, now)
            stats["processed"] += len(kept) + skipped + existing
            stats["skipped"] += skipped
            stats["existing"] += existing
            stats["inserted"] += insert_rows(client, kept)
            stats["new_jobs"].extend(
                {
                    "job_id": t["job_id"],
                    "title": t["title"],
                    "apply_link": t["apply_link"],
                    "posted_time": t["posted_time"],
                    "estimated_posted_time": t["estimated_posted_time"],
                    "hourly_rate": t["hourly_rate"],
                    "budget": t["budget"],
                    "skills": t["skills"],
                }
                for t in kept
            )
            logging.info(
                "Query %d/%d: %d new, %d filtered, %d already in DB",
                i, len(urls), len(kept), skipped, existing,
            )

        if stats["scraped"] == 0:
            logging.error("No tiles extracted from any query - nothing to write")
            stats["error"] = "No job tiles extracted (Cloudflare block or page changed?)"
            return 1, stats

        # Enrich new jobs with the best-matching team profile (relevancy
        # score) and an applied flag from the Google Sheet. Fail-open: if the
        # sheet is unreachable, the alert just omits the suffix.
        stats["new_jobs"] = gsheet_matcher.enrich_jobs(stats["new_jobs"])

        print("\n" + "=" * 60)
        print(f"Queries run        : {len(urls)}")
        print(f"Jobs extracted     : {stats['scraped']}")
        print(f"Processed (examined): {stats['processed']}")
        print(f"Filtered (too old) : {stats['skipped']}")
        print(f"Already in DB      : {stats['existing']}")
        print(f"Inserted (new)     : {stats['inserted']}")
        print(f"Table              : {TABLE}")
        print(f"DB                 : {args.db or os.environ.get('TURSO_DATABASE_URL', '?')}")
        logging.info("DONE: %d queries, %d extracted, %d processed, %d filtered, %d already in DB, %d inserted",
                     len(urls), stats["scraped"], stats["processed"],
                     stats["skipped"], stats["existing"], stats["inserted"])
        return 0, stats
    except KeyboardInterrupt:
        stats["error"] = "Interrupted by user"
        return 130, stats
    except Exception as e:
        logging.exception("Fatal error")
        stats["error"] = str(e)
        return 1, stats
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        if driver is not None:
            close_driver(driver, reason="run cleanup")
        logging.info("Cleanup done.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Scrape Upwork search pages into Turso (cron-friendly, dedup).")
    parser.add_argument("--url", default=None,
                        help="scrape only this one Upwork search URL (default: all built-in keyword queries)")
    parser.add_argument("--headless", dest="headless", action="store_true", default=True,
                        help="run Chrome headless (default)")
    parser.add_argument("--visible", dest="headless", action="store_false",
                        help="show a Chrome window (debug / Cloudflare warm-up)")
    parser.add_argument("--db", default=None,
                        help="override TURSO_DATABASE_URL (e.g. 'file:test.db' for local testing)")
    parser.add_argument("--token", default=None,
                        help="override TURSO_AUTH_TOKEN (only needed for remote Turso)")
    parser.add_argument("--report-file", default=None,
                        help="write a JSON run report here while still sending the "
                             "pipeline search alert immediately")
    args = parser.parse_args()

    load_dotenv()  # project-root .env
    global PROXY
    PROXY = os.environ.get("SCRAPER_PROXY", "socks5://127.0.0.1:1080")
    global SEARCH_MAX_RETRIES
    try:
        SEARCH_MAX_RETRIES = max(1, int(os.environ.get("SEARCH_MAX_RETRIES", "5")))
    except (TypeError, ValueError):
        SEARCH_MAX_RETRIES = 5
    setup_logging()
    logging.info("=" * 60)
    logging.info("Upwork search-page scraper -> Turso (headless=%s)", args.headless)

    exit_code, stats = _run(args)
    if args.report_file:
        # Keep the report as a run artifact, but alert immediately instead of
        # waiting for the detail scraper to finish.
        write_search_report(args.report_file, exit_code, stats)
        send_slack_alert(stats, exit_code, pipeline=True)
    else:
        send_slack_alert(stats, exit_code)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
