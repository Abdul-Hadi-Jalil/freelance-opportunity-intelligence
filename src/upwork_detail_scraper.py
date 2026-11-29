#!/usr/bin/env python3
"""
Upwork job-detail scraper -> Turso database (runs after upwork_search_scraper).

Visits the apply pages for jobs that are already in `job_search_results` but
whose details have not been scraped yet, extracts the full job detail (base
fields, features, skills, activity, client), and writes each into a dedicated
`job_details` table. Designed to run right after `upwork_search_scraper.py`
finishes (same cron hour, same Xvfb display), so every freshly-inserted search
row gets its detail page scraped in the same pass.

How it decides what to scrape (dedupe):
    SELECT job_id, apply_link, ... FROM job_search_results
    WHERE apply_link IS NOT NULL AND apply_link != ''
      AND job_id NOT IN (SELECT job_id FROM job_details)
    ORDER BY ingested_at DESC          -- newest-ingested jobs first
    [LIMIT n]

    i.e. exactly the jobs that "don't have details yet". `job_details.job_id`
    is the primary key, so INSERT OR IGNORE makes re-runs duplicate-free.

Result classification (matches the old detail scraper's semantics):
    * success                -> full row inserted with status='success'
    * skipped_private_listing/ skipped_404 / skipped_login
                             -> a minimal row is inserted (status only) so the
                                job is never re-queued - those jobs genuinely
                                have no public detail page.
    * failed_load / error    -> NOT inserted, so the next run retries them.

Storage (Turso):
    Credentials are loaded from the project-root .env file (same keys the
    search scraper uses):
        TURSO_DATABASE_URL
        TURSO_AUTH_TOKEN
    The table `job_details` is auto-created if it does not exist.
    (--db / --token override the env vars, handy for local testing with a
    file: URL.)

Networking / anti-bot + Slack alerts:
    All browser traffic routes through the same Cloudflare WARP SOCKS5 proxy
    (SCRAPER_PROXY, default socks5://127.0.0.1:1080). The Cloudflare Turnstile
    handling, driver launch, tab-crash recovery, cookie-banner dismissal and
    proxy preflight are imported from upwork_search_scraper.py so the two
    scrapers share one tested implementation. A Slack alert (stdlib urllib)
    is sent after every completed run via SLACK_WEBHOOK_URL.

Exit codes (cron-friendly):
    0   = success (rows written, nothing pending, or transient failures retried later)
    1   = fatal error (DB unreachable, launch failure, proxy down, ...)
    130 = interrupted

Usage:
    python upwork_detail_scraper.py                    # headless -> Turso
    python upwork_detail_scraper.py --visible          # window (Xvfb) -> Turso
    python upwork_detail_scraper.py --max-jobs 5       # only first 5 pending
    python upwork_detail_scraper.py --db "file:test.db"  # local libsql test
"""

import argparse
import json
import logging
import os
import random
import re
import sys
import time
import urllib.request
from slack_audit import record_slack_payload
from datetime import datetime, timezone
from html import unescape as html_unescape
from typing import Any, Dict, List, Optional

import undetected_chromedriver as uc
from dotenv import load_dotenv
from libsql_client import create_client_sync
from selenium.common.exceptions import (
    NoSuchElementException,
    TimeoutException,
    WebDriverException,
)
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

# Shared, proven anti-bot / driver / proxy machinery from the search scraper.
import upwork_search_scraper as uss
from upwork_search_scraper import (
    close_driver,
    create_driver,
    dismiss_cookie_banner,
    human_scroll,
    is_tab_crash_error,
    safe_text,
    setup_logging,
    verify_proxy,
    wait_out_cloudflare,
)

APPLY_PREFIX = "https://www.upwork.com/freelance-jobs/apply/"
TABLE = "job_details"

# Route all browser traffic through the local Cloudflare WARP SOCKS5 proxy.
PROXY = os.environ.get("SCRAPER_PROXY", "socks5://127.0.0.1:1080")

DETAIL_TIMEOUT_S = 40
PAUSE = (1.5, 3.5)  # (lo, hi) seconds of delay before each page load

# Max transient failures (Cloudflare, page timeout, tab crash) before a job is
# given up on permanently. We scrape logged-out, so private listings / 404s /
# login walls are skipped on first sight (permanent statuses below); this cap
# only applies to jobs that keep failing without a clear reason.
try:
    MAX_RETRIES = max(1, int(os.environ.get("DETAIL_MAX_RETRIES", "5")))
except (TypeError, ValueError):
    MAX_RETRIES = 5

# statuses that mean "this job will never have a public detail page" -> record
# a minimal row so the job is not re-queued on the next run.
PERMANENT_STATUSES = {
    "skipped_private_listing", "skipped_404", "skipped_login",
    "skipped_retries_exhausted",
}

# human-readable labels for the Slack alert's skip breakdown
SKIP_LABELS = {
    "skipped_private_listing": "private listing",
    "skipped_404": "page not found",
    "skipped_login": "login page",
    "skipped_retries_exhausted": "retries exhausted",
}

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    job_id                     TEXT PRIMARY KEY,
    title                      TEXT,
    apply_link                 TEXT,
    posted_time                TEXT,
    location                   TEXT,
    job_type                   TEXT,
    hourly_rate                TEXT,
    budget                     TEXT,
    duration                   TEXT,
    hours_per_week             TEXT,
    experience_level           TEXT,
    project_type               TEXT,
    work_type                  TEXT,
    mandatory_skills           TEXT,
    nice_to_have_skills        TEXT,
    proposals                  TEXT,
    interviewing               TEXT,
    invites_sent               TEXT,
    unanswered_invites         TEXT,
    last_viewed_by_client      TEXT,
    hires                      TEXT,
    client_member_since        TEXT,
    client_location            TEXT,
    client_location_local_time TEXT,
    client_company_profile     TEXT,
    description                TEXT,
    status                     TEXT,
    ingested_at                TIMESTAMP
)
"""

# Detail fields (excluding job_id + ingested_at, handled separately below).
DETAIL_FIELDS = [
    "title", "apply_link", "posted_time", "location",
    "job_type", "hourly_rate", "budget", "duration", "hours_per_week",
    "experience_level", "project_type", "work_type",
    "mandatory_skills", "nice_to_have_skills",
    "proposals", "interviewing", "invites_sent", "unanswered_invites",
    "last_viewed_by_client", "hires",
    "client_member_since", "client_location", "client_location_local_time",
    "client_company_profile", "description", "status",
]

INSERT_SQL = f"""
INSERT OR IGNORE INTO {TABLE}
    (job_id, title, apply_link, posted_time, location, job_type, hourly_rate,
     budget, duration, hours_per_week, experience_level, project_type, work_type,
     mandatory_skills, nice_to_have_skills, proposals, interviewing, invites_sent,
     unanswered_invites, last_viewed_by_client, hires, client_member_since,
     client_location, client_location_local_time, client_company_profile,
     description, status, ingested_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

# The columns we pull from job_search_results for fallback values (in order).
PENDING_COLUMNS = [
    "job_id", "title", "apply_link", "posted_time", "job_type", "hourly_rate",
    "budget", "experience_level", "duration",
]

def _pending_select() -> str:
    """Pending-jobs query, built at call time so MAX_RETRIES reflects .env."""
    return f"""
    SELECT {", ".join(PENDING_COLUMNS)}
    FROM job_search_results
    WHERE apply_link IS NOT NULL AND apply_link != ''
      AND job_id NOT IN (SELECT job_id FROM {TABLE})
      AND (retry_count IS NULL OR retry_count < {MAX_RETRIES})
    ORDER BY ingested_at DESC
"""

# detail feature icon -> job_details column (same mapping as the old scraper)
FEATURE_COLUMNS = {
    "clock-timelog": "hourly_rate",
    "clock-hourly": "hours_per_week",
    "fixed-price": "budget",
    "expertise": "experience_level",
    "briefcase-outlined": "project_type",
    "local": "work_type",
}
DURATION_ICONS = ["duration1", "duration2", "duration3", "duration4", "duration"]

# activity key (normalized) -> job_details column
ACTIVITY_COLUMNS = {
    "proposals": "proposals",
    "interviewing": "interviewing",
    "invites sent": "invites_sent",
    "unanswered invites": "unanswered_invites",
    "last viewed by client": "last_viewed_by_client",
    "hires": "hires",
}


# ---------------------------------------------------------------------------
# Slack alerts (stdlib only - no new dependency)
# ---------------------------------------------------------------------------
def _build_detail_summary(stats: dict) -> str:
    """One-line summary of the detail pass (no scraper prefix)."""
    if stats["pending"] == 0:
        return "No jobs waiting for details."
    s = stats["success"]
    parts = [f"{s} job detail{'s' if s != 1 else ''} scraped"]
    if stats["skipped"]:
        bits = [
            f"{stats[k]} {label}"
            for k, label in SKIP_LABELS.items()
            if stats.get(k)
        ]
        parts.append(
            f"{stats['skipped']} skipped ({', '.join(bits)})" if bits
            else f"{stats['skipped']} skipped"
        )
    if stats["failed"]:
        parts.append(f"{stats['failed']} failed (will retry next run)")
    return ", ".join(parts) + "."


def read_search_report(path: str) -> dict:
    """Load the search scraper's JSON report; return a safe default if missing."""
    try:
        with open(path) as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
    except (OSError, ValueError):
        pass
    return {"exit_code": 1, "inserted": 0, "jobs": [], "error": "search report missing"}


def _build_combined_message(stats: dict, exit_code: int, report: dict) -> str:
    """Build the single combined Slack message for the search + detail pipeline."""
    s_ok = report.get("exit_code", 1) == 0
    d_ok = exit_code == 0

    if not s_ok:
        search_lines = [f"• Search: ❌ FAILED ({report.get('error') or 'unknown error'})"]
    else:
        n = report.get("inserted", 0)
        if n == 0:
            search_lines = ["• Search: no new jobs this run."]
        else:
            search_lines = [
                f"• Search: {n} new job{'s' if n != 1 else ''} scraped and inserted into the DB."
            ]
            for j in uss._sort_new_jobs(report.get("jobs", [])):
                search_lines.append(uss._format_job_line(j))

    if not d_ok:
        detail_lines = [f"• Job details: ❌ FAILED ({stats.get('error') or 'unknown error'})"]
    else:
        detail_lines = [f"• Job details: {_build_detail_summary(stats)}"]

    if s_ok and d_ok:
        header = "✅ Upwork scraper run"
    elif s_ok or d_ok:
        header = "⚠️ Upwork scraper run"
    else:
        header = "❌ Upwork scraper run"

    return header + "\n" + "\n".join(search_lines + detail_lines)


def send_slack_alert(stats: dict, exit_code: int, search_report: Optional[dict] = None) -> None:
    """POST a success/failure message to the Slack webhook. Never raises.

    With `search_report` (from the search scraper) it sends one combined message
    covering both passes; otherwise it sends the standalone detail-only message.
    """
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        logging.info("SLACK_WEBHOOK_URL not set - skipping Slack alert")
        return
    if search_report is None:
        if exit_code == 0:
            text = "✅ Upwork job-detail scraper: " + _build_detail_summary(stats)
        else:
            text = f"❌ Upwork job-detail scraper FAILED: {stats.get('error') or 'unknown error'}"
    else:
        text = _build_combined_message(stats, exit_code, search_report)
    payload = json.dumps({"text": text}).encode("utf-8")
    req = urllib.request.Request(
        webhook, data=payload, headers={"Content-Type": "application/json"}
    )
    try:
        record_slack_payload(payload, (search_report or {}).get("jobs") or [])
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                logging.warning("Slack webhook returned HTTP %s", resp.status)
            else:
                logging.info("Slack alert sent (exit %d)", exit_code)
    except Exception as e:
        logging.warning("Slack alert failed: %s", e)


# ---------------------------------------------------------------------------
# Pacing / small helpers
# ---------------------------------------------------------------------------
def human_pause(lo: float = 2.0, hi: float = 5.0) -> None:
    time.sleep(random.uniform(lo, hi))


def numeric_apply_link(apply_link: str) -> Optional[str]:
    """Fallback apply URL using only the numeric job id (the ~<id> suffix)."""
    m = re.search(r"~(\d+)", apply_link)
    if m:
        return f"{APPLY_PREFIX}~{m.group(1)}"
    return None


def is_login_page(driver: uc.Chrome) -> bool:
    try:
        url = driver.current_url.lower()
        if "login" in url or "auth" in url:
            return True
        if driver.find_elements(By.CSS_SELECTOR, "input[type='password']"):
            return True
    except Exception:
        pass
    return False


def is_404(driver: uc.Chrome) -> bool:
    try:
        if "404" in driver.current_url:
            return True
        if driver.find_elements(By.XPATH, "//*[contains(text(), 'Page not found')]"):
            return True
    except Exception:
        pass
    return False


def is_private_listing(driver: uc.Chrome) -> bool:
    """Some jobs are only visible to invited/approved freelancers."""
    try:
        if driver.find_elements(
            By.XPATH, "//*[contains(normalize-space(.), 'This job is a private listing')]"
        ):
            return True
    except WebDriverException:
        pass
    return False


# ---------------------------------------------------------------------------
# Base field extraction (live DOM)
# ---------------------------------------------------------------------------
def extract_base_fields(driver: uc.Chrome) -> Dict[str, Any]:
    data: Dict[str, Any] = {}
    try:
        data["title"] = safe_text(driver.find_element(By.CSS_SELECTOR, "h1.m-0.h4"))
    except NoSuchElementException:
        logging.warning("  [base] title not found")

    try:
        data["posted_time"] = safe_text(driver.find_element(By.CSS_SELECTOR, ".posted-on-line span"))
    except NoSuchElementException:
        try:
            data["posted_time"] = safe_text(driver.find_element(By.CSS_SELECTOR, ".posted-on-line"))
        except NoSuchElementException:
            logging.warning("  [base] posted time not found")

    try:
        ps = driver.find_elements(By.CSS_SELECTOR, "p.text-light-on-muted.m-0")
        data["location"] = safe_text(ps[1]) if len(ps) >= 2 else (safe_text(ps[0]) if ps else "")
    except Exception as e:
        logging.warning("  [base] location extraction failed: %s", e)

    try:
        desc_el = driver.find_element(
            By.CSS_SELECTOR, 'div[data-test="Description"] p.text-body-sm.multiline-text'
        )
        data["description"] = safe_text(desc_el)
    except NoSuchElementException:
        try:
            data["description"] = safe_text(
                driver.find_element(By.CSS_SELECTOR, 'div[data-test="Description"]')
            )
        except NoSuchElementException:
            logging.warning("  [base] description not found")

    return data


# ---------------------------------------------------------------------------
# HTML-based section parsers (features / skills / activity / client).
# The same code runs live on driver.page_source; 2026 Upwork DOM:
#   features: li -> .air3-icon[data-cy] + <strong> = VALUE + .description = LABEL
#   skills  : <section><h5>Skills and Expertise</h5> -> .air3-badge spans
#   activity: li.ca-item -> .title (strip ':') / .value
#   client  : .cfe-about-client-v2 -> li[data-qa] with <strong> as the value
# ---------------------------------------------------------------------------
def _strip_tags(s: str) -> str:
    """Strip comments/tags/entities from an HTML fragment (keeps hidden text)."""
    s = re.sub(r"<!--.*?-->", "", s or "", flags=re.S)
    s = re.sub(r"<[^>]+>", " ", s)
    return " ".join(html_unescape(s).split())


def _section_between(html: str, heading: str) -> Optional[str]:
    """Return the <section>...</section> block that contains `heading`."""
    i = html.find(heading)
    if i == -1:
        return None
    start = html.rfind("<section", 0, i)
    end = html.find("</section>", i)
    if start == -1 or end == -1 or end < start:
        return None
    return html[start:end]


_MORE_BADGE = re.compile(r"^\+\s?\d+\s*more$", re.IGNORECASE)


def _features_from_html(html: str) -> List[Dict[str, str]]:
    features: List[Dict[str, str]] = []
    m = re.search(
        r'<ul[^>]*class="[^\"]*features[^\"]*list-unstyled[^\"]*"[^>]*>(.*?)</ul>', html, re.S
    )
    if not m:
        return features
    for li in re.findall(r"<li[^>]*>(.*?)</li>", m.group(1), re.S):
        item: Dict[str, str] = {}
        icon = re.search(r'data-cy="([^\"]+)"', li)
        if icon:
            item["icon"] = icon.group(1)
        desc = re.search(r'<div class="description"[^>]*>(.*?)</div>', li, re.S)
        if desc:
            label = _strip_tags(desc.group(1))
            if label:
                item["label"] = label
        strongs = [
            _strip_tags(s)
            for s in re.findall(r"<strong[^>]*>(.*?)</strong>", li, re.S)
            if _strip_tags(s)
        ]
        if strongs:
            item["value"] = " | ".join(strongs)
        if not item:
            t = _strip_tags(li)
            if t:
                item["text"] = t
        if item:
            features.append(item)
    return features


def _badges_from_html(container_html: str) -> List[str]:
    badges = []
    for b in re.findall(
        r'<span[^>]*class="air3-badge[^\"]*"[^>]*>(.*?)</span>', container_html, re.S
    ):
        t = _strip_tags(b)
        if t and not _MORE_BADGE.match(t):
            badges.append(t)
    return list(dict.fromkeys(badges))


def _skills_from_html(html: str) -> Dict[str, List[str]]:
    result: Dict[str, List[str]] = {"mandatory": [], "nice_to_have": []}
    section = _section_between(html, "Skills and Expertise")
    if not section:
        return result
    for label, key in (
        ("Mandatory skills", "mandatory"),
        ("Nice-to-have skills", "nice_to_have"),
    ):
        m = re.search(
            rf"<strong[^>]*>\s*{re.escape(label)}\s*</strong>(.*?)"
            rf"(?=<strong[^>]*>\s*(?:Nice-to-have skills|Mandatory skills)\s*</strong>|$)",
            section,
            re.S,
        )
        if m:
            result[key] = _badges_from_html(m.group(1))
    return result


def _activity_from_html(html: str) -> Dict[str, str]:
    activity: Dict[str, str] = {}
    section = _section_between(html, "Activity on this job")
    if not section:
        return activity
    for li in re.findall(r'<li class="ca-item"[^>]*>(.*?)</li>', section, re.S):
        t = re.search(r'<(?:span|div) class="title"[^>]*>(.*?)</(?:span|div)>', li, re.S)
        v = re.search(r'<(?:span|div) class="value"[^>]*>(.*?)</(?:span|div)>', li, re.S)
        title = _strip_tags(t.group(1)).rstrip(":") if t else ""
        value = _strip_tags(v.group(1)) if v else ""
        if title:
            activity[title] = value
    return activity


def _client_from_html(html: str) -> Dict[str, Any]:
    client: Dict[str, Any] = {}
    i = html.find("cfe-about-client-v2")
    if i == -1:
        return client
    m = re.search(r"<small[^>]*>\s*(Member since[^<]*)</small>", html[i:])
    if m:
        client["member_since"] = _strip_tags(m.group(1))

    um = re.search(r'<ul class="ac-items[^\"]*"[^>]*>(.*?)</ul>', html[i:], re.S)
    if not um:
        return client
    details: List[Dict[str, str]] = []
    keyed: Dict[str, str] = {}
    for idx, (qa, li) in enumerate(
        re.findall(r'<li data-qa="([^\"]*)"[^>]*>(.*?)</li>', um.group(1), re.S), 1
    ):
        entry: Dict[str, str] = {}
        value = ""
        s = re.search(r"<strong[^>]*>(.*?)</strong>", li, re.S)
        if s:
            value = _strip_tags(s.group(1))
        extra = ""
        e = re.search(r'<div class="text-body-sm[^\"]*"[^>]*>(.*?)</div>', li, re.S)
        if e:
            extra = _strip_tags(e.group(1))
        full = _strip_tags(li)
        if qa:
            entry["qa"] = qa
            key = qa.replace("client-", "", 1).replace("-", "_")
        else:
            key = f"item_{idx}"
        if value:
            entry["value"] = value
            keyed[key] = value
        elif full:
            entry["value"] = full
            keyed[key] = full
        if extra and extra not in (value, full):
            entry["extra"] = extra
        entry.setdefault("text", full)
        if value or full:
            details.append(entry)
    client["details"] = details
    if keyed:
        client["keyed"] = keyed
    return client


def extract_features(driver: uc.Chrome) -> List[Dict[str, str]]:
    try:
        features = _features_from_html(driver.page_source)
        logging.info("  [features] %d items", len(features))
        return features
    except Exception as e:
        logging.warning("  [features] extraction failed: %s", e)
        return []


def extract_skills(driver: uc.Chrome) -> Dict[str, Any]:
    result: Dict[str, Any] = {"mandatory": [], "nice_to_have": []}
    try:
        result = _skills_from_html(driver.page_source)
        logging.info(
            "  [skills] mandatory=%d nice_to_have=%d",
            len(result["mandatory"]), len(result["nice_to_have"]),
        )
    except Exception as e:
        logging.warning("  [skills] extraction failed: %s", e)
    return result


def extract_activity(driver: uc.Chrome) -> Dict[str, str]:
    try:
        activity = _activity_from_html(driver.page_source)
        logging.info("  [activity] %d items", len(activity))
        return activity
    except Exception as e:
        logging.warning("  [activity] extraction failed: %s", e)
        return {}


def extract_client(driver: uc.Chrome) -> Dict[str, Any]:
    try:
        client = _client_from_html(driver.page_source)
        logging.info("  [client] %d items", len(client.get("details", [])))
        return client
    except Exception as e:
        logging.warning("  [client] extraction failed: %s", e)
        return {}


# ---------------------------------------------------------------------------
# Detail page scrape
# ---------------------------------------------------------------------------
def scrape_job_detail(
    driver: uc.Chrome,
    apply_link: str,
    pause: tuple = PAUSE,
    scroll: bool = False,
) -> Dict[str, Any]:
    """Visit one apply page and extract the full job detail. Never raises."""
    logging.info("Scraping: %s", apply_link)
    job: Dict[str, Any] = {"url": apply_link}

    human_pause(pause[0], pause[1])
    driver.get(apply_link)
    dismiss_cookie_banner(driver)
    wait_out_cloudflare(driver)

    if is_login_page(driver):
        logging.warning("  Login page detected - skipping")
        job["status"] = "skipped_login"
        return job

    if is_404(driver):
        fallback = numeric_apply_link(apply_link)
        if fallback:
            logging.info("  Full slug 404'd - retrying numeric id: %s", fallback)
            driver.get(fallback)
            wait_out_cloudflare(driver)
            if is_404(driver) or is_login_page(driver) or is_private_listing(driver):
                logging.warning("  404 - skipping")
                job["status"] = "skipped_404"
                return job
            apply_link = fallback
            job["url"] = apply_link
        else:
            logging.warning("  404 - skipping")
            job["status"] = "skipped_404"
            return job

    if is_private_listing(driver):
        logging.warning("  Private listing detected - skipping")
        job["status"] = "skipped_private_listing"
        return job

    try:
        WebDriverWait(driver, DETAIL_TIMEOUT_S).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, "h1.m-0.h4"))
        )
    except TimeoutException:
        logging.warning("  Job page timeout")
        job["status"] = "failed_load"
        return job

    if scroll:
        human_scroll(driver, steps=2)

    job.update(extract_base_fields(driver))
    job["features"] = extract_features(driver)

    skills = extract_skills(driver)
    job["mandatory_skills"] = skills["mandatory"]
    job["nice_to_have_skills"] = skills["nice_to_have"]

    job["activity"] = extract_activity(driver)
    job["client"] = extract_client(driver)

    job["status"] = "success"
    return job


# ---------------------------------------------------------------------------
# Flatten a scraped job + its search-tile row into one job_details row.
# Detail-page values win; the search-tile values are fallbacks.
# ---------------------------------------------------------------------------
def _normalize_key(k: str) -> str:
    return re.sub(r"\s+", " ", k or "").rstrip(":").strip().lower()


def flatten_job(job: Dict[str, Any], srow: Dict[str, Any]) -> Dict[str, Any]:
    row: Dict[str, Any] = {c: "" for c in DETAIL_FIELDS}

    row["title"] = job.get("title") or srow.get("title", "")
    row["apply_link"] = job.get("url") or srow.get("apply_link", "")
    row["posted_time"] = job.get("posted_time") or srow.get("posted_time", "")
    row["location"] = job.get("location", "")

    feat = {f.get("icon"): f.get("value") for f in job.get("features", []) if f.get("icon")}
    for icon, col in FEATURE_COLUMNS.items():
        row[col] = feat.get(icon) or srow.get(col, "")
    duration = next((feat[i] for i in DURATION_ICONS if feat.get(i)), "")
    row["duration"] = duration or srow.get("duration", "")
    row["job_type"] = srow.get("job_type", "")
    if not row["job_type"]:
        row["job_type"] = "Fixed price" if feat.get("fixed-price") else "Hourly"

    row["mandatory_skills"] = "; ".join(job.get("mandatory_skills") or [])
    row["nice_to_have_skills"] = "; ".join(job.get("nice_to_have_skills") or [])

    norm_activity = {_normalize_key(k): v for k, v in (job.get("activity") or {}).items()}
    for norm_key, col in ACTIVITY_COLUMNS.items():
        row[col] = norm_activity.get(norm_key, "")

    client = job.get("client") or {}
    ms = client.get("member_since", "")
    if ms.startswith("Member since "):
        ms = ms[len("Member since "):]
    row["client_member_since"] = ms
    details = {d.get("qa"): d for d in client.get("details", []) if d.get("qa")}
    loc = details.get("client-location", {})
    row["client_location"] = loc.get("value", "")
    row["client_location_local_time"] = loc.get("extra", "")
    if not row["client_location"]:
        row["client_location"] = (client.get("keyed") or {}).get("location", "")
    row["client_company_profile"] = (details.get("client-company-profile", {})).get("value", "")

    row["description"] = job.get("description", "")
    row["status"] = job.get("status", "")
    return row


# ---------------------------------------------------------------------------
# Turso / libsql persistence
# ---------------------------------------------------------------------------
def get_client(args):
    """Create a DB client and ensure the job_details table exists. Raises on failure."""
    url = args.db or os.environ.get("TURSO_DATABASE_URL")
    token = args.token or os.environ.get("TURSO_AUTH_TOKEN")
    if not url:
        raise RuntimeError("TURSO_DATABASE_URL is not set (and no --db given)")
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    client = create_client_sync(url, auth_token=token or None)
    client.execute(CREATE_TABLE_SQL)
    ensure_retry_column(client)
    return client


def ensure_retry_column(client) -> None:
    """Idempotently add job_search_results.retry_count (retry-ceiling bookkeeping).

    Existing production DBs predate the column; fresh DBs get it from the search
    scraper's CREATE TABLE. Never raises - a failed ALTER is logged and the run
    continues (the pending query surfaces it loudly if it actually matters).
    """
    try:
        rs = client.execute("PRAGMA table_info(job_search_results)")
        cols = {row[1] for row in rs.rows}
        if "retry_count" not in cols:
            client.execute(
                "ALTER TABLE job_search_results ADD COLUMN retry_count "
                "INTEGER NOT NULL DEFAULT 0"
            )
            logging.info("Added job_search_results.retry_count column")
    except Exception as e:
        logging.warning("Could not ensure job_search_results.retry_count: %s", e)


def bump_retry_count(client, job_id: str) -> int:
    """Increment a job's retry_count; return the new value (0 if row missing)."""
    client.execute(
        "UPDATE job_search_results SET retry_count = COALESCE(retry_count, 0) + 1 "
        "WHERE job_id = ?",
        (job_id,),
    )
    rs = client.execute(
        "SELECT COALESCE(retry_count, 0) FROM job_search_results WHERE job_id = ?",
        (job_id,),
    )
    return int(rs.rows[0][0]) if rs.rows else 0


def fetch_pending_jobs(client, limit: int = 0) -> List[Dict[str, Any]]:
    """Return the job_search_results rows whose details are not in job_details yet."""
    sql = _pending_select()
    if limit and int(limit) > 0:
        sql += f" LIMIT {int(limit)}"
    rs = client.execute(sql)
    return [dict(zip(PENDING_COLUMNS, row)) for row in rs.rows]


def insert_row(client, flat: Dict[str, Any], job_id: str, ingested_at: str) -> None:
    client.execute(
        INSERT_SQL,
        (
            job_id, flat["title"], flat["apply_link"], flat["posted_time"],
            flat["location"], flat["job_type"], flat["hourly_rate"], flat["budget"],
            flat["duration"], flat["hours_per_week"], flat["experience_level"],
            flat["project_type"], flat["work_type"], flat["mandatory_skills"],
            flat["nice_to_have_skills"], flat["proposals"], flat["interviewing"],
            flat["invites_sent"], flat["unanswered_invites"],
            flat["last_viewed_by_client"], flat["hires"],
            flat["client_member_since"], flat["client_location"],
            flat["client_location_local_time"], flat["client_company_profile"],
            flat["description"], flat["status"], ingested_at,
        ),
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def _run(args) -> tuple:
    stats = {"pending": 0, "success": 0, "skipped": 0, "failed": 0,
             "inserted": 0, "error": "",
             "skipped_private_listing": 0, "skipped_404": 0, "skipped_login": 0,
             "skipped_retries_exhausted": 0}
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

        jobs = fetch_pending_jobs(client, args.max_jobs)
        stats["pending"] = len(jobs)
        if not jobs:
            logging.info("No pending job details to scrape")
            return 0, stats

        try:
            driver = create_driver(headless=args.headless)
        except Exception as e:
            logging.error("Failed to launch Chrome: %s", e)
            stats["error"] = f"Chrome launch failed: {e}"
            return 1, stats
        logging.info("Driver ready; %d pending job(s) to scrape", len(jobs))

        for i, srow in enumerate(jobs, 1):
            logging.info("[%d/%d] %s", i, len(jobs), srow["apply_link"])
            job = None
            try:
                job = scrape_job_detail(driver, srow["apply_link"], pause=PAUSE, scroll=args.scroll)
            except WebDriverException as exc:
                if is_tab_crash_error(exc):
                    logging.warning(
                        "Tab crash on %s - restarting browser and retrying once",
                        srow["apply_link"],
                    )
                    close_driver(driver, reason="tab crash recovery")
                    driver = create_driver(headless=args.headless)
                    try:
                        job = scrape_job_detail(driver, srow["apply_link"],
                                                pause=PAUSE, scroll=args.scroll)
                    except Exception as e2:
                        job = {"url": srow["apply_link"], "status": "error", "error": str(e2)}
                else:
                    job = {"url": srow["apply_link"], "status": "error", "error": str(exc)}
            except Exception as exc:
                job = {"url": srow["apply_link"], "status": "error", "error": str(exc)}

            status = job.get("status", "error")
            ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if status == "success" or status in PERMANENT_STATUSES:
                flat = flatten_job(job, srow)
                insert_row(client, flat, srow["job_id"], ingested_at)
                stats["inserted"] += 1
                if status == "success":
                    stats["success"] += 1
                    logging.info("  inserted details for %s", srow["job_id"])
                else:
                    stats["skipped"] += 1
                    stats[status] = stats.get(status, 0) + 1
                    logging.info("  %s - recorded (will not retry)", status)
            else:
                attempts = bump_retry_count(client, srow["job_id"])
                if attempts >= MAX_RETRIES:
                    # Give up on this job permanently: record a status-only row
                    # so it is never re-queued (same as the other permanent skips).
                    flat = flatten_job(
                        {"url": srow["apply_link"], "status": "skipped_retries_exhausted"},
                        srow,
                    )
                    insert_row(client, flat, srow["job_id"], ingested_at)
                    stats["inserted"] += 1
                    stats["skipped"] += 1
                    stats["skipped_retries_exhausted"] += 1
                    logging.warning(
                        "  %s - giving up after %d attempts (recorded as skipped)",
                        status, attempts,
                    )
                else:
                    stats["failed"] += 1
                    logging.warning(
                        "  %s - attempt %d/%d, not inserted (will retry next run)%s",
                        status, attempts, MAX_RETRIES,
                        f": {job.get('error')}" if job.get("error") else "",
                    )

        print("\n" + "=" * 60)
        print(f"Pending jobs      : {stats['pending']}")
        print(f"Scraped (new)     : {stats['success']}")
        print(f"Skipped (no data) : {stats['skipped']}")
        for k, label in SKIP_LABELS.items():
            if stats.get(k):
                print(f"  - {label:<18}: {stats[k]}")
        print(f"Failed (retry)    : {stats['failed']}")
        print(f"Rows written      : {stats['inserted']}")
        print(f"Table             : {TABLE}")
        print(f"DB                : {args.db or os.environ.get('TURSO_DATABASE_URL', '?')}")
        logging.info(
            "DONE: %d pending, %d scraped, %d skipped, %d failed, %d written",
            stats["pending"], stats["success"], stats["skipped"],
            stats["failed"], stats["inserted"],
        )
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
    parser = argparse.ArgumentParser(
        description="Scrape detail pages for pending jobs in job_search_results -> job_details (Turso)."
    )
    parser.add_argument("--max-jobs", type=int, default=0,
                        help="scrape at most N pending jobs (0 = all)")
    parser.add_argument("--headless", dest="headless", action="store_true", default=True,
                        help="run Chrome headless (default)")
    parser.add_argument("--visible", dest="headless", action="store_false",
                        help="show a Chrome window (Xvfb / Cloudflare warm-up)")
    parser.add_argument("--scroll", action="store_true",
                        help="scroll after page load (default off: job data is in the initial DOM)")
    parser.add_argument("--db", default=None,
                        help="override TURSO_DATABASE_URL (e.g. 'file:test.db' for local testing)")
    parser.add_argument("--token", default=None,
                        help="override TURSO_AUTH_TOKEN (only needed for remote Turso)")
    parser.add_argument("--search-report", default=None,
                        help="legacy: path to a search report for a combined alert; "
                             "the hourly pipeline now sends separate alerts")
    args = parser.parse_args()

    load_dotenv()  # project-root .env
    # The shared helpers read the proxy from the search scraper's module global.
    global PROXY
    PROXY = os.environ.get("SCRAPER_PROXY", "socks5://127.0.0.1:1080")
    uss.PROXY = PROXY
    global MAX_RETRIES
    try:
        MAX_RETRIES = max(1, int(os.environ.get("DETAIL_MAX_RETRIES", "5")))
    except (TypeError, ValueError):
        MAX_RETRIES = 5
    setup_logging()
    logging.info("=" * 60)
    logging.info("Upwork detail scraper -> Turso (headless=%s)", args.headless)

    exit_code, stats = _run(args)
    search_report = read_search_report(args.search_report) if args.search_report else None
    send_slack_alert(stats, exit_code, search_report)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
