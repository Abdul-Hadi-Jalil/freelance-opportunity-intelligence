#!/usr/bin/env python3
"""
categorize_skills.py — Categorize the distinct skills stored in Turso's
`job_details` table using an AI model, and persist skill -> category in a new
`skill_categories` table.

How it works:
    1. Loads credentials from the project-root .env:
           TURSO_DATABASE_URL / TURSO_AUTH_TOKEN   (Turso, same keys as scrapers)
           GROQ_API_KEY                            (primary AI provider - free tier)
           GEMINI_API_KEY                          (automatic last-resort fallback)
       Provider swap (any OpenAI-compatible endpoint, e.g. OmniRoute at
       http://localhost:20128/v1 or free-ai at https://api.freetheai.xyz/v1):
           AI_BASE_URL   (default https://api.groq.com/openai/v1)
           AI_API_KEY    (default GROQ_API_KEY)
           AI_MODEL      (default openai/gpt-oss-120b,qwen/qwen3.6-27b)
    2. Pulls the distinct skills out of `job_details.mandatory_skills` +
       `nice_to_have_skills` (split on ';', trimmed, deduped case-insensitively,
       junk leading punctuation stripped) — the recursive-CTE splitter from the
       Turso analysis.
    3. Categorizes them in sequential batches (BATCH_SIZE skills per call, 150
       by default). Categories are model-defined, but every batch's prompt
       lists the categories already produced by earlier batches so the naming
       stays consistent across the whole run. Provider fallback: if the primary
       provider (Groq) keeps failing, the request rolls over to the next
       provider leg (Gemini), then to the next model, with backoff between
       retries.
    4. Upserts each skill -> category into `skill_categories`:
           skill TEXT PRIMARY KEY, category TEXT, created_at, updated_at
       Re-runs skip skills that are already categorized (unless --force).

Only the standard library is used for HTTP (urllib) — no new dependencies.
Exit codes: 0 = success, 1 = fatal error.

Usage:
    python categorize_skills.py               # full run -> Turso
    python categorize_skills.py --dry-run     # print mapping, write nothing
    python categorize_skills.py --limit 20    # first 20 uncategorized skills
    python categorize_skills.py --force       # re-categorize everything
"""

import argparse
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv
from libsql_client import create_client_sync

# Load project-root .env (anchored to this file, not the cwd).
load_dotenv(Path(__file__).resolve().parent / ".env")

TABLE = "skill_categories"

# Provider defaults (override via env / CLI flags).
DEFAULT_BASE_URL = "https://api.groq.com/openai/v1"
# Primary provider model chain (free tier): OpenAI's open-weights 120B first,
# then the lighter 20B (less reasoning overhead), then Qwen.
DEFAULT_MODELS = ["openai/gpt-oss-120b", "openai/gpt-oss-20b", "qwen/qwen3.6-27b"]
# Last-resort provider leg: Gemini free tier (only used when the primary
# provider keeps failing, e.g. free-tier 503 demand spikes).
GEMINI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/openai"
GEMINI_FALLBACK_MODELS = ["gemini-3.6-flash", "gemini-flash-latest"]

# Groq (behind Cloudflare) 403s the default Python-urllib User-Agent; send a
# real app UA so the request is not mistaken for a bot.
USER_AGENT = "categorize-skills/1.0"

# gpt-oss-120b is a reasoning model; without tuning it spends most of its
# completion budget on hidden reasoning tokens (1936 of 2373 in testing) and
# 150-skill batches got truncated (400 json_validate_failed). With
# reasoning_effort=low, reasoning drops to ~46 tokens and 100-skill batches
# fit comfortably - so we dial it down and use batch 100.
try:
    BATCH_SIZE = max(1, int(os.environ.get("CATEGORIZE_BATCH_SIZE", "100")))
except (TypeError, ValueError):
    BATCH_SIZE = 100

try:
    API_RETRIES = max(1, int(os.environ.get("CATEGORIZE_RETRIES", "4")))
except (TypeError, ValueError):
    API_RETRIES = 4

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    skill      TEXT PRIMARY KEY,
    category   TEXT NOT NULL,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
)
"""

UPSERT_SQL = f"""
INSERT INTO {TABLE} (skill, category, created_at, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT(skill) DO UPDATE SET
    category   = excluded.category,
    updated_at = excluded.updated_at
"""

# --- skills from job_details (case-insensitive dedupe, canonical spelling) ---
FETCH_SKILLS_SQL = """
WITH RECURSIVE split(skill, rest) AS (
    SELECT '', skills || ';' FROM (
        SELECT mandatory_skills AS skills FROM job_details
        WHERE status='success' AND trim(mandatory_skills) != ''
        UNION ALL
        SELECT nice_to_have_skills FROM job_details
        WHERE status='success' AND trim(nice_to_have_skills) != ''
    )
    UNION ALL
    SELECT
        trim(substr(rest, 1, instr(rest, ';') - 1)),
        substr(rest, instr(rest, ';') + 1)
    FROM split
    WHERE rest != ''
)
SELECT min(trim(skill)) AS skill
FROM split
WHERE trim(skill) != ''
GROUP BY lower(trim(skill))
ORDER BY lower(trim(skill))
"""

# Junk the DOM parser can leave on a skill token (backticks, bullets, ...),
# while keeping legit punctuation like ".NET Core", "C++", "C#".
_JUNK_PREFIX_RE = re.compile(r"^[^\w#+.\-]+")


def clean_skill(s: str) -> str:
    s = (s or "").strip()
    s = _JUNK_PREFIX_RE.sub("", s).strip()
    return s


# ---------------------------------------------------------------------------
# Turso access
# ---------------------------------------------------------------------------
def get_client(args):
    url = args.db or os.environ.get("TURSO_DATABASE_URL")
    token = args.token or os.environ.get("TURSO_AUTH_TOKEN")
    if not url:
        raise RuntimeError("TURSO_DATABASE_URL is not set (and no --db given)")
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    client = create_client_sync(url, auth_token=token or None)
    client.execute(CREATE_TABLE_SQL)
    return client


def fetch_distinct_skills(client) -> list:
    """All distinct skills from job_details, cleaned + case-insensitively deduped."""
    rs = client.execute(FETCH_SKILLS_SQL)
    seen = {}
    for (raw,) in rs.rows:
        s = clean_skill(raw)
        if not s:
            continue
        key = s.lower()
        if key not in seen:  # first (alphabetically canonical) spelling wins
            seen[key] = s
    return list(seen.values())


def fetch_existing(client) -> dict:
    """skill (lower) -> category for already-categorized skills."""
    try:
        rs = client.execute(f"SELECT skill, category FROM {TABLE}")
        return {r[0].lower(): r[1] for r in rs.rows}
    except Exception:
        return {}


# ---------------------------------------------------------------------------
# AI calls (OpenAI-compatible chat completions, stdlib urllib only)
# ---------------------------------------------------------------------------
def _post_json(url: str, headers: dict, payload: dict, timeout: int = 120):
    """POST JSON; timeout is per-request (override via spec['timeout'])."""
    timeout = timeout or 120
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"),
        headers={**headers, "Content-Type": "application/json",
                 "User-Agent": USER_AGENT},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def chat_completion(messages, *, specs, max_retries=API_RETRIES) -> str:
    """One chat-completions call across an ordered provider fallback chain.

    `specs` is a list of {"name", "base_url", "api_key", "models"} dicts.
    Each provider's models are tried in order, each with `max_retries` attempts
    and exponential backoff (caps at 30s). Transient 429/5xx/network errors
    retry the same model, then roll over to the next model/provider;
    non-transient errors (401/403/404) skip straight to the next model.
    Returns the text content.
    """
    last_err = None
    request_timeout = int(specs[0].get("timeout", 120)) if specs else 120
    for spec in specs:
        url = spec["base_url"].rstrip("/") + "/chat/completions"
        headers = {"Authorization": f"Bearer {spec['api_key']}"}
        name = spec["name"]
        spec_timeout = int(spec.get("timeout", request_timeout))
        for model in spec["models"]:
            for attempt in range(1, max_retries + 1):
                skip_model = False
                # Proposals are plain text: some providers reject json_object
                # mode for longer prompts, so allow callers to opt out.
                json_modes = (False,) if spec.get("json_mode") is False else (True, False)
                for with_json_mode in json_modes:
                    body = {"model": model, "messages": messages, "temperature": 0.1}
                    # Reasoning models burn their output budget on hidden
                    # thinking; for simple structured tasks dial it down so the
                    # JSON answer fits (verified: reasoning 1936 -> 46 tokens).
                    if spec.get("reasoning_effort") and model.startswith("openai/gpt-oss"):
                        body["reasoning_effort"] = spec["reasoning_effort"]
                    if with_json_mode:
                        body["response_format"] = {"type": "json_object"}
                    try:
                        data = _post_json(url, headers, body, timeout=spec_timeout)
                        content = (data.get("choices") or [{}])[0].get("message", {}).get("content", "")
                        if content:
                            return content
                        last_err = ValueError(f"empty completion: {str(data)[:200]}")
                    except urllib.error.HTTPError as e:
                        if e.code == 400 and with_json_mode:
                            body = ""
                            try:
                                body = e.read().decode("utf-8", "replace")
                            except Exception:
                                pass
                            if "json_validate_failed" in body or "max completion tokens" in body:
                                # Truncated/too-large output: retrying without
                                # json mode would still be truncated. Skip model.
                                logging.warning("  %s/%s json output too large (400: %s) - skipping model",
                                                name, model, body[:160])
                                skip_model = True
                                break
                            logging.warning("  %s/%s rejected json_object (400) - retrying without it", name, model)
                            continue
                        last_err = e
                        if e.code not in (429, 500, 502, 503, 504):
                            logging.warning("  %s/%s HTTP %d - skipping model", name, model, e.code)
                            skip_model = True
                            break
                    except (urllib.error.URLError, TimeoutError) as e:
                        last_err = e
                    if skip_model:
                        break
                    if attempt < max_retries:
                        wait = min(30, (2 ** attempt) * 5)
                        logging.warning("  %s/%s transient failure (%s) - attempt %d/%d, backing off %ds",
                                        name, model, last_err, attempt, max_retries, wait)
                        time.sleep(wait)
                    break
                if skip_model:
                    break
            else:
                logging.warning("  %s/%s failed after %d attempts - trying next model",
                                name, model, max_retries)
        logging.warning("  provider %s failed - trying next provider", name)
    raise RuntimeError(f"All providers failed for this batch (last error: {last_err})")


def build_specs(args) -> list:
    """Ordered provider fallback chain, honoring AI_PRIMARY (groq|gemini).

    Explicit --api-key / --base-url / --model override the Groq leg (e.g.
    point the whole chain at another OpenAI-compatible endpoint). Without an
    explicit override, the order is: if AI_PRIMARY=gemini, Gemini goes first
    with Groq as the fallback; otherwise Groq is primary and Gemini is the
    last resort. Every configured provider appears exactly once, so Gemini
    can back up Groq and vice versa.
    """
    def _groq_spec():
        key = args.api_key or os.environ.get("GROQ_API_KEY") or os.environ.get("AI_API_KEY")
        if not key:
            return None
        base_url = args.base_url or os.environ.get("AI_BASE_URL", DEFAULT_BASE_URL)
        models = [m.strip() for m in (args.model or os.environ.get("AI_MODEL", "")).split(",") if m.strip()]
        if not models:
            models = list(DEFAULT_MODELS)
        return {
            "name": urlparse(base_url).hostname or base_url,
            "base_url": base_url,
            "api_key": key,
            "models": models,
            "reasoning_effort": "low",
        }

    def _gemini_spec():
        key = os.environ.get("GEMINI_API_KEY")
        if not key:
            return None
        return {
            "name": "generativelanguage.googleapis.com",
            "base_url": GEMINI_BASE_URL,
            "api_key": key,
            "models": list(GEMINI_FALLBACK_MODELS),
        }

    # Explicit third-party override: single Groq-leg pointing elsewhere (kept
    # for the OmniRoute workflow). No Gemini leg is appended under an override.
    if args.base_url or args.api_key:
        spec = _groq_spec()
        return [spec] if spec else []

    primary = (os.environ.get("AI_PRIMARY", "groq") or "groq").strip().lower()
    specs = []
    if primary == "gemini":
        for s in (_gemini_spec(), _groq_spec()):
            if s:
                specs.append(s)
    else:
        for s in (_groq_spec(), _gemini_spec()):
            if s:
                specs.append(s)
    return specs


def parse_json_object(text: str) -> dict:
    """Parse model output that may be wrapped in ```json fences."""
    t = (text or "").strip()
    m = re.search(r"```(?:json)?\s*(.*?)```", t, re.S)
    if m:
        t = m.group(1).strip()
    # In case the model added prose around the object, take the first {...}.
    start, end = t.find("{"), t.rfind("}")
    if start != -1 and end > start:
        t = t[start:end + 1]
    data = json.loads(t)
    if not isinstance(data, dict):
        raise ValueError("model output is not a JSON object")
    return data


def build_prompt(batch: list, existing_categories: list) -> list:
    system = (
        "You are a skill categorization engine for tech job postings. "
        "Categorize each skill into one short, concise category label "
        "(2-4 words, Title Case, e.g. 'Programming Language', 'Cloud Platform', "
        "'AI/ML', 'Data Engineering', 'Database', 'BI/Analytics', 'Design/Graphics', "
        "'Automation/Integration', 'Project Management'). "
        "REUSE an existing category whenever one fits; only create a new one when "
        "none fits. Keep category names stable and consistent."
    )
    user = "Existing categories to prefer (reuse these when any fits):\n"
    if existing_categories:
        user += "\n".join(f"- {c}" for c in existing_categories) + "\n\n"
    else:
        user += "(none yet - create categories yourself)\n\n"
    user += (
        "Skills to categorize (JSON array):\n"
        + json.dumps(batch, ensure_ascii=False)
        + '\n\nRespond with ONLY a JSON object mapping each exact skill string '
          'to its category, e.g. {"Python": "Programming Language"}. '
          "Do not rename or merge skills; every input skill must appear as a key."
    )
    return [{"role": "system", "content": system},
            {"role": "user", "content": user}]


def categorize_batch(batch, existing_categories, *, specs) -> dict:
    """Call the model chain for one batch; returns {skill (lower): category}."""
    messages = build_prompt(batch, existing_categories)
    text = chat_completion(messages, specs=specs)
    data = parse_json_object(text)

    by_lower = {k.lower(): v for k, v in data.items()}
    result = {}
    for skill in batch:
        cat = by_lower.get(skill.lower())
        if cat and str(cat).strip():
            result[skill.lower()] = str(cat).strip()
    missed = [s for s in batch if s.lower() not in result]
    if missed:
        logging.warning("  model did not return %d skill(s): %s", len(missed), ", ".join(missed[:10]))
    return result


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(
        description="Categorize distinct skills from Turso job_details via an "
                    "OpenAI-compatible AI model -> skill_categories table."
    )
    parser.add_argument("--limit", type=int, default=0,
                        help="categorize at most N uncategorized skills (0 = all)")
    parser.add_argument("--force", action="store_true",
                        help="re-categorize skills even if already categorized")
    parser.add_argument("--dry-run", action="store_true",
                        help="print the mapping but write nothing to the DB")
    parser.add_argument("--db", default=None,
                        help="override TURSO_DATABASE_URL (e.g. 'file:test.db')")
    parser.add_argument("--token", default=None,
                        help="override TURSO_AUTH_TOKEN")
    parser.add_argument("--base-url", default=None,
                        help="override AI_BASE_URL (OpenAI-compatible endpoint)")
    parser.add_argument("--api-key", default=None,
                        help="override AI_API_KEY / GROQ_API_KEY")
    parser.add_argument("--model", default=None,
                        help="override AI_MODEL (comma-separated fallback chain; "
                             f"default {','.join(DEFAULT_MODELS)})")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout)])

    specs = build_specs(args)
    if not specs:
        logging.error("No AI key set (GROQ_API_KEY / AI_API_KEY / --api-key)")
        return 1

    client = None
    try:
        client = get_client(args)
    except Exception as e:
        logging.error("Could not connect to Turso: %s", e)
        return 1

    try:
        skills = fetch_distinct_skills(client)
        existing = fetch_existing(client)
        logging.info("Distinct skills in DB: %d | already categorized: %d",
                     len(skills), len(existing))

        todo = []
        for s in skills:
            if args.force or s.lower() not in existing:
                todo.append(s)
        if args.limit and int(args.limit) > 0:
            todo = todo[:int(args.limit)]
        if not todo:
            logging.info("Nothing to categorize - all skills already have categories. "
                         "Use --force to re-categorize.")
            return 0
        chain = " -> ".join(f"{s['name']}/{','.join(s['models'])}" for s in specs)
        logging.info("Categorizing %d skill(s) via %s in batches of %d",
                     len(todo), chain, BATCH_SIZE)

        categories = sorted(set(existing.values()))  # keep naming consistent across batches
        results = {}  # lower(skill) -> category
        batches = [todo[i:i + BATCH_SIZE] for i in range(0, len(todo), BATCH_SIZE)]
        for i, batch in enumerate(batches, 1):
            logging.info("Batch %d/%d (%d skills, %d categories seen so far)",
                         i, len(batches), len(batch), len(categories))
            got = categorize_batch(batch, categories, specs=specs)
            results.update(got)
            categories = sorted(set(categories) | set(got.values()))
            if i < len(batches):
                time.sleep(2)  # stay comfortably inside free-tier RPM limits

        if not args.dry_run:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            stmts = [(UPSERT_SQL, (skill, cat, now, now))
                     for skill, cat in results.items()]
            client.batch(stmts)
            logging.info("Upserted %d skill -> category rows into %s", len(stmts), TABLE)
        else:
            logging.info("DRY RUN - nothing written to %s", TABLE)

        # Summary: category -> count, then the full mapping.
        from collections import Counter
        counts = Counter(results.values())
        print("\n" + "=" * 60)
        print(f"Categories produced: {len(counts)} | Skills categorized: {len(results)}")
        print("-" * 60)
        for cat, n in counts.most_common():
            print(f"  {n:>4}  {cat}")
        print("=" * 60)
        for skill, cat in sorted(results.items(), key=lambda kv: (kv[1].lower(), kv[0])):
            print(f"  {skill:<45} -> {cat}")
        return 0
    except Exception as e:
        logging.exception("Fatal error")
        return 1
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())
