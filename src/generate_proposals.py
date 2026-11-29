#!/usr/bin/env python3
"""Generate one job-specific Upwork proposal per eligible job.

Manual usage:
    .venv/bin/python generate_proposals.py --dry-run --db file:test.db
    .venv/bin/python generate_proposals.py --db file:test.db

Required environment:
    TURSO_DATABASE_URL / TURSO_AUTH_TOKEN
    GROQ_API_KEY and/or GEMINI_API_KEY
    GOOGLE_SHEET_ID
    GOOGLE_SERVICE_ACCOUNT_FILE (or GOOGLE_SERVICE_ACCOUNT_JSON)

Share the target Google Sheet with the service-account email as Editor. The
implementation uses only the standard library and the Google Sheets REST API;
service-account JWT authentication is implemented locally to avoid adding a
large dependency for the manual first phase.
"""

import argparse
import base64
import json
import logging
import os
import re
import sys
import time
import urllib.request
from slack_audit import record_slack_payload
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from libsql_client import create_client_sync

import categorize_skills as ai
import gsheet_matcher

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")
PROPOSAL_TABLE = "job_proposals"

CREATE_SQL = f"""
CREATE TABLE IF NOT EXISTS {PROPOSAL_TABLE} (
    job_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    apply_link TEXT,
    profile TEXT,
    relevancy_score REAL NOT NULL,
    proposal TEXT NOT NULL,
    document_id TEXT,
    document_url TEXT,
    created_at TIMESTAMP NOT NULL
)
"""

SEARCH_REPORT_DIR = Path(os.environ.get("PROPOSAL_REPORT_DIR", "/tmp"))

BOLD = {
    "Hey!": "𝐇𝐞𝐲!",
    "Relevant Experience:": "𝐑𝐞𝐥𝐞𝐯𝐚𝐧𝐭 𝐄𝐱𝐩𝐞𝐫𝐢𝐞𝐧𝐜𝐞:",
    "My Approach:": "𝐌𝐲 𝐀𝐩𝐩𝐫𝐨𝐚𝐜𝐡:",
    "Best regards,": "𝐁𝐞𝐬𝐭 𝐫𝐞𝐠𝐚𝐫𝐝𝐬,",
}


def bold_name(name: str) -> str:
    """Convert a plain profile name to Unicode bold (𝐀-𝐙, 𝐚-𝐳).

    Upwork does not support real bold, so the sections and the sign-off name
    use Unicode Mathematical Bold characters. Each profile's name is boldified
    the same way so the proposal is signed by the matched person.
    """
    out = []
    for ch in name or "":
        if "A" <= ch <= "Z":
            out.append(chr(0x1D400 + ord(ch) - ord("A")))
        elif "a" <= ch <= "z":
            out.append(chr(0x1D41A + ord(ch) - ord("a")))
        else:
            out.append(ch)
    return "".join(out)


def db_client(args):
    url = args.db or os.environ.get("TURSO_DATABASE_URL")
    token = args.token or os.environ.get("TURSO_AUTH_TOKEN")
    if not url:
        raise RuntimeError("TURSO_DATABASE_URL is not set")
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    client = create_client_sync(url, auth_token=token or None)
    client.execute(CREATE_SQL)
    return client


def fetch_candidates(client, threshold: float, limit: int, job_ids: list[str] | None = None) -> list[dict]:
    """Return successful details not already proposed, matching full details.

    `job_ids` limits the query to exactly those jobs (None = all eligible,
    [] = none, never a full scan).
    """
    existing = {row[0] for row in client.execute(f"SELECT job_id FROM {PROPOSAL_TABLE}").rows}
    id_filter = ""
    params = []
    if job_ids is not None:
        if not job_ids:
            return []
        id_filter = " AND job_id IN (" + ",".join("?" for _ in job_ids) + ")"
        params.extend(job_ids)
    rs = client.execute("""
        SELECT job_id, title, apply_link, description, mandatory_skills,
               nice_to_have_skills, job_type, hourly_rate, budget, duration,
               hours_per_week, experience_level, project_type, work_type,
               location, client_location, client_company_profile
        FROM job_details
        WHERE status = 'success'""" + id_filter + " ORDER BY ingested_at ASC", params)
    candidates = []
    profiles = gsheet_matcher.load_profiles()
    for row in rs.rows:
        job = dict(zip([
            "job_id", "title", "apply_link", "description", "mandatory_skills",
            "nice_to_have_skills", "job_type", "hourly_rate", "budget", "duration",
            "hours_per_week", "experience_level", "project_type", "work_type",
            "location", "client_location", "client_company_profile",
        ], row))
        if job["job_id"] in existing:
            continue
        skills = "; ".join(filter(None, [job.get("mandatory_skills"), job.get("nice_to_have_skills")]))
        description = job.get("description") or ""
        scored = sorted(
            ((p, gsheet_matcher.score_profile(p, job.get("title", ""), skills, description)) for p in profiles),
            key=lambda x: x[1], reverse=True,
        )
        if not scored or not gsheet_matcher.proposal_eligible(
            scored[0][0], job.get("title", ""), skills, min_score=threshold,
            description=description,
        ):
            continue
        best = scored[0][0]
        job["profile"] = best.get("name", "")
        job["relevancy_score"] = scored[0][1]
        job["profile_skills"] = [s for s in (best.get("skills") or []) if str(s).strip()]
        job["rules"] = extract_job_rules(job.get("description", ""))
        candidates.append(job)
    return candidates[:limit] if limit else candidates


# Many Upwork postings auto-reject proposals that ignore embedded application
# instructions ("start your proposal with +261", "include your rate", ...).
# The generator must extract and obey these to avoid wasting AI quota.
_COUNTRY_CODES = {
    "madagascar": "+261", "nigeria": "+234", "india": "+91",
    "philippines": "+63", "pakistan": "+92", "bangladesh": "+880",
    "kenya": "+254", "ghana": "+233", "vietnam": "+84", "indonesia": "+62",
    "brazil": "+55", "mexico": "+52", "usa": "+1", "united states": "+1",
    "canada": "+1", "uk": "+44", "united kingdom": "+44", "germany": "+49",
    "france": "+33", "australia": "+61", "poland": "+48", "romania": "+40",
    "ukraine": "+380", "turkey": "+90", "egypt": "+20", "south africa": "+27",
}


def extract_job_rules(description: str) -> dict:
    """Extract application instructions from a job description.

    Returns a dict with:
      required_prefix  - exact text the proposal must start with (or None)
      needs_rate       - client asked for the freelancer's rate
      needs_availability - client asked for availability / screen-share
      needs_project    - client asked for a specific project example
      needs_links      - client asked for GitHub/portfolio/demo links
      needs_strengths  - client asked which areas are genuine strengths
    """
    text = description or ""
    rules = {
        "required_prefix": None,
        "needs_rate": False,
        "needs_availability": False,
        "needs_project": False,
        "needs_links": False,
        "needs_strengths": False,
    }
    # Required opening keyword/prefix: "start your proposal with X",
    # "begin your message with X", "must start with X", "first characters ...".
    captured = None
    m = re.search(
        r"(?:start|begin|open|must\s+start|should\s+start)\s+(?:your\s+)?"
        r"(?:proposal|message|application|cover\s*letter|response|bid)?\s*"
        r"(?:with|by|using)\s+([A-Za-z0-9+.-]+(?:\s+[A-Za-z0-9+.-]+){0,6})",
        text, re.I,
    )
    if m:
        captured = m.group(1).strip()
    if not captured:
        m = re.search(
            r"(?:first\s+(?:characters|line|words))\s+of\s+your\s+"
            r"(?:proposal|message|application)[^.]*?(?:is|with|should\s+be|:)\s*"
            r"([A-Za-z0-9+.-]+(?:\s+[A-Za-z0-9+.-]+){0,6})",
            text, re.I,
        )
        if m:
            captured = m.group(1).strip()
    if captured:
        # Skip filler words, trim stray punctuation, and reduce to a clean
        # keyword/phrase: all-caps keywords and +codes are taken as-is, longer
        # phrases are kept for country-code resolution.
        tokens = captured.split()
        while tokens and tokens[0].lower() in ("the", "a", "an", "word", "number", "phrase", "letter"):
            tokens.pop(0)
        if not tokens:
            captured = None
        elif tokens[0].startswith("+"):
            captured = tokens[0].rstrip(".,;:")
        elif tokens[0].isalpha() and tokens[0].isupper() and len(tokens[0]) <= 20:
            captured = tokens[0].rstrip(".,;:")
        else:
            captured = " ".join(tokens[:6]).strip().rstrip(".,;:")
    if captured:
        if "dialing code" in captured.lower() or "country code" in captured.lower():
            country = None
            cm = re.search(r"of\s+([A-Za-z][A-Za-z\s-]{2,30})\b", captured)
            if cm:
                country = cm.group(1).strip().lower()
            code = _COUNTRY_CODES.get(country)
            if code:
                rules["required_prefix"] = code
            elif re.search(r"\+\d{1,4}", captured):
                rules["required_prefix"] = re.search(r"\+\d{1,4}", captured).group(0)
        elif len(captured) <= 40:
            rules["required_prefix"] = captured
    low = text.lower()
    rules["needs_rate"] = bool(re.search(r"(?:your\s+)?(?:hourly\s+)?rate\b", low))
    rules["needs_availability"] = bool(re.search(r"(availability|available\s+(?:this\s+week|for\s+a\s*screen|for\s*the\s*role)|screen\s*-?share)", low))
    rules["needs_project"] = bool(re.search(r"(specific\s+[\w\s]{0,20}?project|project\s+you\s+worked\s+on|what\s+you\s+built|built\s+and\s+(?:shipped|fixed))", low))
    rules["needs_links"] = bool(re.search(r"\b(github|portfolio|demo|links?)\b", low))
    rules["needs_strengths"] = bool(re.search(r"(which\s+(?:of\s+the\s+)?\w+\s+areas?\s+are|genuine\s+strengths|real\s+strengths|honest(?:ly)?[^.]{0,40}strength)", low))
    return rules


def _rule_text(rules: dict) -> str:
    lines = []
    if rules.get("required_prefix"):
        lines.append(f"- Start your proposal with exactly: {rules['required_prefix']}")
    requested = []
    if rules.get("needs_rate"):
        requested.append("your hourly rate")
    if rules.get("needs_availability"):
        requested.append("your availability")
    if rules.get("needs_project"):
        requested.append("a specific project example")
    if rules.get("needs_links"):
        requested.append("links (GitHub/portfolio/demo)")
    if rules.get("needs_strengths"):
        requested.append("which areas are your genuine strengths")
    if requested:
        lines.append("The client explicitly asks you to include: " + "; ".join(requested) + ".")
    return "\n".join(lines)


def _field_lines(job: dict) -> str:
    fields = [
        ("Job type", job.get("job_type")), ("Rate", job.get("hourly_rate")),
        ("Budget", job.get("budget")), ("Duration", job.get("duration")),
        ("Hours", job.get("hours_per_week")), ("Experience", job.get("experience_level")),
        ("Project type", job.get("project_type")), ("Work type", job.get("work_type")),
        ("Location", job.get("location")), ("Client location", job.get("client_location")),
        ("Client profile", job.get("client_company_profile")),
        ("Mandatory skills", job.get("mandatory_skills")),
        ("Nice-to-have skills", job.get("nice_to_have_skills")),
    ]
    return "\n".join(f"{name}: {value}" for name, value in fields if value)


def build_messages(job: dict) -> list:
    profile_skills = job.get("profile_skills") or []
    profile_text = ", ".join(profile_skills) if profile_skills else "(no verified skill list available)"
    profile_name = (job.get("profile") or "").strip()
    if not profile_name:
        raise ValueError("A matched profile name is required to generate a proposal")
    bold_sig = bold_name(profile_name)
    rules = job.get("rules") or {}
    rule_block = _rule_text(rules)
    min_hourly = os.environ.get("PROPOSAL_MIN_HOURLY_RATE", "18").strip()
    budget_note = os.environ.get("PROPOSAL_BUDGET_NOTE", "").strip()
    facts = []
    if min_hourly:
        facts.append(f"Minimum hourly rate to quote when estimating a rate: ${min_hourly}")
    if budget_note:
        facts.append(f"Budget note (only when quoting a budget): {budget_note}")
    # Tell the model the job's compensation type and band so it quotes the
    # right kind of figure. Without this it invented an hourly rate on a
    # fixed-price listing (e.g. an AI-voice job budgeted $1,500 was quoted
    # "$20/hour", which is nonsensical to the client). For hourly jobs the
    # floor is explicitly a FLOOR, not a target - the model should quote a
    # sensible rate for the scope within the client's range, only bounded by
    # (not anchored to) the minimum.
    jtype = ((job.get("job_type") or "").strip() or "Hourly").lower()
    hourly = (job.get("hourly_rate") or "").strip()
    budget = (job.get("budget") or "").strip()
    if "fixed" in jtype or budget:
        facts.append(f"This job is FIXED-PRICE (budget {budget or 'set by client'}). "
                     "Only quote a fixed price or a scope-derived budget estimate if the client asks; "
                     "never quote an hourly rate for a fixed-price job.")
    elif hourly:
        facts.append(f"This job is HOURLY (client range {hourly}). If you quote a rate, "
                     f"suggest a figure appropriate to the project's scope and complexity within this range, "
                     f"and never go below the ${min_hourly} minimum. Do not treat the minimum as a default - "
                     f"quote more when the work justifies it.")
    facts_text = "\n".join(facts) if facts else "(no rate/budget facts configured)"
    system = f"""You write concise, natural, human-sounding Upwork proposals for {profile_name}. Ground every claim strictly in the supplied job details and the supplied verified profile skill list. Strict rules:\n1. Never invent experience, tools, platforms, certifications, clients, projects, years, metrics (latency, percentages, counts), rates, prices, availability, timezones, or meeting schedules that are not explicitly stated in the job details, profile skills, or profile facts.\n2. The 'Relevant Experience' section may only reference the verified profile skills and general competence; if the job needs tools not on the profile list, say you have closely related experience or focus on approach, never claim the tool.\n3. Availability: when the client asks about availability or when a response about starting timing fits naturally, say you are available to start immediately or at the client's earliest convenience. Never invent specific dates, times, timezones, or meeting schedules.\n4. If an application rule requires starting with a specific keyword, put that exact keyword as the very first line, then a blank line, then 𝐇𝐞𝐲!.\n5. If the client asks which areas are your genuine strengths, answer confidently but stay honest: highlight the profile skills that match each area and pivot to a related capability or a sound approach. Do NOT volunteer admissions like 'less experienced', 'not an expert', 'have not worked on', or list areas where you lack experience. Never claim a specific skill you do not have, but do not volunteer weakness either.\n6. If the client asks for a specific project example or links and the profile provides none, do not fabricate one; instead frame the relevant experience around the verified profile skills and focus the closing on your approach and an offer to discuss specifics. Never write any URL (https://...) anywhere in the proposal; if the client asks for links say they are available on request.\n7. No AI-style language, no em dashes, en dashes, double hyphens, emojis, semicolons, or phrases like 'as an AI', 'I am excited to', 'leverage', 'seamless', 'robust solution', 'cutting-edge'. Use commas, periods, colons, or parentheses instead of dashes.\n8. Never include a 'Profile:' metadata line in the body; the profile name appears only in the sign-off.\n9. Timeline and budget: ONLY when the client explicitly asks for a timeline or budget estimate, provide a sensible estimate derived from the scope in the job description with a comfortable margin (never under-commit). Match the job's pay type: quote a FIXED price or budget for a fixed-price job, and an HOURLY rate for an hourly job. If you quote an hourly rate, quote a rate that is fair for the project's scope and complexity, within the client's stated range when one is given, and never below the minimum hourly rate fact - the minimum is a floor, not a default, so bid higher when the work justifies it. On a fixed-price job never quote an hourly rate at all. When the job does not ask, never mention timelines or budgets. Never invent a fixed timeline or price that contradicts the job or the config facts.\nFollow this exact clean layout with one blank line between sections and no blank lines inside bullet lists:\n\n[required keyword line, only if an application rule demands one]\n\n𝐇𝐞𝐲!\n\n2-4 natural lines showing understanding of the job, including the exact job title.\n\n𝐑𝐞𝐥𝐞𝐯𝐚𝐧𝐭 𝐄𝐱𝐩𝐞𝐫𝐢𝐞𝐧𝐜𝐞:\n\nOne concise paragraph grounded only in the profile skills.\n\nskills: [comma-separated job-relevant skills from the job and profile]\n\n𝐌𝐲 𝐀𝐩𝐩𝐫𝐨𝐚𝐜𝐡:\n\n• Specific step\n• Specific step\n• Specific step\n• Specific step\n• Specific step\n\nOne short paragraph addressing the main technical risk or architecture decision.\n\nShort closing or CTA.\n\n𝐁𝐞𝐬𝐭 𝐫𝐞𝐠𝐚𝐫𝐝𝐬,\n{bold_sig}\n\nUse 5 or 6 bullets only. Keep the proposal concise, preferably under 1,800 characters."""
    user = f"""JOB TITLE: {job.get('title','')}\nJOB URL: {job.get('apply_link','')}\nJOB DETAILS:\n{_field_lines(job)}\n\nJOB DESCRIPTION:\n{job.get('description','')}\n\nAPPLICATION RULES (the client will auto-reject proposals that ignore these):\n{rule_block if rule_block else '(no special application rules detected)'}\n\nVERIFIED PROFILE SKILLS FOR {profile_name} (use ONLY these in the Relevant Experience section):\n{profile_text}\n\nPROFILE FACTS:\n{facts_text}\n\nWrite the proposal now. Keep it specific to this job, grounded in the verified profile skills and facts, and free of invented details. Do not output the profile name or a separate skills line before the greeting; skills belong only inside the requested proposal format. Sign off with the exact name: {profile_name}."""
    return [{"role": "system", "content": system}, {"role": "user", "content": user}]


def normalize_proposal(text: str, required_prefix: str | None = None, profile_name: str | None = None) -> str:
    text = (text or "").strip()
    # Some providers return JSON with literal escaped newlines.
    if text.startswith('{'):
        try:
            parsed_wrapper = json.loads(text)
            if isinstance(parsed_wrapper, dict) and isinstance(parsed_wrapper.get("proposal"), str):
                text = parsed_wrapper["proposal"].strip()
        except json.JSONDecodeError:
            pass
    # Some models ignore the plain-text instruction and return a JSON wrapper.
    # Extract the proposal value before applying formatting cleanup.
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict) and isinstance(parsed.get("proposal"), str):
            text = parsed["proposal"].strip()
    except json.JSONDecodeError:
        pass
    text = re.sub(r"^```(?:text|markdown)?\s*|\s*```$", "", text, flags=re.I)
    if text.startswith('{'):
        match = re.search(r'"proposal"\s*:\s*"(.*)"\s*}\s*$', text, re.S)
        if match:
            text = match.group(1).replace('\\n', '\\n').replace('\\"', '"')
    # Models may echo prompt metadata before the greeting. Keep only the
    # proposal body, beginning at the first greeting/required-keyword line.
    # A leading required-keyword line ("+261", "BANANA") is preserved.
    greeting = re.search(r"(?im)^\s*(?:𝐇𝐞𝐲!|Hey!)\s*$", text)
    if greeting:
        head = text[:greeting.start()]
        kept = []
        for line in head.splitlines():
            s = line.strip()
            if re.match(r"^\+\d{1,4}[\s.,;:]*$", s) or re.match(r"^[A-Z]{2,20}[\s.,;:]*$", s):
                kept.append(s)
        text = text[greeting.start():]
        if kept:
            text = "\n\n".join(kept) + "\n\n" + text
    text = re.sub(r"(?im)^\s*(?:profile|match|relevancy|score)\s*:\s*.*$\n?", "", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    # Remove punctuation patterns that make the text look machine-generated.
    text = text.replace("—", ",").replace("–", ",").replace("−", ",")
    text = re.sub(r"\s+,", ",", text)
    text = re.sub(r"\s*--\s*", ", ", text)
    text = re.sub(r"[ \t]+", " ", text)
    # Normalize paragraph spacing to the requested proposal layout.
    lines = text.splitlines()
    cleaned = []
    previous_blank = False
    for line in lines:
        blank = not line.strip()
        if blank and previous_blank:
            continue
        cleaned.append(line)
        previous_blank = blank
    text = "\n".join(cleaned)
    # Bullets are consecutive lines, never separated by blank lines.
    text = re.sub(r"(•[^\n]*)\n\n(?=•)", r"\1\n", text)
    # Keep exactly one blank line between paragraphs and no trailing spaces.
    text = "\n".join(line.rstrip() for line in text.splitlines())
    text = re.sub(r"\n{3,}", "\n\n", text)
    for old, new in BOLD.items():
        text = re.sub(rf"(?m)^\s*{re.escape(old)}\s*$", new, text)
    # Boldify the sign-off name (models may return it plain or already bold).
    if profile_name:
        text = re.sub(
            rf"(?m)^\s*{re.escape(profile_name.strip())}\s*$",
            bold_name(profile_name),
            text,
        )
        text = re.sub(
            rf"(?m)^\s*{re.escape(bold_name(profile_name))}\s*$",
            bold_name(profile_name),
            text,
        )
    # Canonical section spacing so every proposal has identical layout:
    # exactly one blank line after each section heading, and no blank line
    # between the closing and the signature name.
    for heading in ("𝐇𝐞𝐲!", "𝐑𝐞𝐥𝐞𝐯𝐚𝐧𝐭 𝐄𝐱𝐩𝐞𝐫𝐢𝐞𝐧𝐜𝐞:", "𝐌𝐲 𝐀𝐩𝐩𝐫𝐨𝐚𝐜𝐡:"):
        text = re.sub(rf"(?m)^{re.escape(heading)}\n(?!\n)", heading + "\n\n", text)
    text = re.sub(r"(?m)^(skills:.*)\n(?!\n)", r"\1\n\n", text)
    sign = bold_name(profile_name) if profile_name else ""
    # Models sometimes echo structured metadata anywhere in the body that
    # reads as AI-written boilerplate ("Hourly rate: $X", "Availability: ...",
    # "Links: ...", "Timeline: ..."). Drop any such standalone label-value
    # line everywhere, not just immediately before the sign-off, so an
    # intervening closing sentence can't hide it.
    text = re.sub(
        r"(?im)^(?:Hourly rate|Rate|Price|Budget|Availability|Timeline|Links|Portfolio|Project links|Rates?|Estimated timeline|Delivery timeline)\s*:.*\n?$",
        "",
        text,
    )
    text = re.sub(rf"(?m)^(𝐁𝐞𝐬𝐭 𝐫𝐞𝐠𝐚𝐫𝐝𝐬,)\n\n(?={re.escape(sign)})", r"\1\n", text)
    # One blank line before the closing signature block.
    text = re.sub(r"([^\n])\n(?=𝐁𝐞𝐬𝐭 𝐫𝐞𝐠𝐚𝐫𝐝𝐬,)", r"\1\n\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = text.strip()
    # The job's required opening keyword must be the very first characters or
    # the client's filter auto-rejects the proposal.
    if required_prefix and not text.startswith(required_prefix):
        text = required_prefix + "\n\n" + text
    return text


def _trim_to_length(proposal: str, max_chars: int = 1900) -> str:
    """Deterministically shorten an over-length proposal to fit the limit.

    Models cannot count characters, so a prompt-only repair loop keeps coming
    back over the hard validation ceiling. This drops whole trailing sentences
    from the prose paragraphs (intro, experience, risk, closing) until the
    proposal fits. Structure is never touched: the required-keyword line,
    greeting, section headings, the skills line, every bullet, and the
    sign-off block are preserved verbatim. Raises ValueError when even the
    untouchable skeleton exceeds the budget, so the caller falls back to a
    normal repair attempt.
    """
    lines = proposal.split("\n")
    sign_idx = next((i for i, ln in enumerate(lines) if ln.strip() == "𝐁𝐞𝐬𝐭 𝐫𝐞𝐠𝐚𝐫𝐝𝐬,"), None)
    if sign_idx is None:
        raise ValueError("cannot trim: no signature block found")

    def is_protected(i: int) -> bool:
        ln = lines[i]
        s = ln.strip()
        if not s:
            return True
        if any(s.startswith(h) for h in ("𝐇𝐞𝐲!", "𝐑𝐞𝐥𝐞𝐯𝐚𝐧𝐭 𝐄𝐱𝐩𝐞𝐫𝐢𝐞𝐧𝐜𝐲:", "𝐌𝐲 𝐀𝐩𝐩𝐫𝐨𝐚𝐜𝐡:")):
            return True
        if s.startswith("skills:") or s.startswith("•"):
            return True
        if i >= sign_idx:
            return True
        return False

    if sum(len(ln) + 1 for i, ln in enumerate(lines) if is_protected(i)) > max_chars:
        raise ValueError("cannot trim: fixed structure alone exceeds the limit")

    # Candidate paragraphs: consecutive unprotected, non-empty line runs.
    paragraphs = []
    i = 0
    while i < sign_idx:
        if is_protected(i):
            i += 1
            continue
        start = i
        while i < sign_idx and not is_protected(i):
            i += 1
        paragraphs.append((start, i))

    def total_len() -> int:
        return sum(len(ln) + 1 for ln in lines) - 1

    # Drop sentences from the LAST paragraph first (closing, then risk,
    # then experience, then intro) so cuts land where detail is least needed.
    for start, end in reversed(paragraphs):
        while total_len() > max_chars:
            para = "\n".join(lines[start:end])
            sentences = re.split(r"(?<=[.!?])\s+", para)
            if len(sentences) <= 1:
                break
            kept = " ".join(sentences[:-1]).strip()
            if not kept:
                break
            rebuilt = kept.split("\n")
            lines[start:end] = rebuilt
            end = start + len(rebuilt)
        if total_len() <= max_chars:
            break
    trimmed = "\n".join(lines)
    if len(trimmed) > max_chars:
        raise ValueError(f"cannot trim below {max_chars} characters")
    return trimmed


def validate_proposal(proposal: str, title: str, rules: dict | None = None, profile_name: str | None = None,
                      fixed_price: bool = False) -> None:
    rules = rules or {}
    required = ("𝐇𝐞𝐲!", "𝐑𝐞𝐥𝐞𝐯𝐚𝐧𝐭 𝐄𝐱𝐩𝐞𝐫𝐢𝐞𝐧𝐜𝐞:", "𝐌𝐲 𝐀𝐩𝐩𝐫𝐨𝐚𝐜𝐡:", "𝐁𝐞𝐬𝐭 𝐫𝐞𝐠𝐚𝐫𝐝𝐬,")
    if any(section not in proposal for section in required):
        raise ValueError(f"missing required section in {title!r}")
    if not 5 <= proposal.count("•") <= 6:
        raise ValueError(f"expected 5-6 bullets, got {proposal.count('•')} in {title!r}")
    if len(proposal) > 2000:
        raise ValueError(f"proposal is too long ({len(proposal)} characters) for {title!r}")
    # The proposal must be signed by the matched profile, not a generic name.
    if profile_name:
        sign = bold_name(profile_name)
        if not proposal.rstrip().endswith(sign):
            raise ValueError(f"proposal is not signed with {profile_name!r} for {title!r}")
    # The job's required opening keyword must be present or the client's
    # filter auto-rejects the proposal.
    prefix = rules.get("required_prefix")
    if prefix and not proposal.strip().startswith(prefix):
        raise ValueError(f"proposal must start with {prefix!r} for {title!r}")
    # Rates/prices: a quoted hourly rate is allowed only at or above the
    # minimum quote floor (PROPOSAL_MIN_HOURLY_RATE), and never on a
    # fixed-price job (quoting an hourly rate there is nonsensical to the
    # client and signals an AI-written bid).
    if re.search(r"\$\s?[0-9]+(?:\.[0-9]+)?\s*/?\s*(?:hr|hour|per\s*hour)", proposal, re.I) or \
       re.search(r"hourly rate\s*:?\s*\$?\s?[0-9]+", proposal, re.I):
        if fixed_price:
            raise ValueError(f"proposal quotes an hourly rate on a fixed-price job for {title!r}")
        min_floor_raw = os.environ.get("PROPOSAL_MIN_HOURLY_RATE", "18").strip()
        m = re.search(r"[0-9]+(?:\.[0-9]+)?", min_floor_raw)
        min_floor = float(m.group(0)) if m else 18.0
        rate_m = re.search(r"\$\s?([0-9]+(?:\.[0-9]+)?)", proposal)
        if rate_m and float(rate_m.group(1)) < min_floor:
            raise ValueError(f"proposal quotes ${float(rate_m.group(1)):g} below the minimum floor ${min_floor:g} for {title!r}")
    # Availability/timing: specific invented dates are always rejected.
    if re.search(r"\b(tomorrow|tonight)\b", proposal, re.I):
        raise ValueError(f"proposal invents specific availability for {title!r}")
    # The business team asked us to stop volunteering low-expertise admissions;
    # such lines read as a lack of confidence and weaken the proposal.
    if re.search(r"\b(less experienced|not an expert|have not worked on|have not shipped|no direct experience|not deeply experienced|weak\s+(?:point|area)|do not have\s+(?:direct\s+)?experience)", proposal, re.I):
        raise ValueError(f"proposal volunteers a low-expertise admission for {title!r}")
    # URLs (GitHub/portfolio/demo links) are never verified from the profile, so
    # the model must never fabricate one. If the client asks for links, the
    # proposal should say they are available on request instead.
    if re.search(r"https?://\S+", proposal):
        raise ValueError(f"proposal fabricates a URL/link for {title!r}")
    # Screen-share mentions are only acceptable when the client asked for them.
    if re.search(r"\bscreen.?share\b", proposal, re.I) and not rules.get("needs_availability"):
        raise ValueError(f"proposal offers a screen-share for {title!r} but the job did not ask for one")


def make_proposal(job: dict, specs: list) -> str:
    messages = build_messages(job)
    # Bound each AI request so a slow free-tier endpoint cannot stall the
    # whole run: shorter per-request timeout and fewer retries for proposals.
    # json_object mode is skipped: proposals are plain text and longer prompts
    # cause providers to fail JSON generation, forcing needless fallbacks.
    for spec in specs:
        spec["timeout"] = int(os.environ.get("AI_TIMEOUT", "60"))
        spec["json_mode"] = False
    rules = job.get("rules") or {}
    prefix = rules.get("required_prefix")
    profile_name = (job.get("profile") or "").strip()
    if not profile_name:
        raise ValueError("A matched profile name is required to generate a proposal")
    fixed_price = ("fixed" in (job.get("job_type") or "").lower()) or bool(job.get("budget"))
    last_error = None
    proposal = None
    for attempt in range(3):
        if attempt == 0:
            response = ai.chat_completion(messages, specs=specs, max_retries=2)
        else:
            fixed_hint = (" This job is FIXED-PRICE - quote a fixed price or budget, never an hourly rate." if fixed_price else "")
            repair = messages + [{"role": "user", "content": (
                f"Your previous response failed validation: {last_error}. Rewrite it now. "
                "Return only the concise proposal, maximum 1,800 characters, exactly 5 bullets, "
                "with one blank line between sections, no blank lines inside bullets, no JSON, "
                "no metadata, no em dash, no en dash, no double hyphen, no commentary. "
                "Ground all claims in the verified profile skills and facts; never invent tools, "
                "metrics, rates, prices, availability, or meeting times. Never include any URL "
                "(https://...) in the proposal. Quote a timeline or budget only when the job "
                "asks, derived from scope with margin and never below the minimum hourly floor." + fixed_hint + "\n"
                "Do not volunteer that you lack experience in any area; present strengths and "
                "your approach confidently." + (
                    f" Start the proposal with exactly {prefix!r} on the first line." if prefix else ""
                ) + (
                    f" Sign off with the exact name: {profile_name}." if profile_name else ""
                )
            )}]
            response = ai.chat_completion(repair, specs=specs, max_retries=2)
        proposal = normalize_proposal(response, required_prefix=prefix, profile_name=profile_name)
        try:
            validate_proposal(proposal, job.get("title", ""), rules, profile_name, fixed_price=fixed_price)
            return proposal
        except ValueError as exc:
            last_error = exc
            # Length is a mechanical problem, not a wording problem: models
            # cannot count characters, so re-prompting rarely fixes it. Trim
            # deterministically (structure preserved) and re-validate; if the
            # trim cannot fit, continue with the normal repair attempts.
            if "too long" in str(exc):
                try:
                    trimmed = _trim_to_length(proposal)
                    validate_proposal(trimmed, job.get("title", ""), rules, profile_name, fixed_price=fixed_price)
                    logging.info("Proposal trimmed to %d characters for %s", len(trimmed), job.get("title", ""))
                    return trimmed
                except ValueError as trim_exc:
                    logging.warning("Deterministic trim unavailable for %s: %s", job.get("title", ""), trim_exc)
    raise ValueError(f"proposal failed validation after 3 attempts: {last_error}")



def _b64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode()


def _service_account() -> dict:
    raw = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON")
    path = os.environ.get("GOOGLE_SERVICE_ACCOUNT_FILE")
    if raw:
        return json.loads(raw)
    if path:
        return json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    raise RuntimeError("Set GOOGLE_SERVICE_ACCOUNT_FILE or GOOGLE_SERVICE_ACCOUNT_JSON")


def google_access_token(account: dict) -> str:
    """JWT-bearer token covering both Docs and Sheets APIs.

    The scope string must list every API the token may touch; a token minted
    with only the Documents scope is rejected with 403 by the Sheets API even
    when the service account is an editor on the spreadsheet.
    """
    now = int(time.time())
    scopes = " ".join([
        "https://www.googleapis.com/auth/documents",
        "https://www.googleapis.com/auth/spreadsheets",
    ])
    header = _b64url(json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode())
    claim = _b64url(json.dumps({"iss": account["client_email"], "scope": scopes, "aud": "https://oauth2.googleapis.com/token", "iat": now, "exp": now + 3600}, separators=(",", ":")).encode())
    unsigned = f"{header}.{claim}".encode()
    try:
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding
        key = serialization.load_pem_private_key(account["private_key"].encode(), password=None)
        signature = key.sign(unsigned, padding.PKCS1v15(), hashes.SHA256())
    except ImportError as exc:
        raise RuntimeError("Google service-account auth requires cryptography; install requirements.txt") from exc
    body = urllib.parse.urlencode({"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": f"{header}.{claim}.{_b64url(signature)}"}).encode()
    req = urllib.request.Request("https://oauth2.googleapis.com/token", data=body, method="POST", headers={"Content-Type": "application/x-www-form-urlencoded"})
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.loads(response.read())['access_token']


def sheets_request(token: str, spreadsheet_id: str, payload: dict) -> dict:
    req = urllib.request.Request(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}:batchUpdate",
        data=json.dumps(payload).encode(), method="POST",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=60) as response:
        return json.loads(response.read())


def sheets_get(token: str, spreadsheet_id: str, params: str = "") -> dict:
    req = urllib.request.Request(
        f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}{params}",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(req, timeout=60) as response:
        return json.loads(response.read())


def _sheet_title_id(spreadsheet: dict, title: str):
    for sheet in spreadsheet.get("sheets", []):
        props = sheet.get("properties", {})
        if props.get("title") == title:
            return props.get("sheetId")
    return None


def _cell_value(v):
    """Encode a Python value into a Sheets cell value object.

    A bare scalar is invalid in userEnteredValue; it must be wrapped in a
    typed object (stringValue/numberValue/boolValue), otherwise the API
    returns 400 Bad Request.
    """
    if isinstance(v, bool):
        return {"boolValue": v}
    if isinstance(v, (int, float)):
        return {"numberValue": v}
    return {"stringValue": str(v)}


def append_to_sheet(token: str, spreadsheet_id: str, date_label: str, job: dict, proposal: str) -> str:
    spreadsheet = sheets_get(token, spreadsheet_id, "?includeGridData=false")
    sheet_id = _sheet_title_id(spreadsheet, date_label)
    if sheet_id is None:
        # Create the date tab at index 0 so the newest date is always first.
        result = sheets_request(token, spreadsheet_id, {
            "requests": [{"addSheet": {"properties": {"title": date_label, "index": 0}}}],
            "includeSpreadsheetInResponse": True,
        })
        sheet_id = _sheet_title_id(result.get("updatedSpreadsheet", {}), date_label)
        if sheet_id is None:
            spreadsheet = sheets_get(token, spreadsheet_id, "?includeGridData=false")
            sheet_id = _sheet_title_id(spreadsheet, date_label)
    # If the tab is empty (newly created), write a header row plus this job's
    # row; otherwise append the job row after the existing rows.
    data = sheets_get(token, spreadsheet_id, f"/values/{urllib.parse.quote(date_label, safe='')}!A:F")
    existing_values = data.get("values", [])
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    row = [job["title"], job.get("apply_link", ""), job.get("profile", ""), job["relevancy_score"], proposal, now]
    if not existing_values:
        values = [["Job Title", "Job URL", "Profile", "Relevance", "Proposal", "Generated At"], row]
        start_row = 0
    else:
        values = [row]
        start_row = len(existing_values)
    end_row = start_row + len(values)
    body = {"requests": [{"updateCells": {"rows": [{"values": [{"userEnteredValue": _cell_value(v)} for v in r]} for r in values], "fields": "userEnteredValue", "start": {"sheetId": sheet_id, "rowIndex": start_row, "columnIndex": 0}}}, {"repeatCell": {"range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": end_row, "startColumnIndex": 0, "endColumnIndex": 6}, "cell": {"userEnteredFormat": {"wrapStrategy": "WRAP", "verticalAlignment": "TOP"}}, "fields": "userEnteredFormat(wrapStrategy,verticalAlignment)"}}, {"updateSheetProperties": {"properties": {"sheetId": sheet_id, "index": 0}, "fields": "index"}}]}
    sheets_request(token, spreadsheet_id, body)
    return f"https://docs.google.com/spreadsheets/d/{spreadsheet_id}/edit#gid={sheet_id}"


def _slack_escape(value: str) -> str:
    """Escape text used inside a Slack mrkdwn block."""
    return (value or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def send_proposal_alert(published: list[dict], failed: list[dict], dry_run: bool = False) -> None:
    """POST a proposal-run summary to the Slack webhook. Never raises.

    `published` is a list of {title, profile_name, relevancy_score, url} dicts
    that were written; `failed` is a list of {title, error} dicts. Matches the
    alert style of the search/detail scrapers so the team sees one consistent
    summary per proposal run. On dry-run, alerts are skipped (nothing written).
    """
    if dry_run:
        return
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        logging.info("SLACK_WEBHOOK_URL not set - skipping proposal alert")
        return
    n = len(published)
    if failed:
        head = (
            f"❌ Upwork proposal run: {n} published, {len(failed)} failed."
        )
    elif n:
        head = f"✅ Upwork proposal run: {n} proposal{'s' if n != 1 else ''} generated & published."
    else:
        head = "Upwork proposal run: no eligible jobs to propose."
    blocks = [{
        "type": "section",
        "text": {"type": "mrkdwn", "text": f"*{head}*"},
    }]
    for job in published[:49]:
        title = _slack_escape(job.get("title") or "Untitled job")
        url = (job.get("url") or "").strip()
        title_text = f"<{url}|{title}>" if url else title
        score = job.get("relevancy_score")
        score_text = f"{score:.0f}%" if isinstance(score, (int, float)) else "—"
        profile = _slack_escape(job.get("profile_name") or "")
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*{title_text}*"},
            "fields": [
                {"type": "mrkdwn", "text": f"*Profile*\n{profile or 'N/A'}"},
                {"type": "mrkdwn", "text": f"*Relevancy*\n{score_text}"},
            ],
        })
    if len(published) > 49:
        blocks.append({
            "type": "context",
            "elements": [{"type": "mrkdwn", "text": f"{len(published) - 49} additional proposals in the sheet."}],
        })
    for job in failed:
        blocks.append({
            "type": "context",
            "elements": [{
                "type": "mrkdwn",
                "text": f"⚠️ Failed: {_slack_escape(job.get('title'))} - {_slack_escape(job.get('error') or 'unknown error')}",
            }],
        })
    payload = json.dumps({"blocks": blocks, "text": head}).encode("utf-8")
    req = urllib.request.Request(
        webhook, data=payload, headers={"Content-Type": "application/json"}
    )
    try:
        record_slack_payload(payload, published[:49])
        with urllib.request.urlopen(req, timeout=10) as resp:
            logging.info("Proposal alert sent (HTTP %s)", resp.status)
    except Exception as e:
        logging.warning("Proposal alert failed: %s", e)


def insert_proposal(client, job: dict, proposal: str, sheet_url: str, now: str) -> None:
    client.execute(f"""INSERT OR IGNORE INTO {PROPOSAL_TABLE}
        (job_id,title,apply_link,profile,relevancy_score,proposal,document_id,document_url,created_at)
        VALUES (?,?,?,?,?,?,?,?,?)""", (job["job_id"], job["title"], job.get("apply_link"), job.get("profile"), job["relevancy_score"], proposal, os.environ.get("GOOGLE_SHEET_ID"), sheet_url, now))


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate and optionally publish Upwork proposals")
    parser.add_argument("--db", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--threshold", type=float, default=float(os.environ.get("PROPOSAL_RELEVANCY_THRESHOLD", "30")))
    parser.add_argument("--base-url", default=None, help="override the OpenAI-compatible AI endpoint")
    parser.add_argument("--api-key", default=None, help="override the primary AI API key")
    parser.add_argument("--model", default=None, help="comma-separated AI model fallback chain")
    parser.add_argument("--job-ids-file", default=None, help="JSON file containing search-run job records; only matched jobs are considered")
    parser.add_argument("--dry-run", action="store_true", help="generate and print proposals without writing DB or Sheets")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    specs = ai.build_specs(args)
    if not specs:
        logging.error("No GROQ_API_KEY, AI_API_KEY, or GEMINI_API_KEY configured")
        return 1
    client = db_client(args)
    try:
        # Fail early with a clear message before consuming AI quota.
        if not args.dry_run:
            if not os.environ.get("GOOGLE_SHEET_ID"):
                raise RuntimeError("Set GOOGLE_SHEET_ID")
            if not (os.environ.get("GOOGLE_SERVICE_ACCOUNT_FILE") or os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON")):
                raise RuntimeError("Set GOOGLE_SERVICE_ACCOUNT_FILE or GOOGLE_SERVICE_ACCOUNT_JSON")
        requested_ids = None
        if args.job_ids_file:
            report = json.loads(Path(args.job_ids_file).read_text(encoding="utf-8"))
            # Pass every job from the report (not just the alert-time matches).
            # The alert only sees title + skills and is intentionally strict;
            # fetch_candidates re-scores with the full description, so genuine
            # single-domain jobs (e.g. a CRM automation expert for a
            # GoHighLevel attribution posting) are rescued instead of lost.
            requested_ids = [j["job_id"] for j in report.get("jobs", []) if j.get("job_id")]
            # A report with no jobs must yield zero proposals - an empty list
            # here would otherwise fall through to the unfiltered candidate
            # query and propose the whole DB backlog.
            if not requested_ids:
                logging.info("No jobs in this search run - nothing to propose")
                return 0
        jobs = fetch_candidates(client, args.threshold, args.limit, requested_ids)
        logging.info("Eligible new jobs: %d", len(jobs))
        token = None
        if not args.dry_run:
            token = google_access_token(_service_account())
        date_label = datetime.now().strftime("%Y-%m-%d")
        failures = 0
        published_alerts: list[dict] = []
        failed_alerts: list[dict] = []
        for job in jobs:
            try:
                proposal = make_proposal(job, specs)
                if args.dry_run:
                    print(f"\n{'=' * 72}\n{job['title']} ({job['relevancy_score']:.0f}%)\n{'=' * 72}\n{proposal}")
                    continue
                sheet_id = os.environ.get("GOOGLE_SHEET_ID")
                if not sheet_id:
                    raise RuntimeError("GOOGLE_SHEET_ID is not set")
                sheet_url = append_to_sheet(token, sheet_id, date_label, job, proposal)
                values = sheets_get(token, sheet_id, f"/values/{urllib.parse.quote(date_label, safe='')}!A:E").get("values", [])
                if not any(len(row) >= 5 and row[0] == job["title"] and row[4] == proposal for row in values):
                    raise RuntimeError("Google Sheets read-back verification failed")
                insert_proposal(client, job, proposal, sheet_url, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
                logging.info("Published proposal for %s", job["job_id"])
                published_alerts.append({
                    "title": job.get("title"),
                    "profile_name": job.get("profile", ""),
                    "relevancy_score": job.get("relevancy_score"),
                    "url": sheet_url,
                })
            except Exception as exc:
                failures += 1
                logging.error("Proposal failed for %s: %s", job.get("title"), exc)
                failed_alerts.append({"title": job.get("title"), "error": str(exc)})
        send_proposal_alert(published_alerts, failed_alerts, dry_run=args.dry_run)
        if failures:
            return 1
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
