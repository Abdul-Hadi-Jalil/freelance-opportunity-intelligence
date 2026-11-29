#!/usr/bin/env python3
"""
Google-Sheet enrichment for the Upwork search scraper (stdlib only).

Reads two publicly-viewable tabs of the team spreadsheet (no API key needed -
Google's CSV export endpoint works for "anyone with the link can view" sheets):

  * Applied_Jobs        (gid 0)            Date, Title, Job Post URL
  * Upwork_Profile_Skills (gid 1348812961) Name, Title, Skills, Description

For each newly scraped job the module computes:
  * the best-matching team profile + a 0-100 relevancy score (how much of the
    job's title/skills the profile covers), optionally a close second profile,
  * an "Applied" flag when the job's id appears in Applied_Jobs within the
    last APPLIED_LOOKBACK_DAYS (default 2).

Everything is fail-open: any fetch/parse error just logs a warning and returns
empty results, so the scraper and its Slack alert are never affected.

Env overrides (read at call time, so .env loading in the scraper's main()
applies):
  GSHEET_ID              spreadsheet id (default: the team sheet)
  GSHEET_APPLIED_GID     gid of the Applied_Jobs tab      (default 0)
  GSHEET_PROFILES_GID    gid of the Upwork_Profile_Skills tab (default 1348812961)
  RELEVANCY_MIN_SCORE    below this -> "No match"         (default 30)
  RELEVANCY_SECOND_DELTA second profile shown if within N points (default 10)
  APPLIED_LOOKBACK_DAYS  only flag jobs applied within N days (default 2)
"""
import csv
import io
import logging
import os
import re
import unicodedata
import urllib.request
from datetime import datetime, timedelta

DEFAULT_SHEET_ID = "<SHEET_ID>"
DEFAULT_GID_APPLIED = "0"
DEFAULT_GID_PROFILES = "1612308386"

FETCH_TIMEOUT_S = 10

# ---- scoring config (env-overridable) -------------------------------------
MIN_SCORE = float(os.environ.get("RELEVANCY_MIN_SCORE", "30"))
SECOND_DELTA = float(os.environ.get("RELEVANCY_SECOND_DELTA", "10"))
LOOKBACK_DAYS = int(os.environ.get("APPLIED_LOOKBACK_DAYS", "2"))

STOPWORDS = frozenset(
    """
    the a an and or for of to in on with at by from as is are was were be been
    it its this that these those we you they he she i we our your my their
    about into over under per via etc e g ie plus new role job work need
    developer engineer specialist expert analyst consultant manager architect
    designer writer lead senior junior freelance remote full stack hire hiring
    """.split()
)

_JOB_ID_RE = re.compile(r"~(\d+)")
_FALLBACK_ID_RE = re.compile(r"(\d{15,})")


def _env(name, default):
    """Read a config value fresh from the environment (works with .env)."""
    v = os.environ.get(name)
    return default if v is None or v == "" else v


def _refresh_config() -> None:
    global MIN_SCORE, SECOND_DELTA, LOOKBACK_DAYS
    try:
        MIN_SCORE = float(_env("RELEVANCY_MIN_SCORE", "30"))
        SECOND_DELTA = float(_env("RELEVANCY_SECOND_DELTA", "10"))
        LOOKBACK_DAYS = int(_env("APPLIED_LOOKBACK_DAYS", "2"))
    except (TypeError, ValueError):
        pass


# ---------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------
def fetch_tab_csv(gid: str) -> list:
    """Fetch one tab as a list of dict rows via Google's CSV export. [] on error."""
    sheet_id = _env("GSHEET_ID", DEFAULT_SHEET_ID)
    url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv&gid={gid}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT_S) as resp:
            raw = resp.read().decode("utf-8-sig", "replace")
        return list(csv.DictReader(io.StringIO(raw)))
    except Exception as e:
        logging.warning("Google Sheet fetch failed (gid=%s): %s", gid, e)
        return []


# ---------------------------------------------------------------------------
# Applied jobs
# ---------------------------------------------------------------------------
def _job_ids_from_url(url: str) -> set:
    """Extract candidate Upwork job ids from a job URL (the ~<digits> token)."""
    ids = set()
    for m in _JOB_ID_RE.finditer(url or ""):
        ids.add(m.group(1))
    if not ids:  # e.g. /nx/proposals/<id>?success has no ~ prefix
        for m in _FALLBACK_ID_RE.finditer(url or ""):
            ids.add(m.group(1))
    return ids


def _parse_date(value: str, today: datetime) -> datetime | None:
    """Parse sheet dates like '12 Aug', '12 Aug 2026' or '2026-08-12'."""
    s = (value or "").strip()
    if not s:
        return None
    for fmt in ("%d %b %Y", "%d %b", "%b %d %Y", "%b %d", "%Y-%m-%d"):
        try:
            d = datetime.strptime(s, fmt)
            if "%Y" not in fmt:
                d = d.replace(year=today.year)
            return d
        except ValueError:
            continue
    return None


def load_applied_ids(lookback_days: int | None = None) -> set:
    """Job ids applied to within the last `lookback_days` (default 2)."""
    _refresh_config()
    days = LOOKBACK_DAYS if lookback_days is None else lookback_days
    today = datetime.now()
    cutoff = today - timedelta(days=days)
    applied = set()
    for row in fetch_tab_csv(_env("GSHEET_APPLIED_GID", DEFAULT_GID_APPLIED)):
        ids = _job_ids_from_url((row.get("Job Post") or "").strip())
        if not ids:
            continue
        applied_on = _parse_date(row.get("Date") or "", today)
        if applied_on is None:
            logging.info("Applied_Jobs: unparseable date %r - not flagged", row.get("Date"))
            continue
        if applied_on >= cutoff:
            applied |= ids
    return applied


# ---------------------------------------------------------------------------
# Profiles + scoring
# ---------------------------------------------------------------------------
def _normalize(text: str) -> str:
    """Lowercase, strip diacritics (bold-unicode etc.), collapse separators."""
    text = unicodedata.normalize("NFKD", text or "")
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.lower()
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return text.strip()


def _tokens(text: str) -> set:
    toks = set()
    for t in _normalize(text).split():
        if len(t) < 2 or t in STOPWORDS:
            continue
        toks.add(t)
    return toks


# These words are useful for reading a listing but are too common to identify
# the right profile on their own. They are retained for phrase matching (e.g.
# "AI Agent Development") but excluded from loose title-token evidence.
GENERIC_SIGNAL_TOKENS = frozenset(
    """
    ai data api development software python sql automation engineering engineer
    developer integration application app web cloud system systems platform
    technology technical solution solutions service services tool tools
    business process work analytics analysis marketing database
    """.split()
)

# A single exact skill such as Python, Excel, or API Integration is weak
# evidence. It may support a stronger match, but cannot identify a profile by
# itself. Multi-word domain skills remain useful unless they are explicitly
# broad here.
LOW_SIGNAL_PHRASES = frozenset(
    {
        "ai",
        "python",
        "sql",
        "api",
        "automation",
        "ai development",
        "api integration",
        "app development",
        "web development",
        "database administration",
        "microsoft excel",
        "software qa",
        "marketing strategy",
    }
)

# Distinctive one-word technologies can be strong evidence when they appear as
# an exact Upwork skill (Flask, Snowflake, n8n, etc.).
STRONG_SINGLE_SKILLS = frozenset(
    """
    airflow airtable bigquery chatbot claude dbt django etl flask hadoop kafka
    langchain looker mongodb mysql n8n postgresql redshift snowflake tableau
    zapier databricks qlikview superset spark scrapy
    """.split()
)

# Acronym / short-form aliases for curated multi-word profile skills. When a
# profile carries the full form (e.g. "machine learning"), its short form
# ("ml") becomes a legitimate title signal too - so a "Senior ML Engineer"
# listing matches the profile instead of scoring only on the skill phrase.
# The alias token is only added when the full form is actually in the
# profile's curated skill list, so a bare title never invents a match.
# NOTE: "ai" is deliberately NOT an alias - "AI" appears in the titles of
# video editors, bookkeepers, recruiters and designers, so a bare "AI" title
# token would create false matches for every AI-marketing/creative job.
# Genuine AI engineering jobs match on their curated skills (e.g. "ai agent
# development", "retrieval augmented generation") instead.
SKILL_ACRONYM_ALIASES = {
    "ml": "machine learning",
    "rag": "retrieval augmented generation",
}


def _skill_phrases(text: str) -> list:
    """Split tile/profile skill labels while preserving multi-word phrases."""
    phrases = []
    for raw in re.split(r"[;\n|]+", text or ""):
        phrase = _normalize(raw)
        if phrase and phrase not in phrases:
            phrases.append(phrase)
    return phrases


def _phrase_quality(phrase: str) -> float:
    """Return evidence strength: 0 weak, 1 medium, 2 strong."""
    phrase = _normalize(phrase)
    if not phrase:
        return 0.0
    if phrase in LOW_SIGNAL_PHRASES:
        return 1.0
    words = set(phrase.split())
    if len(words) == 1:
        return 2.0 if phrase in STRONG_SINGLE_SKILLS else 0.0
    # A multi-word phrase with at least one domain-specific word is strong.
    if words - GENERIC_SIGNAL_TOKENS:
        return 2.0
    return 1.0


def _phrase_matches(job_phrase: str, profile_phrase: str) -> bool:
    """Match a job skill against a curated profile skill label.

    Matches when the two phrases are identical, or one is a sub-phrase of the
    other (either direction):
      - job "Power BI" inside profile "Microsoft Power BI Data Visualization"
      - profile "tableau" inside job "Tableau Desktop"
    The contained (shorter) side must carry real signal - at least two words
    or a distinctive one-word skill - so a bare generic word like "ai" or
    "data" never creates a match by being a substring of a longer label.
    """
    if not job_phrase or not profile_phrase:
        return False
    if job_phrase == profile_phrase:
        return True
    profile_words = set(profile_phrase.split())
    job_words = set(job_phrase.split())
    # Profile is a sub-phrase of the job label (longer job label).
    if len(profile_words) >= 2 and profile_words <= job_words:
        return True
    # Job is a sub-phrase of the curated profile label (longer profile label).
    if len(job_words) >= 2 and job_words <= profile_words and _phrase_quality(job_phrase) >= 1:
        return True
    # Single distinctive word on either side (e.g. profile "tableau" vs
    # job "Tableau Desktop", or job "looker" vs profile "Looker Studio").
    if len(profile_words) == 1 and profile_words <= job_words and _phrase_quality(profile_phrase) >= 2:
        return True
    if len(job_words) == 1 and job_words <= profile_words and _phrase_quality(job_phrase) >= 2:
        return True
    return False


def load_profiles() -> list:
    """Parse the Upwork_Profile_Skills tab into scoreable profile dicts."""
    profiles = []
    for row in fetch_tab_csv(_env("GSHEET_PROFILES_GID", DEFAULT_GID_PROFILES)):
        name = (row.get("Name") or "").strip()
        if not name:
            continue
        skills = _skill_phrases(row.get("Skills") or "")
        title = _normalize(row.get("Title") or "")
        corpus = set()
        alias_tokens = set()
        for sk in skills:
            corpus |= _tokens(sk)
            # A curated skill's short form (ml/rag/ai) is a deliberate signal
            # derived from the full skill name, so it bypasses the generic
            # filter that otherwise keeps bare acronyms out of title matches.
            for short, full in SKILL_ACRONYM_ALIASES.items():
                if full in sk:
                    alias_tokens.add(short)
        corpus |= _tokens(title)
        # Only distinctive profile terms may support a loose title match.
        focus_tokens = ((corpus - GENERIC_SIGNAL_TOKENS) - STOPWORDS) | alias_tokens
        # The free-text Description is intentionally not used as primary
        # evidence: its prose contains generic words that inflated unrelated
        # jobs. Skills + profile title are curated; descriptions can be added
        # later as low-weight supplementary evidence if needed.
        profiles.append({
            "name": name,
            "skills": skills,
            "corpus": corpus,
            "focus_tokens": focus_tokens,
        })
    return profiles


def _match_evidence(profile: dict, title: str, skills_text: str) -> dict:
    """Collect phrase and distinctive-title evidence for one profile."""
    job_title = _normalize(title)
    job_skills = _skill_phrases(skills_text)
    # Count each profile skill at most once. For example, a listing containing
    # "Machine Learning", "Machine Learning Model", and "Machine Learning
    # Algorithm" must not turn one profile skill into three separate matches.
    matched = []
    for profile_phrase in profile["skills"]:
        qualities = [
            _phrase_quality(profile_phrase)
            for job_phrase in job_skills
            if _phrase_matches(job_phrase, profile_phrase)
        ]
        quality = max(qualities, default=0.0)
        if quality:
            matched.append((profile_phrase, quality))

    title_hits = sorted(
        _tokens(title) & profile.get("focus_tokens", set())
    )
    title_phrase_hits = [
        phrase for phrase in profile["skills"]
        if _phrase_quality(phrase) and len(phrase.split()) >= 2 and phrase in job_title
    ]
    strong = [phrase for phrase, quality in matched if quality >= 2.0]
    medium = [phrase for phrase, quality in matched if quality == 1.0]
    return {
        "strong": strong,
        "medium": medium,
        "title_hits": title_hits,
        "title_phrase_hits": title_phrase_hits,
    }


def _related_job_skills(profile: dict, job_phrases: list) -> tuple:
    """How much of the job's skill list the profile covers.

    Returns (related, total): the number of the job's skill phrases that share
    a genuine token with the profile (a distinctive focus token, or a standalone
    single-token profile skill such as ``automation``), and the job's total
    phrase count. Generic filler tokens (``development``, ``data``, ...) only
    count when they are an explicit standalone profile skill, so a lone
    ``PostgreSQL`` among nine front-end skills never looks like coverage.
    """
    corpus = profile.get("corpus", set())
    focus = profile.get("focus_tokens", set())
    single_skill_tokens = {
        sk for sk in profile.get("skills", []) if len(sk.split()) == 1
    }
    related = 0
    for jp in job_phrases:
        words = set(jp.split())
        hits = (words & focus) | (words & single_skill_tokens & corpus)
        if hits:
            related += 1
    return related, len(job_phrases)


# Short-form platform names that commonly appear in job prose instead of the
# curated multi-word skill label. Used only to echo a matched skill from the
# description (e.g. "Deploy to AWS" reinforcing ``amazon web services``).
DESCRIPTION_ABBREVIATIONS = {
    "aws": "amazon web services",
    "gcp": "google cloud platform",
    "k8s": "kubernetes",
    "snow": "snowflake",
}


def _corroborated(profile: dict, title: str, skills_text: str) -> bool:
    """Whether a profile/job match is more than a single coincidental skill.

    A lone strong skill (e.g. ``postgresql`` in a React listing, or ``aws`` in
    a Linux-admin job) is not a real match on its own. Genuine matches always
    carry corroboration: a second strong skill, any medium skill, a multi-word
    title phrase, real coverage of the job's skill list, or a single-token
    title hit *paired with* at least one overlapping job skill. A bare single
    title token (``claude`` in a freelance-chat job, ``generation`` in a sales
    role, ``crm`` in an appointment-setter listing) with zero job-skill
    overlap is coincidence, exactly like the Next.js/``postgresql`` case.
    """
    evidence = _match_evidence(profile, title, skills_text)
    strong = len(evidence["strong"])
    medium = len(evidence["medium"])
    title_phrases = len(evidence["title_phrase_hits"])
    if strong >= 2 or medium >= 1 or title_phrases >= 1:
        return True
    related, total = _related_job_skills(profile, _skill_phrases(skills_text))
    if related >= 2:
        return True
    if total and related / total >= 0.5:
        return True
    # A single-token title hit needs at least one overlapping job skill to be
    # credible (e.g. title "Power BI" plus a ``data visualization`` job skill).
    if evidence["title_hits"] and related >= 1:
        return True
    return False


def _description_corroborates(profile: dict, title: str, skills_text: str, description: str) -> bool:
    """Rescue a genuine lone-skill match whose job description proves the domain.

    The alert-level ``_corroborated`` gate deliberately drops lone coincidental
    strong skills (``postgresql`` in a React listing). But a genuine job whose
    single strong match *is* the core of the posting (e.g. ``crm automation``
    for a GoHighLevel attribution expert) must not be lost - the description
    proves the domain.

    The only rescue path: the description must echo the matched strong skill's
    own words or a known abbreviation (``aws`` for ``amazon web services``).
    The skill must be a curated multi-word label (single-word skills such as
    ``postgresql``/``zapier`` are never rescued). No ``other tokens`` path:
    requiring independent description tokens proved far too loose for broad
    AI/data profiles - a passing mention of ``AI``, ``model`` or ``data`` in
    an off-domain description (claims SME, document collection, sales lead
    gen) wrongly rescued 300+ irrelevant jobs.
    """
    if not description:
        return False
    evidence = _match_evidence(profile, title, skills_text)
    strong = evidence["strong"]
    if not strong or any(len(s.split()) < 2 for s in strong):
        return False
    desc_tokens = _tokens(description)
    matched_tokens = set()
    for s in strong:
        matched_tokens |= _tokens(s)
        for abbr, full in DESCRIPTION_ABBREVIATIONS.items():
            if full in s:
                matched_tokens.add(abbr)
    return bool(matched_tokens & desc_tokens)


def _description_score_evidence(profile: dict, description: str) -> float:
    """Small score bonus when the job description confirms profile domain words.

    Distinctive profile domain tokens appearing in the description (e.g.
    ``snowflake``, ``bigquery`` for a data engineer) each add a little
    confidence, capped at +12 so prose can never dominate curated skills.
    Only *distinctive* tokens count: bare generic words (``data``, ``ai``,
    ``model``, ...) and single-letter acronym aliases (``ml``/``rag``/``ai``)
    appearing in an off-domain description (a lawyer reviewing an "AI SaaS"
    contract) must not push an irrelevant job over the eligibility floor.
    """
    if not description:
        return 0.0
    hits = (
        _tokens(description)
        & profile.get("focus_tokens", set())
        - GENERIC_SIGNAL_TOKENS
        - set(SKILL_ACRONYM_ALIASES.keys())
    )
    return min(len(hits), 3) * 4.0


def score_profile(profile: dict, title: str, skills_text: str, description: str = "") -> float:
    """Return an explainable 0-100 evidence score.

    Exact Upwork skill phrases are the primary signal. Distinctive words in
    the job title add support, while generic words such as ``data``, ``AI``,
    ``Python`` and ``API`` cannot create a match alone. A job description
    (available at proposal time) adds a small bonus when it confirms the
    profile's distinctive domain words. The score is a confidence-like
    ranking, not a statistical probability.
    """
    evidence = _match_evidence(profile, title, skills_text)
    strong = len(evidence["strong"])
    medium = len(evidence["medium"])
    title_hits = len(evidence["title_hits"])
    title_phrases = len(evidence["title_phrase_hits"])

    # Strong exact skills dominate. Medium skills and distinctive title terms
    # refine the ranking but cannot make a generic one-skill listing look high.
    score = strong * 32.0 + medium * 12.0 + min(title_hits, 2) * 25.0
    score += min(title_phrases, 2) * 8.0
    score += _description_score_evidence(profile, description)
    return min(100.0, score)


def proposal_eligible(profile: dict, title: str, skills_text: str, min_score: float = MIN_SCORE,
                      description: str = "") -> bool:
    """Whether a profile/job match is strong enough to auto-propose.

    A lone coincidental strong skill (e.g. ``postgresql`` in a front-end
    listing, or ``aws`` in a Linux-admin job) must not auto-generate a
    proposal. Genuine matches always carry corroboration: a second strong
    skill, a medium skill, a title hit, real coverage of the job's skill
    list, or - at proposal time, when the full description is available - a
    description that independently confirms the profile's domain. Alerts
    still show the match (score >= min_score); this gate only controls
    auto-proposals.
    """
    if score_profile(profile, title, skills_text, description) < min_score:
        return False
    if _corroborated(profile, title, skills_text):
        return True
    return _description_corroborates(profile, title, skills_text, description)


def best_profiles(title: str, skills_text: str, profiles: list, description: str = "") -> dict:
    """Return the best credible profile and an optionally close second."""
    _refresh_config()
    if not profiles:
        return {}
    scored = []
    for profile in profiles:
        score = score_profile(profile, title, skills_text, description)
        # Route through the exact same gate the proposal generator uses
        # (proposal_eligible), so an alert match is definitionally a job that
        # will get a proposal - zero drift between the search alert and the
        # generated proposals. Lone coincidental skills drop out, and the
        # description rescue path engages whenever a description is available.
        if proposal_eligible(profile, title, skills_text, min_score=MIN_SCORE,
                             description=description):
            scored.append((score, profile["name"]))
    if not scored:
        return {}
    scored.sort(key=lambda x: (-x[0], x[1]))
    top_score, top_name = scored[0]
    result = {"name": top_name, "score": round(top_score)}
    if len(scored) > 1:
        second_score, second_name = scored[1]
        if top_score - second_score <= SECOND_DELTA:
            result["second_name"] = second_name
            result["second_score"] = round(second_score)
    return result


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------
def enrich_jobs(new_jobs: list) -> list:
    """Add profile/score/applied fields to each job dict. Never raises.

    Returns the jobs unchanged when the sheet is unreachable, so the alert
    still sends (just without the match/applied suffix).
    """
    if not new_jobs:
        return new_jobs
    try:
        applied_ids = load_applied_ids()
        profiles = load_profiles()
    except Exception as e:
        logging.warning("Sheet enrichment skipped: %s", e)
        return new_jobs

    for job in new_jobs:
        link = (job.get("apply_link") or "").strip()
        jids = _job_ids_from_url(link)
        job["applied"] = bool(jids & applied_ids) if jids else False

        match = best_profiles(job.get("title") or "", job.get("skills") or "", profiles)
        job["profile"] = match.get("name", "")
        job["score"] = match.get("score")
        job["second_profile"] = match.get("second_name", "")
        job["second_score"] = match.get("second_score")
    logging.info(
        "Sheet enrichment: %d profiles, %d applied ids (last %d days), %d jobs matched",
        len(profiles), len(applied_ids), LOOKBACK_DAYS,
        sum(1 for j in new_jobs if j.get("profile")),
    )
    return new_jobs
