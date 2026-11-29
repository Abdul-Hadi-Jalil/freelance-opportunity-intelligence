# Freelance Opportunity Intelligence Pipeline

An automated opportunity-processing system that collects job listings, enriches details, matches roles to team capabilities, drafts tailored proposals, and sends operational alerts.

## Problem solved

Reviewing large volumes of freelance opportunities requires repeated browsing, qualification, skill matching, proposal preparation, duplicate checking, and follow-up tracking. This architecture turns those steps into a monitored data pipeline with explicit scoring and human review points.

## Architecture

```mermaid
flowchart LR
    S[Opportunity search] --> I[Search ingestion]
    I --> D[(Opportunity database)]
    D --> E[Detail enrichment]
    E --> M[Profile and skill matcher]
    M --> A[AI-assisted proposal drafting]
    A --> H[Human review queue]
    H --> G[Tracking sheet]
    I -.-> N[Operational alerts]
    E -.-> N
    A -.-> N
```

## Architecture diagrams

### System architecture

![System architecture](docs/diagrams/01-system-architecture.svg)

<sub>High-resolution PNG: [docs/diagrams/01-system-architecture.png](docs/diagrams/01-system-architecture.png)</sub>

## Code samples

The [`src/`](src) folder contains **sanitized excerpts** of the production code: core framework modules only. Client names are replaced with generic placeholders (`ClientA`, `Company`, `Product`), and credentials, endpoints, identifiers, client configurations and data are removed. The full source is kept in a private repository under the client agreement.

```text
src/categorize_skills.py
src/generate_proposals.py
src/gsheet_matcher.py
src/requirements.txt
src/run_health.py
src/run_hourly.sh
src/setup.sh
src/slack_audit.py
src/upwork_detail_scraper.py
src/upwork_search_scraper.py
```

## Technology

Python · Selenium · Turso/libSQL · Google Sheets API · Slack webhooks · LLM APIs · Linux scheduling · Structured health monitoring

## Engineering highlights

- Separates discovery and detail enrichment into independent passes.
- De-duplicates opportunities and tracks retry state in a durable database.
- Scores opportunities against structured team profiles and evidence.
- Validates proposal structure and length before human review.
- Records health, backlog, overlap, and failure conditions.
- Keeps service-account keys, database tokens, webhooks, logs, and customer profiles private.

## Documentation

- [Architecture](docs/architecture.md)
- [Matching and proposal flow](docs/intelligence-flow.md)
- [Security and compliance](docs/security.md)

> This repository is an architecture showcase. Scraping implementation, anti-bot handling, service credentials, logs, personal profiles, and operational source are not published.
