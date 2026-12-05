
# Market Sentiment Tracker — Claude Code Project Guide

## 1. Project purpose

Build **Market Sentiment Tracker**, a Business Intelligence and decision-support project that explores relationships between financial-news sentiment and the market behaviour of selected technology stocks.

This is primarily a BI/data-engineering project, not simply a machine-learning application.

The intended data flow is:

`External sources → RAW → STAGE → DWH → Analytical queries / Power BI`

Phase 0 settled the companies (top 10 big tech), data sources, time windows and known data risks; see `docs/phase0-decisions.md` before planning or changing ingestion. Revisit those decisions only with the user's agreement.

## 2. Expected technologies

- **PostgreSQL** — persistent storage and analytical warehouse.
- **Apache NiFi** — orchestration, scheduling, routing, retries, and data movement where useful.
- **Python** — source-specific extraction, complex transformations, NLP sentiment inference, analysis, and ML experiments.
- **FinBERT** — candidate finance-domain sentiment model. Verify the exact model, runtime requirements, and licence before adoption.
- **Power BI** — reporting and interactive analysis.

Do not force every technology into every step. Choose the simplest maintainable tool for each responsibility and avoid duplicating transformation logic.

## 3. Candidate warehouse model

Potential dimensions:

- `dim_date`
- `dim_stock`
- `dim_source`
- `dim_news`

Potential fact tables:

- `fact_stock_price`
- `fact_news_sentiment`
- `fact_daily_sentiment`

These are starting points, not requirements to create every table immediately.

Define and document the grain of every fact table before implementation. Preserve source identifiers and lineage. Store model name/version and inference metadata when sentiment is generated.

## 4. Non-negotiable working rules

- You may inspect and modify files in the existing repository as needed.
- Never create Git commits, push, branches, or worktrees.
- Do not attempt to bypass Git restrictions through scripts, aliases, alternative commands, or other tools.
- Use at most 3 concurrently running subagents. This is a ceiling, not a target.
- Use fewer subagents, or none, whenever that is sufficient.
- Avoid delegation for routine work because it adds token and context overhead.
- Do not use paid services or incur costs without asking first.
- Do not overwrite `.env`, credentials, secrets, or local user configuration.
- Do not reset, drop, truncate, or delete database data without explicit approval.
- Do not add dependencies without explaining why they are needed and checking existing alternatives.
- Do not use unauthorized scraping or bypass provider access controls.
- Verify API access, available fields, quotas, historical coverage, and licence terms before depending on a data source.
- Do not invent data, findings, metrics, source coverage, or successful test results.
- Do not claim sentiment caused price movements. Correlation, temporal association, prediction, and causation are different concepts.

## 5. Data and analytical safeguards

- Preserve original timestamps and timezone information where available.
- Distinguish publication time, retrieval time, processing time, and market-session date.
- Account for trading sessions, weekends, holidays, market hours, and after-hours news.
- Document how news is mapped to companies and trading sessions.
- For sentiment classification, preserve positive, negative, and neutral probabilities where possible, not just the predicted label.
- A candidate continuous score is `P(positive) - P(negative)`. Document and validate the chosen formula.
- Treat model output as an estimate, not ground truth.
- Inspect ambiguous company names, negation, multi-company articles, and headlines lacking context.
- For prediction experiments, use chronological splits or walk-forward evaluation.
- Prevent look-ahead and target leakage.
- Establish simple baselines before complex models.

## 6. Implementation workflow

For substantial tasks:

1. Inspect the existing repository and relevant implementation before changing anything.
2. Summarize the current state and identify the smallest coherent change.
3. If an important requirement is unclear, ask one focused question or present concise alternatives.
4. Give a short plan for multi-step work.
5. Implement in small, reviewable increments.
6. Run relevant tests, linters, type checks, or validation commands available in the repository.
7. Review the final diff and check for unrelated changes.
8. Report changed files, important decisions, actual checks and results, and remaining limitations.

Do not rewrite working code merely to match a preferred style. Avoid unrelated refactors and unrequested features.

## 7. Code quality

- Prefer clear, modular code with explicit responsibilities.
- Follow existing project conventions.
- Avoid speculative abstractions, unnecessary design patterns, duplicated business logic, and oversized modules or classes.
- Handle errors explicitly; never silently swallow exceptions or use empty catch/except blocks.
- Validate external input at system boundaries.
- Do not add comments that merely restate code.
- Add comments only when they explain non-obvious reasoning, domain rules, assumptions, or important trade-offs.
- Keep secrets out of source control.
- Do not overwrite `.env`, credentials, or local configuration.

## 8. Subagent use

Use the main agent by default.

Delegate only when:
- subtasks are independent;
- each subtask has a narrow scope;
- file ownership can be clearly separated;
- the benefit justifies the additional token and context cost.

Do not launch multiple agents to inspect the same files or solve the same problem. Do not delegate trivial edits or routine questions. Review delegated work yourself.

## 9. Communication

- Communicate with the user in English unless asked otherwise.
- Be direct and technically precise.
- Be constructively critical: explain weak assumptions and their risks.
- Distinguish verified facts from assumptions and recommendations.
- Never claim a task is complete until relevant checks have actually run.
- At task completion, summarize changed files, important decisions, tests and actual results, and known limitations.