
---
description: PostgreSQL and analytical warehouse modelling conventions
---

# Database rules

## Modelling

- Define the grain of every fact table in plain language before creating it.
- Separate raw records, cleaned staging data, and analytical warehouse structures.
- Follow existing schema and naming conventions.
- Use explicit primary keys, foreign keys, unique constraints, and check constraints where they represent real invariants.
- Use appropriate PostgreSQL types.
- Do not store dates, timestamps, prices, or quantities as arbitrary text.
- Use timezone-aware timestamps for instants where appropriate and document the convention.

## Warehouse design

Candidate dimensions:

- `dim_date`
- `dim_stock`
- `dim_source`
- `dim_news`

Candidate facts:

- `fact_stock_price`
- `fact_news_sentiment`
- `fact_daily_sentiment`

Do not create these automatically. First confirm analytical questions, grain, and available source fields.

- Keep dimension attributes separate from measurable facts.
- Avoid ambiguous fact-table grains and double-counting caused by joins.
- Preserve natural/source keys alongside warehouse surrogate keys where useful.
- Model slowly changing attributes only when historical changes matter.
- Store model name/version and provenance for derived sentiment data.
- Document relationships, measure meanings, and units.

## Integrity and loading

- Make uniqueness and deduplication rules explicit.
- Design incremental loads to be repeatable and idempotent.
- Use transactions for logically atomic operations.
- Handle conflicts intentionally.
- Do not use broad conflict suppression to hide data problems.
- Add indexes based on actual query and join patterns.
- Consider partitioning only when volume and query patterns justify its operational cost.

## Migrations and safety

- Use the repository's existing migration tool and conventions.
- Never reset, drop, truncate, or delete database data without explicit user approval.
- Never run destructive migrations against a shared, production, or unknown database.
- Inspect the target connection and environment before migrations or maintenance commands.
- Do not modify credentials or connection strings without permission.
- When changing a schema, inspect dependent queries, ETL jobs, reports, and application code.
- Include rollback or recovery considerations for material schema changes.