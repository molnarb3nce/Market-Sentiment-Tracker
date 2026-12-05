
---
description: Data acquisition, ETL, data quality, lineage, and financial time-series rules
---

# Data engineering rules

## Source validation

Before relying on a provider, verify its current:

- access method and authentication requirements;
- API quotas and pagination;
- available fields;
- historical coverage and update frequency;
- licence and permitted usage.

Treat providers mentioned in project documentation as candidates, not confirmed dependencies.

- Do not use unauthorized scraping or bypass access controls.
- Do not assume a free tier permits academic use, bulk download, storage, or redistribution.
- Ask before using paid plans or services.
- Preserve provider attribution and source identifiers where required.

## Pipeline design

- Keep extraction, raw preservation, transformation, validation, and warehouse loading distinguishable.
- Preserve raw source data or a reproducible source reference wherever practical.
- Make ETL steps repeatable and safe to rerun.
- Prefer idempotent loads and explicit upsert/deduplication keys.
- Track run status, start/end time, source, records read/written/rejected, and error details.
- Route malformed records to a reviewable error or quarantine path instead of silently dropping them.
- Do not report a pipeline as fully successful if only part of the data loaded.

## Data quality

Validate relevant subsets of:

- required fields and nullability;
- type, range, and format constraints;
- duplicate source identifiers and business keys at the declared grain;
- timestamp validity and timezone consistency;
- ticker/company mapping;
- impossible or suspicious price values;
- missing dates and unexpected gaps;
- referential integrity between facts and dimensions.

Do not automatically delete suspicious records. Preserve enough information to investigate them and document exclusion rules.

## Financial time series

- Distinguish publication, retrieval, processing, and market-event timestamps.
- Store timestamps with a clear timezone convention.
- Do not silently discard timezone offsets.
- Account for trading sessions, weekends, holidays, market hours, and after-hours news.
- Document how an article is assigned to a stock and trading session.
- Do not forward-fill or interpolate financial data unless the analytical meaning is clear and the method is documented.
- Avoid look-ahead: prediction features must have been available at the prediction cutoff.

## Sentiment enrichment

- Treat model output as an estimate, not verified truth.
- Where possible, retain positive, negative, and neutral probabilities.
- Store the predicted label, model identifier/version, and inference time.
- Document the sentiment-score formula and its interpretation.
- Inspect edge cases such as negation, ambiguous company names, multi-company articles, and headlines without context.
- Do not aggregate unrelated companies or sources without an explicit business rule.

## NiFi and Python responsibilities

Use NiFi where orchestration, scheduling, routing, retries, and operational visibility add value.

Use Python for complex parsing, transformations, NLP, and model workflows when it is clearer.

Avoid implementing the same business transformation independently in both places.

Keep flows understandable, parameterized, observable, and safe to retry. Do not hardcode secrets in flow definitions or scripts.