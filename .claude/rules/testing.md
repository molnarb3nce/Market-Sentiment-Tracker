
---
description: Testing, validation, and completion criteria
---

# Testing rules

## General

- Inspect the existing test framework, commands, and conventions before adding tests.
- Add or update tests for changed behaviour, especially business rules, transformations, validation, and data-loading logic.
- Prefer deterministic tests that do not depend on live APIs, current market data, or network availability.
- Mock external providers at the boundary.
- Use integration tests selectively where they provide meaningful coverage.
- Do not rewrite tests merely to make an implementation pass.

## Data and ETL tests

Where relevant, test:

- missing required values;
- malformed types and timestamps;
- duplicate source IDs and business keys;
- ticker/company mapping failures;
- timezone and trading-session boundary cases;
- idempotent reruns and incremental-load behaviour;
- invalid foreign keys and dimension lookups;
- partial failures and quarantine/error handling;
- empty inputs and unexpected provider responses.

Use small fixtures with known expected outputs, including edge cases.

## Sentiment and ML evaluation

- Keep test fixtures separate from training and evaluation datasets.
- Verify class-probability handling, score calculation, and empty-text behaviour.
- Use chronological splits for time-dependent prediction tasks.
- Check for target leakage and features unavailable at prediction time.
- Compare models with a simple baseline and report appropriate metrics.
- Do not describe a model as accurate or useful without measured evidence.

## Before completion

- Run the narrowest relevant tests first.
- Run broader checks when practical.
- Run available formatters, linters, and type checks if they are part of the project workflow.
- Report exact commands and actual outcomes.
- If a test could not be run, state why.
- Never claim tests passed when they were skipped, unavailable, or not executed.