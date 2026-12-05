
---
description: General coding conventions for the Market Sentiment Tracker repository
---

# Coding standards

## Design and architecture

- Follow the architecture, naming, formatting, and language conventions already used in the repository.
- Prefer simple, readable solutions over clever or unnecessarily abstract designs.
- Keep functions, classes, and modules focused on clear responsibilities.
- Avoid speculative abstractions, unnecessary interfaces, wrapper layers, and design patterns without a concrete benefit.
- Reuse existing utilities and business logic instead of duplicating them.
- Keep business rules in the appropriate service or domain layer rather than scattering them across API or presentation code.
- Do not change architectural boundaries without understanding the impact on existing components.

## Error handling and validation

- Handle errors explicitly.
- Never silently swallow exceptions.
- Avoid empty `catch` or `except` blocks.
- Avoid broad exception handling without a clear reason.
- Validate external input and data at system boundaries.
- Error messages should be useful without exposing credentials or sensitive information.

## Dependencies and configuration

- Explain why a new dependency is needed before adding it.
- Check whether existing dependencies or standard-library features are sufficient.
- Do not introduce paid APIs or services without asking first.
- Keep secrets out of source control.
- Never overwrite `.env`, credentials, or local configuration without explicit permission.
- Do not upgrade unrelated dependencies as part of a focused task.

## Comments and documentation

- Do not add comments that merely describe what the code already says.
- Prefer expressive names and simple control flow.
- Add comments only when they explain:
  - non-obvious reasoning;
  - domain-specific rules;
  - assumptions or constraints;
  - important technical trade-offs.
- Update documentation when behaviour, setup, architecture, or operational requirements materially change.

## Scope control

- Implement only what the task requires.
- Avoid unrelated refactors and formatting churn.
- Preserve existing behaviour unless a change is explicitly requested.
- Before changing public interfaces, inspect callers and explain compatibility implications.