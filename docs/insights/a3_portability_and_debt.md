# Milestone A3: Model Portability, Context Debt, and Unified Reporting

## Overview

Milestone A3 completes the six read-only analyses and the unified reporting CLI:

1. **11 / Knowledge portability across models** (`ncp/insights/portability.py`, `choose`)
2. **06 / Context debt** (`ncp/insights/debt.py`, `rank_issues`)
3. **Unified JSON & plain-text reporting** (`ncp/insights/report.py`, `ncp/insights/demo.py`, `ncp/insights/__main__.py`)

## Guarantees

- **Local read-only catalog:** Renderings (`raw_evidence`, `structured_facts`, `compact_summary`, `procedural_steps`) live in a local `RenderingCatalog` and are never written into shared NCP memory.
- **Invariant preservation:** Variants that drop units, negation constraints, or citations, use a stale `source_revision`, fail authorization, or exceed `budget` are rejected with explicit reasons.
- **Canonical fallback & abstention:** When no variant satisfies `quality_floor` and `min_samples` for `(model_family, task_class)`, `choose` falls back to a fitting canonical rendering or abstains (`variant_id=None`, `abstained=True`).
- **Debt scoring:** `score = severity * (1 + distinct_visible_active_tasks) * weight`, deduplicated by `(scope_id, cause_id, category)`, tie-broken by stable issue ID. Missing utility measurements are reported separately in `unknown_utility_ids` / `incomplete_coverage`, never as waste.
- **Single-object dual rendering:** `InsightsReport.to_dict()` (JSON) and `InsightsReport.to_text()` (plain text) render from the same immutable `InsightsReport` instance.
- **Advisory checks only:** `next_check` records are purely advisory (`advisory=True`) and never recommend bypassing any `AccessFilter` or exclusion.
