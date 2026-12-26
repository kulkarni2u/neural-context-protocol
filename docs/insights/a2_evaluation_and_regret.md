# Milestone A2: Counterfactual Evaluation and Missed Retrievals

## Overview

Milestone A2 implements offline, reproducible counterfactual memory evaluation and retrieval regret analysis:

1. **05 / Counterfactual memory evaluation** (`ncp/insights/ablation.py`, `evaluate`)
2. **09 / Memory regret** (`ncp/insights/regret.py`, `RetrievalTraceWrapper` & `missed`)

## Grader & Synthetic Results

- **Default offline grader (`deterministic-kafka-v1` / `deterministic-v1`):** Pure deterministic function over frozen context item sets, pairing exact `(task_id, model_family, seed, grader_id, budget_tokens)` across baseline and ablated/swapped arms.
- **Paired statistics:** Uses `ncp.eval.paired_comparison(ablated, full)` for `full - ablated` quality in `ablation.py`, and `ncp.eval.paired_comparison(baseline, swapped)` in `regret.py`.
- **Single-pair uncertainty:** Whenever `n_pairs == 1`, results are explicitly flagged `descriptive_only = True` with no inferential confidence claims.
- **Synthetic vs. real measurements:** Fixture results in [`tests/insights/fixtures/a2_manifest.json`](../../tests/insights/fixtures/a2_manifest.json) are synthetic offline evaluations. Actual input token counts (`actual_input_tokens`) are recorded separately from paired counterfactual savings estimates (`estimated_savings`).

## Safety & Isolation Guarantees

- **Backfill disabled:** Primary ablation evaluates `C \ {item_i}` without refilling freed tokens.
- **Hard trial cap:** `max_trials` counts baseline runs as well as ablations; once spent, zero further runner calls are launched.
- **Timeouts are never quality losses:** Timed-out or errored runner outcomes are excluded with explicit reasons (`runner_timeout`, `baseline_timeout`).
- **Live evaluation opt-in:** Runners marked `is_live_provider = True` are blocked unless `allow_live_provider = True` is explicitly set; CI runs purely offline with injected deterministic runners.
- **No leakage in regret:** `RetrievalTraceWrapper` and `missed` drop unauthorized candidates before storing traces and never reveal hidden candidate IDs or counts. Later evidence may identify a candidate ID but cannot enter replay.
