# NCP Next-Phase Gap Matrix

Assessment of NCP v1.7.1 (PRs #58 and #59) against two inputs:

- **Handoff** — *NCP Pending Implementation Handoff* (reviewed commit `570872a`).
- **Plan** — *NCP Next-Phase Implementation Recommendations* (v1.7+).

Status: **Done** (in v1.7.1, tested) · **Partial** · **Missing**.

> **Branch status update:** On `feat/next-phase-matrix`, **P0-A**
> (`ContextPolicy.access` pre-ranking filter across stores, `Assembler`,
> `api.{get_context,run,stream}`, `_usable_memo`, `ncp_fetch`, `ncp_recall`,
> `ncp_lookup_memo`), **P0-B** (`MemoryPolicy` derivation invariants in
> `ncp/memory_policy.py`, all 3 store backends' `write`/`async_write`,
> `_handle_write_memory` explicit `derived_from`/`caused_by` edges,
> `decisions.py`, and scope-isolated `cluster_by_tags`), **P0-C** (read-only
> `explain_chunk` in `ncp/provenance.py`, `ncp.api.explain_chunk`,
> `ncp explain --chunk`, `ncp_explain_chunk`, plus `raw_ref`/`source_refs`
> read-back parity on `pgvector`/`pgvector_async`), **P0-D**
> (`tests/test_cross_session_poisoning.py`), **P1-A** (v1.9.7), **P1-B**
> (v1.9.7), **P1-C** (`classify_outcome_failure`/`build_failure_report` in
> `ncp/eval.py`), **P1 Native-memory benchmark** (`native_memory` and
> `token_matched_filler` arms + 95% Wilson CIs + paired comparisons in
> `benchmarks/task_success/run.py`), **P1 High-fan-in benchmark** (concurrency,
> provenance-integrity, and scoped-retrieval checks in
> `benchmarks/fanin_reduce`), **Handoff #8** (`response_max_tokens` refit before
> streaming in `ncp/mcp/server.py` and `tests/test_response_budget.py`), and
> **P2 Provider interop** (`tests/test_mcp_schema_contract.py`) are done.

## 1. Pending-handoff items

| # | Item | Status | Where | Notes / remaining gap |
|---|------|--------|-------|-----------------------|
| 1 | Async PG outcome row access | Done | `stores/base.py::merge_outcome_chunk_rows`, all 3 stores | Live sync+async PG parity for linked/legacy/combined/empty/duplicate; outcome inserts idempotent on `outcome_id`. In the CI pgvector job. |
| 2 | Python evidence attribution | Done | `api.py::_finish_turn`, `AssemblyResult.evidence_sources` | Post-trim ids only; origins tracked; memo hit links nothing and records the cached result's evidence apart. |
| 3 | Outcomes through consolidation | Done | `chunk_aliases` + `calibration.apply_outcome_aliases`, migration 017 | Equivalent merges only; prior loser applications carried; never across supersession/contradiction. Concurrent PG calibrations are serialized by an advisory lock (live sync and mixed sync/async tests). |
| 4a | Memo key context | Done | `stores/memo.py::compute_turn_memo_signature`, `compute_scoped_memo_signature` | MCP memo tools take optional `pipeline_id`/`model`/`provider`; unscoped keys are unchanged for existing hosts. |
| 4b | Memo reuse bypasses gates | Done | `memo_ineligibility` used by MCP + run/stream | Behavior change: Python reuse now needs verification by default. |
| 4c | Replacement keeps verification | Done | memo upsert SQL in all 3 stores | |
| 4d | Post-turn batch bypasses checks | Done | `mcp/server.py::_validated_batch_chunk` | Batch path still does not noise-filter or create `raw_ref`. |
| 4e | Fan-in merges before contradiction | Done | `consolidation.py::claim_polarity`, `same_claim_shape`, `_mergeable` | Polarity is a cue heuristic. Numeric value changes are never merged or deduped. Non-numeric value conflicts ("Monday" vs "Friday") are no longer deduped at write time (`claim_value_substitutions`, used by `is_near_duplicate`), but consolidation and fan-in merging still use the looser `same_claim_shape` and can merge them. |
| 5 | Provider cache/usage accounting | Done | `adapters/base.py::TokenUsage`, openai/anthropic/gemini | Cohere/Mistral/Ollama report no cache fields, so nothing to split there. |
| 6 | Streaming usage + whisper acks | Done | `openai.py` `include_usage`; `_finish_turn` acks | Anthropic already read final usage; usage now resets per request. |
| 7 | ContextPolicy runtime | Done | `context_policy.py`, `api.py`, `assembler.py`, `mcp/server.py`, stores | Optional `access` section enforces pre-ranking auth scope across retrieval, expansion, recent refs, cold-start, `ncp_fetch`, `ncp_recall`, and memo lookup. |
| 8 | Final response budgets / compact MCP mode | Done | `mcp/response_budget.py`, `Assembler.refit`, `mcp/server.py` | `fit_response` runs before streaming (`tests/test_response_budget.py::test_stream_budget_refits_before_emitting_sections`). |
| 9 | Stable prompt-cache prefixes | Done | Anthropic breakpoint before `[NCP:WHISPERS]`; `tests/test_prompt_prefix_stability.py` | Chunk `score` includes a recency term, shown to one decimal; stable across 50 min in the test, but it can tick over long gaps. |
| 10 | Cost-per-success / memo fast-path benchmarks | Done | `benchmarks/memo_reuse` (CI gate) | Simulated provider and synthetic corpus; a live-provider run is still needed for real dollar figures. It also exposed the value-correction dedup bug, now fixed. |

## 2. Next-phase plan (P0–P2)

| Recommendation | Status | Implementation | Notes / remaining gap |
|---|---|---|---|
| P0-A ContextPolicy as **authorization scope** | **Done** | `ncp/context_policy.py` (`AccessPolicy`, `AccessFilter`), SQL/pre-ranking filters in all 3 stores, `Assembler`, `api.py`, `mcp/server.py` | Empty/omitted `access` preserves policy `sha256`. |
| P0-B MemoryPolicy | **Done** | `ncp/memory_policy.py`, `_assert_edge_targets_owned` (all 3 stores), `mcp/server.py::_handle_write_memory`, `decisions.py`, `consolidation.py::cluster_by_tags` | Derived chunks (`caused_by`/`derived_from`) cannot exceed max source `base_trust` or widen `scope`; consolidation clusters isolate `scope`. Does not clamp on `evidence_id` alone (`TestGroundedClaims`). |
| P0-C Provenance & lineage | **Done** | `ncp/provenance.py::explain_chunk`, `ncp.api.explain_chunk`, `ncp explain --chunk`, `ncp_explain_chunk` | Raw unfiltered record + alias reads in SQLite and sync PG; `raw_ref`/`source_refs` read-back parity fixed on sync & async PG; reports chunks hidden by `ContextPolicy.access` or principal pipelines as missing. |
| P0-D Cross-session poisoning suite | **Done** | `tests/test_cross_session_poisoning.py` | End-to-end checks across all read paths, derivation clamps, consolidation scope isolation, memo gating, and `explain_chunk`. |
| P1-A Structured outcome evidence | **Done** | `OutcomeRecord` context fields, `eval_source`, migration 020 | Shipped in v1.9.7. |
| P1-B Versioned procedures | **Done** | `ncp/refine.py`, `ncp/improvement.py` | Shipped in v1.9.7. |
| P1-C Failure-aware offline eval | **Done** | `ncp/eval.py` (`classify_outcome_failure`, `build_failure_report`), `tests/test_failure_eval.py` | Offline taxonomy over stored outcomes + lineage. |
| P1 Native-memory benchmark | **Done** | `benchmarks/task_success/run.py` | Adds `native_memory` and `token_matched_filler` arms, 95% Wilson CIs, and paired comparisons vs NCP. |
| P1 High-fan-in benchmark | **Done** | `ncp/benchmarks.py::run_fanin_reduce_benchmark` | Adds concurrency, provenance-integrity, and scoped-retrieval checks. |
| P2 Retrieval/token efficiency | Partial | MMR, distillation, budget fitting | Live-provider dollar run for `memo_reuse` requires API keys. |
| P2 Provider interoperability | **Done** | `tests/test_mcp_schema_contract.py` | Snapshots required fields and properties for every tool in `MCP_TOOLS`. |
| Storage parity | Ongoing | SQLite / sync / async PG parity tests | Changes on this branch mirror across all 3 backends (PG live test requires running Postgres). |

## 3. Summary

All actionable P0, P1, and P2 schema-contract items in the matrix are now implemented on `feat/next-phase-matrix`. Remaining external/manual follow-ups are live-provider dollar runs (requiring API keys) and running the live `pgvector` integration job against Postgres in CI.
