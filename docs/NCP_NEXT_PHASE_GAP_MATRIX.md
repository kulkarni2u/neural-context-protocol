# NCP Next-Phase Gap Matrix

Assessment of NCP v1.7.1 (PRs #58 and #59) against two inputs:

- **Handoff** — *NCP Pending Implementation Handoff* (reviewed commit `570872a`).
- **Plan** — *NCP Next-Phase Implementation Recommendations* (v1.7+).

Status: **Done** (in v1.7.1, tested) · **Partial** · **Missing**.

> **Branch status update:** On `feat/next-phase-matrix`, **P0-C** (read-only
> `explain_chunk`), **P0-D** (`tests/test_cross_session_poisoning.py`), **P1-A**
> and **P1-B** (v1.9.7), **P1 Native-memory benchmark**, **P1 High-fan-in
> benchmark**, **Handoff #8** and **P2 Provider interop** are done. **P0-A**,
> **P0-B** and **P1-C** are partial; their remaining gaps are listed in section 2.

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
| 7 | ContextPolicy runtime | Partial | `context_policy.py`, `api.py`, `assembler.py`, `mcp/server.py`, stores | Optional `access` section filters retrieval, expansion, recent refs, cold-start, `ncp_fetch`, `ncp_recall` and memo lookup, but only when the caller names that policy. It is **not** an authorization boundary (see P0-A). |
| 8 | Final response budgets / compact MCP mode | Done | `mcp/response_budget.py`, `Assembler.refit`, `mcp/server.py` | `fit_response` runs before streaming (`tests/test_response_budget.py::test_stream_budget_refits_before_emitting_sections`). |
| 9 | Stable prompt-cache prefixes | Done | Anthropic breakpoint before `[NCP:WHISPERS]`; `tests/test_prompt_prefix_stability.py` | Chunk `score` includes a recency term, shown to one decimal; stable across 50 min in the test, but it can tick over long gaps. |
| 10 | Cost-per-success / memo fast-path benchmarks | Done | `benchmarks/memo_reuse` (CI gate) | Simulated provider and synthetic corpus; a live-provider run is still needed for real dollar figures. It also exposed the value-correction dedup bug, now fixed. |

## 2. Next-phase plan (P0–P2)

| Recommendation | Status | Implementation | Notes / remaining gap |
|---|---|---|---|
| P0-A ContextPolicy as **authorization scope** | Partial | `ncp/context_policy.py` (`AccessPolicy`, `AccessFilter`: `pipelines`, `min_trust`, `require_verified`, `allowed_src`), pre-ranking filters in all 3 stores, `Assembler`, `api.py`, `mcp/server.py` | Remaining: the filter applies only when the caller names a `context_policy`, so a caller can omit it; it is not bound to principals; it is not applied to decision, whisper or ontology reads; repo/task-family/role/environment applicability is not implemented. Empty/omitted `access` preserves policy `sha256`. |
| P0-B MemoryPolicy | Partial | `ncp/memory_policy.py`, `_assert_edge_targets_owned` (all 3 stores), `mcp/server.py::_handle_write_memory`, `decisions.py`, `consolidation.py::cluster_by_tags` | Only derivation clamps: a chunk derived via `caused_by`/`derived_from` cannot exceed max source `base_trust` or widen `scope` (re-clamping after a source changes exempts `user_verified`), and consolidation isolates `scope`. `evidence_id` alone does not clamp (`TestGroundedClaims`). Remaining: no single policy for write eligibility, promotion, sharing or expiry. |
| P0-C Provenance & lineage | Done | `ncp/provenance.py::explain_chunk`, `ncp.api.explain_chunk`, `ncp explain --chunk`, `ncp_explain_chunk` | Read-only walk with expired/superseded/contradicted/tombstoned/missing flags; chunks hidden by `ContextPolicy.access` or principal pipelines are reported as missing. Limits: consolidation deletes merged-away content, so only the id, tombstone and alias remain; `redacted` flags are never set; the walk uses the sync store interface. |
| P0-D Cross-session poisoning suite | **Done** | `tests/test_cross_session_poisoning.py` | End-to-end checks across all read paths, derivation clamps, consolidation scope isolation, memo gating, and `explain_chunk`. |
| P1-A Structured outcome evidence | **Done** | `OutcomeRecord` context fields, `eval_source`, migration 020 | Shipped in v1.9.7. |
| P1-B Versioned procedures | **Done** | `ncp/refine.py`, `ncp/improvement.py` | Shipped in v1.9.7. |
| P1-C Failure-aware offline eval | Partial | `ncp/eval.py` (`classify_outcome_failure`, `build_failure_report`), `tests/test_failure_eval.py` | Offline, one category per failure by fixed precedence. Remaining: offline only; a vanished custom-named source that left no tombstone is ignored; lineage deeper than 32 hops is reported as unchecked. |
| P1 Native-memory benchmark | Done | `benchmarks/task_success/run.py` | `native_memory` and `token_matched_filler` control arms, 95% Wilson CIs, paired comparisons vs NCP (interval reported as degenerate when all differences are identical). Simulated native memory and mock provider. It measures retrieval vs truncation, not NCP-specific features, and `plain_rag` ties NCP (1.00 vs 1.00). |
| P1 High-fan-in benchmark | Done | `ncp/benchmarks.py::run_fanin_reduce_benchmark` | Concurrency, provenance-integrity (real `consolidate()` on a seeded duplicate set) and scoped-retrieval (with unfiltered positive control) checks; SQLite only. |
| P2 Retrieval/token efficiency | Partial | MMR, distillation, budget fitting | Live-provider dollar run for `memo_reuse` requires API keys. |
| P2 Provider interoperability | **Done** | `tests/test_mcp_schema_contract.py` | Snapshots required fields and properties for every tool in `MCP_TOOLS`. |
| Storage parity | Ongoing | SQLite / sync / async PG parity tests | Changes on this branch mirror across all 3 backends (PG live test requires running Postgres). |

## 3. Summary

Not complete. Remaining on `feat/next-phase-matrix`:

- **P0-A**: enforce access without the caller opting in; bind it to principals;
  cover decision, whisper and ontology reads; add repo/task-family/role/environment
  applicability.
- **P0-B**: write eligibility, promotion, sharing and expiry policy beyond the
  derivation clamps.
- **P1-C**: online use; detecting vanished sources with custom ids.
- **P2 Retrieval/token efficiency** and external runs: live-provider dollar runs
  (require API keys) and the live `pgvector` integration job in CI.
