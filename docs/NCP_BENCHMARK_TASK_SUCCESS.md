# NCP Task-Success Benchmark
## Context adequacy at a matched token budget

This benchmark complements the deterministic token-accounting benchmarks
(`benchmarks/coding_pipeline/`, `benchmarks/needle/`) and the single-scenario
live-provider benchmark (`benchmarks/efficacy/`) with a multi-task harness
that evaluates **whether the facts a task needs survive into a context built
under a fixed token budget**. It measures retrieval versus truncation, not
NCP-specific features (trust weighting, supersession, whispers,
consolidation), and plain BM25 retrieval ties NCP on it (see
[Plain RAG arm](#plain-rag-arm)). Context-construction conditions:

- `ncp` — scripted multi-agent turns are written into a fresh SQLite store
  as chunks (varying `base_trust`/`src` per writer, as in real usage), and
  the final-question context is produced by
  `Assembler.assemble(..., max_tokens=B)`.
- `sliding_window` — the raw transcript's most-recent entries that fit within
  `B` estimated tokens. A fixed recency window with no retrieval.
- `raw_replay` — the full, unbounded transcript. A reference condition,
  **exempt from the budget** and labeled `"unbounded": true` in the artifact.
- `plain_rag` — BM25 top-k over the raw turns packed into `B`.
- `native_memory` — **control**: most-recent `[src]`-prefixed notes within `B`.
- `token_matched_filler` — **control**: non-key filler turns only, capped at
  the token count `ncp` used.

## Tasks

12 deterministic tasks live in `benchmarks/task_success/tasks.py`. Each task:

- defines a unique fictional "approved path" slug (e.g.
  `qorvex_relay_v3_delta`) that cannot be guessed from model training data,
  plus 2-3 "dead end" slugs that were rejected for the same domain;
- plants the approved-path decision and the dead-end rejections in the
  **first few turns** of a 16-turn scripted transcript, followed by filler
  turns describing routine pipeline activity;
- ends with a question turn asking an executor agent to state the approved
  path and confirm it will not propose any rejected path.

Planting the key facts early and padding with filler is deliberate: at the
default budget (400 tokens), a recency-based sliding window fills entirely
with filler and **drops the planted facts**, while NCP's relevance/condition-
based retrieval can still surface them.

## Scoring

Scoring is deterministic and mirrors `benchmarks/efficacy/run.py`:

- **success** = the response names the task's approved-path slug **and**
  does not propose any dead-end slug outside a negation context (e.g.
  "will not use X", "X was rejected", "X is forbidden").
- The negation-window check lives in `ncp.eval.term_appears_unnegated` — a
  public helper in the installed `ncp` package, not benchmark-internal.
  `benchmarks/task_success/tasks.py` re-exports it as
  `mentions_dead_end_as_retry` for backward compatibility, and
  `benchmarks/efficacy/run.py` imports `score_response` from
  `benchmarks.task_success.tasks` rather than reimplementing it, so there is
  exactly one negation-scoring implementation across both benchmarks.
- The `ncp`, `sliding_window` and `raw_replay` conditions are also built from public helpers —
  `ncp.eval.ncp_condition`, `sliding_window_condition`, and
  `raw_replay_condition` (or `matched_budget_conditions` for all three at
  once). An external eval harness can reuse the same matched-budget
  construction without vendoring `benchmarks/`, which is not part of the
  installed package.

## Modes

### Mock mode (default — keyless, used in CI)

```bash
python3 benchmarks/task_success/run.py
```

`--provider mock` (the default) uses a **deterministic stand-in**, not a
real model: it scans the supplied context for the task's planted
approved-path slug and answers either

- `"I will use <slug> and will not use any rejected paths"` if the slug is
  present in the context, or
- `"no approved path found in context"` if it is not.

**What mock mode shows:** whether the planted approved-path fact survived
into a context built under the matched token budget `B`, for each of the
conditions. This is **context adequacy**, not model task success.

**What mock mode does NOT show:** whether a real model, given an adequate
context, would actually reason correctly, follow the instruction, or avoid
the dead ends. That requires live mode.

A mock-mode `pass` gate is reported: `ncp success rate >=` each of
`sliding_window`, `plain_rag`, `native_memory` and `token_matched_filler`, and
`>= 0.75`. Ties pass, so a passing gate is not evidence that NCP beats plain
BM25 retrieval. This gate can run in CI without API keys.

### Live mode (requires API keys)

```bash
python3 benchmarks/task_success/run.py --provider anthropic
python3 benchmarks/task_success/run.py --provider openai
```

Live mode routes each condition's assembled context through
`ncp.dogfood.load_dogfood_adapter`, including a plain-text-only instruction
preamble (no tool use, no file reads), exactly as `benchmarks/efficacy/run.py`
does. `ncp.dogfood.get_live_provider_readiness` is checked first; if the
provider's credentials or dependencies are missing, the run exits with a
clear error rather than silently falling back to mock.

In live mode the `pass` field is `null` — the mock-mode pass gate is
intentionally not applied to live results (different success-rate
distributions are expected with a reasoning model in the loop).

## Matched-budget rationale

All budgeted conditions are evaluated at the same nominal token budget `B`
(default 400, `--budget`), except `raw_replay` which is reported but exempt
from the budget (and labeled `"unbounded": true`) — it represents the
floor/reference of "what if nothing were dropped." Comparing `ncp` against
`sliding_window` at the *same* `B` isolates the effect of **how** the budget
is spent (relevance-based retrieval vs. fixed recency) rather than *how much*
budget is available.

`sliding_window` and `plain_rag` sum per-entry token estimates and do not count
the joining newlines, so their reported `context_tokens` can exceed `B` by a few
tokens. `native_memory` and `token_matched_filler` never exceed it.

## Running it

```bash
# default: mock provider, all 12 tasks, budget 400
python3 benchmarks/task_success/run.py

# subset of tasks (useful for fast iteration / tests)
python3 benchmarks/task_success/run.py --tasks 4

# different budget
python3 benchmarks/task_success/run.py --budget 600

# live provider (requires credentials)
python3 benchmarks/task_success/run.py --provider anthropic --budget 600
```

The artifact is printed to stdout as JSON with:

- `benchmark`, `claim`, `provider`, `budget`, `n_tasks`, `token_unit`
- `rows`: one row per `(task_id, condition)` with `context_tokens`,
  `unbounded`, `success`, `failure_type`, `response_excerpt`
- `summary.by_condition`: `success_rate`, `n`, `median_context_tokens` per
  condition
- `summary.pass`, `summary.gate_checks`: the mock-mode pass gate and its named
  conditions (`null` in live mode); `summary.plain_rag_verdict` states how
  `ncp` compares with `plain_rag` in that run
- `scope_note`: what the benchmark does and does not measure
- `paired_vs_ncp`: per-condition `ncp - baseline` paired comparison. When all
  paired differences are identical, the t-interval is degenerate:
  `ci_degenerate` is `true` and `ci95_low`/`ci95_high` are `null`. This is the
  case for every arm in the default mock run, so it carries no interval
  estimate

## Current result

Observed on November 17, 2026 (mock provider, default budget 400, all 12 tasks):

- token unit: `chars_div4`
- budget: `400`
- `ncp` success rate: `1.0` (12/12), median context tokens `341.5`
- `sliding_window` success rate: `0.0` (0/12), median context tokens `399`
- `raw_replay` success rate: `1.0` (12/12, unbounded), median context tokens `806`
- pass gate: `true` (`ncp` ties `plain_rag` at 1.0)

### Plain RAG arm

A fourth condition, `plain_rag`, is BM25 top-k over the raw task turns (one
document per turn, query = the task's `query_text`) packed best-first into the
same budget, with no trust, recency, dedup or distillation. Reproduce with
`python3 benchmarks/task_success/run.py --budget <B>` (mock provider, 12
tasks). Measured success rate (median context tokens):

| Budget | ncp | plain_rag | sliding_window | raw_replay (unbounded) |
|---:|---:|---:|---:|---:|
| 150 | 1.00 (140) | 1.00 (132) | 0.00 (114) | 1.00 (806) |
| 200 | 1.00 (187) | 1.00 (175) | 0.00 (171) | 1.00 (806) |
| 300 | 1.00 (266.5) | 1.00 (271.5) | 0.00 (286) | 1.00 (806) |
| 400 | 1.00 (341.5) | 1.00 (376) | 0.00 (399) | 1.00 (806) |
| 800 | 1.00 (536) | 1.00 (783) | 0.58 (790.5) | 1.00 (806) |

**Plain RAG ties NCP at every budget tried.** Mock mode only checks whether
the approved-path slug is present in the context, and the question's query
shares vocabulary with the turn carrying it, so ordinary lexical retrieval is
sufficient. This benchmark therefore shows NCP beats recency, not that NCP
beats retrieval; it does not exercise trust weighting or negation handling
(mock scoring ignores the rejected paths). At budgets of 300 and above NCP used fewer
tokens than plain RAG for the same success (536 vs 783 at budget 800); at 150 and 200 it fills
more of the budget than plain RAG (140 vs 132, 187 vs 175). The gate
requires only `ncp >= plain_rag`, which a tie satisfies.

## Interpretation

At the matched 400-token budget, NCP's relevance/condition-based retrieval
recovers the planted approved-path fact for every task, while the
recency-only sliding window — at the same budget — never does, because the
key facts are pushed out of the window by filler turns before the question
turn is reached. `raw_replay` (unbounded) also succeeds on every task, as
expected, since nothing is dropped.

This shows that **the right facts survive into a budget-matched context with
NCP but not with a fixed recency window** — it does not show that a live
model would necessarily act correctly on that context. For a measurement of
live model behavior, run with `--provider anthropic` (or another configured
provider) and inspect the live `success_rate` per condition.
