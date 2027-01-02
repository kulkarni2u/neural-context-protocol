# Changelog

All notable changes to Neural Context Protocol will be documented in this file.

## [Unreleased]

### Upgrade notes

- pgvector deployments need `ncp migrate`: migration 022 changes
  `outcomes.weight` and `outcomes.created_at` to `DOUBLE PRECISION` so epoch
  timestamps keep sub-second precision. It rewrites the table under a 5s lock
  timeout; restart running workers afterwards. Precision already lost in old
  rows is not recovered. Migration 023 adds an index on `chunks.caused_by`.
  Migration 024 adds `chunks.written_at_drift`. Migration 025 adds the table
  `sidecar_witness`. Migration 026 adds the tables `policy_*`.
- `python -m ncp.consistency restore` and `Sidecar.restore` now leave the copy
  pending: protected reads pause and contracts are not `VALID` until a reviewer
  has run `ncp knowledge reopen`. Upgrade every process that uses a sidecar
  before you enrol it with a witness. Closing a recovery withdraws every branch
  approval that is not used up: a reviewer approves again, and `apply` takes the
  new approval id.
- An audited write to a sidecar that is bound to a project now asks the store
  once whether that project has a witness record, also if it was never enrolled;
  if the store cannot be reached, the write is refused. After a recovery, only
  evidence written later releases a hold or revalidates a task.
- Protected reads need a store that can keep a witness record. SQLite and
  pgvector do; a `BaseStore` of your own needs `get_sidecar_witness` and
  `swap_sidecar_witness`, or a file in `[knowledge] witness` and an enrolment.
- Publishing a branch (`apply`) needs a store that keeps witness records, or a witness
  file: a `BaseStore` of your own without `swap_sidecar_witness` answers `pending`
  with `publication_records_unsupported`. Upgrade every process that publishes
  before the next one does, and do not finish a merge with an older version: it
  ignores the records and stores entries again. `sidecar_witness` now also has
  rows whose key starts with `publication`; keep them when you roll back.
- pgvector: a process with an older version still runs all DDL when it opens a
  store, and can end a writer of any version with a deadlock. Restart them all.
  A `schema` or `table_prefix` that starts with a digit, or a prefix so long that
  two tables get the same name, is now a `ValueError`; neither has ever worked.

- `ncp knowledge feed on` marks a consistency sidecar as schema version 2, which an
  older package cannot open. Upgrade and restart every process that uses the sidecar
  first; one that is still running records no changes. Before a downgrade, run
  `ncp knowledge feed remove`, and remove `[knowledge.changes]`. A sidecar on which it was
  never turned on keeps version 1, and no NCP store is migrated.
- A client that keeps a plan or an approval for a task has to compare
  `contract_set_id`, not `revision`: a contract that replaces another can have the
  same number. Clients that compare only the number stay open to that until they
  are upgraded. No migration; an older server does not send the field.

### Added

- Python 3.14 is supported, and tested like 3.11, 3.12 and 3.13.
- Experimental, off by default: `[lifecycle]` and `ncp.lifecycle`, a versioned contract
  between NCP and a harness. Five events (`on_task_start`, `before_model_call`,
  `after_model_call`, `on_task_complete`, `on_repository_change`) with a published JSON
  Schema, examples and stable error codes. One project, its store and a ledger are bound
  to one repository; requests can be repeated; delivered, used and verified items are
  reported separately, against a receipt. The ledger is a file of its own that holds no
  text of a prompt or a finding, and the store has no migration.
  `docs/lifecycle/README.md` is the contract.
- Repository memory behind that contract. A task gets the facts of its repository that a
  reviewer has verified, that match its paths, symbols or words, and whose files are the
  same in its revision; and its own earlier notes. A finding of a task stays private, and
  a reviewer publishes a statement of its own (`ncp lifecycle review`). A changed file
  withholds what rests on it. Hosts: `ncp.lifecycle.RepositoryMemory` for Python,
  `ncp.run` and `ncp.stream` through it, `ncp lifecycle serve --stdio` for any language,
  and the MCP tool `ncp_lifecycle` with manual delivery. `ncp lifecycle setup` binds a
  repository, `status` says what is wrong. Quickstart: `docs/lifecycle/quickstart.md`;
  Python and Node.js hosts: `examples/15_lifecycle/`.
- `python -m ncp.lifecycle.conformance` tests any harness by what it sends to its (fake)
  provider: recall, unrelated and withdrawn items, copies, delivery reports, endings,
  retries, and the same tasks with the lifecycle off. The Python and Node.js examples
  have the same transcripts, on SQLite and on pgvector. Support matrix,
  troubleshooting and rollback: `docs/lifecycle/operations.md`.
- `NCPResponse.receipt`: the receipt of such a call, otherwise None.
- `[experience] profile`: which defaults a project starts from. The first
  `ncp lifecycle setup` of a repository that NCP has kept nothing for writes `standard`:
  a fixed token budget, and repository memory with verified findings between its
  registered harnesses. A project without the table is `legacy` and keeps every default,
  opt-in and opt-out. `advanced` lets experiments run that are named and switched on.
  `ncp lifecycle migrate` previews, applies and rolls back a change, and
  `ncp lifecycle status` says what is in force and why. `docs/lifecycle/profiles.md` has
  an inventory of the controls of phases 1 to 8.
- Verified findings between agents (`[lifecycle] verified_findings`, on in `standard`,
  otherwise off): the events `resolve_finding` and `verify_finding` with the records
  `finding.v1` and `verification.v1`. An agent gets the id of a finding of another task,
  sees it only as far as it may read that task, and may use it only after it has checked
  it itself. Every answer is made anew: a withdrawn finding is gone at once, reports of
  one source count once, and a contradiction stays until a reviewer settles it. The
  ledger gets four tables of its own when it is turned on; no version changes and no
  store is migrated. `docs/intelligence/findings.md` is the contract, with fixtures for
  clients (`tests/fixtures/intelligence_v1`, version 2, F04 and F05).
- Experimental, off by default: `[policy]` and `ncp.policy`, for synthetic cohorts. Three
  independent, confirmed incidents with one cause give one draft of a rule, also when two
  workers race. NCP cannot approve or activate it: the owner (`decide_policy`) decides about
  one exact version, and Sarathi (`report_policy`) reports what it activated and undid. An edit
  needs a new approval and does not take away the rollback of what runs. An approval is for
  one policy underneath, and ends when its owner may not decide any more: `[principals]`
  says so, on every call. Lost evidence, an owner who lost that authority and a refused report
  freeze execution in their scope. Python only.
  `docs/intelligence/policy.md` is the contract, with the records `proposal.v1`, `decision.v1`
  and `policy_event.v1` (`tests/fixtures/intelligence_v1`, version 3, F06).
- `ncp lifecycle review revoke` also ends a finding that the reviewer may see, and
  `review publish` takes `--subject` and `--effective-at`.
- `ncp_get_context` takes `query_text`: what to retrieve for, in plain words, as
  `ncp.get_context` in Python already does. Without it the search is for `task` and
  `slot` as before. These cannot contain spaces and match as exact phrases only, so a
  described task found hardly anything and got chunks by trust and age instead.
- Experimental, off by default: `[intelligence]`. `ncp_get_context` with `trace`
  returns a `retrieval.v1` record of the selected chunks (id, revision, reason,
  estimated tokens; never text), keeps `required_ids` whole or answers
  `insufficient_budget` or `required_unavailable`, and stays within
  `remaining_tokens`. `ncp_intelligence_report` takes the attempt's `outcome.v1`.
  Both are kept in a file of their own that trust and ranking never read.
  `python -m ncp.intelligence` compares a fixed budget with a candidate that cuts
  optional chunks only; the candidate needs `candidate_enabled` as well and has
  not been shown to save anything. `docs/intelligence/README.md` is the contract,
  `tests/fixtures/intelligence_v1/` its schemas and scenarios.
- `ncp_knowledge_status`, `ncp knowledge status --task` and `TaskValidation` report
  `contract_set_id` for a `VALID` task: an opaque digest of all active contracts of the
  caller for it and their revisions. It changes when one of them is registered, replaced,
  retired, held, revalidated or renewed, and with every restore or review of the sidecar.
  `docs/integration/README.md#the-same-agreement` has the rules for clients.
- Experimental, off by default: `[knowledge.changes]` and the MCP tool
  `ncp_knowledge_changes`, a feed of the tasks to check again. Events are written in the
  transaction of the change, name a task and nothing else, and are delivered at least
  once through a cursor of one principal, pipeline and project; a restore, dropped events
  or an unfinished impact walk ask for a check of everything. The maintenance worker
  also reports contracts that ran out, and warns before that and about measured drift; a
  warning stops nothing. `ncp knowledge changes|explain|feed` and, in Python,
  `ncp.integration.changes`. `docs/integration/changes.md` has the contract, version 1.
- Experimental, off by default: `ncp.integration`, one decision about what a
  caller may read. It combines the principal's access, the context policy and
  the quarantine holds in the consistency sidecar, on SQLite, sync and async
  pgvector. `capture_snapshot_sync` and `capture_snapshot_async` accept a
  `guard`; with it, a chunk quarantined through the sidecar, its merged and
  filtered copies, and outcomes that rest on it no longer count as evidence.
  `docs/integration/README.md` lists the guarded reads and the limits.
- `get_context`, `run`, `stream` and `Assembler` accept a `guard`. Context,
  recent turns, whispers, linked chunks and memos then contain only what the
  principal may read now. `run` starts over once and `stream` stops if that
  changes meanwhile; `task_id` requires a valid task contract. The same guard
  works in regret replay, cached reports and the debt report, which now also
  ranks open holds and unresolved impacts.
- `[knowledge]` in the project configuration puts the MCP server behind these
  guards and adds `ncp knowledge status|coverage|debt|bind` and the MCP tools
  `ncp_knowledge_status`, `ncp_knowledge_coverage` and `ncp_knowledge_debt`.
  While it is enabled, tools, `/api/*`, `/events` and `ncp handoff`, which read
  the bare store, are switched off; calls act as the configured or
  authenticated principal on stdio and HTTP alike; every answer that shows
  chunks has a `context_id` that `ncp_post_turn` takes in `context_ids`,
  `ncp_record_memo` needs a `turn_id`, and `ncp_verify_memo` the `version` of the
  answer that was checked. Off by default, with no change to any
  tool list or response. `benchmarks/integration/` measures cost and leaks.
- `Visibility(..., strict=True)` and `[knowledge] strict_checks = true` go back to
  the slower checks of a guarded stream (see below). An older package refuses the
  new key.
- A sidecar that was restored or fell behind is noticed, also by a new process.
  `ncp knowledge witness --create` enrols it with a record of how far it has
  got, in the store or in a file (`[knowledge] witness`). `ncp knowledge reopen`
  lets reads go on: a reviewer of all its pipelines cites evidence and names the
  missing holds, every source is read again, every task needs revalidation, and
  branch approvals are withdrawn, so that none from a restored copy publishes.
  In Python: `enrol`, `reopen` and `witness_status` in `ncp.integration`.
  `python -m ncp.consistency pause|resume` take `--project` for an enrolled
  sidecar. An older package refuses the new key `witness`.
- `AsyncPgvectorStore` gained `async_peek_whispers` and
  `async_get_pipeline_goal_versions`; every store records what a turn rests on:
  `link_turn_sources` and `get_turn_sources`, on `AsyncPgvectorStore` only as
  `async_link_turn_sources` and `async_get_turn_sources`.
- A quarantine now covers every stored copy of the text: all originals along
  `raw_ref` and all copies of them, not only the direct original.
- `Sidecar(path, create=False)` opens an existing sidecar and never creates or
  migrates one.

### Fixed

- Verifying a fact again, or publishing it again, at the revision it was verified at made it
  replace itself: no fact was left, and a finding that it had settled was `current` again
  and offered to other tasks. The same decision now keeps the fact, its time and its limit,
  and only records the review (`decision` is `confirmed`); any difference makes a version of
  its own. A replaced fact ends in the store only after the decision is durable. Ledgers in
  which this has happened are read safely, and nothing is restored without a reviewer:
  run `ncp lifecycle review audit` once (`docs/lifecycle/operations.md`).
- A new version of a fact with a time limit keeps the limit. Another reviewer, or a later
  revision, made it permanent without anybody saying so, and so did verifying it again after
  its time was over. Only `--valid-days` or the new `--permanent`, which `revalidate` takes as
  well, changes it (`decision` is `renewed`), and an expired fact needs one of them. Answers,
  `review facts` and `review log` have `valid_until`. After a crash, ledger and store have
  the same limit.
- New: `ncp lifecycle review log` and `audit`, and `--request-id` for `publish` and
  `revalidate`, with which a request that is sent again is one review. The ledger gets the
  table `review_events` at the first review; no version changes.
- pgvector, and SQLite when the query has an embedding, match the same words as
  SQLite's full-text index: without regard to case, punctuation and the accents of
  Latin letters. `content` finds `content,`, and `Skill` ranks like `skill`. A name
  such as `fix_payment_bug` or `store.py` is a phrase there too and finds these
  words in a row. The stores still rank in their own ways, and differ for
  characters newer than Unicode 6.1 directly beside a word (see
  `docs/NCP_HTTP_API.md`). Matching turns of `recent` are ranked the same way.
  **Rankings on pgvector change**, and a query that found nothing before and was
  filled by trust and age may now have real matches. Nothing is stored
  differently, so there is no migration. Matching takes about twice as long
  (`docs/NCP_BENCHMARK_LEXICAL_MATCHING.md`).
- `AsyncPgvectorStore`: `async_get_decision` and `async_query_decisions` failed with a
  `KeyError` as soon as there was a decision to return.
- A branch entry is no longer published twice after a restore from a backup that is
  older than `propose_merge`. The store records which chunk an entry of a branch was
  published as, before it is written; `apply` finds it under new proposal and request
  ids, completes what is missing and reports `reconciled` with the original chunk.
  If the entry, its evidence or the project has changed, the chunk was removed since,
  or an older version may have published it without a record, `apply` refuses and
  names what a reviewer has to compare. `docs/consistency/branches.md` has the cases it
  cannot tell.
- pgvector: processes that open the same store at the same time no longer fail
  with a deadlock, or a duplicate key while the schema is new, and opening a store
  no longer ends in a deadlock with a process that writes to it. A schema that is
  up to date is only looked at: no DDL and no lock, so a role that may only read
  and write can open it. Otherwise only what is missing is created, tables in use
  one at a time. If another session keeps a lock, opening gives up after about 60
  seconds with `NCPStoreUnavailableError`; before, it waited for as long as that
  took. Writes are never repeated. An opening that fails or is cancelled closes its
  connections. `ncp migrate` holds the same lock as an opening store until its last
  migration.
- Snapshots from the async pgvector store take `observed_at` from the row's
  creation time, as the sync ones do, instead of from the clock.
- pgvector: the dashboard's chunk, turn and whisper listings, the
  `ncp refine` procedure lookup and the skill cache no longer come back empty
  (`list_chunks`, `list_turns` and `list_whispers` were not implemented).
  `AsyncPgvectorStore` now raises `NotImplementedError` for them.
- A pgvector schema built only with `ncp migrate apply` was missing
  `chunks.written_at_drift`, so every chunk write failed. Migration 024 adds
  it; rolling it back keeps the column.
- `list_chunks`, `list_turns` and `list_whispers` order rows with equal
  `created_at` by id, on SQLite as well.

### Changed

- The check a guarded `stream` makes before each piece no longer loads the same
  holds, chunks and contracts again for every rule. The rules, and what is
  checked, stay as they were. `docs/integration/README.md` says what a check
  notices.
- When a check of a guarded answer finds a source changed, the contracts of its task
  that require this source get a hold, even if the change is undone right after.
  Before, a source that the context also showed left none.
- A derived chunk (`caused_by` / `derived_from`) can no longer carry more
  `base_trust` than its sources, or be `global` when a source is
  pipeline-scoped. This applies at write time, when an edge or a forward
  reference's target arrives later, and transitively to further descendants.
  A `user_verified` chunk keeps its own trust and scope whatever its sources,
  at write time and afterwards.
- Batch `write_memory` caps `base_trust` by `src`, and an omitted value now
  defaults to that cap instead of 0.7 (`user_verified` 0.95, `tool_result`
  0.80). It also filters content and rejects the reserved skill-cache
  identities and `src="skill_ref"`.
- Consolidation no longer merges chunks of different `scope`, and repoints
  `caused_by` / `derived_from` links from a merged chunk to the keeper,
  reapplying the trust and scope bounds. Ids merged away cannot be written
  again, and each dissenting identity is counted once.
- `explain_chunk` follows merged chunks to their keeper.
- The task-success benchmark gate requires `ncp >= plain_rag` (they tie at
  1.00, so it is not evidence that NCP beats BM25), and the fan-in
  provenance check now runs a real consolidation.

### Fixed

- A pipeline-limited principal can no longer learn whether a chunk id exists
  outside its pipelines through `ncp_explain_chunk`, or through `evidence_id`,
  `caused_by`, `supersedes` or `edges` on a write: a hidden id behaves like an
  unknown one. The same now holds for `ncp_record_decision` `caused_by` and
  `ncp_post_turn` `result_ref`.
- `ncp_fetch` without identity arguments gets a fresh budget each turn again,
  even when `ncp_get_context` used a `session_id`.
- pgvector hybrid and trust_recency retrieval no longer load stored vectors.
- Third-party stores with the older `query` and `supersede` signatures work
  again.
- Failure attribution follows only evidence relations, resolves consolidation
  aliases and ignores references that are not chunk ids.
- `ncp explain --chunk` no longer interprets or crashes on markup in ids, and
  shows the root-contradicted, cycle and max-depth flags.
- `list_outcomes` works on Postgres, so failure reports are no longer empty.
- Outcome and feedback credit no longer propagates along `caused_by` into
  another pipeline.
- `AsyncPgvectorStore.async_calibrate` now runs a writing pass in one
  transaction. Its advisory lock is transaction-scoped, and the pass used to
  read outcomes and reputation and write updates in separate transactions,
  after the lock was released. So a concurrent sync or async pass could
  double-count outcomes and retrieval counts into reputation. The
  `caused_by` edge fallback now uses the pass's connection too.
- `tests/test_calibration_concurrency.py` opens the async store before the
  concurrent passes. Lazy schema setup during live updates could make
  Postgres report a deadlock.
- A write that is not `src="user_verified"` can no longer replace a
  `user_verified` chunk, whether it uses `supersedes` or a `supersedes` edge.
  Both chunks stay current, `ncp_write_memory` records a `contradicts` edge
  and returns `supersede_refused`, and `BaseStore.supersede()` returns False
  unless `override_verified=True` (used by `ncp refine apply`).
- **`ncp handoff` failed when a provider's output resembled an earlier
  run's.** `complete_handoff` stored the raw output parts and the completion
  record through normal write-time dedup, which rejects near-duplicates of
  recent chunks on the same pipeline. A retry, a deterministic provider, or
  two similar short results (for example the same JSON verdict) made the
  write return False, so the handoff raised "Failed to persist NCP handoff
  completion memory." and the whisper stayed queued. Completion writes now
  bypass dedup, so each run keeps its own record and full-output chain.

### Added

- `ncp_skill` accepts `context_policy`.
- `ncp_explain_chunk`, `ncp.api.explain_chunk` and `ncp explain --chunk
  <id>`: read-only provenance and lineage walk for one chunk.
- `[context_policies.<name>.access]` (`pipelines`, `min_trust`,
  `require_verified`, `allowed_src`): filters chunks before ranking. Chunks it
  rejects are reported by provenance walks as missing.
- `ncp/task_watch.py`: `watch_tasks(store, notifier, agent_id, pipeline_id,
  task_ids, timeout, poll_interval)` blocks until a watched ledger task has
  progress or has ended. It reads `progress`/`result` whispers by `task_id`,
  checks the ledger on every wake and at the timeout, runs lazy lease expiry,
  polls so writes from other processes are seen, and acknowledges the whispers
  it returns. A task that fails by lease expiry, by a release with no attempts
  left, or by cancel writes no whisper, so a whisper-only wait would hang on it.
- `ncp/async_tools.py`: `AsyncTaskLoop`, a reference Claude Messages API loop
  (injected client) that runs ledger tasks as async tool calls. It declares
  `wait_20261101` on the first request. `ncp_delegate` creates the task with
  `assign_to` and `dedupe_key = tool_use_id` and answers with a running result.
  Progress becomes running late results, `done` the final result, and
  `failed`/`cancelled` a `failed` result.
- `ncp.api.watch_tasks` and `ncp.api.async_task_loop`; the `async-tools` extra
  (`anthropic>=2.19.0`); `docs/NCP_ASYNC_TOOLS.md`;
  `examples/14_async_tools.py`.
- `ncp.api.write_memory(..., allow_duplicate=True)` skips the store's
  near-duplicate check, for records that must exist once per event rather
  than once per distinct claim. The default is unchanged.

## [1.9.7] - 2026-11-17

### Release scope

Self-improvement loop for procedures, skills and harness edits, from two
papers: SIM, "Self-Improvement Memory Enables Continual Recursive
Self-Improvement" (arXiv 2611.18856), whose improvement history (problems ->
attempts, with rationale, predicted vs. observed results and evaluation
context) is what makes continued improvement work; and EfficientSkill,
"Learning Skills for Token-Efficient Multi-Turn Agents" (arXiv 2611.19823),
which prunes only after a working anchor exists, under an accuracy gate. See
`docs/NCP_SELF_IMPROVEMENT.md` and
`docs/specs/2026-11-17-ncp-197-self-improvement-design.md`.

### Upgrade notes (behavior changes)

- Auto-calibration on outcome is on by default. After `ncp_record_outcome`,
  feedback calibration runs (debounced, at most once per
  `[calibration].auto_min_interval_seconds`, default 60, per pipeline) and
  `ncp_record_outcome` returns `calibrated`. Each outcome moves trust by at most
  weight x `[calibration].auto_outcome_step` (default 0.1); manual
  `ncp calibrate` is unchanged. Set
  `[calibration].auto_on_outcome = false` to restore operator-only calibration.
  It never runs the batch generation-0 decay.
- The adaptive budget no longer shrinks an unproven task/slot, but only when
  the pipeline has recorded at least one outcome, the task/slot has no
  successful outcome, and `slot_age` is below `[budget].unproven_max_turns`
  (default 5). Pipelines that never record outcomes get exactly the 1.9.6
  budget. Set `[budget].protect_unproven_slots = false` to disable. The
  `budget` block gains `budget_unproven_protected`.
- Chunk-header `trust:` is pinned per fetch session (the value at first render
  in that session; ranking still uses live trust), so outcomes do not rewrite
  the cached prefix. `[encoder].pin_trust_per_session = true`.
- User-registered skills are no longer decayed by batch `ncp calibrate`.
- `ncp refine apply` (and `apply_refinement`) refuses a stale candidate whose
  predecessor is no longer the procedure head, even with `--force`. Propose
  again from the current head.
- `ncp_record_outcome` accepts `agent_id` and one `ctx` object (`task`, `slot`,
  `model`, `benchmark`, `eval_source`, `output_tokens`, `input_tokens`,
  `turns`). `pipeline_id` is no longer a client argument: it is derived from
  the session, else from the chunks' common pipeline. Under `[principals]` it
  checks `agent_id` against the principal.
- `ncp_improvement_log` is in the `full` tool profile only (not `standard`).
  It enforces pipeline ownership for `record_attempt`, `resolve_attempt` and
  `merge`; a merge needs both problems in the same pipeline, and
  `record_attempt` refuses a `candidate_chunk_id` already owned by a repair or
  prune attempt.
- `apply_refinement` also refuses a candidate whose attempt is not `proposed`
  (already applied, rejected or rolled back) and a candidate with no
  `source_refs`. At apply time the prune anchor is recomputed from the
  predecessor's current outcomes, and outcomes that reference both the head and
  the candidate are excluded from both sides (`outcome_stats` gains
  `exclude_chunk_ids`).
- `eval_source` is an honor-system field: any client allowed to call
  `ncp_record_outcome` can claim `verifier` or `human`. `has_success_outcome`
  (used by the unproven-slot budget protection) counts any success outcome
  regardless of weight or `eval_source`.
- `RefineError` now subclasses `ValueError`, so callers catching `ValueError`
  also catch refine errors.
- Prune candidates (`ncp refine prune`) are applied only through the gate:
  success rate >= `[refine].gate_ratio` x anchor rate over at least
  `[refine].min_trial_outcomes` outcomes, with lower mean output tokens.
  `--force` bypasses the gate (never the stale-head check).

### Kept from 1.9.6

`benchmarks/harness_overhead` now gates `release_invariants` (ANDed into
`summary.pass`): chunk header lines are identical across a
`ncp_get_context` / 3 x `ncp_record_outcome` / `ncp_get_context` sequence; a
pipeline with no outcomes gets the unprotected adaptive budget; the `standard`
catalog is at most 16,000 compact-JSON chars; `AGENTS.md` is at most 9,000
chars.

### Added

- Improvement records: problems (root-cause hypotheses) and the attempts filed
  under them, in their own tables so they are never decayed or consolidated;
  merging problems leaves aliases. SQLite and pgvector (migration 020);
  `pgvector_async` follows. Redis has none.
- `ncp_record_outcome` `ctx` object: `task`, `slot`, `model`, `benchmark`,
  `eval_source` (`self_report`, `verifier`, `human`), `output_tokens`,
  `input_tokens`, `turns`. Omitted `task`/`slot` default from the caller's last
  `ncp_get_context`.
- `[calibration].self_report_weight` scales outcomes whose `eval_source` is
  `self_report` during feedback calibration.
- `ncp refine propose` / `prune` take `--problem-id`, `--problem`,
  `--rationale`, `--predict` and `--model`. New: `ncp refine prune KEY --file`,
  `ncp refine reject`, `--gate-ratio` / `--min-trial-outcomes` /
  `--force` on `apply`, and a rollback that marks the attempt `rolled_back`.
- `ncp_improvement_log` MCP tool (full profile; `get`, `list_problems`, `record_attempt`,
  `resolve_attempt`, `merge`), `ncp improvements show|merge`, and the
  `[NCP:IMPROVEMENT]` block, never truncated (`[improvement].warn_chars`
  reports oversize) and flagging attempts evaluated on another model.
- `ncp_skill get` with `detail: "outline"`: headings, first line and python
  signatures only.
- `ncp.eval.paired_comparison`: mean difference, 95% t-interval, wins/losses
  and an exact sign test, without scipy.
- `benchmarks/refine_loop/` (CI gate; `docs/NCP_BENCHMARK_REFINE_LOOP.md`):
  deterministic ten-check simulation of the repair -> prune loop.
- `[refine].gate_ratio`, `min_trial_outcomes`, `min_anchor_outcomes`,
  `[calibration].auto_on_outcome`, `auto_min_interval_seconds`,
  `self_report_weight`, `[budget].protect_unproven_slots`,
  `[improvement].warn_chars`.
- `docs/NCP_SELF_IMPROVEMENT.md` user guide and an "Improvement records"
  section in `AGENTS.md`.
- Holdout gate: `ctx.split` tags an outcome (`train`/`holdout`, free string up
  to 32 chars; migration 020). `[refine].gate_split` (`auto` default, `holdout`,
  `all`; `ncp refine apply --gate-split`) makes the prune gate score
  `split="holdout"` outcomes when both sides have enough, so the proposer can
  learn from train outcomes while selection uses data it never saw.
  `outcome_stats` gains `split`; the attempt note records `gate split: ...`.
  Two new `refine_loop` checks.
- `ncp refine compare KEY [--json]` (library: `compare_candidates`): read-only
  ranking of the proposed repair/prune candidates, with stale ones last and the
  exact `ncp refine apply` command for the best. No new MCP tool or output.

### Changed

- Refine repair candidates are recorded as improvement attempts with predicted,
  fixed and missed task ids.
- Version bumped to 1.9.7 in the package, plugin manifests and release checklist.

### Fixed

- `apply_refinement` adopted a candidate even when another version had become
  the head since it was proposed (stale-head apply).
- Batch calibrate decayed user-registered skills as if they were ordinary
  generation-0 chunks.

## [1.9.6] - 2026-11-17

### Release scope

Token-efficiency work from `docs/NCP_TOKEN_EFFICIENCY_PLAN.md`: smaller handoff
returns and turn posts, server-held ids, per-connection tool profiles, a user
skill cache wired into MCP/CLI/handoff, tighter budget accounting, retrieval
defaults tuned against the benchmark gates, one lifecycle hook script,
`ncp run-turn`, and a single source for the generated turn loop.

### Upgrade notes (behavior changes)

- `ncp handoff` prints a bounded summary by default (`--return summary`, at most
  `--max-return-chars`, default 2,000) plus the chunk id of the full output.
  `--return full` prints the whole provider output as before.
- Chunk headers no longer carry `score:` by default. The score includes
  wall-clock recency and made the cacheable prefix drift. Set
  `[encoder] show_score = true` to restore it. Parsers that required `score:`
  must treat it as optional.
- The budget is stricter. With the `chars_div4` unit, dense text (code, JSON,
  non-ASCII) is counted at a higher rate, and an over-budget guard drops
  low-ranked chunks until the block fits. Blocks that used to fit just under
  `max_tokens` may now lose a chunk. `[budget].estimate_margin` (divides the
  chars/4 estimate; 0.9 reserves 10%) is opt-in, default 1.0: at 0.9 the
  HotpotQA-style benchmark lost recall at budget 300 (1.00 -> 0.93).
- `[NCP:BUDGET]` omits `steps:` when the total is unknown (`steps:0/?` is gone).
- Retrieval defaults: fan-in reduction now also runs when candidates come from
  at least `reduce_fanin_auto_min_writers` (3) distinct writers; a fit-swap
  pass (`fit_swap_enabled`, on) can swap a dropped chunk with relevance >= 0.5
  for a lower-ranked admitted one when that fits the budget. Set
  `reduce_fanin_auto_min_writers = 0` and `fit_swap_enabled = false` to restore
  the old behavior. `[retrieval].diversity_lambda` stays 1.0 (MMR off); 0.7 is
  opt-in because as a default it dropped needed chunks (HotpotQA-style recall
  at budget 300 fell to 0.93 with it alone, 0.87 together with the margin).
- The `[chunking].max_chunk_tokens` key is removed (it was never read). It is
  still accepted in existing configs but reported as unknown by `ncp doctor`.
- `ncp skill cache` requires exactly one of `--pipeline <id>` or `--global`.
- Conscious-block lists `recent`, `tried` and `failed` are capped (most recent
  entries kept, long items cut with a visible ellipsis) so they cannot crowd
  out chunks. `owns` and `must-not` are never truncated, dropped or reordered;
  if they alone exceed the budget the block is returned with
  `telemetry.over_budget` set and no chunks.

### Added

- `ncp_post_turn`: `result_full` is optional (omitted -> `result_summary` is
  stored); new `result_ref` (a chunk id written this turn); new
  `[turns].result_full_max_chars` (8,000), with longer input truncated on the
  turn record and the original kept as `raw_ref` chunks (`result_truncated`,
  `raw_ref` in the response).
- `ncp handoff --return summary|full` and `--max-return-chars`; the full output
  is stored as chained `raw_ref` part chunks.
- Server-held ids: `ncp_post_turn` defaults omitted `ack_whisper_ids` and
  `retrieved_chunk_ids` to those of the session's last `ncp_get_context`.
  `ncp_get_context` takes `echo_ids` (default true) to omit them from the
  response. Never applied to the shared `__default__` session; held in process
  memory only, so it is not shared across server processes.
- Cross-turn delta (opt-in): `ncp_get_context` takes `delta` (default false).
  With an explicit `session_id`, chunks the session already received unchanged
  render as `chunk:<id> seen:1` headers, held chunks come first in delivery
  order, and the agent's own `recent` refs are skipped. Never applied to the
  shared `__default__` session; `delta: false` resets the state; the state is
  in process memory, capped at 256 chunks and expires with the session entry.
  Changed and distilled chunks are re-sent in full. A worker with a fresh
  context must not set it. Telemetry reports `delta`; `over_budget` appears
  only when true. On a static 6-chunk store over 10 turns it resends about 87%
  fewer chunk characters than `delta: false` (see the benchmark below).
- `benchmarks/harness_overhead/` (CI gate; `docs/NCP_BENCHMARK_HARNESS_OVERHEAD.md`):
  deterministic structural character counts for tool catalogs per profile,
  protocol-call characters per turn, handoff returns, delta resends, prefix
  stability, budget accuracy and skill dispatch. Each "before" is the new code
  with the old behavior switched on. Not provider tokens or dollars.
- Per-connection tool profile: `?profile=` query or `X-NCP-Tool-Profile` header
  on the MCP endpoint, and `ncp serve --profile`. A connection can only narrow
  the configured `[tools].profile`. New `minimal` profile
  (`ncp_get_context`, `ncp_write_memory`). Per-principal `tools` allowlist.
- Skill cache (opt-in, `[skill_cache].enabled`): `ncp skill cache|list|show`
  (`--kind workflow|reference`, ids `<namespace>/<name>`); MCP tool `ncp_skill`
  (`get`, `recall`, `list`); `skills` argument on `ncp_get_context` (returns
  `skills` / `skills_missing`, a `skills:` conscious line, never the text);
  `--skill` on `ncp handoff` and `ncp run-turn`; `POST /skills` for principals
  with the `cache_skill` capability. `[NCP:SKILL]` blocks are user-authored
  instructions, still bounded by `owns`/`must-not`. Agent write paths reject
  writes that target skill chunks (poisoning guard).
- `ncp run-turn --host claude|codex|opencode|mock`: one fresh-context turn.
- `ncp-lifecycle-hook.sh` (Claude plugin and `ncp setup` hooks):
  SessionStart(compact|clear), SubagentStart, SubagentStop and Stop. Disable
  with `NCP_HOOKS_DISABLE=1` or `NCP_HOOK_<EVENT>_DISABLE=1`; `NCP_TASK`,
  `NCP_SLOT` and `NCP_AGENT_ID` set the identity.
- `[encoder].show_score`, `[budget].estimate_margin`,
  `[retrieval].reduce_fanin_auto_min_writers`, `[retrieval].fit_swap_enabled`.

### Changed

- The Anthropic adapter splits the cached prefix by encoded-block offsets
  instead of re-parsing the text.
- The generated `CLAUDE.md` and root `AGENTS.md` turn loop comes from
  `ncp/templates/turn_loop.md.example`; provider templates are only
  drift-checked against it.

### Removed

- `[chunking].max_chunk_tokens` (see upgrade notes).

## [1.9.5] - 2026-11-16

### Release scope

Restores `ncp.skill_cache` (removed in 1.9.2 but still used by library-mode
harnesses) and acts on field feedback: `ncp ontology scan` resolves more Spring
destinations (SpEL ternaries and literals, external property overlays,
`@ConfigurationProperties` getters), matches more JMS / SQS call shapes, keys
unresolved destinations stably and reports consistent counts; the CLI gains a
global `--cwd`, a stale-config `ncp doctor` check and a quieter embeddings
fallback warning.

### Upgrade notes

- `ncp ontology scan` keys SpEL and JS template-literal unresolved destinations
  as `unresolved:spel:<sha1[:12]>` / `unresolved:tpl:<sha1[:12]>` instead of the
  raw expression. Re-run the scan; manifests seeded from an older scan keep their
  old `unresolved:#{...}` / ``unresolved:`...` `` entities.
- The scan summary's `services` is now the number of `Service` entities in the
  manifest; the attribution line no longer reads "edges from: N service(s)".

### Added

- Restored the `ncp.skill_cache` module (`cache_skill`, `ensure_cached`,
  `fetch_skill`, `recall_skills`, signatures unchanged) and the `[skill_cache]`
  config keys (`default_trust`, `default_expiry_days`, `window_chars`) removed in
  1.9.2. Library-mode subagent harnesses still use it. The design doc is back at
  `docs/NCP_SKILL_CACHING_DESIGN.md`.
- `ncp ontology scan`: `--properties-file` / `--env-file` (repeatable) and
  `scan_repository(extra_properties=...)` supply deploy-time property values that
  override the repo's (`KAFKA_TOPIC_ORDERS` satisfies `kafka.topic.orders`).
- Scan SpEL: parentheses, double-quoted literals, `==` / `!=` ternaries and literal
  folding; an undecidable ternary emits both branches as candidate topics.
- Scan resolves `@ConfigurationProperties(prefix)` getters (`config.getTopic()`,
  `props.getOrders().getTopic()`, Kotlin `config.topic`) to `<prefix>.<field>`.
- Scan coverage (`summary["kafka"]`, `summary["messaging"][broker]`, text tables)
  reports `unresolved_unique_keys`, e.g. `3 sites -> 2 unique keys`, and
  `summary["services_with_edges"]`.
- `ncp --cwd PATH <subcommand>`: a group-level project directory that every
  subcommand (including nested groups) uses unless given its own `--cwd`.
- `ncp doctor` reports stale configuration: unknown tables/keys in
  `.ncp/config.toml` that NCP ignores, and entries in the new
  `ncp/deprecations.py` registry (`REMOVED` / `DEPRECATED`). The module provides
  `warn_deprecated(name, *, since, removal, replacement)`, which emits a
  `DeprecationWarning` once per process; the one-release-of-warnings policy for
  removing public surface is documented in `CONTRIBUTING.md`.

### Changed

- Scan: SpEL / complex unresolved destinations are keyed
  `unresolved:spel:<sha1[:12]>` and unresolved JS template literals
  `unresolved:tpl:<sha1[:12]>` (the expression stays in `attributes.expression`),
  so one expression is one entity across files. `${key}` and `env:` keys are
  unchanged.

### Fixed

- `ncp ontology scan` matches JMS sends with a lambda or anonymous `MessageCreator`
  (`template.send(queue, s -> ...)`); the no-destination form is recorded as a
  matched site without a destination. Such sends are no longer misread as Kafka topics.
- `ncp ontology scan` matches AWS SDK v2 SQS Consumer-builder calls
  (`sendMessage(r -> r.queueUrl(u))`, `receiveMessage(r -> r.queueUrl(u))`) and
  `queueName(...)` in request builders.
- `ncp ontology scan`: the service count is one number everywhere (distinct
  `Service` entities in the manifest). The `edges from: N service(s)` line counted
  edges, not services; it now reads `... ; X of Y services have a messaging edge`.
- The "Semantic retrieval disabled ... embedding adapter" warning (for example
  `fastembed` not installed) is logged once per process and provider instead of
  on every `create_store()` call.

## [1.9.4] - 2026-11-15

### Release scope

Security and reliability fixes on top of 1.9.3: routing-bound whisper
signatures, response budgets enforced on streamed context, explicit
configuration errors for unsupported ontology backends, and a PostgreSQL
connection leak fix.

### Upgrade notes

- **Configured MCP servers now return compact telemetry by default.** Clients
  that read full diagnostics (for example `telemetry.active_features`) must pass
  `compact: false` or set `[tools].compact_default = false`.
- **Enabled ontology on an unsupported backend is now a startup error** for
  `ncp serve` (every tool profile) and `ncp.api.get_context`, instead of a
  silently disabled facade. Set `[ontology] enabled = false` on such backends.
- **Version-2 whisper signatures require an explicit `ttl_seconds`.** Legacy
  (version 1) signatures are unchanged and remain the default.

### Security and reliability

- Add version-2 whisper signatures binding sender, target, type, normalized
  payload, pipeline, reference, parent/thread/task, confidence and TTL. Sign with
  `ncp.identity.canonical_whisper_payload` and send `signature_version: 2` with
  an explicit positive integer `ttl_seconds` (v2 never uses the configured default).
  Enable `[identity].require_routing_signatures = true` after migrating clients
  to reject legacy/unsigned whisper submissions. Legacy signatures remain
  accepted by default and authenticate payload authorship only.
- Apply `ncp_get_context.response_max_tokens` before emitting stream sections,
  using the same context refit, evidence attribution and diagnostic trimming as
  buffered responses. The cap covers the final response object, not transport
  framing or the repeated context in section notifications.
- Reject enabled ontology on unsupported synchronous host backends explicitly,
  with guidance to the existing async ontology adapter. The check runs at
  server (`make_handlers`, any tool profile) and `ncp.api.get_context`
  construction, so it applies regardless of `fail_mode` and per-request
  `ontology` mode (including `off`). Disabled ontology and transient backend
  fallback behavior are unchanged.
- `ncp_emit_whisper` rejects a non-string `pipeline_id` with a clear error
  instead of a validation failure. Streamed `ncp_get_context` responses fall
  back to a single `context` section when `post_assemble` middleware rewrote
  the context, so the joined sections always equal the final `context`.
- Make configured MCP servers return compact telemetry by default. Request
  `compact: false` for full diagnostics, or set `[tools].compact_default = false`
  to restore the previous default. Evidence IDs remain available.
- `PgvectorStore` no longer pins every instance through `atexit`. Its
  connection pool is closed on `close()`, garbage collection or interpreter
  exit, so long-lived processes that create stores no longer leak PostgreSQL
  connections until `too many clients`. Inherited ontology stores keep their
  parent store alive so a shared pool is never closed underneath them.
- `ncp ontology seed`, `promote` and `demote` report an unsupported ontology
  backend as a clean CLI error instead of a traceback.
- Require the import and PostgreSQL/Redis jobs as well as every Python matrix
  job for the stable CI `test` check. Include ontology parity in the database
  integration job and support merge queues and manual workflow dispatch.

## [1.9.3] - 2026-11-11

### Release scope

Turns `ncp ontology scan` from a Spring/Kafka reader into a language-agnostic
messaging scanner (Kafka, SQS, SNS, RabbitMQ, JMS in JS/TS, Python, Go and
JVM), attributes edges to the deployable service, and adds the review loop
around it: a wiki of the scan, promotion of reviewed candidates, custom schema
packs and an accuracy eval.

### Upgrade notes

- **`ncp ontology scan` now defaults to `--schema-version 3`** (Queue,
  Exchange, `ROUTES_TO`). Pin `[ontology] pack_versions = { infrastructure = 3 }`
  for the namespace you seed into, or pass `--schema-version 2` to keep the
  old output (Queue / Exchange sites are then counted as `skipped_schema`).
  `ncp ontology eval --scan` uses the same default (it was 2).
- **Dockerfile-only services now take `spring.application.name`** instead of
  the directory name. Re-seeding can leave the old directory-named `Service`
  behind, so seed with `ncp ontology seed --prune`.
- RabbitMQ destinations of every AMQP 0-9-1 client (amqplib, pika, amqp091,
  Spring AMQP) are keyed `Queue:rabbitmq:<name>` / `Exchange:rabbitmq:<name>`;
  the `amqp` broker key and `summary["messaging"]["amqp"]` are gone.
- `ncp ontology promote` / `demote` refuse `--pipeline-id global` unless
  `--allow-global` is passed.

### Added

- **Kafka producer coverage** on the JVM: `<kafka|producer|template|sender>.send` /
  `sendDefault` / `produce`, `ProducerRecord`, reactor `SenderRecord`,
  `@SendTo`, `streamBridge.send`, with the destination resolved like consumers.
- **SpEL resolution** (bounded evaluator, no `eval`): `#{'${a.b}'}`,
  `.split(',')`, `+` concatenation, `T(pkg.Class).CONST`,
  `environment['x']` / `getProperty(..)`, `systemProperties[..]`,
  `@bean.field` / `@bean.getX()` / `__listener.topic`.
- **Service attribution**: deployable detection (Spring Boot / `application`
  plugin, `@SpringBootApplication`, `main`, `package.json` `start` / `bin`,
  Go `package main`, Python scripts, `Procfile`); edges start at the service,
  else at every depending service with relation attribute `via_module`, else
  at the `Module`.
- **SQS, SNS, RabbitMQ and JMS** scanning and **schema pack `infrastructure`
  v3** (`Queue`, `Exchange`, `ROUTES_TO`; SNS topics are `Exchange` nodes).
- **Language-agnostic rule table** (`ncp/ontology/scan_messaging.py`) for
  JS/TS, Python, Go and JVM; a generic constant index (JS/TS objects and enums,
  Python module / class constants, Go `const` blocks); environment defaults
  (`process.env.X ?? "d"`, `os.getenv("X", "d")`); and **per-module
  gating**: a client rule applies when the owning module's files or build
  manifest dependencies (`package.json`, `pyproject.toml`, `requirements*.txt`,
  `go.mod`, Gradle / Maven) mention the client, so `producer.send({ topic })`
  in a file that never imports `kafkajs` is still found.
- **Node, Python and Go repos with no build file** get a synthetic root module
  named after the repo; a `package.json` without `name` and a lone
  `requirements.txt` form modules.
- **`ncp ontology promote` / `demote`** (selectors, `--from-checklist`,
  `--auto`, `--dry-run`, `--limit`) and **`[ontology.promotion]`**
  auto-promotion at `seed` (`--auto-promote` / `--no-auto-promote`).
- **`ncp ontology wiki`**: per-service, per-module and per-destination pages
  with a producers-vs-consumers table, a messaging matrix, coverage, a
  `candidates.md` checklist and `--compare` against an earlier scan; scan
  `--summary-out` writes the summary JSON the wiki reads.
- **Custom schema packs**: `[ontology] pack_paths`, `extends`, env
  `NCP_ONTOLOGY_PACK_PATHS`, and `ncp ontology pack list|validate|show`.
- **`ncp ontology eval`**: precision / recall / F1 of a scan against a golden
  manifest, with CI thresholds.
- Store `list_relations` (used by promote / demote).
- Scan summary keys `messaging` (per broker), `attribution` and
  `destinations`.

### Changed

- Scan defaults to schema 3 (one shared `DEFAULT_SCAN_SCHEMA_VERSION` used by
  scan and eval).
- One shared `is_unresolved_key` / `is_pattern_key` predicate (matching
  `<broker>:unresolved:` / `<broker>:pattern:` keys) in the eval, wiki and
  promotion code.

### Fixed

- Node, Python and Go services whose producer / channel calls live in files
  that never import the client no longer produce nothing.
- The wiki no longer compiles repo-supplied topic regexes (a pattern such as
  `(a+)+$` could hang it); only globs and simple regexes (`.`, `.*`, `.+`,
  `\.`, at most 200 characters) are evaluated, others render as
  "pattern (not evaluated)".
- `eval` skips unresolved `Queue` / `Exchange` entities
  (`<broker>:unresolved:...`), not only keys starting with `unresolved:`.
- `promote` / `demote` warn on stderr when the 10,000-relation load limit is
  reached (`--limit` raises it).
- Pack extensions reject a bare string for a relation's `from` / `to`.

## [1.9.2] - 2026-11-11

### Release scope

Cuts NCP's fixed per-turn token overhead and makes `ncp ontology scan`
work on Spring/Kafka repositories. The MCP tool catalog is sent to the
model every turn and had become the largest fixed cost (~7.1k tokens by
chars/4 under the old default), larger than the 840-token context budget;
the new default catalog is ~3.9k.

### Upgrade notes

- **The default tool profile is now `standard`.** Agents that call
  `ncp_overview`, `ncp_remember`, `ncp_recall`, `ncp_improve`, `ncp_task`
  or the memo tools get an unknown-tool error (-32601) until you set
  `[tools] profile = "full"` (or `NCP_TOOL_PROFILE=full`).
- **Adaptive budget no longer grows past `context_token_budget`.** Set
  `[budget] adaptive_allow_expand = true` to keep the 1.9.1 behaviour.
- `ncp_emit_whisper`'s input schema no longer carries per-type payload
  `allOf` branches; payload validation is unchanged (server-side).
- Remove any `[skill_cache]` block from config; it is ignored.
- Re-run `ncp ontology scan` on Spring repos: topics previously dropped now
  appear, and unresolved ones appear as candidate `unresolved:*` topics.

### Changed

- **Breaking default:** `[tools] profile` now defaults to a new `standard`
  profile (10 tools): the 5 core tools plus `ncp_record_outcome`,
  `ncp_record_decision`, `ncp_get_decision`, `ncp_compile_decision_query`
  and `ncp_wait_whispers`. Set `profile = "full"` (or `NCP_TOOL_PROFILE=full`)
  to restore `ncp_overview`, `ncp_remember`, `ncp_recall`, `ncp_improve`,
  `ncp_task` and the memo tools. Unknown profile values fall back to
  `standard`. Default `tools/list` drops from ~28.4k to ~15.6k chars (-45%).
- Trimmed MCP tool definitions (descriptions, and `ncp_emit_whisper`'s nested
  per-type payload `allOf` schemas, which were documentation only; payloads
  are still validated server-side). Full-profile `tools/list` drops from
  ~28.3k to ~17.8k chars (-37%). Removed detail lives in the "Tool schema
  notes" section of `docs/NCP_HTTP_API.md`; a test guards the size.
- Adaptive context budget now only shrinks by default and never exceeds
  `[budget].context_token_budget` (previously up to 1.5x). Set
  `adaptive_allow_expand = true` (or `NCP_ADAPTIVE_ALLOW_EXPAND=1`) to restore
  upward scaling to `adaptive_budget_ceiling_tokens`.

### Fixed

- `ncp ontology scan` found zero Kafka topics in Spring repos because it
  only matched string literals. It now resolves `${key}` / `${key:default}`
  placeholders from `application*` / `bootstrap*` properties and YAML
  (per module, base file over profiles), `static final` / `const val`
  constants (`NAME` and `Class.NAME`), `@Value` fields, and `+`
  concatenations in `@KafkaListener` (`topics`, `topicPattern`),
  `kafkaTemplate.send` and `ProducerRecord`. Unresolvable topics become
  candidate `unresolved:*` topics (confidence 0.4, never verified) instead
  of being dropped; resolved topics carry `resolved_from`.
- `ncp ontology seed --dry-run` works with the ontology disabled and no
  store: it validates offline and builds no embedding adapter.

### Added

- `ncp ontology scan` reports Kafka coverage per call site
  (`summary["kafka"]`, a CLI table and `--json`) and warns when Kafka usage
  was found but no topics were extracted, when most sites are unmatched, or
  when placeholders stayed unresolved.

### Removed

- The unused `ncp.skill_cache` module (no runtime callers) and the
  `[skill_cache]` config keys. The `skill_ref` chunk source value is kept for
  stored-data compatibility; the design doc moved to `docs/archive/`.

## [1.9.1] - 2026-11-11

### Release scope

Makes the 1.9.0 ontology usable without custom code. NCP never extracts
graph facts from memory writes, so an ontology enabled in 1.9.0 started
empty and had to be filled with hand-written `ncp_ontology_assert` calls.
1.9.1 adds `ncp ontology scan`, a static exporter that turns a (mono)repo's
build files, CODEOWNERS, deploy manifests and Kafka usage into a reviewable
manifest, and `ncp ontology seed`, which loads one or more manifests and
keeps the graph in sync with them on every run. An opt-in `infrastructure`
v2 schema pack adds repos, modules and tables, and contributors get a
brain/worker model-tiering workflow for agents. Nothing changes for
deployments that leave `[ontology]` disabled, there are no store schema
migrations, and no existing tool, request or response changes shape.

Upgrade notes:

- Seeding runs in-process as a trusted local operator and can mark relations
  `verified`. Seed only from sources you would trust unreviewed; use
  `--status candidate` to stage anything else. `scan` marks its Kafka edges
  (inferred from code) `candidate` by default.
- `--prune` only closes relations asserted by the same `source` (principal
  `seed:<source>`); relations written by agents over MCP or by other sources
  are never touched. Entities are not pruned. Seed a monorepo's per-module
  manifests in one run, or give each module its own `source`.
- `infrastructure` v2 is registered but **not** the default: writes that
  name no `schema_version` stay on v1 unless `[ontology].pack_versions = {
  infrastructure = 2 }`. `ncp_ontology_capabilities` now lists both versions,
  each with a `default` flag. A namespace already on v1 cannot be re-seeded
  as v2 in place.

### Added

- **`ncp ontology seed <manifests...>`** (`ncp/ontology/seed.py`): declarative
  seeding of the ontology from a JSON/TOML/YAML manifest of entities and
  relations exported from an authoritative source (entity registry, service
  catalog, CODEOWNERS). Validates the whole manifest against the enabled
  schema pack before writing; writes each relation's `evidence` text as a
  memory chunk and cites it (or an `attestation`); idempotent and diff-based
  (unchanged re-runs write nothing); reports relations dropped from the
  manifest as stale and, with `--prune`, closes their validity window
  without touching other principals' relations. `--dry-run`,
  `--status candidate`, `--pipeline-id` and `--json` are supported.
  Previously the only way to populate the graph was hand-written
  `ncp_ontology_assert` calls.
  - **Several manifests in one run** (e.g. one per monorepo module): merged
    under one `source` (`--source`), so cross-file references resolve and
    `--prune` covers them together; conflicting redeclarations are errors
    that name both files.
  - **References to existing entities**: a relation endpoint not declared in
    the manifests resolves against entities already in the store (namespace,
    then `global`), so a module's manifest need not redeclare its
    dependencies. Referenced entities are never rewritten.
- **`ncp ontology scan [ROOT]`** (`ncp/ontology/scan.py`): a reference
  exporter that writes a seed manifest from a repository (via `git ls-files`)
  without touching the store (`-o/--output`, `--pipeline-id`, `--source`,
  `--repo-name`, `--environment`, `--kafka-cluster`). Modules from
  `package.json`, `pyproject.toml`, `go.mod`, `Cargo.toml`, `pom.xml` and
  `build.gradle(.kts)` with in-repo `DEPENDS_ON` edges; services from
  `Chart.yaml`, k8s `Deployment`/`StatefulSet`/`DaemonSet` workloads and
  `Dockerfile`s; `Team OWNS` from `CODEOWNERS`; `PRODUCES`/`CONSUMES` from
  Kafka client usage in Java/Kotlin, Python, JS/TS and Go and Spring Cloud
  Stream bindings (`candidate` by default; `--heuristics verified|off`
  changes or skips them); hand-written `ncp-ontology.*` files merged in. Every relation cites `path#Lnn`. `--schema-version 1`
  emits v1-only facts.
- **`infrastructure` v2 schema pack** (`ncp/ontology/packs/infrastructure.v2.json`,
  opt-in): a superset of v1 adding `Repo`, `Module` and `Table` with
  `CONTAINS`, `BUILDS`, `READS` and `WRITES`, and `Module` endpoints on
  `DEPENDS_ON`/`PRODUCES`/`CONSUMES`/`OWNS`.
- **`[ontology].pack_versions`**: pins the schema version used by writes
  that name none. `SchemaRegistry.default_version` keeps unpinned packs on
  their stable version, so new built-in versions never apply silently.
- `relations_asserted_by` on the SQLite and PostgreSQL ontology stores: the
  relations one principal asserted in a namespace (any status), used by the
  seeder to diff and prune.
- `examples/13_ontology/manifest.toml`: a sample seed manifest, and a
  "Seeding the graph" section in `docs/NCP_ONTOLOGY.md`.

### Changed

- **Contributor workflow: brain/worker model tiering** (no runtime change).
  `AGENTS.md` gains a "Model tiering: brain and workers" section. The new
  tracked `.claude/settings.json` sets the session model to `opus` (the
  brain), and `.claude/agents/` defines four workers: `vichara` (haiku,
  read-only research), `pravaha` (sonnet, implementation), `nirnaya`
  (sonnet, read-only review) and `parikshaka` (haiku, test/lint summaries).
  Each worker starts with `ncp_get_context` and ends with
  `ncp_write_memory`. `.gitignore` now ignores `.claude/*` except
  `.claude/agents/` and `.claude/settings.json`; it ignored all of `.claude/`
  before.
- Upgrade note for contributors: a pre-existing local `.claude/settings.json`
  now shows as tracked and modified. Merge it, or move personal settings to
  `.claude/settings.local.json`. Claude Code versions that only read
  `CLAUDE.md` can add `@AGENTS.md` to their local `CLAUDE.md`.

## [1.9.0] - 2026-11-11

### Release scope

This release adds an opt-in, evidence-backed domain ontology and hardens the
HTTP server. The ontology (`[ontology] enabled = true`, off by default and a
byte-for-byte no-op when off) stores services, databases, APIs, Kafka topics,
incidents and teams with typed, evidence-cited relations on SQLite or
PostgreSQL. `ncp_get_context` can append a compact `[NCP:ONTOLOGY]` block of
verified paths, and six `ncp_ontology_*` tools answer explicit graph
questions. The hardening work adds opt-in authenticated principals,
`Content-Type`/`Origin`/`Host` checks on HTTP, `ncp doctor`, `ncp vacuum` and
`ncp forget`. Read **Changed** before upgrading: several HTTP requests the
server used to accept are now rejected (`415`/`403`), and a non-loopback bind
without a token now exits instead of warning.

### Security

- **HTTP transport hardening** (`ncp/mcp/server.py`): a page open in the
  user's browser could drive every tool on a local, token-less server with a
  `text/plain` no-cors POST, and read responses through DNS rebinding. POST
  now requires `Content-Type: application/json` (`415`), an `Origin` that is
  neither same-origin nor passed with `--cors-origin` is rejected (`403`) on
  POST, `/api/*`, `/events` and `/sse`, and on a loopback bind only loopback
  `Host` values are accepted (`403`). A negative `Content-Length`, which used
  to read until EOF past the size limit, is `400`. Connections idle on the
  socket for 30 seconds are closed.
- **Authenticated principals, opt-in** (`ncp/principals.py`,
  `ncp/mcp/server.py`): every tool trusted the `agent_id` the caller declared,
  so anyone holding the shared token could post a turn as another agent and
  rewrite its `owns`/`must_not`, credit its own chunks, or declare
  `src=user_verified`. A `[principals.<name>]` table now maps a bearer token
  (stored as `token_sha256`, or read from `token_env`) to an `agent_id`, an
  optional `pipelines` allowlist and the capabilities `admin`, `verify` and
  `record_outcome`. With principals configured the HTTP server binds identity
  arguments to the token's agent and rejects a mismatch (JSON-RPC `-32003`),
  enforces the pipeline allowlist (an omitted `pipeline_id` is rejected for a
  pipeline-limited principal), requires `verify` for `src=user_verified` and
  `ncp_verify_memo`, requires `record_outcome` with explicit `chunk_ids` and
  no self-crediting for outcomes, rejects overwriting or superseding another
  agent's chunk, keys the `ncp_fetch` budget by principal, and returns `403`
  for unscoped `/api/*` reads unless the principal is an unrestricted admin.
  `ncp_improve` needs `admin`, an existing `turn_id` can be re-posted only by
  its own agent, and `recent` refs, `retrieved_chunk_ids`, a dissent `ref` and
  a task's `parent_task_id` must point inside the allowed pipelines.
  A token is then required on loopback too, and the bundled UI needs an admin
  token. `[server].auth_token` acts as an implicit admin while both are set.
  Nothing changes when no principals are configured, and stdio is not
  covered. See "Principals" in `docs/NCP_HTTP_API.md` for the rules and the
  limits.
- **Non-loopback bind requires a token**: `ncp serve` exits with status 2
  instead of printing a warning.
- **Trust inputs are validated**: `ncp_record_outcome` requires a finite
  `weight` with `0 < weight <= 1` (it was unbounded, and `NaN` was accepted). A
  caller-supplied `base_trust` is capped at the default for the declared `src`.
- `ncp_remember` stored its source chunk as `tool_result` at trust 0.95,
  above the 0.80 ceiling for that `src`. It now uses 0.80.
- **Whisper ack ownership** (`ncp/stores/sqlite.py`,
  `ncp/stores/redis_coordination.py`): a targeted whisper can be acknowledged
  only by its target or its sender. Any agent could previously delete another
  agent's unread whisper through `ack_whisper_ids`.

### Added

- **Opt-in domain ontology** (`ncp/ontology/`, `docs/NCP_ONTOLOGY.md`):
  an evidence-backed graph of typed entities and relations, off by default
  (`[ontology] enabled = true`). Ships the versioned `infrastructure` v1
  schema pack (`Service`, `Database`, `API`, `KafkaTopic`, `Incident`,
  `Team`; `DEPENDS_ON`, `PRODUCES`, `CONSUMES`, `EXPOSES`, `OWNS`) with
  endpoint types, cardinality and cycle rules. A relation carries a status
  (`candidate`, `verified`, `disputed`, `revoked`), confidence, a validity
  window and evidence refs (an NCP chunk id or an external attestation);
  only relations with live, caller-readable evidence are traversed.
  Namespaces follow `pipeline_id` plus `global`, and capabilities come from
  `[principals]` (`verify` to assert verified relations, `admin` for
  `global` writes and others' relations). Disabled, tool lists, responses
  and context are unchanged.
- **Ontology tools** (full profile, listed only when enabled):
  `ncp_ontology_capabilities`, `ncp_ontology_query`, `ncp_ontology_explain`,
  `ncp_ontology_assert`, `ncp_ontology_revoke` and `ncp_ontology_evidence`
  (exact-id text of at most 16 cited chunks that are still live and
  readable). The read tools reject `as_of` with `invalid`. In-process hosts
  can use `ncp.ontology.facade.OntologyFacade`.
- **Ontology-aware context**: in `retrieval_mode = "auto"` an unchanged
  `ncp_get_context` call appends a verified-only `[NCP:ONTOLOGY]` block when
  the request resolves one entity exactly and shows relationship or
  diagnostic intent. Request words pick relation types, direction and hops;
  path selection stops on marginal value, and `max_graph_tokens` (default
  500) is a ceiling taken from the caller's budget. The `v:2` block groups
  facts with `ev:` citations, and memory chunks a shown fact cites are not
  repeated as text (they stay in `retrieved_chunk_ids`). Responses carry
  `ontology` metadata (trigger reason, paths, tokens, latency, fallback).
  Timeouts and backend errors fall back to ordinary context unless
  `fail_mode = "closed"`. A request with `as_of` skips enrichment
  (`as_of_unsupported`).
- **Ontology storage** on SQLite (`ontology_*` tables in the NCP database)
  and PostgreSQL (`{schema}.{table_prefix}ontology_*` in the pgvector
  store's schema, created by an additive, versioned migration on first use;
  nothing is created while the ontology is off). A shared parity suite
  requires identical results from both backends.
- Ontology harness examples for Claude Code, Codex and Sarathi
  (`examples/13_ontology/`) and an ontology benchmark
  (`benchmarks/ontology`, `docs/NCP_BENCHMARK_ONTOLOGY.md`). On the SQLite
  dependency tasks the ontology arm reaches fact recall 1.00 against 0.38 for
  the baseline at an 800-token budget, at about +7 ms p95; at matched recall
  it needs 20.4% fewer tokens on the default budget ladder, a gain that holds
  only on the low-budget frontier (+1.0% on the older 200-token-minimum
  ladder). At a fixed 800-token budget it still uses more prompt tokens
  (162 against 137).
- `ncp doctor [--json]`: checks config, store reachability, pending
  migrations, the server, the auth header in agent configs, embeddings and
  optional extras.
- `ncp --version`.
- `--json` is accepted wherever `--json-output` is, and on `migrate check`,
  `viz`, `identity list` and `consolidate`.
- `ncp init` writes an `Authorization: Bearer ${NCP_AUTH_TOKEN}` header into
  `.mcp.json` and `opencode.json` when a token is configured, and prints how to
  export the variable. The token itself is not written to those files.
- `vacuum(older_than_seconds, dry_run=False)` on the SQLite and sync pgvector
  stores: removes aged rows from the append-only tables and edge or turn-link
  rows that point at chunks that no longer exist.
- `ncp vacuum --older-than <30d|12h|...> [--dry-run] [--yes] [--json]`: the
  operator command for `vacuum`. It previews unless `--yes` is passed or a
  terminal prompt is confirmed.
- `ncp forget [--chunk ID ...] [--agent WRITTEN_BY] [--pipeline ID]`: deletes
  the selected chunks on request, with their `raw_ref` backups, edges, turn
  links, aliases and memo entries, and leaves a non-expiring tombstone. A
  forgotten `chunk_id` cannot be written again. `--pipeline` never reaches
  `scope='global'` chunks; `user_verified` chunks are deleted when selected.
  Backed by `forget()` and `forget_candidates()` on the SQLite and sync
  pgvector stores.
- Indexes on the expiry columns that soft GC deletes on (created on open for
  SQLite; migration `019_add_expiry_indexes.sql` for Postgres).
- A plain BM25 RAG baseline (`ncp.bench.baselines.PlainRagBaseline`) as an
  additional arm in the needle, task-success, efficacy, HotpotQA-style and
  pipeline benchmarks.
- A conflicting and low-trust memory benchmark (`benchmarks/conflict_trust`,
  `docs/NCP_BENCHMARK_CONFLICT_TRUST.md`): contradicting claims that differ
  only by value, resolved by source trust, `supersedes`, outcomes, dissent or
  repetition. NCP ranks the true claim first in 0.98 of the resolvable tasks
  against 0.33 for plain RAG (seed 7; 0.98 on seeds 1, 2, 3, 7 and 11). It
  found the write-time dedup defect listed under Fixed, and shows that NCP
  surfaces the wrong claim when the wrong claim is the trusted one. Gated in
  CI.
- `Dockerfile` and a `server` compose profile for `ncp serve`
  (`docs/NCP_DOCKER.md`).
- `CONTRIBUTING.md`, `SECURITY.md`, a `py.typed` marker, Dependabot config,
  `make lint` and `make build`.

### Changed

- POSTs to `/mcp` and `/message` without `Content-Type: application/json` get
  `415`. Scripts using raw `curl` must send the header.
- Requests with a cross-origin `Origin`, or (on a loopback bind) a `Host`
  other than `localhost`, `127.0.0.1` or `[::1]`, get `403`. This includes
  `/etc/hosts` aliases for the loopback address.
- Hard GC evicts the lowest trust/recency chunks first instead of the oldest,
  and never evicts `user_verified` chunks; the `[retention]` per-pipeline cap
  now spares them too. A write with no pipeline now counts
  and evicts only chunks with no pipeline; it used to count across every
  pipeline.
- `[pipeline].max_working_chunks` and `gc_threshold` now take effect. They
  were documented but never passed to the stores. Defaults are unchanged.
- Generated `turn_`, `out_` and `raw_` ids gain a random suffix. Ids built
  from a millisecond timestamp collided under concurrent use, which overwrote
  turns and silently dropped outcomes.
- Async Redis: an unattributed acknowledgement of a broadcast whisper no
  longer deletes it for every recipient, matching the sync path. Broadcast
  delivery hashes now expire.
- The `all` extra includes `pgvector` and `redis`. The `http` extra is empty;
  nothing imported `aiohttp`.

### Fixed

- Write-time near-duplicate detection discarded contradicting claims. Two
  sentences that differed only in a non-numeric value ("deploy window is on
  Friday morning" / "...on Tuesday morning") were treated as duplicates, so
  `write()` returned `False` and the correction was never stored, even when the
  new chunk set `supersedes` to the stored one. A chunk that declares
  `supersedes` is now never a duplicate of the chunk it supersedes (SQLite,
  pgvector, async pgvector; `ncp_write_memory` now sets the chunk's `supersedes`
  from its `supersedes` argument and `supersedes` edges before writing), and `is_near_duplicate` treats same-length texts
  that differ by one or two substituted content words as different claims
  (case, punctuation, stopwords, numbers and inflections such as retry/retries
  do not count). Consolidation and fan-in merging keep the previous rule and can
  still merge two claims that differ by a single word. Found by
  `benchmarks/conflict_trust`.
- `ncp migrate` and `ncp init --store pgvector` imported `psycopg2`, which the
  `pgvector` extra does not install. They now use psycopg v3, and a missing
  driver is reported as an error instead of being skipped.
- The pgvector stores wrote an empty `meta`, so a chunk's `raw_ref` was never
  persisted on Postgres. They now store it as SQLite does. Chunks written
  before this have no stored `raw_ref`.
- `ncp serve --cwd <project> --store-path <path>` read `.ncp/config.toml` from
  the process directory, not the project, so run from elsewhere it ignored the
  project's auth token and `[principals]`. It now honours `--cwd`.
- A POST body that is not valid UTF-8 returns `400` instead of dropping the
  connection.
- SQLite no longer leaves `whisper_deliveries` rows behind when a broadcast
  whisper expires.

### Documentation

- The README headline states both token comparisons (about 1.44x against a
  sliding window, about 13x against raw replay). The benchmark tables report
  that plain RAG ties NCP on the current lexical benchmarks and beats it on the
  HotpotQA-style set at budgets of 200 tokens or less, and the needle recall
  figure is corrected from 0.50 to the measured 1.00.
- Spec statuses, tool counts and the HTTP API tool list match the code, with a
  test that every server tool is documented. Three completed planning documents
  moved to `docs/archive/`.

### CI

- Tests run on Python 3.11, 3.12 and 3.13, with a non-blocking mypy step. The
  pgvector job no longer installs `psycopg2-binary` and runs the new live store
  lifecycle tests.

## [1.8.0] - 2026-11-02

### Release scope

This release adds router coordination primitives, so one long-lived router
agent can coordinate many workers over the bus: request/reply whisper threads
(`progress`/`result`), push delivery (`ncp_wait_whispers`, `GET /events`), an
opt-in task ledger with leased, fenced claims (`ncp_task`, plus `ncp.api`
task functions), and a ranked cross-pipeline overview (`ncp_overview`,
`ncp overview`, `GET /api/overview`). NCP still does not schedule work: it
records claims and rings payload-free doorbells. The new tools are outside
the `core` profile and `[tasks]` is off by default. Postgres deployments must
apply `018_add_tasks.sql` before enabling `[tasks]`. Read **Changed** before
upgrading: newly emitted `share`/`request` whispers show an `id:` token in
`[NCP:WHISPERS]`, and `ncp.api.emit` now enforces the task owner check.

### Added

- **Request/reply whisper threads** (`ncp/types.py`, `ncp/stores/sqlite.py`,
  `ncp/stores/redis_coordination.py`, `ncp/encoder.py`, `ncp/mcp/server.py`):
  first step of the router coordination primitives
  (`docs/specs/2026-11-02-ncp-coordination-primitives-design.md`, capability
  A). Whispers gain optional `in_reply_to` and `thread_id`. A `share`/`request`
  opens a thread keyed by its own `whisper_id`; a reply joins its parent's
  thread, or uses `in_reply_to` as the thread key when the parent was already
  acknowledged. New whisper types `progress` (`ProgressPayload`) and `result`
  (`ResultPayload`) are reply-only: they require `in_reply_to` or `thread_id`
  and cannot broadcast. A newer `progress` on a thread replaces the older
  undelivered one, and `result` skips the confidence filter and is delivered
  right after alerts. `ncp_emit_whisper` takes `in_reply_to`/`thread_id` and
  now returns `whisper_id` (and `thread_id` when threaded). Stores gain
  `get_whisper`/`async_get_whisper`.

- **Push delivery for whispers** (`ncp/notify.py`, `ncp/mcp/server.py`,
  `ncp/api.py`, `ncp/config.py`): capability B of the coordination primitives.
  A notification is a doorbell, not a delivery: events carry ids and routing
  fields only, never the payload, and `ncp_get_context` stays the only way to
  receive and acknowledge a whisper. New `ncp_wait_whispers` MCP tool
  (long-poll peek, never drains; hidden in the `core` profile and when
  `[notify].enabled = false`), `GET /events` SSE endpoint (bearer auth, `ready`
  frame, `whisper` frames, keepalives, `max_subscribers` cap with 503 and
  `Retry-After`), `InProcessNotifier` and `RedisNotifier` (pub/sub on
  `{stream}:notify:{pipeline_id|_}:{target}`), a new `[notify]` config section
  (`enabled`, `backend`, `max_subscribers`, `max_wait_seconds`), and
  `ncp.api.wait_whispers`/`ncp.api.subscribe`. `ncp_emit_whisper` and
  `ncp.api.emit` publish only after the store accepts the whisper, and a
  notifier failure never fails an emit. stdio and webhooks are not included.

- **Task ledger** (`ncp/types.py`, `ncp/stores/*`, `ncp/stores/task_sql.py`,
  `ncp/migrations/018_add_tasks.sql`, `ncp/mcp/server.py`, `ncp/notify.py`,
  `ncp/config.py`): capability C of the coordination primitives. New
  `TaskRecord`/`TaskStatus`/`TaskOpResult` and an opt-in `ncp_task` MCP tool
  (`create`, `claim`, `heartbeat`, `release`, `complete`, `cancel`, `get`,
  `list`; hidden unless `[tasks].enabled = true` and never in the `core`
  profile). Claims are atomic (SQLite `BEGIN IMMEDIATE`; Postgres
  `FOR UPDATE SKIP LOCKED`), every claim rotates a fencing `lease_token`, and
  owner actions with a stale token return `lease_lost` instead of raising.
  Leases expire lazily (back to `open`, or `failed` with
  `error="lease_expired"` at `max_attempts`); `dedupe_key` makes `create`
  idempotent per pipeline. `complete` emits a linked `result` whisper and does
  not record an outcome. `BaseStore` gains non-abstract task methods (default:
  `NCPStoreError("task ledger not supported")`) plus async counterparts, with
  SQLite, sync Postgres and native async Postgres implementations. Whispers
  gain `task_id` (SQLite column and index, Redis hash field); `progress` and
  `result` accept it in place of `in_reply_to`/`thread_id`, and
  `ncp_emit_whisper` rejects it unless `from` is the task's current owner and
  the task is claimed. Doorbell events gain `event: "task"` (failed by expiry,
  or cancelled while claimed) and `task_id`/`status` fields, and `GET /events`
  emits `event: task` frames. New `[tasks]` config section (`enabled`,
  `default_lease_seconds`, `max_lease_seconds`, `default_max_attempts`,
  `stale_open_seconds`).

- **Cross-pipeline overview** (`ncp/overview.py`, `ncp/stores/overview_facts.py`,
  `ncp/stores/base.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector_async.py`,
  `ncp/mcp/server.py`, `ncp/cli.py`, `ncp/api.py`): capability D of the
  coordination primitives. New read-only `ncp_overview` MCP tool (full profile
  only, no config flag) returning a ranked, token-bounded `[NCP:OVERVIEW]`
  block plus structured rows: activity age, task counts, attention flags
  (failed, expiring claims, stale open tasks), the viewer's inbox by type
  (peeked, never drained), newest result/failed-task snippet, newest decision,
  drift and 24h dissent. Rows rank by `3*failed + 2*inbox(result|alert|dissent)
  + 2*expiring_claims + 1*stale_open`; agent-written text is quoted, truncated
  to 60 characters, escaped and marked `‹data›`. Also `ncp overview [--json]`,
  `GET /api/overview` (same auth as the other `/api/*` routes) and
  `ncp.api.overview`. `BaseStore` gains `overview_rows`/`async_overview_rows`
  (a generic default composed from public methods, with native
  implementations on SQLite and Postgres; see the Postgres parity entry
  below). The tool runs lease expiry first, so a task that fails by expiry
  during an overview read still notifies its creator.

- **Task ledger library API** (`ncp/tasks.py`, `ncp/api.py`,
  `ncp/mcp/server.py`): the `ncp_task` action logic, lazy lease expiry with its
  doorbell and the whisper `task_id` owner check move into a shared
  `TaskService`, so `ncp.api` gains `create_task`, `claim_task`,
  `heartbeat_task`, `release_task`, `complete_task`, `cancel_task`, `get_task`
  and `list_tasks` with results identical to the tool. `ncp.api.emit` now
  rejects a `progress`/`result` whisper carrying a `task_id` unless it comes
  from the claiming owner, closing the gap where library callers skipped the
  check. Task functions need a synchronous store and `[tasks].enabled = true`.

- **Cross-process whisper wake-ups without Redis** (`ncp/notify.py`,
  `ncp/api.py`, `ncp/mcp/server.py`, `ncp/config.py`): new
  `[notify] poll_interval_seconds` (default 2.0, `0` disables, minimum 0.25;
  off with the Redis backend). `ncp_wait_whispers` and `api.wait_whispers`
  now share `ncp.notify.wait_for_whispers` and re-peek the store every
  interval, and `GET /events` and `api.subscribe` use a shared
  `PollingSubscription` that announces eligible whispers written by other
  processes once per connection (queued-at-connect and doorbell-announced ids
  are never repeated). Frames stay payload-free; `task` events remain
  in-process-only.

- **Postgres parity for the cross-pipeline overview** (`ncp/stores/overview_sql.py`,
  `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`,
  `ncp/stores/redis_coordination.py`): `PgvectorStore.overview_rows` and
  `AsyncPgvectorStore.async_overview_rows` are now native grouped SQL with the
  same semantics as SQLite (pipelines discovered from chunks, turns, decisions
  and tasks; real `dissent_24h`; no 50-task cap). Inbox counts and the newest
  `result` whisper come from Redis by peeking only. `RedisCoordination` and
  `AsyncRedisCoordination` gain a read-only `scan_whispers`, and the async class
  a public `peek_whispers`. SQLite's overview now also counts decisions as
  pipeline activity. Verified live on Postgres 16 with pgvector (full
  `_init_db`, migration 017 to 018, SQLite/Postgres row parity); live tests
  run when `NCP_TASKS_PG_DSN` (and `NCP_TASKS_REDIS_URL`) are set.

### Changed

- A whisper with `task_id` renders `task:<task_id>` (and `id:`) in its
  `[NCP:WHISPERS]` header; task-less whispers render unchanged. The
  `progress`/`result` linkage error now reads "require in_reply_to, thread_id
  or task_id". Progress coalescing also keys on `task_id`. `NotifyEvent`
  gained `event="task"`, `task_id` and `status`; `whisper_id` is null for task
  events.
- Threaded whispers render `id:`, `re:` and (when it adds information) `th:`
  tokens in their `[NCP:WHISPERS]` header, so a receiver can reply. Newly
  emitted `share`/`request` whispers are threaded and therefore show `id:`;
  unthreaded whispers render byte-for-byte as before.
- `ncp.api.emit` now applies the same task owner check as `ncp_emit_whisper`:
  a `progress`/`result` whisper carrying `task_id` raises `ValueError` unless
  it comes from the current owner of a claimed task, and always raises when
  `[tasks].enabled = false`.
- The SQLite overview counts decision records as pipeline activity, matching
  Postgres.

### Upgrade notes

- SQLite adds `whispers.in_reply_to`, `whispers.thread_id` and
  `idx_whispers_thread` idempotently on open. Postgres needs no migration:
  whispers live in Redis, whose hashes gain the two fields.
- `in_reply_to`/`thread_id` are unsigned routing metadata; authorship
  signatures still cover only the payload.
- **Postgres deployments must apply `018_add_tasks.sql`** before enabling
  `[tasks]` (fresh installs create the table automatically; run
  `ncp migrate apply` on existing databases). SQLite
  creates the `tasks` table and adds `whispers.task_id` plus
  `idx_whispers_task` idempotently on open. `[tasks]` is off by default, so
  nothing changes until it is enabled.
- `[notify]` is on by default and needs no migration. `backend = "auto"` uses
  Redis pub/sub only for the `pgvector` store. SQLite deployments use the
  in-process notifier plus a store poll every `poll_interval_seconds`
  (default 2s), so whispers written by another process wake waiters within
  about one interval; `task` events stay in-process on SQLite.
- Library callers that send `progress`/`result` whispers with `task_id`
  through `ncp.api.emit` must now be the claiming owner (see Changed).

## [1.7.1] - 2026-10-30

### Release scope

This release wires context policies into the request path, closes the
pending-handoff correctness gaps (outcome attribution, memo reuse, provider
cost accounting, post-turn write checks, fan-in and dedup), and adds opt-in
response budgets and a memo-reuse benchmark. New request options are opt-in.
Postgres deployments must apply `017_add_chunk_aliases.sql` (SQLite creates
the table idempotently). Read **Changed** before upgrading: `ncp.run`/`ncp.stream`
now reuse a memo only after it is verified (unless
`[memoization].allow_unverified = true`), existing Python-path memo keys will
not match, and dedup/merging are stricter about changed values.

### Added

- **Context policies in the request path** (`ncp/mcp/server.py`, `ncp/api.py`,
  `ncp/context_policy.py`): `ncp_get_context` takes an optional
  `context_policy` name, as do `ncp.api.get_context`, `run` and `stream`. The
  named `[context_policies.<name>]` entry is resolved onto a per-request copy
  of the config, which drives the Assembler, the adaptive token budget and the
  `active_features` telemetry for that request only. With a policy selected,
  an explicit `max_tokens` is capped at `budget.max_tokens_per_call`, and the
  response carries a `context_policy` block (`name`, `version`, `sha256`,
  `max_tokens_cap`, and `max_tokens_capped_from` when capped). Unknown or
  invalid policies are rejected. Requests without `context_policy` are
  unchanged. Other read paths (`ncp_fetch`, decisions, memoization, whispers)
  do not consult policies.
- `NCPConfig.max_tokens_per_call`.
- **Evidence attribution on run/stream** (`ncp/api.py`, `ncp/assembler.py`,
  `ncp/types.py`): `NCPResponse.evidence` (`EvidenceAttribution`) records the
  stored chunk ids in the model-visible request, each delivered chunk's origin
  (`retrieval` / `graph_expansion` / `recent_ref` / `cold_start`), the
  acknowledged whisper ids, the turn's memo signature, and on a memo hit the
  cached result's evidence (not presented, not credited).
  `NCPResponse.context_policy`, `cache_write_tokens` and `reasoning_tokens`.
- **Outcome aliases through consolidation**: durable `chunk_aliases`
  (loser -> keeper, `equivalent_consolidation` only). Postgres deployments
  must apply `017_add_chunk_aliases.sql`.
- `ncp_post_turn` `memory_chunks` items accept `base_trust`, `signature`,
  `evidence_id` and `caused_by`; the response lists `trust_demoted_chunk_ids`.
- **Final response budgets and compact mode for `ncp_get_context`**:
  `response_max_tokens` caps the whole serialized response, dropping optional
  diagnostics first and then re-fitting the already-retrieved context (no
  second retrieval). Evidence ids always match the returned context, and a
  `truncated` block reports what was cut. `compact=true` returns signal-only
  telemetry plus `context_sha256`. Both are opt-in.
- `ncp_lookup_memo`/`ncp_record_memo`/`ncp_verify_memo` accept optional
  `pipeline_id`, `model` and `provider`. When set, the memo key is scoped to
  them; without them, keys are unchanged.
- `AsyncPgvectorStore(redis_stream=...)`, matching `PgvectorStore`.
- `benchmarks/memo_reuse`: cost per verified success and memo false-hit rate,
  with a CI gate.

### Changed

- **Memo reuse in `ncp.run`/`ncp.stream` now honors
  `[memoization].allow_unverified` and `min_outcome`**, like `ncp_lookup_memo`.
  With the default `allow_unverified = false`, a memo is reused only after it
  is verified (`store.update_memo_outcome(response.evidence.memo_signature,
  1.0, verified=True)`). The memo key is now a canonical versioned signature
  over agent, role, pipeline, task/slot/intent, goal version, constraints,
  model, provider and a fingerprint of the evidence, pending whispers and
  context policy. Existing Python-path memos will not be hit again.
- Re-recording a memo with different content resets `outcome`/`verified` and
  restarts `created_at`; identical re-records keep them.
- Consolidation and fan-in never merge claims with opposite polarity
  (resolution/persistence/negation cues) or disjoint validity windows;
  fan-in flags opposite-polarity pairs as contradictions at any similarity
  above `reduce_fanin_contradict_floor`.
- Recording an outcome with an existing `outcome_id` is a no-op returning
  `recorded: false` instead of raising.
- The Anthropic prompt-cache breakpoint now sits before `[NCP:WHISPERS]` when
  whispers are present, because whispers and their relative ages change
  every turn.

### Fixed

- Async pgvector `record_outcome(turn_id=...)` raised `KeyError(0)` on dict
  rows; all backends now share one row normalizer.
- `ncp.run`/`ncp.stream` never linked the evidence they delivered, so
  turn-based outcomes resolved to no chunks; they also never acknowledged the
  whispers they delivered (now acknowledged only after a successful request).
- Outcome feedback on a chunk that consolidation merged away was consumed
  without crediting the surviving keeper.
- OpenAI-shape and Gemini cached input was billed at both the input and
  cache-read price; Anthropic cache-write tokens were never priced; OpenAI
  streaming reported no usage, and adapters could re-bill a previous call's
  stale `last_usage`.
- `ncp_post_turn` `memory_chunks` bypassed `require_signatures`,
  `require_grounded_high_trust` and provenance; the whole batch is now
  validated before anything is written.
- Concurrent writing calibrations on pgvector (sync or async) double-counted
  outcomes and retrieval counts into reputation; they are now serialized
  with a transaction-scoped advisory lock.
- Write-time dedup dropped corrections that changed only a value or flipped
  polarity ("v1" -> "v2", "3 retries" -> "5 retries"), so the following
  supersede failed and stale values kept being served. Consolidation and
  fan-in no longer merge such pairs either.

## [1.7.0] - 2026-10-30

### Release scope

This minor release adds turn-to-chunk associations, per-chunk outcome
consumption and the ContextPolicy foundation, plus calibration, consolidation
and outcome correctness fixes. It is backward compatible. Postgres deployments
must apply migrations `015_add_turn_chunks.sql` and
`016_add_outcome_applications.sql` (SQLite tables are created idempotently).
ContextPolicy is not yet wired into any request path.

### Added

- **Context policy foundation** (`ncp/context_policy.py`): strictly validated
  named policies under `[context_policies.<name>]` that may override an
  allowlist of retrieval, budget and distillation settings, plus a pure
  `resolve_context_policy(config, name)` returning a detached effective config
  and a name/version/SHA-256 identity. Not yet wired into any request path;
  see `docs/NCP_CONTEXT_POLICY.md`.
- **Turn-to-chunk associations** (`ncp/stores/*`, `ncp/assembler.py`,
  `ncp/mcp/server.py`): new `turn_chunks` table (SQLite idempotent DDL;
  Postgres migration `015_add_turn_chunks.sql`) and
  `BaseStore.link_turn_chunks`. `Assembler.post_turn` links the chunks a turn
  wrote and accepts `retrieved_chunk_ids`; `ncp_get_context` now returns
  `retrieved_chunk_ids` and `ncp_post_turn` accepts them back.
- **Per-chunk outcome consumption** (`ncp/stores/*`): new
  `outcome_applications` table (Postgres migration
  `016_add_outcome_applications.sql`) records which (outcome, chunk) pairs a
  calibration pass has applied.
- `get_chunk_edges(limit=None)` returns every matching edge, querying ids in
  batches.

### Fixed

- **Calibrating one pipeline consumed another pipeline's outcomes.** Feedback
  calibration loaded and marked every unconsumed outcome globally, so an
  outcome for pipeline B was discarded when pipeline A was calibrated first.
  Outcomes now apply only to chunks in the calibrated set, and an outcome is
  marked consumed once each of its chunks has been applied or can no longer be
  calibrated (missing, tombstoned or `user_verified`).
- **Consolidation could delete the current version of a superseded chunk.**
  Superseded or expired (`valid_to` in the past) chunks are now never merge
  candidates, and historical rows that pointed at a merged-away chunk are
  repointed to the keeper, preserving the `supersede` retention contract.
- **Turn-based outcomes resolved to no chunks.** `record_outcome(turn_id=...)`
  matched `caused_by`/`conscious_hash`, which nothing set to a turn id. It now
  resolves through `turn_chunks` (wrote, then retrieved), falling back to the
  legacy match.
- **Calibration ignored `caused_by` edges beyond the first 200.** The
  edge-fallback ancestry lookup used the default page of 200 newest edges;
  calibration now loads all of them.

## [1.6.1] - 2026-09-17

### Release scope

This patch release includes the initial typed Decision API implementation and
correctness fixes. The Decision API remains incomplete and under active
development; this release does not mark its completion. Existing legacy
decision calls remain supported.

### Added

- **Typed decision contract (spec §4h)** (`ncp/types.py`, `ncp/decisions.py`,
  `ncp/stores/*`, `ncp/mcp/server.py`, `ncp/api.py`, `ncp/config.py`): a
  decision used to be a `reasoning_trace` chunk with prose in it, so the thing
  a host most needs later — what was chosen, how sure, over what state — was
  only recoverable by parsing text. `DecisionRecord` makes it a durable object
  (`schema_id`, `slot`, `choice`, `options`, `probs`, `confidence`,
  `confidence_source`, `backend`, `state_hash`, `chunk_ids`) with `rationale`
  demoted to optional commentary that nothing is ranked on. New `decisions`
  table in SQLite (idempotent DDL) and Postgres (migration
  `014_add_decisions_table.sql`, mirrored in the schema template). NCP
  persists and compiles decisions; it never makes one.
- **`ncp_compile_decision_query`** and `ncp.api.compile_decision_query`: compile
  a bounded packet — conscious state plus evidence, the `questions` a backend
  must answer, a stable `state_hash`, up to three precedents, advisory
  `joint_confidence` / `contradiction_mass`, and `escalate` with reasons from a
  closed set. Makes **zero provider calls**; a test makes any socket a failure.
  `escalate_reasons` never names a model — NCP says why a stronger backend is
  warranted, the host decides which. The library surface calls the same handler
  the MCP tool does, so the two cannot drift into different packets.
- **`ncp_get_decision`**, and `decision_id` on `ncp_record_outcome` to close
  the decision → outcome loop.
- **Minimal schema registry**: three built-ins
  (`ncp.slot.continue_or_escalate`, `ncp.slot.binary`, `ncp.handoff.accept`),
  overlaid by `.ncp/decision_schemas.json` and then by `[decision_schemas]`.
  A registered schema rejects an unknown choice with
  `{recorded: false, error: "schema_mismatch"}` and writes no partial row.
  Unregistered ids still record (forward compat) and raise the `open_schema`
  escalate reason instead.
- **`ncp dogfood --loop decision`** (`ncp/dogfood.py`): drives compile → rule
  backend → `ncp_record_decision` → `ncp_record_outcome` over a fixed typed
  workflow and reports escalate rate with a reason histogram, precedent hit
  rate, `state_hash` stability, and a type-error rate that must stay at 0. It
  runs a clean pass and a degraded pass, because a clean pass alone cannot
  tell a working escalate path from a dead one.

### Compatibility

- **`ncp_record_decision` is backward compatible.** The legacy call shape
  (`decision`, `rationale`, `agent_id`, `alternatives`, `evidence_refs`,
  `outcome`, `confidence`, `tags`) still writes its `reasoning_trace` chunk and
  still returns `recorded` / `chunk_id` / `outcome` / `tag_count` /
  `evidence_count`. It additionally adapts into a `DecisionRecord` under
  `schema_id="legacy.untyped"`, with `choice` taken from `decision` — what was
  decided. The rationale is not the choice: it is *why*, not *what*, and using
  it as the choice would make precedent ranking a text search over
  justifications.
- On the typed path `recorded` reports the **typed row** and
  `trace_chunk_written` reports the legacy chunk separately. These differ: two
  decisions with identical prose hit write-time dedup on the chunk while both
  typed rows land. Legacy-only calls keep the old meaning.
- `[decisions].dual_write_chunks` and `[decisions].surface_joint_confidence`
  both default to **false**. Mirroring decisions writes into the same pool
  `ncp_get_context` retrieves from, which changes ranking and token budgets for
  pipelines tuned without it; the telemetry line changes every injected turn.
  Neither should arrive unasked.
- `[decisions].enabled = false` returns a disabled payload from
  `ncp_compile_decision_query` and `ncp_get_decision` and ignores typed fields;
  the legacy write is unaffected.
- Existing SQLite and Postgres stores open without error and lose nothing.

### Fixed before release

- Decision reuse resolves outcomes directly by ID on SQLite and both PostgreSQL
  stores, including older/consumed outcomes. Unreadable linked outcomes block reuse.
- The Python decision API shares schema/config validation and optional mirror
  persistence with MCP. Explicit zero confidence is preserved on the MCP path.
- Reuse rejects stale schema versions and choices invalid under the current
  registry. Compilation returns the current schema version for recording.
- Decision compilation disables automatic embedding calls across all stores;
  normal retrieval retains its configured embedding behavior.

- **Precedent reuse was unreachable for most evidence.**
  `precedent_min_confidence` defaulted to 0.80, but a host following the
  documented pattern records `confidence = joint_confidence`, which for a
  single evidence tier is just that tier's trust: `tool_result` 0.80,
  `synthesis` 0.70, `agent_inferred` 0.60, `subcon_retrieved` 0.55. So only
  top-tier evidence could ever be reused, and only by an exact tie — every
  decision built on anything weaker was permanently unreusable however often
  it recurred. This is the same shape as the `ncp_lookup_memo` bug fixed in
  1.6.0, and the decision dogfood loop initially reported a healthy hit rate
  while hiding it, because the loop seeded every slot from `tool_result`
  alone. The default is now 0.60, a **linked successful outcome bypasses the
  floor entirely** (`suggested_basis` reports which applied), and the dogfood
  loop now spans three trust tiers so the number means something.

- **Postgres float precision on the decisions table.** `confidence` and
  `created_at` were declared `REAL`, copied from the `outcomes` table. Postgres
  `REAL` is float4 (~7 significant digits) while SQLite `REAL` is always an
  8-byte double, so the whole test suite passed locally while Postgres silently
  returned `created_at` over a minute off (`1789578308.8168755` came back as
  `1789578400.0`), breaking the documented guarantee that a stored decision
  round-trips to identical canonical JSON. Both columns are now
  `DOUBLE PRECISION`, matching every other float column in the schema, with a
  static DDL guard so this cannot regress without a live database.

### Known issue (pre-existing, not introduced here)

- The `outcomes` table has the same `REAL` columns (`weight`, `created_at`) in
  migration 009 and the schema template, so `OutcomeRecord.created_at` loses
  precision the same way on Postgres today. It is untouched here because
  correcting it means a new migration that alters a column type on an existing
  table, which is a separate change with its own deployment risk, and nothing
  in the decision contract depends on it — decision/outcome linkage uses the
  outcome id and success flag, not the timestamp.

### Integration notes

- `task` is part of the state identity `state_hash` covers, so a task string
  carrying a round or turn counter (`"review_round_7"`) is a different state
  every round and can never match a precedent. Name the decision, not the
  iteration. This is called out in the spec, the integration guide, the README
  and both runnable examples, because it silently costs a host the entire
  reuse benefit.
- The decision contract has no preferred harness. It is three calls in order —
  compile, decide, record — over MCP tools, raw HTTP JSON-RPC, or the
  in-process library, whichever a host already uses.
  `examples/12_decision_loop.py` is the loop with no framework and a pluggable
  backend; `examples/03_langgraph/` drives the identical contract from a real
  third-party harness, deciding its `ncp.handoff.accept` slot with a rule
  instead of a model call.

### Notes on the advisory scores

- `joint_confidence` is **not calibration** and is labelled `advisory` in the
  payload. It is `geometric_mean(conf_i) * (1 - 0.5*cm) * (1 - drift)`. The
  geometric mean is dragged down by a single weak chunk, so asking for more
  evidence can lower it; `min_confidence` is the lever. Measured: fresh
  `tool_result` evidence sits at trust 0.80 → jc 0.80, while trust decay
  multiplies by 0.85 while `base_trust > 0.5`, so fully decayed evidence rests
  at ~0.506 — just under the 0.55 escalate floor. That floor is kept
  deliberately: evidence that decayed and was never re-validated should
  escalate.
- `contradiction_mass` is measured over **chunks, not pairs**. With the default
  `k=6` a pair denominator is 15, so a genuine head-on contradiction would
  score 0.067 and a 0.30 threshold would be unreachable. It fuses the
  deterministic fan-in reducer (run directly by compile, so the signal is live
  even where `[retrieval].reduce_fanin_enabled` is off) with explicit
  `contradicts` edges — edges alone would be near-permanently zero, since
  write-time inference only ever emits `refines`.
- Compile excludes the `reasoning_trace` layer from evidence. Every
  `ncp_record_decision` writes a trace chunk into the same pipeline, so
  admitting that layer made each compile see a different evidence set than the
  last, moving `state_hash` every turn and destroying precedent reuse. Prior
  decisions return through `precedents` as typed records instead.

## [1.6.0] - 2026-08-26

### Added

- **CAP-C3 memoization wired into real hosts** (`ncp/api.py`, `ncp/types.py`,
  `claude-plugin/`, `agent-plugin/`, `examples/03_langgraph/pipeline.py`):
  exact-match work memoization existed as MCP tools
  (`ncp_lookup_memo`/`ncp_record_memo`) but nothing actually called them.
  `ncp.run()`/`ncp.stream()` now check `[memoization]` (still off by
  default) and, when enabled, look up a memo keyed on the turn text plus
  the agent's stable `agent_id`/`task`/`slot` — deliberately *not* the
  fully assembled `[NCP:...]` context block, which changes every call and
  would make an exact-match signature never repeat — skip the provider
  call on a hit, and record one on a miss. A memo-served response reports
  `cost_source="memoized"` and `cost_usd=0.0`, surfaced through the
  existing `ncp status`/`ncp cost` memo telemetry. The Claude Code plugin's
  session-start hook and skill, and the generic agent-plugin's skill, now
  instruct hosts to use `ncp_lookup_memo`/`ncp_record_memo` around
  repeated/expensive sub-tasks. The LangGraph example pipeline wires the
  same lookup/record contract directly against the store (`_memoized_work`)
  as a runnable reference for in-process integrations. See also the
  `ncp_verify_memo` fix below, found while validating this wiring against
  real subagents.
- **Grounded claims (CAP-T2)** (`ncp/mcp/server.py`, `ncp/config.py`): new
  opt-in, off-by-default `[identity].require_grounded_high_trust`. When
  enabled, a `ncp_write_memory` call with `src="tool_result"` or
  `"user_verified"` — the two highest static-trust tiers in
  `_trust_from_args` — must be *grounded*: either `evidence_id` resolves to
  a real, existing chunk (`store.get_chunks_by_ids`, not just a non-empty
  string), or the write's own noise-filtering auto-produced a `raw_ref` to
  the unfiltered original (the existing mechanism at the `fr.was_filtered`
  write site). An ungrounded write is **demoted, not rejected** — matching
  the roadmap's own "rejected or demoted" language, and the less disruptive
  choice: `base_trust` is clamped to the `agent_inferred` ceiling (`0.60`)
  and the response carries `trust_demoted: true` plus a reason. The clamp
  applies to an explicit caller-supplied `base_trust` too — otherwise the
  toggle would be trivially bypassed by passing `base_trust: 0.95` directly
  instead of relying on the `src` table. Off by default: with the toggle
  off (or for any other `src`), behavior is byte-for-byte unchanged.
- **Dissent integrity (CAP-T5, dissent half)**
  (`ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`, `ncp/stores/base.py`, `ncp/mcp/server.py`,
  `ncp/config.py`, `ncp/migrations/013_add_dissent_log.sql`): dissent was
  previously unauthenticated, un-deduplicated, and unweighted — one identity
  could call `ncp_emit_whisper(type=dissent)` against the same chunk
  unlimited times, and `calibration.py`'s `_DISSENT_SATURATION = 3` meant
  three calls from *one* agent already applied the full trust penalty.
  `record_dissent(chunk_id, *, identity_id=None)` now takes an optional
  dissenting identity. When given, a new `dissent_log(chunk_id, identity_id,
  created_at)` table (`INSERT OR IGNORE` / `ON CONFLICT DO NOTHING`) dedupes
  per `(chunk_id, identity_id)` — only a genuinely new row increments
  `chunks.dissent_count`, so a repeat dissent from the same identity against
  the same chunk is a no-op, not a fresh penalty. A new opt-in
  `[whispers].dissent_min_author_reputation` (default `0.0`, off) reuses the
  exact CAP-T4 whisper-drain gating pattern (`_load_reputation`, Beta
  posterior mean `alpha/(alpha+beta)`, uniform `0.5` prior for an unknown
  identity): a dissent below the floor is still dedup-recorded (so it can't
  be replayed for free once reputation later crosses the floor) but does not
  debit trust. `ncp_emit_whisper` passes its `from` field through as
  `identity_id`. `identity_id=None` (the default) preserves the exact
  pre-existing behavior — always increment, no dedup — so every existing
  direct caller of `record_dissent("chunk_id")` is unaffected. Implemented
  identically across SQLite, pgvector, and async pgvector for backend
  parity.

### Changed

- **Cheap embeddings on by default (CAP-C4)** (`ncp/config.py`,
  `ncp/stores/factory.py`): `[embedding].enabled` now defaults to `true`, so
  hybrid lexical+vector retrieval (`RetrievalPolicy.score_with_vector`, both
  the SQLite `embedding BLOB` column and pgvector's native `vector(1536)`
  column) is on out of the box via `LocalEmbeddingAdapter`
  (`ncp/adapters/embedding.py`, `fastembed`-backed, no API key required).
  That vector plumbing already existed end to end — the only prior gap was
  the config default. Flipping it alone would have broken any environment
  without the optional `fastembed` dependency installed (`pip install
  'neural-context-protocol[local-embeddings]'`), since
  `LocalEmbeddingAdapter.__init__` raises `ImportError` when it's missing.
  `ncp/stores/factory.py::_build_embedding_adapter` now wraps adapter
  construction (for both `provider = "local"` and `provider = "openai"`) in
  a broad `except Exception` — a missing optional package, a missing
  `OPENAI_API_KEY` (`NCPAdapterConfigurationError`), a blocked/failed model
  download, or any other construction-time failure — logs a one-time
  warning via `logging.getLogger("ncp")` naming the fix, and returns `None`
  so `create_store()` proceeds with exactly the same lexical-only retrieval
  it used when embeddings were off. An invalid `embedding_provider` value
  is still a hard `ValueError`: only adapter-construction failures degrade
  gracefully, not config/programmer errors. Set
  `[embedding].enabled = false` to opt back out. See
  `docs/NCP_NORTH_STAR_CAPABILITY_ROADMAP.md` (CAP-C4) for the full design
  note.
- **CAP-C4 follow-up: lazy local-model construction** (`ncp/adapters/embedding.py`,
  `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`, `ncp/stores/factory.py`): with embeddings
  on by default, `LocalEmbeddingAdapter.__init__` still eagerly constructed
  `fastembed.TextEmbedding(model_name=...)`, which downloads the model
  (~130MB for the default `BAAI/bge-small-en-v1.5`) from Hugging Face on
  first-ever use — so every default `create_store()` call, including at
  `ncp serve` startup, could block synchronously (or stall until a timeout)
  on a slow, offline, or firewalled network. `LocalEmbeddingAdapter` now
  defers that construction to its first `embed()` call instead of
  `__init__`, so `__init__` stays fast and network-free (it still eagerly
  imports `fastembed`, so a genuinely missing optional dependency is still
  caught at `create_store()` time exactly as before). Because construction
  can now fail lazily on first use instead of only at startup, each store's
  opportunistic write-time and hybrid query-time embed calls are wrapped in
  a new `_try_embed()` helper that catches a first-use failure, logs one
  warning, and disables that store's embedding adapter for the rest of its
  lifetime — falling back to lexical-only retrieval instead of retrying the
  same failing network call on every subsequent write/query. An explicit
  `retrieval_mode="vector"` request is deliberately excluded from this
  fallback: the caller asked for vector-mode specifically, so an embed
  failure there still raises rather than silently returning non-vector
  results.

### Fixed

- **Async pgvector configuration can now be injected consistently**
  (`ncp/stores/pgvector_async.py`): `AsyncPgvectorStore` now accepts the same
  optional `NCPConfig` override as the SQLite and synchronous pgvector stores.
  This keeps dissent reputation gating deterministic for callers and fixes the
  async backend parity tests in the release preflight.
- **`ncp_lookup_memo` could never return a hit through the MCP tool
  interface under default config** (`ncp/mcp/server.py`): confirmed by
  dispatching two independent subagents against a live `ncp serve` with
  `[memoization].enabled = true` — the second subagent's `ncp_lookup_memo`
  missed even though it hashed to the exact same signature the first had
  just recorded via `ncp_record_memo`. Root cause: `ncp_lookup_memo` gates
  every result on `verified` unless `[memoization].allow_unverified` is
  set (default `false`), a freshly recorded memo always has `verified=0`,
  and the only method that can flip it — `store.update_memo_outcome` — was
  never wired to any MCP tool. `ncp_record_outcome` looks like the obvious
  candidate but only updates chunk trust, not memo rows. Net effect: with
  default settings, no memo recorded via `ncp_record_memo` could ever be
  returned by `ncp_lookup_memo`, regardless of how faithfully a host
  followed the intended check/record contract. Added `ncp_verify_memo`
  (task+context or explicit `signature`, plus an `outcome` score,
  default `1.0`) as the missing MCP-reachable path to
  `update_memo_outcome`, gated behind `[memoization].enabled` like the
  other two memo tools. The conservative default
  (`allow_unverified = false`) is preserved — memos now require an
  explicit verify call to become reusable, which is now actually possible
  over MCP instead of only via direct, non-MCP store access.

## [1.5.0] - 2026-08-21

### Added

- **Anthropic prompt caching wired up** (`ncp/adapters/anthropic.py`):
  WI-10's cache-friendly block ordering (stable `[NCP:CONSCIOUS]`/
  `[NCP:SUBCONSCIOUS]`/`[NCP:WHISPERS]` blocks, then the every-turn-volatile
  `[NCP:BUDGET]` block last) previously had no `cache_control` anywhere, so
  it never actually enabled Anthropic prompt caching. `AnthropicAdapter`
  now sends `system` as structured blocks and puts a `cache_control:
  {"type": "ephemeral"}` breakpoint on the stable prefix (everything before
  the literal `[NCP:BUDGET]` marker), leaving the volatile budget block
  uncached so its every-turn change never invalidates the cached prefix.
  New `enable_prompt_caching: bool = True` constructor param opts back out
  to a plain-string `system` when needed.
- **Cache-write cost tracking**: `TokenUsage.cache_write_tokens` (new field,
  `ncp/adapters/base.py`) is now populated from Anthropic's
  `usage.cache_creation_input_tokens` (`ncp/adapters/anthropic.py`) —
  previously untracked, so `ncp cost` could show cache-read savings but
  never the (smaller, once-per-TTL-window) cost of writing the cache.
  `CostBreakdown.cache_write_cost_usd` (`ncp/costs.py`) prices it via a new
  `cache_write` pricing key (Anthropic models only, in
  `DEFAULT_CONFIG["providers"]["pricing"]`) and rolls into
  `total_cost_usd`; a missing `cache_write` key (e.g. OpenAI's pricing
  entries) defaults to 0 rather than erroring.
- **Skill/reference-content caching (CAP-C9 v1)** (`ncp/skill_cache.py`):
  content-addressed caching of third-party skill/reference content for
  library-API consumers with no host-level progressive disclosure of their
  own (e.g. a custom subagent harness where every subagent invocation is a
  fresh context). `cache_skill()` writes content as `src="skill_ref"`,
  `scope="global"`, content-hash-derived chunks, so re-caching identical
  content across subagents/processes is a free no-op via the store's
  existing upsert path. `fetch_skill()` returns cached content verbatim in
  section order (for workflow/protocol skills every subagent must see
  identically); `recall_skills()` does relevance-ranked retrieval (for
  review/checklist skills). Windowing preserves content byte-for-byte
  (`_split_verbatim()` cuts at paragraph/line boundaries without stripping
  or rejoining anything — deliberately not `ncp.chunker.chunk_content()`,
  the retrieval chunker, which rejoins sentences with single spaces and
  would silently flatten markdown structure like bullet lists and headers).
  New `skill_ref` `ChunkSource` value (`ncp/types.py`) and `[skill_cache]`
  config block (`ncp/config.py`, `default_trust`/`default_expiry_days`/
  `window_chars`). See `docs/NCP_SKILL_CACHING_DESIGN.md` §6 for the design
  and three correctness fixes (deterministic per-skill authorship to avoid a
  write-immutability rejection; `recall_skills()` as an explicit call rather
  than automatic inclusion, since cached skill content's `zone="proven"` is
  outside the assembler's `zone="working"` per-turn retrieval; exact
  byte-for-byte windowing). Also adds `ensure_cached()`, a fetch-or-cache
  convenience wrapper for the orchestrator side of a DAG-driven harness:
  checks completeness (one indexed lookup) and only falls through to
  `cache_skill()`'s full chunk-and-write on an actual miss, then returns
  `content_hash` for the caller to thread through the DAG's task payload so
  every downstream subagent — regardless of provider or process — fetches
  the identical cached content via `fetch_skill(skill_id, content_hash=...)`.

### Security

- **Async pgvector supersede and edge writes now enforce pipeline ownership**
  (`ncp/stores/pgvector_async.py`): the native async overrides now match the
  SQLite and synchronous pgvector authorization boundary, rejecting
  cross-pipeline supersession and typed-edge attachment before mutation.
- **Chunk pipeline ownership is immutable across storage backends**
  (`ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`): reusing a known `chunk_id` can no longer
  move an existing chunk into another pipeline. PostgreSQL enforces the
  invariant inside the atomic upsert, closing a concurrent first-write race.
- **Scalar and typed graph relationships stay inside pipeline ownership**
  (`ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`, `ncp/assembler.py`): caller-controlled
  `caused_by`/`supersedes` backfill rejects existing cross-pipeline targets,
  and retrieval refuses cross-pipeline legacy/dangling neighbors.

### Fixed

- **Authenticated HTTP dogfood now propagates the configured bearer token**
  (`ncp/dogfood.py`): `MCPHTTPClient` resolves the same project configuration
  as the spawned server and sends its bearer token for MCP and SSE requests,
  preventing local `[server].auth_token` settings from producing `401`
  failures in `ncp dogfood` and the release preflight.
- **Generated config now matches the adaptive-budget runtime default**
  (`ncp/templates/config.toml.example`): newly initialized workspaces show
  `adaptive_budget_enabled = true` instead of documenting the old opt-in
  behavior.

### Documentation

- **Plugin guidance documents structured whisper payloads**
  (`agent-plugin/skills/ncp-core/SKILL.md`, Claude plugin/example/template
  copies): agents now get the typed `share`/`request`, `dissent`, `alert`,
  and `world_check` object shapes while retaining legacy-string compatibility.

## [1.4.3] - 2026-08-17

### Added

- **WI-P3: deterministic fan-in reduction for high-fanout bursts**
  (`ncp/stores/consolidation.py::reduce_candidates`, `[retrieval].reduce_fanin_enabled`,
  off by default): when many parallel workers write overlapping findings
  into one pipeline, the existing bounded chunk-cap retrieval could fill
  its budget with several near-duplicate restatements of the same claim
  instead of that many distinct ones. When enabled, retrieval overfetches
  past the normal cap, then within any high-fanout `(layer, zone,
  pipeline_id)` cluster: merges near-duplicate claims to the highest-trust
  version (reusing the same clustering `ncp consolidate` already uses),
  drops malformed (empty) candidates, and flags surviving same-topic claims
  that diverge as contradictions — gated on a reversal-cue check (`"already
  fixed"`, `"no longer reproduces"`, ...), not similarity alone, since
  paraphrase variance and genuine contradictions score similarly close on
  short technical claims. Contradictions are surfaced as an additive
  `note:contradicts` line in the assembled context (`PidginEncoder.assemble`'s
  new `contradiction_notes` parameter) for the reading agent to reason
  about; NCP never resolves one itself. `AssemblyResult` gained
  `fanin_merged_count`, `fanin_contradictions`, and
  `fanin_dropped_malformed_count`; `ncp_get_context`'s telemetry and
  `active_features` surface the same, additively. New benchmark
  (`benchmarks/fanin_reduce/`, `ncp.benchmarks.run_fanin_reduce_benchmark`):
  on a deterministic 40-worker/4-topic corpus, 25% of NCP's own bounded
  top-k retrieval slots are near-duplicates of another slot in the same
  result with the reducer off; enabling it merges those away and cuts
  tokens 13% against an unbounded raw dump of all 40 workers (see
  `docs/NCP_BENCHMARK_FANIN_REDUCE.md`). Config: `[retrieval]`
  (`reduce_fanin_enabled`, `reduce_fanin_min_cluster`,
  `reduce_fanin_similarity_threshold`, `reduce_fanin_contradict_floor`,
  `reduce_fanin_overfetch`).
- **Claude Code plugin package** (`claude-plugin/`, `.claude-plugin/marketplace.json`):
  packages the existing MCP registration, `SessionStart` hook, and `/ncp`
  skill from `examples/06_claude_code` as an installable Claude Code plugin
  (`/plugin marketplace add kulkarni2u/neural-context-protocol` then
  `/plugin install ncp@neural-context-protocol`), so zero-touch setup no
  longer requires copying files by hand. The manual `examples/06_claude_code`
  path still works unchanged.
- **GitHub Copilot example** (`examples/11_copilot/`): `.vscode/mcp.json`
  registration and a `.github/copilot-instructions.md` turn contract for
  Copilot Chat's agent mode, matching the pattern of the Codex CLI/OpenCode
  examples. Copilot has no hook/autostart mechanism, so `ncp serve` must
  already be running.
- **Portable Agent Plugin** (`agent-plugin/`): packages NCP to the
  vendor-neutral [Agent Plugins 1.0.0](https://agent-plugins.org) standard
  (`plugin.json` + `mcp.json` + `skills/ncp-core`, `skills/ncp-multi-agent`)
  so the same directory works with any compliant client, not just Claude
  Code. Validated against the published `plugin.schema.json`/
  `mcp.schema.json`. Declares `streamable-http` only — NCP's `serve-stdio`
  is `hidden=True` in the CLI and documented as an internal
  tests/dogfood transport, not a stable public interface, so it's called
  out as a gap rather than shipped as if supported. Complements, and does
  not replace, `claude-plugin/`: the Claude Code plugin keeps its native
  `SessionStart` hook/autostart, which the portable format has no
  equivalent for. See `agent-plugin/README.md` for the full gap list (no
  stdio transport, no autostart, no portable auth-header mechanism).
- **CAP-C8: evidence-backed procedural self-refinement** (`ncp/refine.py`,
  `ncp refine ingest|show|propose|apply|rollback`): NCP's calibration loop
  reweights trust on stored memory but never touches the instructions an
  agent operates under. This closes that gap for a single named "procedure"
  (one chunk-sized block of operating instructions — content is capped at
  2000 chars protocol-wide, so a whole multi-KB contract file isn't the
  refinable unit). `ncp refine propose` deterministically folds recurring
  `ncp_record_outcome` failure notes into an additive, evidence-cited
  proposal (no model call, never edits or removes existing text) and writes
  it as a new low-trust candidate chunk linked to its predecessor via
  `supersedes` — writing a candidate never adopts it. `ncp refine apply`
  is the explicit human-gated adoption step: it promotes the candidate via
  the existing CAP-C5 `supersede()` machinery and existing `calibrate`
  manual-override trust promotion, optionally writing the adopted content to
  a file. `ncp refine rollback` reverts to the prior version by writing a
  *new* generation with the old content — nothing is ever deleted or
  rewritten in place. New additive `BaseStore.list_outcomes` (SQLite) backs
  evidence gathering; `list_chunks` now also returns `generation` and
  `source_refs` so a procedure's version chain can be read even after
  `get_chunks_by_ids`'s bitemporal "current" view has hidden a superseded
  link; `write()` gained an opt-in `allow_duplicate` flag (default `false`)
  so an intentional byte-faithful rollback isn't rejected by the
  noise-suppression dedup guard. Config: `[refine]`
  (`min_failed_outcomes`, `max_bullets`, `promote_trust`).

## [1.4.2] - 2026-08-04

Silent-disconnect audit and a follow-up bug-bounty pass across the whole
codebase (MCP protocol/security, storage, core assembly/retrieval logic, and
adapters/CLI/SDK/dogfood harness). Eighteen findings total, all fixed and
verified with a live repro before/after; full details, evidence, and repro
scripts for each are in `docs/NCP_SILENT_DISCONNECT_AUDIT.md`.

### Security

- **Cross-pipeline authorization bypass via `supersedes`, `edges`, and
  chunk_id reuse** (`ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`): `supersede()` and `add_chunk_edges()` had
  no ownership check at all — any caller could pass an arbitrary `chunk_id`
  from a *different pipeline* via `ncp_write_memory`'s `supersedes`/`edges`
  params and silently retire or attach a hostile edge to someone else's
  chunk, ungated by signature verification even with
  `[identity].require_signatures` enabled. Separately, `write()`'s only
  anti-tamper check was that `src` couldn't change for a reused `chunk_id`
  — `written_by` was unchecked, so reusing a known `chunk_id` (returned
  from every write, visible in every retrieval result) could overwrite
  another chunk's content and author in place while keeping full trust.
  `supersede()`/`add_chunk_edges()` now require matching `pipeline_id`;
  `write()`'s immutability check now covers `written_by`. (finding 9)
- **Stdio DoS and an auth-token timing side channel**
  (`ncp/mcp/server.py`): one syntactically valid but non-object JSON
  message (e.g. a bare array) used to be treated the same as a genuine
  framing/header error and permanently killed the whole MCP server
  process, even though the stream stayed perfectly in sync — every
  subsequent message, including well-formed ones, went unanswered. The
  HTTP bearer-token check also used `==` instead of a constant-time
  comparison. Fixed via a dedicated `_MCPMessageShapeError` (treated like
  a recoverable parse error, not stream desync) and
  `hmac.compare_digest`. (finding 10)
- **Redis-backed `ncp_fetch` budget was bypassable under concurrency**
  (`ncp/stores/redis_coordination.py`): `claim_fetch_slot` did a
  read-then-write with no atomicity, so concurrent callers sharing a
  session could both pass the `max 3 per session` check. Now claims via a
  single atomic `HINCRBY` with a compensating revert on overflow.
  (finding 15)

### Fixed

- **`ncp_post_turn`'s batch memory-write path silently corrupted trust
  scores** (`ncp/mcp/server.py`): chunks written via `memory_chunks`
  always got the bare Pydantic default `base_trust=0.7` regardless of
  `src`, instead of the `src`-derived score `ncp_write_memory` computes —
  flattening/mis-ranking a large share of real memory in retrieval.
  (finding 1)
- **Token-budget eviction could report zero evictions while dropping
  everything** (`ncp/assembler.py`, `ncp/mcp/server.py`): the existing
  `evicted_high_relevance`/`evicted_whispers` telemetry is filtered to
  `relevance >= 0.5`/`confidence >= 0.6`; a response with *all* relevant
  content evicted could be indistinguishable from one where nothing
  relevant ever existed. Added unconditional `evicted_chunk_count`/
  `evicted_whisper_count` telemetry fields. (finding 2)
- **Silent, query-blind "frozen injects" from the retrieval fallback**
  (`ncp/assembler.py`, `ncp/stores/sqlite.py`): `Assembler._retrieve_chunks`
  hardcoded `fallback_to_trust_recency=True` on every call, silently
  overriding the store's own off-by-default contract; when hybrid
  retrieval found nothing, the fallback ranked purely by
  trust/recency/generation/drift with zero reference to the query text, so
  any pipeline that drew hybrid blanks got the same top-trust chunks
  injected every turn regardless of what was asked, with no signal this
  had happened. Now gated by `retrieval.fallback_to_trust_recency_enabled`
  (default `true`, unchanged behavior; disabling it degrades to the
  existing cold-start marker, not a bare empty block) and surfaced as
  `telemetry.retrieval_used_fallback`. (finding 8)
- **`ConsciousBlock.calibration_id`/`intent_anchor`/`escalate_to` were
  fully dead** (`ncp/mcp/server.py`), contradicting the protocol spec's
  claim that `calibration_id`'s "logic shipped in 0.4.0" — zero references
  anywhere outside `types.py`. Now threaded through
  `_build_conscious_from_args` the same way `recent`/`tried`/`failed` are;
  `intent_anchor` derives `sha256(task+intent)` on turn 0. (finding 5)
- **Seven `SubconsciousChunk` fields were pure DB round-trips**
  (`ncp/mcp/server.py`): `owner`/`valid_while`/`evidence_id`/`conditions`/
  `result_confidence`/`result_attempts` (plus `caused_by`/`chunk_type` from
  the secondary notes) were validated, persisted, and reconstructed on
  every read but never settable by any of the 5 core tools. Now exposed on
  `ncp_write_memory`'s input schema and threaded into the write path.
  (finding 6)
- **Cold-start bootstrap crashed `Assembler.assemble()` on a legitimate
  long task/intent** (`ncp/assembler.py`): `_cold_start_bootstrap`
  f-string-interpolated `task`/`intent` directly into a chunk with a hard
  2000-char cap; a long-but-valid task/intent on a pipeline's first turn
  raised an unhandled `ValidationError` instead of yielding a truncated
  cold-start signal. (finding 11)
- **Superseded/retracted facts silently reappeared whenever
  `retrieval.edge_expansion` was disabled** (`ncp/assembler.py`):
  supersession suppression was only called from inside the
  edge-expansion branch by accident of code placement, so disabling that
  unrelated feature flag silently disabled fact-supersession too — a
  retracted fact and its correction could both surface in the same
  context with no signal which was authoritative. (finding 12)
- **A malformed `world_check` whisper permanently blocked every
  subsequent valid drift signal in the same batch** (`ncp/assembler.py`):
  `_apply_drift_feedback` unconditionally broke out of the whisper loop
  after the first well-formed `world_check` whisper, regardless of
  whether its `detected_drift` was actually in range — one out-of-range
  signal (e.g. a miscalibrated sensor) silently discarded every real
  drift event queued behind it. (finding 13)
- **`RetrievalPolicy.score()` could exceed its documented `[0, 1]` range**
  (`ncp/stores/retrieval.py`): `bm25_normalized` was only lower-clamped,
  unlike every other input and unlike the sibling `score_with_vector()`.
  Not observably wrong today (every live call site passes pre-normalized
  values) but a real contract violation in a shared, load-bearing
  primitive. Now double-clamped to match. (finding 14)
- **Unbounded per-write duplicate-detection scan** (`ncp/stores/sqlite.py`,
  `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`): every
  `write()` scanned *all* same-`(zone, layer, pipeline_id)` rows with no
  limit; `proven`/`global` zones are never count-capped the way `working`
  is, so a long-lived non-working-zone pipeline made every subsequent
  write strictly slower without bound (confirmed live: ~2ms → 330ms+ over
  2400 writes). Now bounded via a new `retention.dedup_scan_limit` config
  knob (default `200`), mirroring the existing bounded scan already used
  for edge inference. (finding 15)
- **Dogfood harness's JSON-RPC reader could hang forever with a leaked
  subprocess** (`ncp/dogfood.py`): `_read_message`'s blocking pipe reads
  had no timeout, so a `Content-Length` header larger than the bytes
  actually sent (crash mid-write, non-conforming server) blocked
  indefinitely with no way for the surrounding `with` block to reap the
  child. Now runs under a hard deadline via a background daemon thread. A
  related `close()`-ordering deadlock (pipes closed before the process was
  terminated, blocking against a still-reading background thread) found
  while verifying this fix was fixed in the same pass. (finding 16)
- **`MCPHTTPClient` leaked its subprocess when the readiness probe timed
  out** (`ncp/dogfood.py`): the failure happened inside `__enter__`, so
  Python's `with` statement never called `__exit__`/`close()` and the
  spawned process was orphaned, still holding its bound port. `start()`
  now tears the process down before re-raising. (finding 17)
- **`AnthropicAdapter.stream()` let raw provider errors escape unwrapped**
  (`ncp/adapters/anthropic.py`): the actual HTTP request happens inside
  the SDK's `with stream_ctx as stream:` entry, which was outside the
  error-wrapping `_run_provider_call` used, so streaming failures raised
  raw `anthropic.*` exceptions instead of this codebase's
  `NCPAdapterError`/`NCPAdapterTimeoutError` — silently breaking any
  caller written against `except NCPAdapterError`. Now wrapped the same
  way `call()` already is. (finding 18)

### Added

- **Embedding-call cost logging** (`ncp/stores/sqlite.py`,
  `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`): a new
  `embedding_cost_log` table plus `log_embedding_cost()`/
  `embedding_cost_summary()` on all three stores, logged at every
  embedding-adapter call site and wired into `/api/cost` — this spend was
  previously invisible to NCP's own cost accounting entirely. (finding 3)
- **`ncp_get_context` telemetry gains `active_features`**
  (`ncp/mcp/server.py`): surfaces whether `distillation_enabled`,
  `adaptive_budget_enabled`, `memoization_enabled`,
  `drift_computed_enabled`, and `rerank_enabled` are currently on, so a
  caller can tell why a token-efficiency mechanism isn't kicking in
  instead of guessing.
- **Real-subprocess dogfood coverage for `ncp_emit_whisper`/
  `ncp_post_turn`** (`ncp/dogfood.py`): these two tools previously had no
  coverage from the repo's own live-process JSON-RPC harness, only
  in-process unit tests; a new shared scenario exercises both over the
  real stdio and HTTP/SSE transports. (finding 7)

### Changed

- **`distillation.enabled` and `budget.adaptive_budget_enabled` now
  default to `true`** (`ncp/config.py`): both are pure token-efficiency
  mechanisms with no correctness downside for being on, but previously
  required explicit opt-in with no signal they were off by default.
- **Benchmark cost accounting no longer hardcodes embedding spend to
  zero** (`ncp/benchmarks.py`, `ncp/stores/*.py`): `assembly_overhead()`'s
  `embed_tokens` is now a real per-store measurement
  (`embedding_tokens_estimate()`) instead of a literal `0`, so the
  reported "net token-equivalent savings" figure can reflect real
  embedding cost when a benchmark run uses one. (finding 4)

## [1.4.1] - 2026-08-03

### Added

- **Read-only memory visualization web UI** (`ncp/ui/`, `ncp serve`):
  `ncp serve` now hosts a vanilla HTML/CSS/JS UI at `/ui` — no build step, no
  external requests — with a per-agent turn timeline showing whisper
  traffic, a filterable chunk browser (trust badges, tombstone/supersede
  state), a whisper inbox with TTL countdowns, store/cost stats, and an
  interactive memory graph tab rendering `caused_by`/`supersedes`/typed
  chunk edges as inline SVG via a deterministic, seeded force layout (no
  external libraries). Backed by new read-only `GET /api/status|chunks|
  turns|whispers|graph|cost` endpoints — plain JSON, gated by the same
  bearer token as `/mcp`, not exposed as MCP tools — and three additive
  `BaseStore` read helpers (`list_chunks`, `list_whispers`, `list_turns`).
  Documented in `docs/NCP_HTTP_API.md` and the README's "Web UI" section.
- **Public `ncp.eval` module for matched-budget evals**: the matched-budget
  context construction (`ncp`, `sliding_window`, `raw_replay` conditions) and
  negation-aware term scoring that `benchmarks/task_success` and
  `benchmarks/efficacy` use internally are now importable from the installed
  `ncp` package (`ncp.eval.matched_budget_conditions`,
  `ncp.eval.term_appears_unnegated`) instead of living only in `benchmarks/`,
  which does not ship with `pip install`. `benchmarks/task_success/tasks.py`
  re-exports the prior `mentions_dead_end_as_retry`/`NEGATION_MARKERS` names
  for backward compatibility; both benchmarks now share one implementation.
- **Verified, repo-bound handoff lifecycle** (`ncp handoff`, `[handoff]`): the
  Claude and OpenCode wrappers resolve and bind provider execution to the NCP
  project workspace. The wrapper, not the provider model, loads bounded context
  in-process, supplies it separately from untrusted handoff data, persists a
  bounded/redacted completion record, and only then acknowledges source
  whispers. An optional follow-up is emitted only after completion succeeds.
  `[handoff].require_verified` is available with a **default of `false`** (and
  `NCP_HANDOFF_REQUIRE_VERIFIED` override). When enabled—or when
  `[identity].require_signatures` is enabled—only verified pending whispers are
  admitted as handoffs; filtered whispers remain unacknowledged.
- **Configuration-aware MCP catalog** (`[tools].profile`): `"full"` (the
  **default**) advertises the generally available NCP tools, while `"core"`
  exposes only the bounded per-turn lifecycle: `ncp_get_context`,
  `ncp_write_memory`, `ncp_emit_whisper`, `ncp_post_turn`, and `ncp_fetch`.
  The same catalog is used by HTTP and stdio, and tools outside it are not
  callable.
- **Memoization surface alignment** (`ncp_lookup_memo`, `ncp_record_memo`):
  when `[memoization].enabled = false` (the default), memo tools are neither
  advertised nor callable. Direct handler use returns the documented disabled
  result without mutating entries or telemetry. `ncp_record_memo` now accepts
  the same optional `context` used by lookup when deriving its signature, so a
  recorded contextual memo can be retrieved with the matching task and context.
- **Additive structured whispers** (`ncp_emit_whisper`): callers may send
  validated `structured-v1` objects for typed handoff, dissent, alert, and
  world-check payloads. Legacy strings—including the established plain-text and
  JSON normalization paths—remain supported for the current major version;
  structured objects are stored canonically without removing existing callers.
- **Executable-aware provider evidence** (`ncp.dogfood`,
  `benchmarks/context_artifacts`): provider readiness now probes the actual CLI
  executable and records a sanitized version-probe result. Archivable live
  attempts require observed resolved model and CLI metadata; unavailable,
  failed, timed-out, or metadata-incomplete attempts are marked non-archivable
  rather than treated as successful evidence.
- **HotpotQA-style multi-hop benchmark** (`benchmarks/hotpotqa_style/`): a
  synthetic, HotpotQA-shaped multi-hop QA benchmark (8 "bridge" + 7
  "comparison" questions, each needing two gold facts recovered from ~20
  filler/distractor paragraphs), built via the public `ncp.eval` matched-budget
  harness. Not the official HotpotQA dataset or PlugMem's own eval harness —
  huggingface.co, arxiv.org, and cmu.edu are outside this project's reachable
  hosts, so the benchmark reproduces the distractor-setting *shape* with
  fictional entities instead. At the default 300-token matched budget: `ncp`
  100% success (median 279 tokens) vs. `sliding_window` 0% (median 277 tokens)
  vs. unbounded `raw_replay` 100% (778 tokens) — see
  `benchmarks/hotpotqa_style/README.md` for the full scope note and budget
  sweep. Added to the README benchmark table and reproducible-commands list.
- **Subagent token-efficiency & accuracy checklist** (`AGENTS.md`,
  `examples/06_claude_code/skills/ncp/SKILL.md`): documents the levers beyond
  the mandatory `ncp_get_context`/`ncp_write_memory` dispatch template that
  actually reduce token spend and improve retrieval accuracy for dispatched
  subagents — a task-specific `intent`/`query_text` instead of the parent's
  broad task, distilled write-backs instead of raw tool output, correct
  `layer` tagging, `caused_by`/`derived_from` edges when building on a prior
  chunk, sizing the subagent's context budget above the ~50-60 token
  `[NCP:CONSCIOUS]`/`[NCP:BUDGET]` protocol overhead floor, and closing the
  loop with `ncp_record_outcome` once the subagent's work is validated.

### Fixed

- **Path-injection and header-injection hardening on the new `/ui`/`/api`
  surface** (`ncp/mcp/server.py`): addresses four CodeQL alerts (3 high
  path-injection, 1 medium HTTP response splitting) introduced by the web
  UI work above. `_serve_ui_asset` now reduces the request to a bare
  filename (`PurePosixPath().name`, dropping any directory component or
  traversal sequence) and matches it by name against the static root's own
  directory listing, so the path actually opened always originates from the
  filesystem, never from the request — closing the pathlib absolute-join
  case where `root / "/etc/x.css"` resolved to `/etc/x.css`. `_cors_origin`
  now returns the matching operator-configured allowlist entry instead of
  echoing the request's `Origin` header back, so the emitted header value
  can only be a configured string. The static asset directory is flat by
  contract; nested paths now 404.
- **Handoff/whisper/tool-gating review fixes** (`ncp/stores/sqlite.py`,
  `ncp/stores/redis_coordination.py`, `ncp/agent_handoff.py`,
  `ncp/mcp/server.py`): found during review of the verified-handoff work
  above. Broadcast whispers (`target: "*"`) now always go through
  per-recipient delivery tracking instead of an ambiguous no-`agent_id`
  acknowledge falling through to a global delete that would consume the
  broadcast for every recipient; the verified-fetch retry loop in
  `load_handoffs` is capped so an unsigned-whisper flood can't force
  unbounded growth of a single `peek_whispers` call; and `tools_for_config`
  now returns the core tool subset (not the full unfiltered catalog) when
  called with no config.

### Performance

- **`SqliteStore.query()` now uses a single connection per call**
  (`ncp/stores/sqlite.py`): the hybrid/vector/trust_recency retrieval path
  previously opened up to three separate SQLite connections per call (row
  load, reputation blending, retrieval-count update), each paying PRAGMA
  setup cost; `_query_vector` and `_fts_lexical_candidates` now take the
  caller's connection instead of opening their own. The FTS-unavailable
  fallback now catches `sqlite3.Error` directly (equivalent to the prior
  `NCPStoreUnavailableError` wrapping) so fallback behavior is unchanged.
- **Cross-encoder/Cohere client reuse in `Reranker`** (`ncp/stores/rerank.py`):
  `_rerank_local`'s `sentence-transformers` `CrossEncoder` and
  `_rerank_cohere`'s `cohere.Client` are now built once and cached on the
  instance instead of being reconstructed on every `rerank()` call. Local
  cross-encoder loads can take hundreds of ms to seconds; with reranking
  enabled this previously repeated on every single retrieval.
- **O(n²) re-encoding removed from token-budget fitting**
  (`ncp/assembler.py`, `ncp/encoder.py`): `_fit_token_budget` and
  `_fit_whispers_to_budget` previously re-encoded the entire assembled
  context from scratch (conscious + all already-fitted chunks/whispers +
  budget) for every remaining candidate chunk/whisper. `PidginEncoder` gains
  `assemble_from_parts()` plus per-item `_encode_chunk_entry()` /
  `_encode_whisper_entry()` helpers so already-fitted entries and the
  invariant conscious/budget text are encoded once and reused; output is
  byte-for-byte identical. Runs on every `ncp_get_context` call.
- **Incremental MMR selection** (`ncp/stores/retrieval.py`):
  `apply_mmr_selection`'s greedy loop previously rescored every remaining
  candidate against *every* already-selected chunk on every round,
  rebuilding a `BM25Okapi` index per pairwise BM25 fallback comparison. Since
  MMR only needs the max similarity to the selected set, and
  `max(running_max, new_sim)` is identical to recomputing from scratch, each
  round now only scores candidates against the newest selection. Produces
  identical selections with far fewer similarity computations.

### Changed

- **Provider-template right-sizing remains unshipped.** The proposed Claude
  template cleanup was evaluated against its exact post-change wording and was
  reverted after the live gate produced secure refusals, missing lifecycle
  markers, and failures/timeouts. The tracked provider templates therefore
  remain at the Task 8A baseline. No failing live evidence was archived as
  passing evidence. Provider cleanup and an evaluator redesign remain pending.

## [1.4.0] - 2026-07-23

### Added

- **Typed chunk relationship graph** (`ncp/types.py`, `ncp/stores/graph.py`,
  `ncp/stores/base.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`): new `ChunkEdge` pydantic type and closed-set
  `ChunkEdgeType` enum (caused_by, supersedes, supports, contradicts, refines,
  derived_from). Normalized `chunk_edges` table stores directed edges between
  chunks with weight and authorship. Write-time backfill auto-upserts edges
  matching legacy `caused_by`/`supersedes` scalar columns (authoritative-compatible;
  stale additive-only edge rows are skipped when they disagree with current
  scalar). Store API adds `add_chunk_edges()`/`get_chunk_edges()`/`graph_data()`
  (sync + async variants) with safe no-op defaults on optional stores.
- **`edges` parameter on `ncp_write_memory`** (`ncp/mcp/server.py`): optional
  array of `{dst: chunk_id, type: edge_type, weight?: float}` validated against
  closed edge-type set; unknown types rejected as -32603 error before store write.
  Written via `add_chunk_edges` after chunk write; response includes `edges_written` count.
- **Multi-hop edge expansion in retrieval** (`ncp/assembler.py`, `ncp/config.py`):
  bounded BFS from initially-retrieved chunks up to `[retrieval].edge_max_hops`
  (**default 1**) along types in `[retrieval].edge_expansion_types` (**default
  ["caused_by"]**), with per-hop relevance decay via `edge_expansion_decay`.
  Visited set prevents cycles; budget never widens (expansion redistributes within
  existing token/chunk cap). When `caused_by` is configured, stale edge rows
  (those disagreeing with current chunk scalar) are skipped; legacy-column
  fallback resolves missing-scalar cases. Env overrides: `NCP_EDGE_MAX_HOPS`,
  `NCP_EDGE_EXPANSION_TYPES` (CSV).
- **Multi-hop trust propagation in calibration** (`ncp/stores/calibration.py`,
  all three backends): feedback-driven trust deltas propagate up to
  `[retrieval].propagation_max_hops` (**default 1**) along `caused_by` edges,
  scaled by `propagation_factor ** hop` (default factor 0.5). Cycle-safe via
  per-originator visited set. `user_verified` chunks remain protected.
  New `--propagation-max-hops` kwarg on `ncp calibrate` CLI. Env override:
  `NCP_PROPAGATION_MAX_HOPS`.
- **`ncp graph` CLI command** (`ncp/cli.py`): export typed chunk relationships
  as JSON or Graphviz DOT. Options: `--format json|dot` (default json),
  `--output PATH` (stdout if omitted), `--pipeline-id` scope, `--limit` max nodes.
  JSON includes node list, edge list, and stats (node/edge counts, per-type
  breakdown). DOT renders nodes with trust-band fillcolors (green ≥0.8, amber
  0.5–0.8, red <0.5) and layer labels; edge styles by type (solid for
  caused_by, dashed for supersedes, dotted for others). Stale `caused_by` edges
  filtered before output for "current view" semantics. Summary stats printed to
  stderr as table; stdout is pure JSON/DOT.
- **pgvector migration `012_add_chunk_edges.sql`** (`ncp/migrations/`): versioned
  schema upgrade for pgvector deployments, adding `chunk_edges` table and indexes.
  Managed via `ncp migrate apply/rollback`.
- **Automatic edge inference at write time** (CAP-C7) (`ncp/config.py`,
  `ncp/stores/graph.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`, `ncp/mcp/server.py`): new `[graph]` config
  block (`infer_edges` bool, **default false**; `infer_similarity_threshold`
  default 0.6; `infer_scan_limit` default 50; `infer_max_edges` default 3;
  env overrides `NCP_INFER_EDGES`, `NCP_INFER_SIMILARITY_THRESHOLD`,
  `NCP_INFER_SCAN_LIMIT`, `NCP_INFER_MAX_EDGES`). When enabled, `write()`/
  `async_write()` scan up to `infer_scan_limit` most-recent same-pipeline
  chunks after backfill and score them against the new chunk's content with a
  deterministic `difflib.SequenceMatcher` ratio (no model calls); matches
  `>= infer_similarity_threshold` become `refines` edges (weight = ratio,
  `created_by = "ncp:inferred"`), capped at `infer_max_edges` by highest
  ratio, excluding self, low-trust `raw_*` backup chunks, empty content, and
  edges that already exist. `ncp_write_memory` response gains an
  `edges_inferred` count when the flag is enabled (field absent when
  disabled, preserving exact legacy behavior by default).
- **Multi-hop outcome credit attribution** (CAP-T3 extension) (`ncp/stores/calibration.py`,
  `ncp/types.py`, all three backends, `ncp/cli.py`): confirmed and made
  visible that outcome-driven trust deltas (from `ncp_record_outcome` /
  `calibrate --feedback`) already take the identical multi-hop `caused_by`
  propagation path as retrieval/dissent deltas (`propagation_max_hops`,
  `propagation_factor ** hop`, cycle-safe, `user_verified` protected) —
  `compute_feedback_updates` folds outcome evidence into each chunk's net
  delta before the shared propagation loop runs, so no separate code path
  was needed. Added attribution surfacing: change-log entries for
  propagated credit are now tagged `reason="outcome_propagation"` when the
  originating delta included outcome evidence, distinct from
  `"trust_propagation"` for retrieval/dissent-only propagation. New
  `FeedbackResult.outcome_propagated` / `CalibrationReport.outcome_propagated`
  counts, and a new "via outcome propagation" row in `ncp calibrate --feedback`
  table output.
- **Temporal graph export** (`ncp/stores/base.py`, `ncp/stores/sqlite.py`,
  `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`, `ncp/cli.py`):
  `graph_data()` gains a keyword-only `as_of` (epoch seconds, **default
  `None`** = current view) filtering nodes with the same CAP-C5 point-in-time
  visibility rule as the other `as_of` query paths and excluding edge rows
  created after `as_of`. New `ncp graph --as-of <epoch|ISO-8601>` (naive
  datetimes treated as UTC); the CLI's stale-`caused_by` filter resolves node
  scalars from the same as-of view, so the export answers "what did the memory
  graph look like at time T."

## [1.3.0] - 2026-07-06

Audit remediation from `docs/NCP_AUDIT_AND_REMEDIATION_PLAN.md`. One work item
(`WI-###`) per commit; each addresses a finding (`F-*`) from the audit.

### Chore

- **Stop committing the efficacy benchmark artifact**
  (`benchmarks/efficacy/efficacy_results.json`, `.gitignore`): remove the
  generated artifact from version control so the git tree stays clean after
  every `run.py` invocation. The smoke test now asserts the artifact is
  *written* rather than matching a committed file. (HK-003)

### Security

- **Opt-in Ed25519 signing and verification of chunk/whisper authorship**
  (`ncp/identity.py`, `ncp/config.py`, `ncp/mcp/server.py`, `ncp/types.py`,
  `ncp/encoder.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/migrations/008_add_verification_status.sql`): `sign()`/`verify_signature()`
  operate over a canonical `written_by | sha256(content) | pipeline_id` payload;
  `ncp_write_memory` and `ncp_emit_whisper` accept an optional `signature`,
  verify it on ingest, persist the result to a new additive `verified` column
  (pgvector migration `008`), honor `revoked_at`, and expose the verified marker
  in fetch results and the pidgin encoding. Gated behind
  `[identity].require_signatures` (**default false**) so unsigned writes keep
  working exactly as before; enforcement only rejects unverifiable writes/emits
  when the flag is enabled. (CAP-T1, WI-013)

### Added

- **Bi-temporal memory** (`ncp/types.py`, `ncp/stores/base.py`,
  `ncp/stores/bitemporal.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`, `ncp/assembler.py`, `ncp/mcp/server.py`,
  `ncp/migrations/011_add_bitemporal_columns.sql`): chunks gain nullable
  `valid_from`/`valid_to` (valid time -- when a fact was/is true in the
  world, independent of `created_at`'s transaction time) and `superseded_by`
  (honest supersedence: the replaced chunk is never deleted, only marked).
  `ncp_write_memory` accepts optional `valid_from`/`valid_to` (ISO-8601 or
  epoch seconds) and `supersedes` (an existing `chunk_id`); superseding sets
  `old.superseded_by = new.chunk_id` and `old.valid_to = new.valid_from`
  (or "now"). `ncp_get_context` gains an optional `as_of` param: omitted, it
  returns the currently-valid view (excludes superseded chunks and chunks
  whose `valid_to` has passed); given, it returns the point-in-time view as
  of that transaction time (recorded by then, not superseded by a chunk
  itself recorded by then, valid at that instant) -- "what did we believe as
  of turn N." Implemented identically across `SQLiteStore`, `PgvectorStore`,
  and `AsyncPgvectorStore`. Backward compatible: writes without the new
  params, and all pre-existing rows (`NULL` in the new columns), behave
  exactly as before. See `docs/NCP_PROTOCOL_SPEC.md` §4f. (CAP-C5)
- **`recent_turns` parity for pgvector** (`ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`): `PgvectorStore.recent_turns` and
  `AsyncPgvectorStore.async_recent_turns` (native async, no thread-pool
  shim) now query `turn_records` for real, mirroring
  `SQLiteStore.recent_turns` exactly (most-recent `limit` rows for the
  pipeline, returned oldest-first). Computed drift (CAP-T5,
  `ncp/drift.py`) previously silently degraded to `0.0` on pgvector
  deployments via `BaseStore`'s empty-list default; it now sees real turn
  history there too.
- **Computed drift signal** (`ncp/drift.py`, `ncp/mcp/server.py`,
  `ncp/config.py`, `ncp/stores/base.py`, `ncp/stores/sqlite.py`):
  `ConsciousBlock.drift_score` was previously pure honor system — an agent
  (or a `world_check` whisper) could assert any value and nothing verified
  it. `ncp_get_context` can now compute drift itself from observable turn
  history: a deterministic Jaccard/BM25-token-overlap score between the
  current task/slot text and a sliding window (`drift_window_turns`,
  **default `5`**) of the pipeline's recent turn summaries (`0.0` = on-topic,
  `1.0` = fully drifted), optionally blended with local-embedding cosine
  distance (`drift_use_embeddings`, **default `false`**; falls back silently
  to the lexical score when `fastembed` is not installed — never a hard
  dependency). Gated by `[drift].drift_computed_enabled` (**default
  `false`**); when enabled, the computed value overrides `drift_score`
  *before* CAP-E3 tiering and CAP-C6 adaptive budget consume it, and the
  response gains a `drift` block (`score`/`method`/`self_reported`/
  `window_turns`) so the divergence between the claimed and computed values
  is visible. Disabled (default) reproduces legacy self-reported behavior
  byte-for-byte. Zero prior turns, empty task text, and very long histories
  all degrade to a safe, deterministic `0.0`/clamped result rather than
  erroring. See the formula in `ncp/drift.py` and
  `docs/NCP_PROTOCOL_SPEC.md` §4e. (CAP-T5, WI-016)
- **Adaptive per-turn context token budget** (`ncp/adaptive_budget.py`,
  `ncp/mcp/server.py`, `ncp/config.py`): `ncp_get_context` can scale its
  effective token budget to turn difficulty instead of always spending
  `[budget].context_token_budget`. When `[budget].adaptive_budget_enabled`
  is true (**default `false`**) and the caller omits `max_tokens`, the
  budget is computed from query length, drift score, budget pressure, and
  slot cadence (all already observable before assembly runs), scaled
  `0.5x`-`1.5x` of the requested budget, further pulled down under CAP-E2 $
  budget pressure, and always clamped to
  `[adaptive_budget_floor_tokens, adaptive_budget_ceiling_tokens]`
  (**defaults `300`/`2000`**). The response gains a `budget_tokens`
  (`requested`/`adjusted`/`reason_factors`) block, present only when the
  feature is enabled. An explicit caller `max_tokens` is always honored
  as-is regardless of this setting. Disabled (default) reproduces legacy
  behavior byte-for-byte. See the formula in `ncp/adaptive_budget.py` and
  `docs/NCP_PROTOCOL_SPEC.md` §4d. (CAP-C6)
- **Model-tiering advisory signal** (`ncp/tiering.py`, `ncp/mcp/server.py`,
  `ncp/config.py`): `ncp_get_context` responses gain a top-level `tier_hint`
  (`"light"`/`"standard"`/`"deep"`), `complexity_signal` (0.0-1.0), and a
  `factors` block exposing every raw input (query length, retrieved chunk
  count/author diversity, drift score, budget pressure, cold-start flag) that
  fed the deterministic formula documented in `ncp/tiering.py` and
  `docs/NCP_PROTOCOL_SPEC.md` §4c. NCP does not route models itself — this
  only hands an orchestrator a defensible, auditable signal for downshifting
  cheap turns to a smaller model. Gated by `[tiering].tier_hints_enabled`
  (**default `true`**). (CAP-E3)
- **Per-pipeline cost governor** (`ncp/budget.py`, `ncp/mcp/server.py`,
  `ncp/config.py`): opt-in `[budget].pipeline_budget_usd` ceiling, classified
  against cumulative recorded spend from the existing CAP-E1 `cost_log` (never
  an estimate) via `budget_warn_fraction` (**default `0.8`**) and
  `budget_enforcement` (**default `"warn"`**: `"off"` | `"warn"` | `"block"`).
  `ncp_get_context` and `ncp_post_turn` surface a `budget` block
  (`spent_usd`/`budget_usd`/`fraction_used`/`status`) whenever a budget is
  configured; in `"block"` mode an already-exceeded pipeline gets a structured
  `{"budget_exceeded": true, ...}` refusal from `ncp_get_context` instead of an
  exception, before any assembly work runs. Unset `pipeline_budget_usd`
  (default) keeps the governor fully off. (CAP-E2)
- **Outcome-calibrated reputation** (`ncp/types.py`, `ncp/stores/base.py`,
  `ncp/stores/calibration.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`, `ncp/mcp/server.py`,
  `ncp/migrations/009_add_outcomes_table.sql`): new `ncp_record_outcome` MCP
  tool persists task success/failure evidence (`OutcomeRecord`, additive
  `outcomes` table, pgvector migration `009`) keyed by `turn_id` or explicit
  `chunk_ids`. `ncp calibrate --feedback` consumes unconsumed outcomes as the
  primary trust signal (with `[retrieval].usage_prior_weight` scaling the old
  retrieval-count prior) and marks them consumed, so re-running with no new
  outcomes is idempotent. Implemented across all three store backends. (CAP-T3)
- **Reputation-weighted retrieval and whisper gating** (`ncp/stores/retrieval.py`,
  `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`,
  `ncp/config.py`): `[retrieval].reputation_weight` (**default `0.0`**, off)
  blends each author's Beta-reputation confidence into chunk `base_trust` at
  query time — `(1-w)·base_trust + w·(alpha/(alpha+beta))`, unknown authors
  unchanged — and `[whispers].min_author_reputation` (**default `0.0`**, off)
  makes `drain_whispers` drop whispers whose author's reputation confidence is
  below the threshold. Defaults preserve exact prior behavior. (CAP-T4)
- **Semantic work memoization** (`ncp/stores/memo.py`, `ncp/stores/base.py`,
  `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`,
  `ncp/mcp/server.py`, `ncp/config.py`): opt-in `ncp_lookup_memo` /
  `ncp_record_memo` MCP tools keyed by a normalized task+context SHA-256
  signature (additive `memo_entries` table). Lookups are gated by
  `[memoization]` config (`enabled` **default `false`**, staleness
  `max_age_hours`, `min_outcome` floor, `allow_unverified`) and are
  advisory-only: the host decides whether a returned memo lets it skip its
  model call. (CAP-C3)
- **Sprint 4.1 cleanup** (`ncp/stores/pgvector_async.py`,
  `ncp/stores/retrieval.py`, `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/cli.py`, `ncp/mcp/server.py`, `ncp/migrations/010_add_memo_telemetry.sql`):
  port CAP-T4 reputation-weighted retrieval to `AsyncPgvectorStore.async_query`
  for sync/async ranking parity; consolidate the blending formula into a single
  shared `blend_trust` helper used by every backend; and surface memoization
  telemetry — memo hits, misses, and estimated tokens saved
  (`SUM(hit_count · output_tokens_est)`, an estimate) — in `ncp status` and
  `ncp_lookup_memo` responses via an additive `output_tokens_est` column and
  `memo_stats` counter table (pgvector migration `010`). Status output is
  unchanged unless memoization is enabled or has data. (S4.1)
- **Local semantic embeddings for the SQLite tier** (`ncp/adapters/embedding.py`,
  `ncp/stores/sqlite.py`, `ncp/stores/factory.py`, `ncp/config.py`): add an
  opt-in `local-embeddings` extra backed by fastembed, persist SQLite chunk
  embeddings in an additive BLOB column, and use brute-force cosine fusion for
  SQLite hybrid/vector retrieval when `[embedding].enabled = true`. Defaults
  stay off; local embeddings fail fast with an install hint when the optional
  extra is missing. (CAP-C4)
- **Redundancy-aware MMR context selection** (`ncp/assembler.py`,
  `ncp/stores/retrieval.py`, `ncp/stores/consolidation.py`, `ncp/config.py`):
  add opt-in Maximal Marginal Relevance selection before token-budget fitting,
  using BM25 similarity by default and embedding cosine when chunk embeddings
  are present. `[retrieval].diversity_lambda` defaults to `1.0` so existing
  relevance ordering is unchanged; `0.7` is documented as a starting point for
  reducing near-duplicate context. (CAP-C1)
- **Query-aware extractive distillation** (`ncp/distill.py`, `ncp/assembler.py`,
  `ncp/encoder.py`, `ncp/config.py`): add opt-in assembly-time distillation for
  oversized chunks that fail the context budget, selecting query-relevant
  sentences/lines without mutating stored content. Distilled chunks carry a
  `distilled:1` pidgin marker, and `[distillation].enabled` defaults to
  `false` so existing fit/drop behavior is unchanged. (CAP-C2)
- **Provider-real matched-budget efficacy benchmark** (`benchmarks/efficacy/`,
  `docs/NCP_BENCHMARK_EFFICACY_LIVE.md`): replace the old single-scenario
  window-control harness with a task-set benchmark that compares `ncp`,
  `sliding_window`, and `rolling_summary` at the same requested budget. The
  default `mock` provider is deterministic and keyless; `anthropic` is live and
  writes an explicit skip artifact when `ANTHROPIC_API_KEY` is unset. The
  harness replaces the old `--continuation-adapter`/`--attempts` flags with
  `--provider`/`--seeds`. (CAP-E4)
- **Real per-provider token and USD cost accounting** (`ncp/api.py`,
  `ncp/adapters/base.py`, `ncp/adapters/*.py`, `ncp/costs.py`, `ncp/types.py`,
  `ncp/stores/sqlite.py`): adapters now capture the provider response's real
  `input`/`output`/`cache_read` token usage (`BaseAdapter.last_usage`), which
  `_build_response` prices via the `[providers]` table instead of fabricating
  telemetry from whitespace word counts and a hardcoded `cost_usd=0.0`. The
  local/mock path stays a `chars/4` estimate flagged via a new additive
  `cost_source` field (`"measured"`/`"estimated"`; defaults to `"measured"`,
  persisted to `cost_log`). Turn ids gain a `uuid4` suffix
  (`turn_{ms}_{uuid}`) so two rapid turns no longer overwrite each other's
  `cost_log` row under `INSERT OR REPLACE`. (CAP-E1)
- **MIT `LICENSE` file** (`LICENSE`): add the MIT license text with the correct
  copyright holder to match the badge, `pyproject` `license` metadata, and README
  footer. (WI-012, F-C5)

### Fixed

- **Migration rollback survives self-dropping DOWN sections**
  (`ncp/stores/migrations.py`): `MigrationRunner.rollback` now deletes the
  `ncp_schema_versions` row *before* executing the DOWN SQL, so a DOWN that
  drops its own schema/version table (e.g. `DROP SCHEMA ... CASCADE`) no longer
  raises `UndefinedTable` on the follow-up DELETE. Both statements share one
  transaction, so success commits together and a failed DOWN rolls back and
  restores the version row.
- **No score double-counting in `effective_score`** (`ncp/types.py`): the
  pidgin/display score now equals the single-application retrieval relevance from
  `RetrievalPolicy.score` instead of re-multiplying recency, trust, and the
  generation penalty a second time, so the displayed score stays comparable to
  the ranking score. (WI-008, F-B6)
- **Idempotent calibration feedback** (`ncp/stores/calibration.py`,
  `ncp/stores/sqlite.py`, `ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`): `ncp calibrate --feedback` now computes trust
  boosts from the *delta* since the last pass via per-chunk
  retrieval/dissent watermarks, so re-running it with no new activity no longer
  walks `base_trust` monotonically toward 1.0/0.0. Reputation rollup consumes the
  same deltas. (WI-003, F-B1)
- **MCP path honors the config token budget** (`ncp/mcp/server.py`): both
  `Assembler` constructions now receive the loaded `config`, so
  `context_token_budget` applies over `/mcp` even when the client omits
  `max_tokens`. (WI-004, F-B2)
- **SQLite write hardening** (`ncp/stores/sqlite.py`): add `PRAGMA busy_timeout`
  and wrap the check-then-insert `write()` path in `BEGIN IMMEDIATE`; a same-`src`
  rewrite now preserves `created_at`/`retrieval_count`/`dissent_count` instead of
  clobbering them, so concurrent writers no longer raise `SQLITE_BUSY` and
  feedback history survives. (WI-009, F-C1/F-C2)
- **Unauthenticated loopback quickstart** (`ncp/cli.py`,
  `ncp/templates/config.toml.example`): `ncp init` no longer auto-mints an
  `auth_token` for loopback SQLite, so the documented "init → copy config →
  connect" flow no longer 401s against its own server. (WI-010, F-C3)

- **Bounded `ncp_fetch` reads** (`ncp/mcp/server.py`,
  `ncp/stores/redis_coordination.py`): clamp the per-fetch `k` to the schema max
  (4) so a `k=500` request serves at most 4 chunks; report the real Redis-mode
  `fetch_budget_remaining` instead of a hardcoded 3 (new
  `RedisCoordination.fetch_budget_remaining`); and bound the in-memory fetch
  session table with an LRU cap + TTL so rotating `session_id`s can't grow it
  without limit. The per-session cap redesign is deferred (needs verified
  identity, CAP-T1). (WI-005, F-B3)

- **Enforced chunk expiry at read and GC** (`ncp/stores/sqlite.py`,
  `ncp/stores/pgvector.py`, `ncp/stores/pgvector_async.py`): all retrieval read
  paths (`query`, FTS/lexical, vector, `get_chunks_by_ids`, working-zone loads)
  now exclude chunks whose `expiry` has passed (`expiry IS NULL OR expiry >
  now`), and soft/hard GC physically reclaim expired chunks — so an expired
  "proven" fact is no longer served forever. (WI-006, F-B4)

- **Stopped silent data loss** (`ncp/assembler.py`, `ncp/stores/sqlite.py`,
  `ncp/stores/pgvector.py`, `ncp/migrations/007_add_whisper_dissent_target.sql`):
  (a) `Assembler._write_with_retry` now returns whether the chunk was persisted,
  so a deduplication-suppressed write is reported instead of treated as success;
  (b) `dissent_target` is now a real column on the SQLite and pgvector `whispers`
  schema (new migration `007`) and round-trips through emit/read; (c) a
  `world_check` whisper missing `detected_drift` is skipped instead of silently
  zeroing the agent's drift. (WI-007, F-B5)

- **Dedup-suppressed writes surfaced end to end from `post_turn`**
  (`ncp/types.py`, `ncp/assembler.py`, `ncp/mcp/server.py`): `post_turn` and
  `post_turn_async` now collect the chunk_ids whose memory write returned
  `False` into a new `TurnRecord.suppressed_chunk_ids` field, `ncp_post_turn`
  accepts `memory_chunks` and reports `suppressed_chunk_ids` in its response —
  so a host learns which chunks the store's dedup check dropped. (WI-007a, F-B5)

### Security

- **Escaped pidgin wire delimiters** (`ncp/encoder.py`): chunk/whisper content is
  neutralized before assembly so stored text cannot forge `[NCP:...]` section
  headers or counterfeit `src:`/`trust:`/`from:` provenance in another agent's
  assembled context. (WI-014, F-S1)

### Changed

- **Honest benchmark claims** (`README.md`, `benchmarks/mace/README.md`): replace
  the stale headline MACE score with the reproduced composite (0.8915), lead the
  coding-pipeline table with the sliding-window comparison, and annotate each
  benchmark row with a one-line honest caveat instead of deleting it. (WI-001,
  F-A3)
- **Reconcile trust/identity/drift/cost language with reality** (`README.md`,
  `docs/NCP_PROTOCOL_SPEC.md`): document opt-in Ed25519 authorship signing
  (`[identity].require_signatures`, default false) and the `verified` wire marker,
  mark `base_trust`/`drift_score` as self-reported advisory inputs (computed drift
  is future work WI-016), state that reputation is computed/displayed but does not
  yet weight retrieval (CAP-T4/WI-015), and clarify cost telemetry is measured for
  provider adapters and estimated for local/mock; remaining gaps point at the
  north-star roadmap. (WI-002)

### Docs

- **Document the WI-003 counter-reset side effect** (`ncp/cli.py` `trust-drift`
  help, `README.md` operator commands): note that because `ncp calibrate
  --feedback` consumes and resets the per-chunk retrieval/dissent watermarks,
  `ncp trust-drift`'s "most retrieved" view reflects activity since the last
  calibration, not lifetime totals. (HK-002)

### CI

- **pgvector + redis integration job** (`.github/workflows/ci.yml`): add a
  `pgvector-redis` job that runs the durable/coordination tier against
  `pgvector/pgvector:pg16` and `redis:7-alpine` service containers (image tags
  matching `compose.yaml`) with `NCP_RUN_PGVECTOR_INTEGRATION=1`, so the
  previously `importorskip`-ed pgvector store, migration, retrieval-feedback, and
  async coordination tests execute on every PR instead of silently skipping.
  (WI-011, F-C4)

## [1.2.1] - 2026-06-30

### Added

- **Provider session-start setup** (`ncp init`, `ncp/templates/provider_hooks/`):
  interactive setup now detects installed Claude Code, Codex CLI, and OpenCode
  CLIs and asks whether to install the matching NCP hook/setup files. Claude
  gets `.claude` hook and skill assets, Codex gets `.codex/hooks.json` plus a
  session-start hook, and OpenCode gets a project plugin at
  `.opencode/plugins/ncp.js`. Non-interactive setup remains unchanged.
- **Codex and OpenCode examples** (`examples/07_codex_cli/`,
  `examples/09_opencode/`): add runnable session-start hook/plugin examples and
  tests that verify their setup contracts.

### Changed

- **README positioning** (`README.md`): sharpen the public framing around NCP
  as an agent-to-agent memory bus over MCP and document the new provider setup
  flow.

## [1.2.0] - 2026-06-24

### Added

- `POST /mcp` now content-negotiates responses via the `Accept` header: clients requesting `text/event-stream` get the JSON-RPC result as an SSE `message` event (with `ncp_chunk` events when `stream: true`), making `/mcp` a spec-compliant stateless Streamable HTTP MCP endpoint. JSON responses remain the default.
- Add n8n integration example (`examples/08_n8n/`) with an HTTP Request node turn-lifecycle workflow and MCP Client Tool node setup over the Streamable HTTP transport.
- **Ingestion-time content filtering** (`ncp/chunker.py`): `ncp_write_memory` now runs deterministic noise reduction (ANSI strip, consecutive-line dedup with counts, progress-bar/timing boilerplate removal, JSON null/empty pruning) before chunking, so stored chunks carry signal not framing. The response reports `filtered`, `reduction_ratio`, and a `raw_ref`.
- **Reversible `raw_ref` backreferences** (`ncp/types.py`): when filtering reduces content, the unfiltered original is stored as a low-trust chunk and linked from the filtered chunk's new `raw_ref` field, retrievable on demand via `ncp_fetch`. Surfaced in the pidgin wire format and fetch results.
- **Signal-filtering benchmark + doc** (`benchmarks/compression/run.py`, `docs/NCP_BENCHMARK_COMPRESSION.md`): deterministic benchmark measuring ingestion-time noise reduction on a fixed corpus of noisy agent payloads (`chars_div4`). Reports 33% aggregate token reduction (537 → 360), ranging from 68% on duplicate-heavy logs and 59% on null/empty-heavy JSON down to 5% on CLI output and 2% on already-dense stack traces; pass gate is aggregate reduction >= 0.20. Reproduce with `python3 benchmarks/compression/run.py`.
- **1-hop edge-expansion retrieval** (`ncp/assembler.py`, `retrieval.edge_expansion`, default on): after top-k retrieval, the assembler pulls in `caused_by` causal parents (decayed inherited relevance) and suppresses chunks whose superseding chunk is already present. Neighbors compete inside the existing `chunk_cap`/token budget — expansion never widens the assembled context. Adds `BaseStore.get_chunks_by_ids` (graceful empty-list default).
- **Trust propagation along `caused_by` edges** (`ncp/stores/calibration.py`): `calibrate(feedback_mode=True)` now propagates a fraction (`retrieval.trust_propagation_factor`, default 0.5) of a chunk's retrieval-feedback boost one hop to its causal parent, crediting a cause for effects that proved useful. Shared, backend-agnostic helper used by the SQLite, pgvector, and async pgvector stores; `user_verified` parents stay protected.
- **Dissent-driven trust penalties** (`ncp/stores/calibration.py`, `ncp/types.py`): feedback calibration now applies a *net* trust delta per chunk — the retrieval boost minus a dissent penalty (`retrieval.dissent_weight`, default 0.2, saturating at 3 dissents) — and propagates the net delta along `caused_by`, so a cause is debited when its effects are disputed and credited when they prove useful. A new `dissent_count` is incremented via `store.record_dissent(chunk_id)` (and `async_record_dissent`); `ncp_emit_whisper` gains an optional `ref`, and a `dissent` whisper carrying a chunk `ref` debits that chunk. New pgvector migration `005_add_dissent_tracking.sql`.
- **`ncp calibrate --feedback`** (`ncp/cli.py`): the self-improvement pass (retrieval boosts, dissent penalties, and `caused_by` propagation) is now runnable from the CLI, previously reachable only programmatically. New `--feedback-weight`, `--propagation-factor`, and `--dissent-weight` overrides (defaulting from `[retrieval]` config), `--dry-run` preview, and a report that surfaces `Feedback adjusted` counts.
- **`ncp trust-drift`** (`ncp/cli.py`, `ncp/stores/sqlite.py`): trust-drift observability command showing which chunks are gaining trust (most retrieved), which are losing trust (most dissented), trust distribution across bands, feedback activity summary, and recent drift timeline. Supports `--pipeline-id` scoping and `--json-output`. Backed by a new `trust_drift_data()` store method (with async counterpart).
- **`ncp_record_decision` MCP tool** (`ncp/mcp/server.py`): structured decision trace capture. Records what was decided, alternatives considered, rationale, evidence refs, outcome status, and searchable tags as `reasoning_trace` chunks with `caused_by` edges for graph traversal. Foundation for queryable precedents.
- **`ncp precedents` CLI command** (`ncp/cli.py`, `ncp/stores/sqlite.py`): query past decisions by relevance with `--tag` and `--outcome` filters. Answers "show me past decisions like this one and how they turned out." Backed by `query_precedents()` store method (with async counterpart).
- **Local identity and reputation rollups** (`ncp/identity.py`, `ncp/stores/calibration.py`, `ncp/cli.py`): create/list/revoke local Ed25519 identities, store public keys in SQLite/pgvector, keep private keys in a local keystore, and roll feedback trust deltas into per-agent Beta posterior reputation scores. `ncp reputation` shows the current local reputation table.

### Changed

- **README positioning** (`README.md`): refocus the public story on NCP as a Context Engineering Protocol, memory bus, and multi-agent context protocol for durable context, trust, learning, and token capital efficiency instead of leading with compression or token savings.
- **Documentation alignment** (`docs/NCP_SETUP.md`, `docs/NCP_PROTOCOL_SPEC.md`, `docs/NCP_ACTIVE_HANDOFF_PACKET.md`): prefer installed `ncp infra up/down` setup commands, describe turn records as bounded summaries instead of compressed summaries, and mark the old V1 handoff packet as archival.

## [1.1.0] - 2026-06-11

Correctness, MCP-parity, and credibility overhaul from the protocol review
(`docs/NCP_OPTIMIZATION_PLAN.md`). Minor version bump for the behavior changes
below.

### Changed (behavior)

- **Python floor raised to 3.11** (`pyproject.toml`): the package already used
  `typing.Self` and could not import on 3.10. CI now verifies importability at
  the minimum supported version.
- **Token counting is deterministic by default** (`ncp/tokens.py`): chars/4
  everywhere; set `NCP_TOKEN_UNIT=tiktoken` to opt in to cl100k_base counting.
  Benchmark verdicts no longer depend on whether tiktoken's encoding could be
  downloaded.
- **Whisper TTL default raised 60s → 1800s** (`ncp/types.py`); `ttl_seconds`
  exposed on `ncp_emit_whisper` and configurable via `[whispers]`.
- **Whisper delivery is at-least-once** (`ncp/assembler.py`): assembly peeks
  instead of draining; whispers are acknowledged in `post_turn` via
  `ack_whisper_ids`. Unacked whispers redeliver. `acknowledge_whispers` gains
  an `agent_id` keyword.
- **Broadcast whispers reach every pipeline agent** (`ncp/stores/sqlite.py`,
  `redis_coordination.py`): per-recipient delivery tracking replaces
  delete-on-first-drain.
- **Recent refs no longer crowd out retrieval** (`ncp/assembler.py`): recent
  turn refs are scored through the retrieval policy and capped at
  `recent_slot_budget` (default 2) so retrieved chunks keep their slots.
- **Pidgin wire format** (`ncp/encoder.py`, spec §1): `[NCP:BUDGET]` moved to
  the end for prompt-cache-friendly ordering; empty conscious fields omitted;
  whisper ages bucketed; JSON whisper payloads rendered as `key:value` lines.

### Added

- **Token budgets enforced at assembly** (`ncp/assembler.py`): `max_tokens`
  on `assemble()`/`ncp_get_context`; `context_token_budget` config (840).
- **`ncp_post_turn` MCP tool + server-side conscious state**
  (`ncp/mcp/server.py`): recent-ref continuity, drift tracking, cost logging,
  and budget pressure now work through MCP alone; `ncp_get_context` returns
  `pending_whisper_ids` and eviction/fetch telemetry.
- **Trust through MCP**: `base_trust` param on `ncp_write_memory` with
  src-derived defaults; `written_at_drift` stamped from the latest conscious
  snapshot.
- **HTTP server hardening** (`ncp/mcp/server.py`, `ncp/cli.py`): bearer-token
  auth (`--auth-token` / `NCP_AUTH_TOKEN` / `[server].auth_token`, generated
  by `ncp init`), CORS allowlist, 10 MB body cap, non-loopback warning.
- **SQLite FTS5 retrieval** (`ncp/stores/sqlite.py`): persistent BM25 index
  replaces per-query corpus rebuild.
- **Store retention** (`[retention] max_working_chunks_per_pipeline`):
  optional write-time eviction of lowest trust/recency-scored working-zone
  chunks; disabled by default.
- **Task-success benchmark** (`benchmarks/task_success/`): 12 tasks scored at
  a matched token budget; keyless mock mode measures context adequacy
  (NCP 1.00 vs sliding window 0.00 at budget 400); live-provider mode for
  real task success. CI gates on the coding-pipeline and needle benchmarks.
- **`ncp demo`**: deterministic 3-agent pipeline showing per-turn savings.
- **LangGraph example** (`examples/03_langgraph/`), **HTTP API contract doc**
  (`docs/NCP_HTTP_API.md`), **prompt-injection threat model** (spec §5.1 and
  generated turn contracts), `AGENTS.md` conventions.

### Fixed

- README/benchmark numbers regenerated from the current code and made
  internally consistent; the coding benchmark's pass gate is green again
  (13.13x vs raw replay at the final turn, `chars_div4`).
- Fetch-session state race in the threaded HTTP server; hardcoded MCP
  serverInfo version; hardcoded OpenCode reviewer model; early HTTP error
  responses no longer lose the response to a TCP reset on unread bodies;
  Redis whisper reads pipelined and stats scan bounded.

## [1.0.4] - 2026-06-06

Docs-sync release so the public install story matches the shipped CLI.

### Added / Changed

- **Public pgvector setup path** (`README.md`): replace the repo-only
  `./scripts/infra_up.sh` example with the installed `ncp infra up` command
  for managed local Postgres + Redis, and keep a separate bring-your-own
  example for external infrastructure.
- **Release surface coherence** (`CHANGELOG.md`,
  `docs/NCP_V1_RELEASE_CHECKLIST.md`): add missing `1.0.2` and `1.0.3`
  changelog entries and align the checklist with the current stable release
  line.
- **Version metadata alignment** (`pyproject.toml`, `ncp/version.py`,
  `ncp/mcp/server.py`): bump package and MCP server version strings to `1.0.4`.

## [1.0.3] - 2026-06-05

Patch release focused on pgvector shutdown reliability.

### Fixed

- **Python interpreter shutdown cleanup** (`ncp/stores/pgvector.py`): register
  `pool.close()` with `atexit` so pgvector-backed runs do not raise
  `PythonFinalizationError` during interpreter teardown.
- **Version metadata alignment** (`pyproject.toml`, `ncp/version.py`,
  `ncp/mcp/server.py`): bump package and MCP server version strings to `1.0.3`.

## [1.0.2] - 2026-06-04

Public-install ergonomics and credibility follow-up release.

### Added / Changed

- **Interactive setup wizard** (`ncp/cli.py`): `ncp init` now walks users
  through store backend, infra mode, container engine, ports, and credentials,
  can generate `.ncp/compose.yaml`, optionally start containers, and apply
  migrations for a working pgvector + Redis setup from the CLI.
- **Installed infra lifecycle commands** (`ncp/cli.py`): added `ncp infra up`
  and `ncp infra down` so packaged installs can manage the generated local
  Postgres + Redis stack without depending on repo-only helper scripts.
- **Safer non-interactive pgvector setup** (`ncp/cli.py`): non-TTY
  `ncp init --store pgvector` now defaults to bring-your-own infra instead of
  auto-starting managed containers, and BYO non-interactive setup no longer
  auto-runs migrations.
- **Cursor provider support** (`ncp/adapters/cursor.py`, `ncp/dogfood.py`):
  added Cursor CLI and Cloud Agent adapters to the dogfood/provider surface.
- **Provider permission and review-tooling cleanup** (`ncp/agent_handoff.py`,
  `ncp/dogfood.py`, `scripts/claude_review_stream.py`): replaced broad
  permission bypasses with narrower allowed-tool grants and made tool sets more
  configurable for partner and review flows.
- **Credibility and retrieval follow-ups** (`ncp/benchmarks.py`,
  `ncp/config.py`, `ncp/assembler.py`, `ncp/chunker.py`, `ncp/stores/`):
  improved token counting, retrieval fallback behavior, adaptive budgeting,
  chunking stability, whisper delivery visibility, and generation-penalty
  configurability.

## [1.0.1] - 2026-06-02

Credibility-hardening patch release. No product-surface breaking changes.

### Added / Changed

- **Drift sensor metric** (`ncp/coherence.py`, `ncp/assembler.py`, `ncp/types.py`,
  `ncp/stores/`): upgraded `drift_score` from a threshold alert into a full sensor
  metric. Every turn emits a `sensor`-type whisper (`drift_score_sample`) with the
  raw drift reading; a feedback loop in `_prepare_assembly` drains `world_check`
  whispers and back-propagates `detected_drift` to the next turn's
  `ConsciousBlock.drift_score`; retrieval scores are discounted by
  `written_at_drift` when drift > 0.3; `SubconsciousChunk` has a new
  `written_at_drift` field persisted in both SQLite and pgvector schemas; all
  stores expose a `drift_history` table and `log_drift_history()` method for
  time-series tracking.

- **Realistic pipeline baselines** (`ncp/bench/baselines.py`,
  `ncp/benchmarks.py`): coding and research pipeline benchmarks now report
  three deterministic baseline families instead of only raw replay:
  `raw_replay`, `sliding_window`, and `rolling_summary`.
- **Explicit token unit reporting** (`ncp/benchmarks.py`, `ncp/__init__.py`):
  benchmark artifacts now record whether token counts came from `tiktoken` or
  the fallback `word_split` heuristic in the current environment.
- **Needle recall benchmark** (`benchmarks/needle/run.py`): added a
  retrieval-pressure eval that compares NCP recall against an equal-budget
  sliding window and reports first-eviction timing per planted fact.
- **Assembly-overhead economics** (`ncp/costs.py`, `ncp/benchmarks.py`):
  benchmark artifacts now report a first-pass assembly-overhead estimate and a
  net token-equivalent savings figure instead of treating prompt savings as
  free.
- **Assembler silent-drop visibility** (`ncp/assembler.py`): assembly results
  now expose evicted high-relevance chunks and evicted whispers so drop
  behavior can be inspected explicitly in credibility-focused tests.
- **Docs honesty pass** (`README.md`,
  `docs/NCP_BENCHMARK_CODING_PIPELINE.md`,
  `docs/NCP_BENCHMARK_RESEARCH_PIPELINE.md`,
  `docs/NCP_BENCHMARK_NEEDLE_RECALL.md`,
  `docs/NCP_BENCHMARK_MATCHED_BUDGET_EFFICACY.md`): benchmark docs now separate runtime
  truth from unresolved efficacy questions and document the current benchmark
  gaps more explicitly.
- **WO-3 groundwork** (`docs/NCP_BENCHMARK_MATCHED_BUDGET_EFFICACY.md`,
  `benchmarks/efficacy/TEMPLATE.json`): added the first explicit matched-budget
  real-agent efficacy contract and artifact template without claiming results
  that have not been run yet.
- **Live provider-backed benchmark harnesses** (`benchmarks/efficacy/run.py`,
  `benchmarks/crosshost/run.py`, `benchmarks/retrieval/run.py`): added real
  benchmark execution paths for sliding-window control efficacy, cross-host shared
  context, and labeled retrieval quality, plus focused regression coverage in
  `tests/test_efficacy.py`, `tests/test_crosshost.py`, `tests/test_baselines.py`,
  and `tests/test_retrieval_policy.py`.
- **Scoring fix for rejected-path mentions** (`benchmarks/efficacy/run.py`):
  the live efficacy scorer now distinguishes "mentions a rejected path to avoid
  it" from "proposes a rejected path", preventing false negatives when a model
  correctly says it will not use a dead-end path.
- **Current live evidence** (`README.md`,
  `docs/NCP_BENCHMARK_MATCHED_BUDGET_EFFICACY.md`,
  `docs/NCP_PROVIDER_PARITY_BASELINE.md`):
  - sliding-window control efficacy with `claude-cli`: `NCP 0.8` vs `window 0.0`
  - cross-host shared context with `claude-cli -> opencode-cli`: `NCP 0.8` vs
    `window 0.0`

## [1.0.0] - 2026-06-01

First stable public release of Neural Context Protocol.

This release rolls the `0.2.0` through `0.16.x` development lines into a
coherent V1 product surface:

- local-first SQLite runtime
- scalable pgvector + Redis runtime
- HTTP/SSE MCP runtime
- bounded retrieval, `ncp_fetch`, and whispers
- operator tooling: `status`, `cost`, `explain`, `viz`, `batch`,
  `consolidate`, `calibrate`
- live Podman-backed pgvector + Redis validation
- end-to-end provider handoff proof across Claude and OpenCode

Verification at release cut:

- `575 passed, 8 skipped`
- `python -m build` passes
- live Podman pgvector + Redis integration: `6 passed`

### Added / Changed

- **Handoff timeout reliability** (`ncp/agent_handoff.py`, `ncp/cli.py`):
  provider subprocess timeouts in `ncp handoff claude` / `ncp handoff opencode`
  now surface as clean NCP-owned errors with runner name, timeout budget, and
  prompt size instead of raw Python tracebacks. OpenCode handoff default timeout
  is now `45s`.
- **Regression coverage**: added timeout-path tests in
  `tests/test_agent_handoff.py` and CLI error-surface coverage in
  `tests/test_cli.py`.
- **Guided init setup** (`ncp/cli.py`): `ncp init` now supports explicit
  `--store sqlite|pgvector` selection, defaults safely to `sqlite` in
  non-interactive runs, and prompts in interactive terminals so first-run setup
  can choose between the local-first SQLite path and the scalable pgvector +
  Redis path.
- **Regression coverage**: added CLI init coverage for default SQLite config
  generation and explicit pgvector initialization.

- **Shared vector-aware retrieval scoring** (`ncp/stores/retrieval.py`):
  `RetrievalPolicy.score_with_vector()` now blends lexical relevance with an
  optional vector-similarity signal while preserving the existing trust,
  recency, and generation weighting. When no vector signal is present, the
  policy falls back to the existing lexical-only score.
- **Sync pgvector hybrid tie-break parity** (`ncp/stores/pgvector.py`):
  `PgvectorStore.query(..., retrieval_mode="hybrid")` now auto-embeds query
  text when an embedding adapter is configured, validates 1536-dimension query
  vectors, computes cosine-normalized similarity from stored embeddings, and
  uses that signal to break lexical ties without changing blank-query fallback
  behavior.
- **Async pgvector hybrid tie-break parity** (`ncp/stores/pgvector_async.py`):
  `AsyncPgvectorStore.async_query(..., retrieval_mode="hybrid")` now mirrors
  the sync behavior, including adapter-driven query embedding, 1536-dimension
  validation, cosine-normalized vector scoring, and shared hybrid ranking.
- **Regression coverage**: added focused sync and async tie-break tests so
  identical lexical candidates are ordered by vector similarity in both
  backends:
  - `tests/test_future_stores.py::test_pgvector_hybrid_query_uses_vector_signal_to_break_lexical_tie`
  - `tests/test_async_vector_mode.py::test_async_hybrid_uses_vector_signal_to_break_lexical_tie`
- **Shared retrieval contract helpers** (`ncp/stores/retrieval.py`): added
  `normalize_query_terms()`, `lexical_signal_for_candidate()`,
  `normalize_result_limit()`, and `apply_diversity_limit()` so blank-query
  fallback, zero-overlap lexical gating, result-cap normalization, and
  author-diversity trimming are defined in one place.
- **Store alignment** (`ncp/stores/sqlite.py`, `pgvector.py`,
  `pgvector_async.py`): SQLite, sync pgvector, async pgvector, and vector-mode
  result trimming now all use the shared retrieval helpers instead of carrying
  separate copies of the same contract.
- **Regression coverage**: added retrieval-policy unit coverage for the new
  shared contract helpers in `tests/test_retrieval_policy.py`.
- **Shared lexical candidate generation** (`ncp/stores/retrieval.py`): added
  `build_lexical_candidates()` plus `normalize_bm25_scores()` so BM25
  normalization, blank-query fallback, and zero-overlap candidate eligibility
  are built once and reused by all hybrid lexical backends.
- **Hybrid lexical path alignment** (`ncp/stores/sqlite.py`, `pgvector.py`,
  `pgvector_async.py`): SQLite, sync pgvector, and async pgvector now consume
  the shared lexical candidate helper instead of each rebuilding BM25 scoring
  and eligibility independently.
- **Regression coverage**: added lexical-helper unit coverage in
  `tests/test_retrieval_policy.py`.
- **Shared non-lexical retrieval helpers** (`ncp/stores/retrieval.py`): added
  `score_trust_recency_candidate()` and `score_vector_distance()` so the
  trust/recency-only and vector-distance scoring math are defined in one place.
- **Non-lexical path alignment** (`ncp/stores/pgvector.py`,
  `ncp/stores/pgvector_async.py`): sync and async pgvector retrieval now both
  consume the shared trust/recency and vector-distance helpers instead of
  carrying duplicate scoring math.
- **Regression coverage**: added non-lexical helper unit coverage in
  `tests/test_retrieval_policy.py`.
- **Assembler retrieval-cap boundary cleanup** (`ncp/assembler.py`): chunk and
  whisper caps are now derived once via a shared `_assembly_caps()` helper, so
  pressure-based retrieval limits are forwarded consistently to both
  `store.query()` and `drain_whispers()` instead of being decided once at query
  time and again during post-query trimming. When coherence alerts fully occupy
  the whisper budget, queued whispers now remain pending instead of being
  destructively drained and silently dropped.
- **Regression coverage**: added assembler whisper-cap forwarding coverage in
  `tests/test_assembler_k_forwarding.py`.
- **Public docs cleanup for V1 RC** (`README.md`, `docs/NCP_SETUP.md`,
  `docs/NCP_MCP_DOGFOOD_LOOP.md`, `docs/NCP_ACTIVE_HANDOFF_PACKET.md`):
  setup now documents SQLite vs pgvector + Redis as the two supported runtime
  modes; the README has been rewritten as an NCP-first landing page with
  architecture diagrams; stale orchestration-centric framing has been reduced to
  optional integration-example language; and the active handoff packet has been
  renamed to reflect its real scope.
- **Verification**: suite now passes at `575 passed, 8 skipped`.

## [0.15.x] - 2026-05-31

MACE benchmark plus async pgvector observability parity. No breaking changes.

### Added / Changed

- **MACE benchmark suite** (`benchmarks/mace/`): new reproducible benchmark for
  multi-agent context coordination efficiency with four dimensions:
  token efficiency, handoff quality, dead-end prevention, and goal coherence.
- **D1 integration**: wired to the existing coding pipeline benchmark so token
  efficiency reuses the established data source instead of duplicating a second
  token-growth harness.
- **Deterministic D2-D4 harness** (`benchmarks/mace/harness/`): runs against
  the real NCP SQLite store + assembler path, avoiding provider credentials
  while still exercising chunk retrieval, whisper delivery, conscious-state
  propagation, and dead-end memory.
- **Result artifacts**: `run.py` now writes `benchmarks/mace/results/ncp.json`,
  `baseline.json`, and `traces/ncp_trace.json`, plus a community submission
  template.
- **Docs**: README benchmark section now points to MACE as the end-to-end
  benchmark entry point.
- **Canonical benchmark run**: `python benchmarks/mace/run.py --turns 40`
  currently yields composite `0.8915` with D1 `0.6384`, D2 `1.0000`,
  D3 `1.0000`, D4 `1.0000`.
- **`AsyncPgvectorStore` observability parity** (`ncp/stores/pgvector_async.py`):
  added native async `async_status_detail()`, `async_cost_summary()`, and
  `async_viz_data()` so the async pgvector path now has the same status/cost/viz
  surface as the sync pgvector store without falling back to
  `anyio.to_thread.run_sync`.
- **`AsyncRedisCoordination.async_whisper_stats()`** (`ncp/stores/redis_coordination.py`):
  added native async whisper queue stats with `count`, `last_activity_at`, and
  `by_type`; sync `whisper_stats()` now exposes the same `by_type` rollup.
- **`BaseStore` async reporting wrappers** (`ncp/stores/base.py`): added
  `async_status_detail()`, `async_cost_summary()`, and `async_viz_data()` for
  backend parity.
- **Verification**: suite now passes at `546 passed, 8 skipped`.

## [0.14.x] - 2026-05-30

Two slices completing the 0.14.x line. No breaking changes.

### Added / Changed

- **`AsyncPgvectorStore.async_consolidate()`** (`ncp/stores/pgvector_async.py`): full async
  parity with sync `PgvectorStore.consolidate()`. Loads live chunks with async SELECT, filters
  by `trust_floor`, clusters with `cluster_by_tags()`, finds merge candidates via
  `find_merge_candidates()` (BM25 / SequenceMatcher), then for each merge group:
  async DELETE loser, INSERT tombstone (forward_ref, expires_at=+86400s), UPDATE keeper
  (generation+1, supersedes). Emits `consolidation_ready` whisper via
  `_async_emit_consolidation_whisper()` when `merged > 0` and not `dry_run`. Returns
  `ConsolidationReport`. 8 new tests.
- **`AsyncPgvectorStore.async_calibrate()`** (`ncp/stores/pgvector_async.py`): full async
  parity with sync `PgvectorStore.calibrate()`. Two modes — manual (chunk_id + trust →
  direct UPDATE) and batch (decay: `new_trust = base_trust * decay_factor` for old/high-trust
  gen-0 chunks; feedback: `new_trust = base_trust + feedback_weight * min(1.0, rc/10)` for
  chunks with `retrieval_count > 0`). `user_verified` chunks are always protected. Returns
  `CalibrationReport`. 8 new tests.
- Suite: `540 passed, 8 skipped`

## [0.11.x] - 2026-05-30

Two slices completing the 0.11.x line. No breaking changes.

### Added / Changed

- **`diversity_limit` wire-through** (`ncp/assembler.py`, `ncp/api.py`, `ncp/mcp/server.py`,
  `.ncp/run.py`): `diversity_limit: int | None = None` threaded from
  `Assembler._retrieve_chunks` → `_prepare_assembly` → `assemble`/`assemble_incremental` →
  `api.get_context/run/stream` → MCP `_handle_get_context`/`_handle_fetch` → `store.query`.
  `ncp_get_context` and `ncp_fetch` inputSchema updated. `.ncp/run.py get_context` and `fetch`
  both extract and forward. `None` means "store uses own default (2)". 14 new tests.
- **`_is_duplicate` self-match fix** (`ncp/stores/sqlite.py`, `pgvector.py`,
  `pgvector_async.py`): added `AND chunk_id != ?/%s` to WHERE clause in all three stores.
  Idempotent upsert of an existing chunk now proceeds correctly instead of being silently
  rejected as a self-duplicate. 5 new tests + fake-cursor update in `test_future_stores.py`.
- Suite: `498 passed, 8 skipped`

## [0.10.x] - 2026-05-30

Two slices completing the 0.10.x line. No breaking changes.

### Added / Changed

- **Configurable `diversity_limit`** (`ncp/stores/base.py`, `sqlite.py`, `pgvector.py`,
  `pgvector_async.py`): `BaseStore.query()` and all implementations now accept
  `diversity_limit: int = 2`. Replaces the hardcoded per-author cap. Default preserves
  existing behavior. Guard `max(1, diversity_limit)` prevents zero/negative misuse.
  New: 15 tests in `tests/test_diversity_limit.py` covering SQLite, PgvectorStore
  (hybrid + trust_recency + vector), and AsyncPgvectorStore behavioral + signature.
- **Vector-mode diversity loop** (`ncp/stores/pgvector.py`): `_query_vector` now applies
  the same author-diversity pass as hybrid/trust_recency. SQL LIMIT changed from
  `max(1, k)` to `max(1, k*4)` unconditionally to give the diversity loop enough
  candidates. Results respect `diversity_limit` per author before the final `[:k]` cap.
- Suite: `479 passed, 8 skipped`

## [0.9.x] - 2026-05-30

Two slices completing the 0.9.x line. No breaking changes.

### Added / Changed

- **`AsyncPgvectorStore` dedup/GC parity** (`ncp/stores/pgvector_async.py`):
  `async_write` now executes all 8 steps of sync `write()`: validate → `_async_soft_gc` →
  `_async_assert_src_immutable` → `_async_is_duplicate` → INSERT/upsert → `_async_hard_gc`.
  Returns `False` (no-op) when content similarity > 0.92 in the same zone/layer/pipeline.
  ON CONFLICT SET now updates all 26 columns (was 4). `max_working_chunks=500`,
  `gc_threshold=400` added to `__init__`. `_async_hard_gc` uses `executemany` matching sync
  batch-delete behavior. New: `tests/test_async_pgvector_dedup_gc.py` (8 tests).
- **Native async Redis whispers** (`ncp/stores/redis_coordination.py`,
  `ncp/stores/pgvector_async.py`): `AsyncRedisCoordination` class added using
  `redis.asyncio` — eliminates `anyio.to_thread.run_sync` shim entirely from
  `AsyncPgvectorStore`. `async_emit_whisper` and `async_drain_whispers` now delegate to
  `_acoordination.emit_whisper/drain_whispers` directly. `AsyncPgvectorStore` accepts
  `redis_url=` and `coordination=` kwargs; raises `NCPStoreUnavailableError` when whispers
  are called without Redis configured. New: `tests/test_async_redis_coordination.py`
  (10 tests).
- Suite: `464 passed, 8 skipped`

## [0.8.x] - 2026-05-30

Two slices completing the 0.8.x line. No breaking changes.

### Added / Changed

- **Caller-controlled `k` through assembler** (`assembler.py`, `api.py`, `mcp/server.py`):
  `assemble(k=N)`, `assemble_incremental(k=N)`, `api.get_context(k=N)`, `api.run(k=N)`,
  `api.stream(k=N)` now forward k to the store. Default (`k=None`) preserves existing
  pressure-based logic (k=2 critical, k=4 otherwise). Negative k clamped to 1.
  `ncp_get_context` MCP tool schema adds optional `k` integer property.
  `.ncp/run.py fetch` k cap also removed (max(1,k) instead of min(k,4)).
- **`AsyncPgvectorStore`** (`ncp/stores/pgvector_async.py`): new `BaseStore` subclass
  using `psycopg_pool.AsyncConnectionPool`. Eliminates `anyio.to_thread.run_sync` on
  the hot async path (`async_write`, `async_query`, `async_log_turn_record`,
  `async_log_conscious`, `async_log_cost`, `async_resolve_recent_ref`). Pool opens
  lazily on first `_aconnect()` call. Sync abstract methods raise `NotImplementedError`.
  Whisper methods (`async_emit_whisper`, `async_drain_whispers`) retain thread shim
  since they delegate to Redis coordination.

### Verified

- Full test suite: 446 passed, 8 skipped, ruff clean
- New `tests/test_assembler_k_forwarding.py` (6 tests)
- New `tests/test_async_pgvector_store.py` (9 tests)

## [0.7.x] - 2026-05-30

Two post-0.7.0 slices completing the 0.7.x line. No breaking changes.

### Added / Changed

- **Caller-controlled `k`** (`PgvectorStore`, `SQLiteStore`, MCP server): removed the
  hardcoded `min(k, 4)` cap from all retrieval paths. `store.query(k=N)` now returns up to
  N results for any N ≥ 1. Diversity-per-author cap (`diversity_limit=2`) and the
  reranker recall buffer (`k × 4`) are preserved. `mcp/server.py` updated to pass the
  caller's `k` through instead of capping at 4.
- **psycopg3 driver upgrade** (`PgvectorStore`): replaced EOL `psycopg2-binary` with
  `psycopg[binary]` and `psycopg-pool`. Pool construction switches from
  `ThreadedConnectionPool(min, max, dsn)` to `ConnectionPool(conninfo=dsn, min_size=min,
  max_size=max, open=True)`. `close()` calls `pool.close()` (psycopg3 API) instead of
  `closeall()`. Synchronous behaviour and the `anyio.to_thread.run_sync` async shim are
  unchanged.

### Dependency changes

- `[pgvector]` extra: `psycopg2-binary` removed; `psycopg[binary]` + `psycopg-pool` added.

### Verified

- Full test suite: 431 passed, 8 skipped, ruff clean
- All existing pool tests updated to patch `psycopg_pool.ConnectionPool`
- New `tests/test_query_k_semantics.py` (6 tests) and `tests/test_psycopg3_upgrade.py` (4 tests)

## [0.6.x] - 2026-05-28

Three post-0.6.0 slices completing the 0.6.x line. No breaking changes.

### Added

- **IVF-FLAT index** (`migration 004`): `CREATE INDEX ... USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100)` on `{prefix}chunks`. Matches the `<=>` cosine operator used by `retrieval_mode="vector"`. Reversible via DOWN section.
- **`ivfflat_probes` on `PgvectorStore`**: new constructor param `ivfflat_probes: int = 10`; `_query_vector` prepends `SET LOCAL ivfflat.probes = %s` before every ANN SELECT, scoped to the transaction so it cannot leak across pool connections.
- **`log_cost` CLI command** in `.ncp/run.py`: exposes `log_cost_raw` to external callers (scripts, host runtimes) via `python3 .ncp/run.py log_cost '{"agent_id":...,"model":...,"input_tokens":...,"output_tokens":...}'`. Turn ID auto-generated if omitted. Output visible in `ncp cost`.
- **Embedding provider integration** (`ncp/adapters/embedding.py`): `BaseEmbeddingAdapter` (contract + `_validate_dims`), `OpenAIEmbeddingAdapter` (`text-embedding-3-small`, 1536 dims), `LocalEmbeddingAdapter` (`sentence-transformers`, model-configurable). Both do lazy imports — zero dependency footprint unless enabled.
- **Auto-embed on write** (`PgvectorStore`): if `embedding_adapter` is set and `chunk.embedding is None`, calls `adapter.embed(chunk.content)` and attaches the vector before the DB upsert.
- **Auto-embed on query** (`PgvectorStore._query_vector`): if `embedding_adapter` is set and no `embedding` is passed, auto-embeds the query text instead of raising `ValueError`.
- **Embedding config section**: `[embedding]` in `DEFAULT_CONFIG` with `enabled = false`, `provider = "local"`, `model = "sentence-transformers/all-MiniLM-L6-v2"`. Three `NCPConfig` properties (`embedding_enabled`, `embedding_provider`, `embedding_model`) and three env overrides (`NCP_EMBEDDING_ENABLED`, `NCP_EMBEDDING_PROVIDER`, `NCP_EMBEDDING_MODEL`).
- **Factory wiring**: `ncp/stores/factory.py` builds and injects the embedding adapter from config into `PgvectorStore` when `embedding.enabled = true`.

### Verified

- Full test suite: 421 passed, 8 skipped, ruff clean
- SQLite store: unchanged, still raises `ValueError` for `retrieval_mode="vector"`
- Existing callers passing `embedding=` explicitly: unaffected (adapter skipped when embedding already present)

## [0.6.0] - 2026-05-27

Streaming assembly milestone. `ncp_get_context` now supports opt-in NDJSON
streaming for progressive context delivery and elimination of timeout risk on
large assemblies.

### Added

- **Streaming `ncp_get_context`**: passing `"stream": true` in tool arguments
  switches the response to progressive section delivery. HTTP transport returns
  `Content-Type: application/x-ndjson` with one JSON line per section
  (`{"type":"ncp_chunk","section":"...","index":N,"text":"..."}`) followed by the
  full JSON-RPC response as the final line. Stdio transport emits one
  Content-Length-framed `ncp/stream_chunk` JSON-RPC notification per section
  before the final response frame. Clients that do not handle notifications
  receive the final response unchanged.
- `Assembler.apply_post_middleware(text: str) -> str`: public method wrapping
  `MiddlewarePipeline.post_assemble`; used by the streaming path to apply
  middleware to the joined section text without calling `assemble()` twice.
- `StreamResponse` dataclass in `ncp/mcp/server.py`: sentinel return type from
  `_handle_get_context` that carries `sections`, `handler_result`, and
  `request_id`; detected by both transport layers to switch to streaming mode.

### Verified

- Full test suite: 393 passed, 8 skipped, ruff clean
- Non-streaming callers: zero behavior change (`stream` defaults to `false`)
- Sections emitted in order: `budget_header`, `conscious`, `subconscious` (one
  per fitting chunk), `whispers` (if any)

## [0.5.0] - 2026-05-26

Production readiness and embedding milestone. Three slices across pgvector and
both stores; no breaking changes to existing callers.

### Added

- **pgvector connection pooling** (`PgvectorStore`): `ThreadedConnectionPool` is
  created by default when no `connect_factory` is injected; `_connect()` checks
  out and returns connections via `getconn()`/`putconn()` instead of
  opening/closing a TCP connection per call; `min_pool_connections=2` and
  `max_pool_connections=10` are configurable constructor params; `close()` method
  drains the pool; passing an explicit `connect_factory` disables pooling (unit
  test path unchanged)
- **Embedding storage + ANN retrieval** (`SubconsciousChunk`, `PgvectorStore`,
  migration 003): `SubconsciousChunk` gains optional `embedding: list[float] |
  None = None` field validated to 1536 dimensions; `PgvectorStore.write()` stores
  the embedding when provided; migration 003 adds nullable `vector(1536)` column;
  `retrieval_mode="vector"` on `PgvectorStore.query()` issues `ORDER BY embedding
  <=> %s::vector LIMIT k` and converts cosine distance to score via
  `1/(1+distance)`; SQLite raises `ValueError` for `"vector"` mode with a clear
  message pointing to pgvector
- `BaseStore.query()`, `SQLiteStore.query()`, and `PgvectorStore.query()` gain
  `embedding: list[float] | None = None` parameter (default `None`; backward
  compatible); `"vector"` added to `_VALID_RETRIEVAL_MODES` in both stores

### Changed

- `SupportsAssemblyStore` Protocol removed from `ncp/assembler.py`;
  `Assembler.__init__` now types `store: BaseStore` directly; existing
  structural-duck-type test stubs in `test_assembler_phase3.py` are annotated
  with `# type: ignore[arg-type]` to document the intentional deviation

### Verified

- Full test suite: 388 passed, 8 skipped
- Ruff: zero lint errors
- All three slices implemented with dedicated test files:
  `tests/test_pgvector_pool.py` (7 tests), `tests/test_embedding_ann.py`
  (11 tests)

## [0.4.0] - 2026-05-26

Release hardening and retrieval quality milestone. All four slices landed on
both SQLite and pgvector; no breaking changes to existing callers.

### Added

- **pgvector schema migrations** (`ncp/stores/migrations.py`, `ncp/migrations/`):
  `MigrationRunner` with advisory lock, SHA-256 checksums, UP/DOWN sections,
  idempotent apply, version-ordered rollback, and `ncp migrate` CLI commands
  (`check`, `apply [--dry-run]`, `rollback <version> [--dry-run]`)
- **Migration 001**: baseline pgvector schema (chunks, whispers, turns, costs,
  schema_versions tracking table)
- **Migration 002**: `retrieval_count` and `last_retrieved_at` columns added to
  the chunks table
- **Retrieval feedback calibration** (`calibrate(feedback_mode=True)`): every
  `query()` call increments `retrieval_count` and stamps `last_retrieved_at`; a
  new `feedback_mode` pass in `calibrate()` boosts `base_trust` proportional to
  retrieval count (saturates at 10 retrievals, default +15% max, `dry_run`
  supported); `CalibrationReport` extended with `feedback_adjusted` field and
  change-log entries with `reason="retrieval_feedback"`
- **Incremental assembly** (`Assembler.assemble_incremental()`): generator that
  yields `(label, section_text)` pairs in priority order
  (`budget_header → conscious → subconscious → whispers`) with an optional
  `max_tokens` cap enforced via word-split proxy; budget/conscious sections always
  emitted; `assemble()` refactored to call shared `_prepare_assembly()` helper
- **Non-BM25 retrieval mode** (`retrieval_mode` parameter on `BaseStore.query()`):
  `"hybrid"` (default, existing BM25 + recency + trust) and `"trust_recency"`
  (skips BM25 and term-overlap filter, scores by recency + trust with renormalized
  weights); `RetrievalPolicy.score_no_bm25()` added; unknown mode values raise
  `ValueError`; `SupportsAssemblyStore` Protocol updated

### Changed

- `BaseStore.query()` gains `retrieval_mode: str = "hybrid"` — default behavior
  unchanged; existing callers require no modification
- `SubconsciousChunk` gains `retrieval_count: int = 0` and
  `last_retrieved_at: float | None = None` fields
- `CalibrationReport` gains `feedback_adjusted: int = 0` field
- `Assembler.assemble()` now delegates setup to `_prepare_assembly()`;
  output is identical to the previous implementation

### Verified

- Full test suite: 370 passed, 8 skipped
- Ruff: zero lint errors
- OpenCode (deepseek-v4-flash-free) reviewed all 4 implementation slices; one
  structural fix applied per review (Slice 3: multiple `[NCP:SUBCONSCIOUS]`
  headers; Slice 4: unknown-mode silent fallthrough)

## [0.3.0] - 2026-05-25

Operator tooling and maintenance milestone. SQLite remains the default runtime;
all new commands work on both SQLite and pgvector.

### Added

- `ncp consolidate` command: tag pre-clustering + BM25/SequenceMatcher similarity
  merge, trust_floor pre-filter, dry_run flag, `consolidation_ready` whisper on
  completion; `ConsolidationReport` dataclass
- `ncp calibrate` command: batch trust decay (protects `user_verified` chunks)
  and manual pinpoint override; `CalibrationReport` dataclass
- `ncp viz` command: 5-panel operator view — chunk distribution by layer/zone,
  age brackets, top chunks by trust, pipeline summary, whisper queue breakdown
- `ncp batch` command: JSONL file-in / results-out batch processor; runs against
  the local store without a live MCP server; supports write_memory, emit_whisper,
  query, consolidate, calibrate ops; `--dry-run` and `--stop-on-error` flags
- `BaseStore` ABC extended: `consolidate()`, `calibrate()`, `viz_data()` are now
  `@abstractmethod` — both SQLiteStore and PgvectorStore implement all three
- `[consolidation]` config section: `similarity_threshold`, `trust_floor`,
  opt-in `model_provider`/`model`

### Verified

- Full test suite: 306 passed, 6 skipped
- OpenCode (deepseek-v4-flash-free) reviewed all 4 implementation slices

## [0.2.0] - 2026-05-25

Storage and retrieval milestone. SQLite remains the default runtime;
pgvector + Redis is the production-oriented durable path.

### Added

- `store.type = "pgvector"` durable store: chunk writes/query, working-zone reads,
  recent-ref turn logging, conscious snapshots, cost logging, goal-version reads,
  `ncp status`, `ncp cost`, `ncp explain`
- Redis-backed coordination for the pgvector path: whispers, fetch-session state,
  handoff queue
- `ncp handoff claude` and `ncp handoff opencode` commands for whisper-driven
  partner/reviewer orchestration loops
- Hybrid retrieval via `RetrievalPolicy`: fuses BM25 (lexical), recency decay, and
  `base_trust` into a normalized `[0, 1]` score; both SQLiteStore and PgvectorStore
  use the same policy, keeping behavior aligned across backends
- `richer ncp status` output with chunk, tombstone, layer, pipeline, and last-activity
  visibility
- `ncp cost` command with total, per-agent, per-model, and recent-entry rollups
- `ncp explain` command for a short human-readable store summary
- Claude `stream-json` review helper script for bounded review/debug workflows
- 2-attempt connection retry with 100 ms backoff on pgvector and Redis paths

### Changed

- `BaseStore` ABC now declares all methods that both concrete stores implement:
  `log_conscious`, `peek_whispers`, `acknowledge_whispers`, `log_cost_raw`, and
  `get_pipeline_goal_versions` are now `@abstractmethod`
- `HandoffStore` Protocol in `agent_handoff.py` replaced by direct `BaseStore`
  typing; duck-type `hasattr` guard removed
- Retrieval ranking changed from BM25-first + `effective_score` post-sort to explicit
  multi-signal hybrid fusion; zero-overlap guard preserved
- Provider install guidance now points at `neural-context-protocol[providers]`
- Known upstream Cohere warning noise suppressed at the adapter boundary

### Verified

- Full test suite: `236 passed, 6 skipped`
- Live pgvector + Redis integration suite: `6 passed`
- OpenCode review: all 4 implementation slices passed code review

## [0.1.0a1] - 2026-05-24

## 0.1.0a1 - 2026-05-24

Follow-up alpha release to publish under the PyPI-owned project name
`neural-context-protocol`.

### Changed

- PyPI package name changed from `ncp-sdk` to `neural-context-protocol`
- install documentation updated to reflect the published package name

## 0.1.0a0 - 2026-05-24

Initial alpha release candidate for the SQLite-first NCP V1 spine with HTTP/SSE
MCP as the public transport.

### Added

- launch-critical core models in `ncp/types.py`
- pidgin encoder, chunker, assembler, and SQLite store
- local runtime API in `ncp/api.py`
- provider adapters for Anthropic, OpenAI, Ollama, Gemini, Mistral, and Cohere
- HTTP/SSE MCP server and CLI commands: `ncp init`, `ncp serve`, `ncp status`, `ncp emit`, `ncp dogfood`
- deterministic MCP dogfood harness with Claude/OpenCode/Codex continuation support
- provider parity, benchmark, and dogfood documentation under `docs/`
- launch-critical examples for quickstart, multi-agent handoff, Claude Code, and Codex CLI
- wheel and sdist packaging path with installed CLI smoke proof
- minimal GitHub Actions CI for `ruff`, `pytest`, and `build`

### Changed

- adapter failures now surface as NCP-owned configuration, timeout, and response errors
- SQLite unavailability now surfaces as an explicit store error and clean CLI failure
- trust-boundary coverage now rejects structural-field whitespace injection, immutable `src` changes, invalid write bypasses, dissent broadcasts, fetch over-limit misuse, and dead-end ref ambiguity

### Verified

- full test suite: `176 passed`
- package build: wheel and sdist build successfully
- clean install smoke: installed `ncp init` and `ncp status` work from both wheel and sdist
- live host proof: Claude and OpenCode both connect to the same HTTP MCP endpoint, write shared memory, fetch each other's writes, and deliver whispers across hosts

### Known Notes

- `GeminiAdapter` still uses the deprecated `google.generativeai` SDK because `google.genai` is not yet available in the current supported environment
- the Cohere SDK emits upstream Python deprecation warnings during tests, but functional behavior is green
