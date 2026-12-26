# Milestone A1: Evidence Independence and Missing Coverage

## Overview

Milestone A1 implements two read-only analyses over NCP provenance and authorized evidence:

1. **02 / False consensus detection** (`ncp/insights/consensus.py`, `assess_support` & `async_assess_support`)
2. **10 / Collective blind spots** (`ncp/insights/coverage.py`, `coverage` & `expand_checklist_from_ontology`)

Both analyses walk authorized provenance via `ncp.provenance.explain_chunk`, enforce `ncp.context_policy.AccessFilter` and `visible_pipelines`, strip raw text from reports, and invalidate cached outputs whenever the access boundary changes.

## Traversal Limits & Guarantees

- **Default `max_depth`:** `8` hops (configurable; `max_depth < 0` raises `ValueError`).
- **Cycle safety:** Directed cycles along lineage edges (`caused_by`, `derived_from`, `evidence_id`, `source_ref`, `supports`, `refines`, `supersedes`, `raw_ref`) are detected by `explain_chunk` and force `incomplete=True`, `status="UNKNOWN"`.
- **Depth truncation:** Hitting `max_depth` sets `incomplete=True`, `status="UNKNOWN"`.
- **Hidden vs. missing parity:** Any parent or report rejected by `AccessFilter` or `visible_pipelines` is dropped before building provenance nodes, producing the exact same `missing_ancestry` / `UNKNOWN` output as a genuinely missing ID.
- **Order & duplicate invariance:** Supporting IDs are deduplicated and sorted before walking; reordering reports or adding duplicate citations changes no count.

## What the Algorithm Cannot Infer About Source Independence

`assess_support` verifies **structural provenance and documented collection metadata** inside the authorized NCP store. It intentionally cannot infer:

1. **Off-band / unrecorded copying:** If an agent copies another agent's observation outside NCP and registers it with a fresh synthetic `source_event` and no lineage edge (`caused_by`/`derived_from`/`evidence_id`), the graph records two events even though the physical source was shared.
2. **Upstream shared physical dependencies outside the graph:** Two independent sensors (`evt_alpha`, `evt_beta`) querying the same unmodeled upstream replica or stale cache appear independent unless that shared upstream entity is modeled as a common ancestor.
3. **Correlated systematic bias:** Two distinct collection events from the same provider emit a `shared_provider:<name>` warning, because shared tooling can share bugs, but the algorithm cannot determine from metadata alone whether a shared provider caused correlated errors.
4. **Hidden ancestry behind an access boundary:** When an ancestor is outside the caller's `AccessFilter` or `visible_pipelines`, the algorithm sees a missing parent (`UNKNOWN`) and refuses to guess whether two reports share that hidden root.

## Stable JSON Examples

Fixture files live in [`tests/insights/fixtures/`](../../tests/insights/fixtures/):

- [`diamond.json`](../../tests/insights/fixtures/diamond.json) — Diamond derivation collapses onto 1 root (`CORRELATED`).
- [`cycle.json`](../../tests/insights/fixtures/cycle.json) — Directed cycle returns `UNKNOWN` with `incomplete: true`.
- [`merged_aliases.json`](../../tests/insights/fixtures/merged_aliases.json) — Consolidated loser aliases resolve to their keeper (`CORRELATED`).
- [`two_independent_sources.json`](../../tests/insights/fixtures/two_independent_sources.json) — Distinct documented collection events yield `independent_count: 2` (`INDEPENDENT`).

Example `assess_support` JSON output (diamond graph):

```json
{
  "claim_id": "claim_d",
  "roots": ["root_schema"],
  "independent_count": 1,
  "status": "CORRELATED",
  "incomplete": false,
  "reasons": ["single_observation_root"],
  "supporting_count": 2,
  "collapsed_count": 1,
  "dissent_ids": [],
  "dissent_roots": [],
  "warnings": [],
  "collection_events": ["evt_schema_001"],
  "scope_id": "pipe_kafka",
  "policy_revision": "pol-v1"
}
```
