# Contracts and impacts

## Revisions

NCP chunks have no revision number, and they change in two ways: a new chunk
supersedes the old one, or the same `chunk_id` is rewritten. A revision token
covers both:

    <current chunk id>@<16 hex digits over id, content, src, type, pipeline, scope, conditions, valid_while>

Trust recalibration and retrieval counters do not change a token. A token is
the same on SQLite and pgvector.

## What `validate` returns

| Result | Meaning | Typical reasons |
|---|---|---|
| `VALID` | Every required assumption was read just now, at its expected revision, and there is no open hold. | |
| `STALE` | Something the contract relies on changed. | `revision_changed`, `comparison_failed`, `freshness_exceeded`, `active_hold`, `contract_revision_superseded` |
| `UNKNOWN` | It cannot be decided. Treat it as "do not proceed". | `evidence_unavailable`, `evidence_held`, `value_unreadable`\*, `type_mismatch`\*, `impact_incomplete`, `contract_unavailable`, `recovery_pending`, `state_changed` (a guard could not settle on one state) |
| `EXPIRED` | The contract's own expiry passed. | `contract_expired` |

\* When the revision changed as well, the result is `STALE`.

A new revision makes the contract `STALE` even if the comparison still holds:
the change has to be looked at once. Optional assumptions only add warnings.

## State transitions

A contract row is `active` or `retired`; "held" means it has open holds.
Every row below increases the contract revision unless noted, so a caller with
an older revision gets `STALE`.

| From | Event | To | Needs |
|---|---|---|---|
| (none) | `register` | active | Every required assumption readable, unheld and true now |
| active | `ingest`, `resume` or `poll` finds a changed source | held | |
| active | `validate` reads a changed revision | held | |
| held | a newer change to the same source | held | The older hold becomes `superseded` |
| held | the same change again, by any route | held | No new hold, no new revision |
| held | the source returns to its old revision | held | A new hold: going back is a change too |
| held | `revalidate` | active | Evidence for the latest revision of every changed source; comparisons true; no incomplete impact |
| held | `renew` | held | Refused (returns `STALE`); no revision change |
| active | `renew` | active | Assumptions still true |
| active, held | expiry passes | reported `EXPIRED` | No row changes; `renew` can bring back an unheld one |
| active, held | `retire` | retired | A reason; holds and audit rows are kept |
| retired | anything | retired | Final; reported as `contract_unavailable` |

### Whether it is still the same agreement

The revision counts the changes of one contract. A contract that replaces
another starts at 1, so an equal number does not mean an equal contract, and a
task can have several active contracts of which only the newest one's number is
reported. [`guard.validate(task)`](../integration/README.md#the-same-agreement)
therefore also returns `contract_set_id`: whoever keeps a plan or an approval
keeps that, and compares it.

`validate` can only make a contract worse. The only way out of a hold is
`revalidate`, and its evidence must be:

- a live, unheld `tool_result` or `user_verified` chunk,
- the current version of itself,
- one whose `source_refs` contain the exact revision token it was gathered
  against. Evidence for an older revision does not clear a newer hold,
- if the sidecar was [restored](../integration/README.md#recovering-a-sidecar), written
  after a reviewer reopened it.

## Impacts

`ingest(change_id, source, old_rev, new_rev)` records a change and holds what
depends on it.

- The event is a hint. The store is read again, and holds require the revision
  found there, so late or reordered events cannot bind anything to an outdated
  revision (`out_of_order` says when that happened).
- An announcement alone holds nobody. If the overlay already handled the
  current revision, `old_rev` must be an earlier version the store still has.
  An event that is not followed up leaves the change to polling.
- The same `change_id` with the same payload returns the recorded result.
  With another payload it is refused (`change_conflict`).
- The walk follows registered required dependencies and `derived_from` edges
  of weight 0.5 or more. It lists `caused_by`, `refines`, `supports`,
  `contradicts`, light and optional links in `pending_checks` without
  following them.
- The walk is bounded (500 nodes and 16 levels per pass by default). What is
  left is saved, `incomplete` is true, and **every contract in that pipeline
  validates as `UNKNOWN` until `resume` finishes the walk**.
- Nothing in the NCP store is edited, retracted or re-scored.

### Register against update

`register` reads sources, then commits. If an impact touching those sources
was committed in between, it reads again. `ingest` reads the list of
dependents inside its own write transaction, so a contract committed during
the walk is included. Either order ends with the contract held or bound to the
new revision. `tests/consistency/test_consistency_impact.py` runs the two
against each other.

## The latency window

The sidecar and the NCP store cannot commit together, and other callers write
to the store directly. A change is known to the overlay:

| How the change was made | When dependents are held | When `validate` reports it |
|---|---|---|
| Announced with `ingest` | When `ingest` returns | At once |
| By a bare NCP caller, directly assumed source | At the next `poll` or `validate` | At once: `validate` re-reads the store |
| By a bare NCP caller, further upstream | At the next `poll` | After that `poll` |
| Overlay was down | At the first `poll` after it is back | As above |

So for changes made outside the wrapper the window is at most your polling
interval plus the time one pass takes. Within it, a contract can read `VALID`
although something *upstream* of its sources moved.

An agent does not have to ask about each task to find out: `ncp_knowledge_changes`
[names the tasks](../integration/changes.md) that a `poll` or `ingest` found.

`ncp.api.subscribe` can wake a poller sooner. It is only a hint: it can miss
messages, so polling is what makes the result correct.

Not detected:

- A source that changed and changed back between two polls.
- A source whose parent was rewritten in place *before* the contract was
  registered or revalidated. If the parent was superseded, both warn
  `derived_from_superseded_source`.
