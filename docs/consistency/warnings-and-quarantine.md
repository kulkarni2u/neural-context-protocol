# Warnings and quarantine

## Who is warned

When an impact opens holds, the overlay decides who hears about it, in the
same transaction. The strongest reason wins and each principal gets at most
one warning per change:

1. `active_contract`: the owner of an affected, unexpired contract.
2. `subscription:<role>`: someone who subscribed to an affected source.
3. `ontology_path:<role>`: someone whose subscribed entity reaches the source
   along verified relations of the types they named, in the pipeline's own
   ontology namespace. Bind sources to entities with `describe_source`, and
   pass `ontology=FacadeOntologyPaths(facade)`.

Similar text is never a reason. If the ontology is missing or fails, that is
logged as `ontology_unavailable`; holds and other recipients are not affected.

A reviewer can read the decisions. For the demo's partition change
(`rita.decision_log("kafka-resize")`):

```json
[
  {"recipient": "alice", "notify": true, "reason": "active_contract"},
  {"recipient": "dana", "notify": true, "reason": "subscription:deployment_owner"}
]
```

Bob's contract is on something else, so Bob is not in the list. Other
decisions: `no_matching_path`, `not_authorized`, and `duplicate_revision` (the
same change was already announced, for example first by an event and then by
polling).

## What a warning says

```json
{
  "from_agent": "ncp_consistency",
  "target": "alice",
  "whisper_type": "alert",
  "payload": {
    "alert_code": "ncp_consistency_stale",
    "description": "A dependency changed. Validate your contracts before acting."
  },
  "ref": "imp_953e9c1264cab2ef510eb88a",
  "confidence": 1.0
}
```

No source id, content, contract, reason or other recipient. The receiver
learns more by calling `validate`, which checks access again.

## Delivery

`deliver_due` sends queued warnings through `ncp.api.emit`, at least once and
under a stable whisper id.

| State | Meaning | Next |
|---|---|---|
| `pending` | Queued, or failed and waiting for its retry | `inflight` |
| `inflight` | Claimed by a sender | `sent`; claimable again after 30 s if the sender died |
| `deferred` | Budget used up, or transport disabled | `inflight` when due |
| `sent` | Handed to NCP | `receive` records it |
| `expired` | TTL passed first | Final |
| `suppressed` | Recipient lost access to the pipeline, the source or its new version | Final |
| `failed` | Out of attempts (5) | Final |

- Access is checked when the warning is planned and again right before it is
  sent. Revoking someone stops what is still queued for them.
- A sender that dies between sending and recording sends the same id again.
  `receive(whisper)` is `True` the first time and `False` after that: act on `True`.
- **No delivery state changes a hold.** Whatever happened to the warning, the
  contract stays `STALE`, and `warnings()` lists it.
- At most 100 active subscriptions per principal and 500 per pipeline.
- Limits: `DeliveryPolicy` sets TTL (1 h), budget (20 per recipient per hour),
  attempts and backoff.
- `transport=DisabledTransport()` switches sending off. Warnings stay queued.
- With pgvector, NCP whispers need Redis. Without it, sending fails and is
  retried until the attempts run out.

## Quarantine

`assess(item)` weighs objections and recommends `observe`, `contest` or
`review_for_quarantine`. It counts distinct identities, so one principal
objecting many times counts once (and may record at most 20 signals per item). **It never changes anything**; a person or
service with the `verify` or `admin` capability decides.

Signals come from `record_signal` (the origin is the authenticated principal),
from live `contradicts` edges, and from a new version that claims much more
trust (0.2) than the one it replaces, with the same kind of source. NCP itself
caps derived chunks at the trust of their sources. For edges the origin is the chunk's
`written_by`, which NCP does not authenticate for direct store writers.

| From | To | Who | Needs |
|---|---|---|---|
| observed, restored | contested | anyone with access | reason |
| contested | observed | reviewer | reason |
| observed, contested, restored | quarantined | reviewer | reason |
| quarantined | restored | reviewer | reason and fresh evidence |
| observed, contested, restored, quarantined | retired | reviewer | reason; final |

Every transition names the state revision it was decided on. If someone else
moved the item first, for example with a newer hold, it is refused with
`revision_conflict`. While a [recovery](../integration/README.md#recovering-a-sidecar)
is pending, holds can be placed but not released.

Fresh evidence is a live, unheld `tool_result` or `user_verified` chunk that
names the item's current revision token in `source_refs`, was written after
the quarantine and after the end of a recovery, if there was one, and was not written by the item's author. For an item promoted
from a branch, the author is the proposer.

`item_history` and signals name an evidence chunk only to those who can read it.

While an item is quarantined or retired, the wrapper leaves it out of
`search`, `read` and `lookup_memo`, including through older ids, merged ids
and filtered copies. Contracts on it validate as `UNKNOWN` (`evidence_held`),
and it cannot serve as evidence. The NCP chunk is untouched: content, trust,
verified flag and history stay as they were, and **bare NCP callers still see
it**.
[Protected reads](../integration/README.md) apply the same holds to insight snapshots.

A memo is returned only if it lists its source chunks and every one is
readable, current and not held. A memo without a source list is rejected.

What remains visible, with a note on the result:

- `contested`: objections, but no quarantine.
- `derived_from_held`: directly derived from a held item. Longer chains are
  not marked.
- `supersedes_held`: a newer version of a held item. It is a different
  statement, so it is not held automatically.

## Recovery timeline

`item_history("claim")` in the demo, shortened:

| Actor | Action | From | To | Reason | Evidence |
|---|---|---|---|---|---|
| bob (5 times) | `signal_recorded` | | | contradiction | |
| dana | `signal_recorded` | | | contradiction | |
| rita | `state_changed` | observed | quarantined | contradicted by two people | |
| rita | `state_changed` | quarantined | restored | measured | `measure` |

Before rita's release, bob's attempt was refused (`access_denied`). `measure`
is a `tool_result` written after the quarantine whose `source_refs` contain
`claim@6accb0dee1f61098`, the exact version that was held.

Not covered:

- The same text stored again under another id.
- A memo whose source was rewritten in place under the same `chunk_id`: memos
  store ids, not revisions.
