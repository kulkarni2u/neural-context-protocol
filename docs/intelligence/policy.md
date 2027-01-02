# Policy proposals (experimental)

When the same thing goes wrong in several independent runs, NCP drafts **one** rule for it. A
person decides about it, and Sarathi replays, activates and undoes it. NCP cannot approve
or activate anything: it has no call for that. It checks what it is told, and keeps the history.

This is phase 9A of the plan shared with Sarathi, a pilot for synthetic cohorts. The files
both sides test against are in
[`tests/fixtures/intelligence_v1`](../../tests/fixtures/intelligence_v1/README.md): F06 is
the whole story, `proposals.json` has the refusals and the digest vectors.

## Turn it on

```toml
[intelligence]
workspace_id = "acme"          # the scope of every record
project_id = "payments"

[policy]
enabled = true
generate = true                # off by default: without it there are no new drafts
owner = "olivia"               # the principal who decides
cohorts = ["synthetic-a"]      # the only ones a proposal may be for
# threshold = 3                # independent incidents for a draft; 2 is the least
# expires_days = 30            # after that a version cannot be approved or activated

[principals.olivia]            # a token of the owner's own, not of Sarathi
agent_id = "olivia"
token_sha256 = "…"
capabilities = ["decide_policy"]

[principals.sarathi]
agent_id = "sarathi"
token_sha256 = "…"
capabilities = ["report_policy"]
```

A pgvector store needs `ncp migrate` (026). Nobody may have both capabilities, and `admin`
has neither. `record_outcome` reports incidents, asks for a draft and suggests edits;
`verify` reviews incidents.

There is **no MCP tool, HTTP endpoint or command for this yet**, only Python:

```python
from ncp.policy import PolicyService, lifecycle_evidence

service = PolicyService(config, store, evidence=lifecycle_evidence(lifecycle, "sarathi", current_commit))
sarathi = service.connect(token)   # looked up again on every call
```

Without `evidence`, NCP knows nothing about the sources of an incident but what its reviewer
says. With it, an incident that refers to a `fact_…` or `find_…` counts only while that is
`current` in the [lifecycle](../lifecycle/README.md).

## From incidents to a draft

| Call | Who | |
|---|---|---|
| `report_incident(incident)` | `record_outcome` | `route` is `proposal`, `exception` (a counterexample), or `code_fix`: the rule was there and did not run, so another rule is no help |
| `review_incident(id, …)` | `verify`, not the reporter | `confirm` (with `valid_until`), `reject`, `revoke`, `conflict` |
| `generate(group, cohort, base_policy_version)` | `record_outcome` | the one draft of a group, or its id if there is one |

A group is root cause, workflow, environment and evidence revision. In it, distinct
`origin_run_id`s count. A retry keeps the origin of the first try; anything with `mirror_of`
counts never; nor does what is unverified, rejected, revoked, expired or in conflict. These
stay visible in `history`, with the reason.

Two workers that race get one draft and the same id: every call is one transaction, and the
store allows one open proposal for a group. After a rejection or retirement the same runs
never count again in that group, under any id: not for another draft, nor for an edit or approval
of it (`spent` in `history`). That needs the full threshold of new ones. They go on to count for
a version of the old proposal that still runs.

`flags` say what the owner should look at: `corrections_differ`, `evidence_in_conflict`,
`evidence_shared`, `no_counterexample`, `exception_covers_rule`, `overlap`, `contradiction`.
NCP resolves none of them.

## Versions and the digest

`content_digest` is `sha256(json(["ncp-policy-proposal/1", payload]))` with

- keys sorted by code point, no whitespace, everything outside ASCII as `\uXXXX` in lower
  case (surrogate pairs above U+FFFF), and no Unicode normalization;
- whole numbers only, times in UTC as `2027-02-01T00:00:00.000000Z`;
- `incident_ids` and `evidence_refs` sorted, without repeats. Anything else is refused.

It covers exactly the fields of `proposal.v1`, and among them the scope. A field that NCP does
not know is kept beside the record as `additional`, is not covered, and has no effect.

A version never changes. `revise(proposal_id, version, changes)` of the owner makes the next
one, a draft again: it needs a new replay and a new approval. Others can `suggest` the
same changes; the owner gets a notice, and nothing else happens.

## Decisions and events

`receive(record)` takes a `decision.v1` (owner) or a `policy_event.v1` (Sarathi). It checks, in
this order:

1. the token and its capability, the workspace, project and pipeline (`<project_id>:policy`);
   for a decision also that the sender is the owner and the `actor`. A sender who fails here
   learns nothing about the record and changes nothing, not even a count;
2. whether the record is known. The same one gets `duplicate` with its first answer, whatever
   has happened since; the same `record_id` with other content is `quarantined`;
3. version, scope, digest and state.

| | |
|---|---|
| `approve` | the latest version, a draft, not expired (by either clock), its evidence counts now, `prior_version` is in force, and `replay_id` was used for no other content |
| `reject`, `request_revision` | the latest version; not one that runs |
| `activated` | the approval named by `decision_record_id`, the last decision, used once; `actor` is the owner and not the sender; `prior_version`, the base that was approved, and the policy in force are the same; evidence again; not expired, by either clock, when it first arrives; the scope is reconciled |
| `rolled_back` | **what runs in that scope**, which need not be the latest version: its version, digest, approval, and the policy it goes back to |
| `retired` | the same, and `policy_version` is the one after it; the scope is reconciled |
| `observed` | Sarathi has looked, and `policy_version` is in force. `decision_record_id` and `actor` are null |

**An approval is for one base.** When another policy comes into force in its scope, or Sarathi
reports an activation on top of another one, the approval is void (notice `approval_void`), also if
the old policy comes back. The owner decides again; if the base is another one now, that takes an edit.

**A refused activation stays refused.** Sent again, it gets its first answer, whatever has
happened since. An activation after that is a new event with a new `record_id`. A refused rollback can be
sent again. Send events in the order they happened.

So an edit does not take away the rollback of the version that runs. Rolling back works
once, also after a restart, and leaves the newer draft unapproved.

**An approval lasts as long as the authority of its owner.** `[principals]` of NCP is the one place that
says who may decide, and it is read again on every call. Remove
the owner there, or take `decide_policy` or the pipeline away, and from the next call on:

- an approval that was not used is void (notice `approval_void`, detail `authority_lost`);
- what runs on an approval of theirs is frozen (`authority_lost`, below);
- an event in their name is refused as `authority_lost`, also a rollback. Like one that comes after
  expiry, an activation that did happen before is not taken for its own time. A rollback can be sent
  again once the owner may decide again.

None of this comes back with the owner. While the configuration cannot be read, nobody gets in and
nothing is marked as lost. Sarathi may have a directory of its own: it can refuse more, and never
allow what this one does not. If it has gone back to the policy before by itself, it says so with
`observed` and that policy. That names no actor, and freezes the scope until the owner has rolled back.

## What may run

Ask `execution(scope)` right before running something under a policy. `frozen: true`, or any
error, means: run nothing. `policy_version` is what was in force at the last report that NCP
accepted, and is never changed by a freeze.

- **`evidence_lost`**: too few of the incidents that the approval was for still count. It
  stays until the policy is rolled back, retired or replaced. Evidence that comes back does
  not start anything.
- **`authority_lost`**: the owner whose approval it runs on may not decide any more. It ends like
  `evidence_lost`, and not with the return of the owner.
- **`not_reconciled`**: NCP has refused a report of Sarathi, or could not read it. It may have
  happened all the same. Look at what is in force and send `observed`; if it is what NCP knew,
  the scope is free again. If it is not, put the right policy back first. Only `observed` or the
  rollback of what runs ends this: no activation or retirement is taken before that. (A refused
  `rolled_back` or `retired` that names the policy already in force freezes nothing.)

  After a refused activation that did happen: roll back in Sarathi, then send `observed` with
  the policy before. A `rolled_back` event is refused, since NCP has no activation to undo.

A refused record is kept as a violation with ids, code and digest, not with its content. The
owner and Sarathi get a notice (`notices(after)`). Notices are a hint; the state is in
`execution` and `proposal`, which check the evidence anew every time.

If the evidence cannot be looked up, `execution` and `generate` answer `evidence_unavailable`
and nothing can be approved, but a rollback is still recorded. An outage is not a loss of
evidence: afterwards everything is as it was.

## Turn it off

Set `generate = false` and restart: no new drafts. Everything can still be read, decided and
undone. Set `enabled = false` only when nothing runs under a policy from here; the rows stay.
Older versions
do not read them. Rolling back migration 026 drops them, and the history with them.

## Error codes

`access_denied`, `scope_conflict`, `actor_mismatch`, `proposal_unavailable` (also: of another
owner), `record_conflict`, `stale_version`, `digest_mismatch`, `invalid_transition`,
`proposal_expired`, `evidence_ineligible`, `evidence_unavailable`, `stale_policy_version`,
`replay_mismatch`, `approval_missing`, `authority_lost`, `target_mismatch`, `not_reconciled`, `scope_unknown`, `cohort_not_allowed`,
`generation_disabled`, `policy_disabled`, `incident_unavailable`, `invalid_request`, and those
of every record: `invalid_record`, `unknown_kind`, `unsupported_major_version`.

## Sarathi's improvement attempts

`NCPImprovementTracker` of Sarathi files what it proposes as `improvement_attempts` of NCP.
Those stay as they are, and none becomes a proposal. They cannot be used for this: their ids
are random and nothing stops two workers from filing the same one, an edit overwrites the old
text, any status can follow any other, and `applied` is approval and activation in one. To keep
a link, put the `attempt_id` or `problem_id` in the `evidence_refs` of an incident.

## Limits

- An owner who loses `decide_policy` and gets it back before anybody has called NCP was never seen without it.
- NCP knows a token, not a person. Whoever has the owner's token is the owner. Do not give it to Sarathi.
- NCP knows of a deployment what Sarathi reports. If a report never arrives, it does not know.
- The first `base_policy_version` of a scope is what the first worker says. Send `observed`
  before the owner approves the first draft to make sure.
- Runs are spent within a group. The same runs reported for another evidence revision are
  another group, and count there.
- Whether two incidents are independent is the reporter's `origin_run_id` and the reviewer's word.
- The evidence of every incident of a project is looked up on every call. That is meant for a pilot.
