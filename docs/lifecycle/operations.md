# Support, troubleshooting, rollback

## What is supported

"Verified" means that a test in `tests/lifecycle` runs it. Everything is offline, with
fake providers.

| Host | Delivery | |
| --- | --- | --- |
| Python SDK (`RepositoryMemory`) | automatic | verified |
| `task.run`, `task.stream` (NCP makes the call) | automatic | verified |
| Any language over `ncp lifecycle serve --stdio` | automatic, if the host puts the context into its request | verified with Node.js 22 |
| MCP tool `ncp_lifecycle` | **manual**, always | verified |
| Coding agents that are only configured with an MCP server | **manual** | the agent has to call the tool; no product was tested |
| Hosts that cannot wrap the call or change its input | **manual** | they say so with `modify_input: false` |

| Store | |
| --- | --- |
| SQLite | verified |
| pgvector (PostgreSQL 16, with Redis), synchronous | verified: the same cases and the same transcripts as SQLite; in CI |
| The asynchronous pgvector store | not supported: the service is synchronous |
| A store of your own | needs `get_sidecar_witness` and `swap_sidecar_witness` |

Several processes can share one project. The ledger and the sidecar are SQLite files, so
all of them have to be on one machine, also with pgvector. Only Linux was tested.

## Is it working?

`ncp lifecycle status` checks what can be checked without a task. For one turn, look at
its receipt: `turn.receipt["status"]`, `reason`, `withheld` and the `reasons` of each item.

| What you see | Why, and what to do |
| --- | --- |
| `lifecycle_disabled` | `[lifecycle] enabled` is not set. Run `ncp lifecycle setup`. |
| `repository_unbound` | The section is there, but the set-up was not run in this project. |
| `ambiguous_binding` | The project was moved, or the store belongs to another repository. If it was moved, run `setup` again with `--replace`. One store is for one repository. |
| `access_denied` on every event | The principal is not in `[principals]`, or its `pipelines` do not have `REPOSITORY:TASK`. The list is exact; leave `pipelines` out for a harness that works on any task. |
| `empty`, `nothing_relevant` | No fact matches. A turn has to name a path or a symbol of the fact, or share two significant words with it. Pass `paths`. |
| `empty`, `withheld: stale` | A file the fact rests on, or its test, is different in this revision. `review revalidate` it. |
| `empty`, `withheld: expired` | The time limit of the fact is over. If it still holds, `review revalidate` it with `--valid-days` or `--permanent`. |
| `empty`, `withheld: revision_uncertain` | Git does not know one of the revisions, as in a shallow clone. Fetch them, or report the change. |
| `empty`, `withheld: conflicted` | Two verified facts contradict each other. Revoke one, or publish one with `--supersedes`. |
| `empty`, `withheld: budget` | `max_tokens` has no room for it. |
| `degraded`, `timeout` | The store needed longer than `timeout_ms`. With a local embedding model, the first query of a process loads it: raise the limit, or set `[embedding] enabled = false`. Facts are matched without embeddings. |
| `degraded`, `outage` | Run `ncp doctor`. If protected reads are paused, see [recovery](../integration/README.md#recovering-a-sidecar). |
| `mandatory_unavailable` | A mandatory fact applies and cannot be shown. Verify it again or revoke it. Until then such calls are blocked, on purpose. Or memory is out and there is a mandatory fact, or the ledger cannot be read, so nobody knows: see `ncp lifecycle status`. To work without memory in the meantime, set `enabled = false`. |
| `replay_unavailable` | The server was restarted, or something in the receipt may no longer be shown. Ask with a new `attempt_id`. |
| `capability_unavailable` for a finding | `[lifecycle] verified_findings` is off, or was turned on after the task was started. `ncp lifecycle status` has the reason under `experience`. |
| `finding_unavailable` | No such finding for this principal. If there should be one: its pipeline has to be among the `pipelines` of the principal, its task has to have succeeded, and it needs evidence and paths. |
| `status: unresolved` | Two findings contradict each other, or somebody rejected one. `review publish` what is right, with `--subject` and `--effective-at`, or `review revoke` the wrong one. |
| A finding has no `candidate_id` | `note` says why: `no_evidence`, `no_paths`, `task_not_successful`, `not_proposed`, `already_published`. |
| `revalidate` or `publish` says that its time is over | The fact had a time limit. Say how long it holds from now on, with `--valid-days` or `--permanent`. |
| `publish` says that git cannot answer | The project has no checkout with that revision. Fetch it, or `--attest` that you have seen the evidence. |
| `publish` says that a path is not in the revision | It is misspelled, or was removed. A change to it would never be seen, so the fact is refused, also with `--attest`. |

Logs have the kind of an error and where it was raised, never a value.

## Facts that ended with nothing in their place

Up to 1.9.7, verifying a fact again at the revision it was verified at made it replace
itself: it was not delivered any more, and a finding that it had settled was `current`
again. Look for that once after you upgrade:

```bash
ncp lifecycle review audit
```

| `problem` | What it means | What to do |
|---|---|---|
| `replaces_itself` | the above | decide: `review revalidate ID --revision SHA`, with `--statement` if its text cannot be read, or `review revoke ID` |
| `no_successor` | it was replaced by something that is not in the ledger | publish the statement anew if it still holds |
| `not_in_store` | it is in force, and the store does not show it | `review revalidate ID --revision SHA --statement TEXT` |
| `store_not_told` | a review was interrupted after the decision | `review audit --reconcile`; the next review does it as well |

Nothing is restored without a reviewer. Until one has decided, a fact that replaces itself
counts as `stale`, and what it had settled is `uncertain` and not `current`.

## Roll back

1. Set `enabled = false` in `[lifecycle]`, or remove the section. Restart the servers
   and harnesses. Nothing else has to change: the SDK raises `lifecycle_disabled`, stdio
   answers with it, the MCP tool is gone.
2. That is all. No store was migrated, so an older package can use it.
   To turn off only the exchange of findings, set `verified_findings = false`; to undo a
   change of the profile, run `ncp lifecycle migrate --rollback`.
3. To be rid of the ledger as well, delete `.ncp/lifecycle.db`. This cannot be undone: a
   new ledger does not know which facts were verified, so none of them is delivered
   again, and the set-up needs `--replace`. Keep a copy.

What stays in the store: findings, as private chunks of their pipelines, and published
facts, as ordinary global chunks. **NCP's ordinary reads see those facts** as they see any
global chunk, with the lifecycle on or off, and do not check them against a revision or
withhold two that conflict. Facts that were revoked, superseded or reported as changed are
superseded in the store, so nobody gets them. To take a fact back for everybody,
`ncp lifecycle review revoke` it before you turn this off.

To go forward again, set `enabled = true`. The ledger, if it is still there, goes on where
it was.

A backup needs the store, the ledger and the sidecar (`.ncp/consistency.db`), taken
together while nothing writes. For the sidecar, see
[backups](../consistency/README.md).
