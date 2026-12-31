# Repository memory across harnesses (experimental)

A harness finishes a task and records what it found. A reviewer checks it. Another
harness, on another day and another ticket in the same repository, then gets the
fact in the request it sends, without a tool call and without a line in the prompt
that asks for it.

This is off unless a project turns it on with `[lifecycle]`. Switched off, NCP reads
and writes exactly what it did before. Start with the
[five-minute quickstart](./quickstart.md). [Operations](./operations.md) has what is
supported, troubleshooting and rollback; [conformance](./conformance.md) is the suite
for a harness of your own. A new repository starts with the [profile](./profiles.md)
`standard`, which has it on; an existing project stays as it is.

## The contract

Five events, and two for the findings of other tasks. A harness reports them; NCP answers. The shapes are in
[`ncp/lifecycle/schema/v1.json`](../../ncp/lifecycle/schema/v1.json) (JSON Schema
2020-12), and a full conversation is in
[`examples.v1.json`](../../ncp/lifecycle/schema/examples.v1.json). Both ship with the
package.

| Event | What the harness says | What it gets |
| --- | --- | --- |
| `on_task_start` | repository, revision, task, what the host can do | a task handle and the effective capabilities |
| `before_model_call` | turn, attempt, text, paths, symbols, token budget | a receipt: context, items, evidence, status |
| `after_model_call` | whether it was sent, how it ended, which items were in it | the attempt, closed |
| `on_task_complete` | outcome and findings with evidence | saved findings, and which wait for a reviewer |
| `on_repository_change` | old and new revision, affected paths | what is no longer valid |
| `resolve_finding` | the id of a finding, workspace and project | what it is for this caller now, and whether it may be used |
| `verify_finding` | what this run found when it checked it | whether the record is new |

The last two need `verified_findings`: see [Verified findings](../intelligence/findings.md).

A request is `{"version", "event", "request_id", "payload"}`, a response
`{"version", "request_id", "status", "result" | "error"}`.

- **Version.** `1.x`. Another major version is refused before anything is read or
  written. An unknown field is refused, too: a misspelt `required_item_ids` must not
  pass for "nothing is required".
- **Identity** is never in a request. It comes from the configuration of the process
  or from the authenticated connection. A `principal` field is an unknown field.
- **Repository.** `[lifecycle] repository_id` is a name the operator chooses. The
  configuration, the ledger and a mark in the store have to agree on it. An issue
  key, a folder or a branch proves nothing. If they disagree: `ambiguous_binding`.
- **Repeats.** Repository, principal, event and `request_id` name one request. Sent
  again, it has the first answer (`"replayed": true`) and no second effect. With
  another payload: `idempotency_conflict`. A refused request changed nothing and may
  be corrected under its id.
- **Attempts.** Each try of a turn has its own `attempt_id` and its own receipt. A
  receipt is reported once.
- **Delivery, use and verification are three claims.** `delivered_ids` are the items
  in the request as it was sent, after any truncation. `used_ids: null` means that
  nobody knows; `[]` means that none was used. NCP never infers use from delivery, and
  refuses items that are not in the receipt.
- **Manual or automatic.** `capabilities.delivery` is `automatic` only if the host
  says that it puts the context into the outbound request itself. An MCP client whose
  model has to call a tool is `manual`.

### Status of a receipt

| `status` | `reason` | What to do |
| --- | --- | --- |
| `ready` | | Put `context` into the request as data. |
| `empty` | `nothing_relevant`, `withheld`, `budget`, `no_knowledge` | Send the request without it. |
| `degraded` | `timeout`, `outage` | Send the request without it. Memory could not be asked, but the ledger says that nothing is mandatory. |

If something that *must* be in the context is missing or does not fit, the answer is
an error with `"blocks_dispatch": true`. Do not send the call.

A host sends its request only after a receipt, after `lifecycle_disabled`, or after
`memory_unavailable` from `on_task_start`. After any other error, and if the server is
gone, nobody has said that nothing is mandatory.

### Error codes

Codes are stable within a major version. The messages are not.

| Code | Retry as it is | Blocks the call | Meaning |
| --- | --- | --- | --- |
| `unsupported_version` |  |  | The major version is not known here. Nothing was read or written. |
| `invalid_request` |  |  | The envelope or a field is missing, unknown or wrong. The message names it. |
| `unknown_event` |  |  | There is no event of that name in this version. |
| `lifecycle_disabled` |  |  | [lifecycle] is not enabled for this project. |
| `capability_unavailable` |  |  | This server or principal does not offer what was asked for. |
| `repository_unbound` |  |  | The project was never bound to a repository. Run the set-up. |
| `repository_mismatch` |  |  | The request is about another repository than the one bound here. |
| `ambiguous_binding` |  |  | Project, store and ledger do not name one and the same repository. |
| `access_denied` |  |  | The principal may not do this. There is no fallback to wider access. |
| `unknown_task` |  |  | No task with that handle belongs to this principal. |
| `task_closed` |  |  | The task was completed. Start it again to go on. |
| `unknown_receipt` |  |  | No receipt with that id belongs to this task. |
| `receipt_closed` |  |  | The attempt was reported already. A retry needs a receipt of its own. |
| `attempt_conflict` |  |  | That attempt of the turn has a receipt already. A retry needs a new attempt_id. |
| `idempotency_conflict` |  |  | The request_id was used before with another payload. |
| `replay_unavailable` |  |  | The context of this receipt can no longer be shown again. Ask with a new attempt_id. |
| `items_outside_receipt` |  |  | A reported item was not in the receipt, or not among the delivered ones. |
| `mandatory_unavailable` |  | yes | Something that must be in the context cannot be shown, or nobody can tell whether there is something. Do not send the call. |
| `mandatory_over_budget` |  | yes | What must be in the context does not fit the budget. Do not send the call. |
| `memory_unavailable` | yes |  | The store or the ledger cannot be used now. From on_task_start: nothing is mandatory, go on without memory. |
| `finding_unavailable` |  |  | There is no such finding for this caller. It is not said whether there is one for somebody else. |
| `unsupported_record` |  |  | The record is of a kind or a version that is not taken here. |
| `scope_conflict` |  |  | The record names another workspace, project, pipeline, task or run than this task has. |
| `verification_outdated` |  |  | The finding is not current, or is not what was checked. Resolve it again and check that. |
| `verification_conflict` |  |  | This record_id, or this run about the same finding, has said something else before. |
| `not_independent` |  |  | The run that found something cannot verify it. |
| `internal_error` | yes |  | A defect. The log on stderr has its kind. |

## What a task is shown

Everything is read through the guard of [protected knowledge](../integration/README.md),
as the principal of the task and in the pipeline of the task. On top of that:

- **Facts of the repository.** Only what a reviewer published here. A chunk that is
  merely `global` in the store is not a fact.
- **Relevant ones.** A fact has to match a path or a symbol of the turn, or share at
  least two significant words with its text. `reasons` in the receipt says which:
  `path_match`, `symbol_match`, `text_match`; `mandatory` or `required` if it had to be
  there; `same_task` for a private note.
- **Ones that hold.** The files a fact depends on, its test included, have to be the same
  in the revision of the task as in the one it was verified against. Git answers that;
  where it cannot, an unbroken chain of reported changes does. If neither can, the fact
  is withheld as `revision_uncertain`. Two facts that hold and contradict each other are
  both withheld (`conflicted`).
- **Private notes of the same task**, from an earlier run of it.
- **Nothing made from what no longer holds.** A finding names in `derived_from` the items
  it was made from. If one of them goes, it goes as well.

`withheld` in the receipt has the number of items for each reason, no ids. What a
principal may not read is not counted.

A repeat of the same request is checked again. If anything in the first answer may no
longer be shown, it is `replay_unavailable`, never the old text.

## From a finding to a fact

`on_task_complete` keeps findings in the pipeline of their task. Secrets are redacted
before anything is written; a path, symbol or reference that looks like one is refused.
A finding of a successful task that has evidence and paths waits for a reviewer.

Only a principal with the capability `verify` decides, and not the one that captured the
finding. What it publishes is a new statement with evidence of its own, looked up in git
at the merged revision. The private finding is neither copied nor made global. If a
similar fact exists, publishing is refused until the reviewer says whether the new one
supersedes it or is distinct from it.

A repository starts empty, or with a file of facts that a reviewer has read:

```json
{"repository_id": "payments", "revision": "<full SHA>", "facts": [{
  "statement": "Round money half to even, once, on the invoice total.",
  "paths": ["billing/rounding.py"],
  "evidence": [{"kind": "test", "ref": "tests/test_rounding.py::test_half_even", "revision": "<full SHA>"}]}]}
```

`ncp lifecycle review load facts.json` shows the plan, its problems and a digest;
`--reviewed DIGEST` loads exactly that. Services, tables and topics belong in the
[ontology](../NCP_ONTOLOGY.md), which has `scan` and `seed` for them.

| `ncp lifecycle ...` | |
| --- | --- |
| `setup` | Bind project, store and ledger. |
| `status` | Can it be used, and if not, why. Counts, no ids. The settings in force, and where each comes from. |
| `migrate` | Preview, apply or roll back a [profile](./profiles.md) for an existing project. |
| `serve --stdio` | The contract for one host. |
| `change` | Report a merge. |
| `schema` | The JSON Schema, or `--examples`. |
| `review list`, `show`, `facts` | What waits, and what was published. |
| `review publish`, `reject`, `revoke`, `revalidate` | Decide. `revoke` also ends a finding. |
| `review load` | Start with facts from a JSON file: the plan first, then exactly that. |

A reviewer proves who they are with a token, in `NCP_REVIEWER_TOKEN` or at the prompt.
There is no event and no MCP tool for a decision: a model cannot make one.

## If something is missing

| | |
| --- | --- |
| The store fails or needs longer than `timeout_ms` | `degraded`, empty context, the work goes on |
| The same, while a mandatory fact exists | blocked: nobody can tell whether it applies |
| The ledger cannot be read | blocked: nobody can tell whether there is a mandatory fact |
| A mandatory fact that applies is stale, contradicted or does not fit | blocked, with the reason |
| Access denied, repository unknown or ambiguous | an error; nothing wider is tried |

## Configuration

```toml
[lifecycle]
enabled = true
repository_id = "payments"
principal = "claude-code"       # who the SDK and stdio act as, unless they are told otherwise
change_principals = ["ci"]      # may report merges, besides reviewers
max_context_tokens = 840        # at most this much, whatever a host asks for
max_items = 6
timeout_ms = 2000
retention_days = 90             # of closed tasks, receipts and request ids
verified_findings = false       # true in the profile "standard"
```

`sidecar`, `access_policy`, `principal_scope` and `witness` mean the same as in
`[knowledge]`, whose values are used if that is enabled.

## The ledger

`.ncp/lifecycle.db` has bindings, tasks, receipts, request ids, and what is known about
findings and facts: ids, digests, counts, paths, symbols and evidence references; with
`verified_findings` also subjects, runs and verifications. It
holds no text of a prompt, a finding or an answer. Of a published fact it has the
significant words, to find it by, and drops them when the fact is revoked. It is a file of its own: the NCP store has no new table
and no migration, so an older package can go on with it. The ledger is migrated by the
first process that opens it; a package that is older than the ledger refuses it.
