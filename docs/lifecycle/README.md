# Repository memory across harnesses (experimental)

A harness finishes a task and records what it found. A reviewer checks it. Another
harness, on another day and another ticket in the same repository, then gets the
fact in the request it sends, without a tool call and without a line in the prompt
that asks for it.

This is off unless a project turns it on with `[lifecycle]`. Switched off, NCP reads
and writes exactly what it did before.

## The contract

Five events. A harness reports them; NCP answers. The shapes are in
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
| `empty` | `nothing_relevant`, `budget`, `no_knowledge` | Send the request without it. |
| `degraded` | `timeout`, `outage` | Send the request without it. Memory could not be asked. |

If something that *must* be in the context is missing or does not fit, the answer is
an error with `"blocks_dispatch": true`. Do not send the call.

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
| `mandatory_unavailable` |  | yes | Something that must be in the context cannot be shown. Do not send the call. |
| `mandatory_over_budget` |  | yes | What must be in the context does not fit the budget. Do not send the call. |
| `memory_unavailable` | yes |  | The store or the ledger cannot be used now. |
| `internal_error` | yes |  | A defect. The log on stderr has its kind. |

## The ledger

`.ncp/lifecycle.db` has bindings, tasks, receipts and request ids. It holds ids,
digests and counts, no text. It is a file of its own: the NCP store has no new table
and no migration, so an older package can go on with it. The ledger is migrated by the
first process that opens it; a package that is older than the ledger refuses it.
