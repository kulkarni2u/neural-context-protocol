# Retrieval records and outcomes

Experimental and off by default. NCP can tell what it put into a context, by id
and never by text, and take back how the attempt went. Together they show how
much optional material goes unused, and whether a smaller budget would do. This
is phase 7A of the plan shared with Sarathi; the JSON schemas and scenarios both
sides test against are in
[`tests/fixtures/intelligence_v1`](../../tests/fixtures/intelligence_v1/README.md).
The other two records of that contract, `finding.v1` and `verification.v1`, travel
another way: see [Verified findings](./findings.md). So do `proposal.v1`, `decision.v1` and
`policy_event.v1`: see [Policy proposals](./policy.md).

Nothing here changes trust or ranking, approves anything, or replaces a check:
access rules, holds, claims and `contract_set_id` work as before.

## Turn it on

```toml
[intelligence]
enabled = true
workspace_id = "acme"          # required: the scope of every record
project_id = "payments"        # required
# ledger = ".ncp/intelligence.db"
# max_records = 100000         # the oldest go first
# candidate_enabled = false    # see "The candidate budget"
# min_samples = 30
```

While it is off, the tool list and every answer are byte for byte what they were.
While it is on, that is still so for every answer to a request without `trace`.
A `trace` sent to a server where it is off is an error: ignoring `required_ids`
in silence would be worse. A server older than this feature does ignore it, so
**an answer without the key `retrieval` promises nothing about `required_ids`**; use
the fixed path then.

## How the records travel

There is no new endpoint and no new store connection:

| | Transport |
|---|---|
| `retrieval.v1`, NCP to client | the field `retrieval` in the answer of `ncp_get_context`, if the request has `trace` |
| `outcome.v1`, client to NCP | the MCP tool `ncp_intelligence_report` (`standard` and `full` profile) |

Both work over stdio and HTTP. A Python bridge that does not speak MCP gets the
same two from `ncp.mcp.server.make_handlers(store, config=config)`.

The caller comes from the connection: the authenticated principal, the principal
of protected mode, or `local` where there are none. `ncp_intelligence_report`
needs the `record_outcome` capability. An outcome can name only retrievals
that the same principal was given for the same pipeline, task and run.

### Asking: `trace`

| Field | |
|---|---|
| `task_id`, `run_id` | required; `pipeline_id` is required beside `trace` |
| `workspace_id`, `project_id` | optional; an error (`scope_conflict`) if they are not those of the server |
| `task_class` | the kind of task, for example `pr_review.small`; the same as in the outcome |
| `variant` | `deployment` (default): the budget a request without `trace` has. `fixed`: the whole configured budget, the control of a comparison. `candidate`: see below |
| `required_ids` | up to 64 chunks that must be in the context, whole. They take tokens, but no place from the optional ones |
| `remaining_tokens` | what the caller has left. NCP uses the smaller of this and its own limit |

`deployment` is not a fixed budget: with `adaptive_budget_enabled` (the default)
NCP already shrinks the budget of an easy turn. That is why `fixed` exists.

### When required material does not fit

There is no context then, and nothing is cut to make one. Both answers have
`"context": ""` and `"retrieval": null`:

- `"insufficient_budget": {"required_tokens": 612, "budget_tokens": 400}`.
  `required_tokens` is what the agent block and all required chunks need. Ask again
  with more, or with fewer `required_ids`.
- `"required_unavailable": ["chunk-7"]`. Missing, held back, outdated, and not
  allowed for this caller look the same on purpose.

`response_max_tokens` can end in `insufficient_budget` too. The record is never
trimmed to meet it.

`"retrieval": null` beside a context means that there is no record of it, and
`retrieval_error` says why: `ledger_unavailable`, or `unsupported_id` (a chunk whose
id is longer than 512 characters or has control characters). The context is good,
required chunks included. Report such an attempt without that retrieval.

### Reporting: `ncp_intelligence_report {pipeline_id, record}`

| `status` | |
|---|---|
| `accepted` | |
| `duplicate` | the same record, or the same attempt told the same way; fine, so send again after a lost answer |
| `quarantined` | that `record_id` or attempt was reported differently before. The first one keeps counting |
| `rejected` | do not send it again as it is. `error` has the code, `detail` the field; values are never repeated |
| `unavailable` | the ledger could not be written; send again later |

| `error` | |
|---|---|
| `unknown_kind`, `unsupported_major_version` | not known here. Only the integer 1 is version 1 |
| `invalid_record` | a field is missing or wrong |
| `scope_conflict` | workspace, project or pipeline is not that of the connection |
| `unknown_retrieval` | none with that id for this principal, task and run |
| `items_not_retrieved` | an item in `used_ids` or `verified_ids` was not in the contexts |
| `retrieval_mismatch` | another `variant` or `task_class` than the retrieval had |

## The records

The envelope is the same for both, and maps to what NCP already has:

| Field | Type | In NCP |
|---|---|---|
| `kind` | `"retrieval"`, `"outcome"` | |
| `schema_version` | the integer 1 | |
| `record_id` | opaque string | made by whoever writes the record |
| `workspace_id`, `project_id` | opaque string | `[intelligence]` |
| `pipeline_id` | opaque string | the pipeline |
| `task_id`, `run_id` | opaque string | the client's own; not the NCP task ledger |
| `occurred_at` | UTC, `2026-12-30T10:00:00Z`, up to 6 decimals | |
| `payload` | object | |

Opaque strings have 1 to 512 characters and are only compared for equality.
Unknown fields are ignored and never kept. Principal and permissions are not
fields: they come from the connection.

### `retrieval.v1`

| Field | |
|---|---|
| `policy_version` | what decided the selection: the rule and its version, and a digest of the settings it ran with. Changes with any of them |
| `variant` | the one that was applied, which is not always the one asked for |
| `budget_tokens` | the limit of the whole context |
| `estimate_method` | how every token number here was counted |
| `items` | in the order of their rank. `item_id` (chunk), `revision`, `required`, `reason`, `estimated_tokens`, `seen` (the session had it, so it is only referred to), `shortened` |
| `fixed_tokens`, `context_tokens` | the agent block and header alone; the whole context. Agent lists and whispers are in the second but are no items |
| `evicted_count` | found and left out |
| `task_class`, `remaining_tokens` | as asked |

`reason` is one of `required`, `retrieval`, `trust_recency_fallback` (nothing matched
the query), `graph_expansion`, `recent_ref`, `cold_start`, `graph_fact` (shown as
an ontology statement); more may come. `revision` is the token that protected mode
and `source_refs` use where the chunk has one, else `<id>@` and a digest of its
content.

### `outcome.v1`

One record for each attempt.

| Field | |
|---|---|
| `retrieval_ids` | the `record_id` of each context the attempt had; `[]` counts as missing evidence |
| `task_class`, `variant`, `attempt_id` | |
| `result` | `success`, `failure`, `paused`, `escalated`, `cancelled`, `timed_out`. Only the first counts as solved |
| `used_ids`, `verified_ids` | see below. `null`: nobody knows. `[]`: known to be none. Both must be there |
| `retries`, `corrections` | integers |
| `elapsed_ms` | how long the attempt took, in milliseconds; fractions allowed. Required. 0 means that nobody measured it |
| `usage` | `mode` `measured` with `input_tokens` (all of them) and `output_tokens`, and optionally `cache_read_tokens` and `cache_write_tokens`, which are parts of the input; `estimated` with the same and `estimate_method`; or `unavailable` without numbers. A sum that is partly estimated is `estimated` |
| `provider`, `model`, `cache_state` | optional; `cold`, `warm` or `unknown` |
| `evaluation` | only in an experiment: `case_id`, `order` (1 ran first), `split` |

`used_ids` are items the agent is known to have used: read, cited or worked from.
`verified_ids` are items that something other than the agent checked: a test, a
live read, a reviewer. **That an item was in the context does not make it used.** A
client that knows only what was delivered sends `null`; if it sent all delivered
ids, nothing would ever look unused and every comparison would be worthless. Both
name items of the retrievals only: what an agent got by `ncp_fetch` is not in them.

Planning, verification and retries belong in `usage`. Their shares may be sent as
more fields; NCP ignores them.

## Trust stays out of it

`ncp_record_outcome` is still what moves trust. These records are in a file of
their own (`ledger`, readable by its owner only), which calibration and ranking
never read. An attempt with `evaluation` does not even teach the candidate.

## The candidate budget

With `candidate_enabled = true`, a request with `variant = "candidate"` gets the
adaptive budget (the calculation behind `adaptive_budget_enabled`), applied only
to what is left after the agent block, its lists and everything required. It is
never more than the fixed budget. Two things hold it back:

- until `min_samples` successful attempts of that principal and `task_class`, all
  with the fixed budget and a known use, have been reported, it cuts nothing;
- after that it leaves at least the room that 95 % of them needed. An attempt
  needed the room up to the last item that was used, because the budget is
  filled by rank.

The answer explains the size in `recommendation`. Without `candidate_enabled` the
request gets the fixed budget, and the record says `fixed`.

**It is not shown to save anything.** In a
[simulated replay](../../benchmarks/intelligence/README.md) the tokens per success
changed by -6 % to +7 %. Leave it off outside of an experiment.

## Reading the results

```bash
python -m ncp.intelligence [--principal NAME] [--min-saving SHARE --max-success-drop SHARE --max-p95-ms MS]
```

- `unused`: for each task class, the share of optional tokens that successful and
  failed attempts with a known use did not use. Attempts whose use is unknown are
  counted beside it, never as unused.
- `comparison`: `fixed` against `candidate` on the held-out cases both arms ran,
  apart for each task class, provider, model and cache state. Tokens per success
  are all input and output tokens of all attempts, divided by the solved cases.
  `saving` is `1 - candidate / fixed`. Measured and estimated numbers are apart, and
  what cannot be computed is `null`.

Two runs are a pair only if workspace, project, pipeline, `task_id` and `case_id` are
the same, and task class, provider and model as well. So give both arms the same
`task_id`; `run_id` may differ. The same `case_id` in another task is another case.

`verdict` is `exploratory` unless you give all three limits. The owner fixes them
before the experiment, and there is no default:

| Limit | Met if |
|---|---|
| `--min-saving` | `saving`, in measured tokens per success, is at least this share (0.1 is 10 %) |
| `--max-success-drop` | the success rate of `candidate` is lower than that of `fixed` by at most this share |
| `--max-p95-ms` | `elapsed_ms_p95` of `candidate` is at most this many milliseconds |

A value equal to its limit meets it, and the exact numbers are compared, not the
rounded ones that are shown. The time of a case is that of all its attempts in one
arm; the 95th percentile is the nearest rank. It is a ceiling, not a comparison with
`fixed`, whose percentile is shown beside it. The times are what the client sent:
NCP measures none.

`insufficient_evidence` means fewer than `--min-pairs` (30) pairs, usage or a time
that was not measured (`missing_latency` counts such attempts, and the percentiles
are `null` then), missing evidence, a run without its partner, a policy that changed
on the way, or arms that began in different cache states (`mixed`). `meets_limits`
activates nothing.

For a comparison run each case once in each variant, change which one goes first
from case to case, and give every run its own `session_id`. A retry is another
`attempt_id` in the same run. A case that one variant ran more often is left out and
counted in `unpaired_runs`.

## Going back

Each step is enough by itself, takes effect when the server restarts, and loses
no knowledge:

1. `candidate_enabled = false`: every candidate request gets the fixed budget.
2. `enabled = false`: `trace` and the tool are gone. A client that still sends
   `trace` gets an error, so turn it off there first.
3. Delete the file in `ledger`: the records are gone, and nothing else.

## Limits

- One server, or several on one machine: the ledger is a local SQLite file, also
  when the store is pgvector.
- Token numbers in a retrieval are estimates (`estimate_method`), without the
  provider's own overhead.
- A guarded context is recorded as it was when it was put together. A source that
  is withdrawn later does not change the record.
- `trace` does not reach `ncp_fetch`: what an agent fetches itself is in no record.
