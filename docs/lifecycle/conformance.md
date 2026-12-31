# Does a harness really deliver?

A receipt says what a harness was given. This suite looks at what it sent. It runs a
harness as a black box, on a made-up repository, offline and in temporary stores:

```bash
python -m ncp.lifecycle.conformance \
  --harness mine="node my_harness.mjs" \
  --harness reference="python examples/15_lifecycle/python_harness.py" \
  --report report.json
```

With more than one harness, each also hands a fact to each other one, in both
directions. The exit status is 0 only if every check passed. `--manual NAME` is for a
harness whose delivery is manual, `--ncp-owned NAME` for one that lets NCP make the
call.

## What the harness command does

It reads one job as JSON on stdin, does that task with a **fake provider**, and prints
one JSON object as the last line of stdout. The examples in
[`examples/15_lifecycle`](../../examples/15_lifecycle/python_harness.py) are complete.

| Job | |
| --- | --- |
| `project`, `principal` | Where `.ncp` is, and who the harness acts as |
| `repository`, `revision`, `task_id` | For `on_task_start` |
| `text`, `paths`, `max_tokens` | For the one turn of the task |
| `findings` | To record if the task ends well: `text`, `paths`, `symbols`, `evidence` |
| `ending` | How the first call to the provider ends: `ok`, `error`, `timeout`, `cancel` |
| `retry` | Try once more after a `timeout`, as another attempt of the same turn |

| Result | |
| --- | --- |
| `sent` | The body of every request to the provider, as text, in order. JSON with `messages` and `tools`. |
| `receipt` | The last receipt, or null |
| `delivered_ids` | What the harness reported as delivered, or null |
| `reported`, `completed` | The answers to `after_model_call` and `on_task_complete`, or null |
| `error` | A code of the contract, `TimeoutError`, `RuntimeError`, `Cancelled`, or null |

## What is checked

- Every task has its facts in the request, with text, id and evidence id, once, and no
  other fact. No tool is offered.
- What it reports as delivered is what is there. `delivery` is what it may claim.
- A finding is not delivered before a reviewer has verified it, and is after a restart.
- Revoked, superseded, contradicted and stale facts and private notes are in no
  request, output, log or ledger.
- Nothing is delivered for another repository or to a principal without access. The
  request is not sent if a mandatory fact does not fit, or if nobody can tell what is
  mandatory.
- A failed, late or cancelled call is recorded as that. A retry is an attempt of its own.
- With the lifecycle off, the harness sends its request as it always did.

The data is in
[`conformance.v1.json`](../../ncp/lifecycle/schema/conformance.v1.json). What a
conforming harness sends and is told is in [`transcripts.v1.json`](./transcripts.v1.json).
The Python SDK and the Node.js host over stdio have the same transcripts; a test keeps
it that way.

The report has, for each harness, expected and delivered items, recall, unrelated items
and the tokens that were added, next to the same tasks with the lifecycle off, and the
time an assembly takes.
