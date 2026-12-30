# Following changes (experimental)

`ncp_knowledge_changes` tells a client which of its own tasks to look at again.
A client that asks it before its next step finds out that a task rests on
something outdated before it calls a model, not after.

It is off unless you turn it on, reads only, and decides nothing. **An event is no
permission** to read evidence or to write. Before a consequential step, check the
live contract, with or without this feed: `ncp_knowledge_status` with `task_id`, or
`guard.validate(task)`.

## Turn it on

It needs a [project with `[knowledge]`](README.md#a-whole-project) whose sidecar is
[enrolled with a witness](README.md#recovering-a-sidecar). Without one, nobody would
notice an older copy of the sidecar, and its cursors would look valid.

```toml
[knowledge.changes]
enabled = true                  # offers the tool, with the standard and full profile
max_events = 10000              # kept for each principal and pipeline
max_age_seconds = 604800        # 7 days
expiry_horizon_seconds = 900    # warn this long before a deadline
drift_threshold = 1.0           # see "Warnings"
drift_readings = 3
```

**Upgrade every process that writes to the sidecar first**, workers included, and stop
the ones with an older version. One that is still running does not record its changes.
Then a reviewer turns the recording on, for every pipeline of the sidecar:

```bash
ncp knowledge feed on --principal rita --pipeline pipe
python -m ncp.consistency maintain --apply --every 5 ...      # the worker, see docs/consistency/maintenance.md
```

`feed on` takes over `max_events` and `max_age_seconds` as they are then. Run it again
after changing them. Every `feed on` makes all clients check their tasks once.

## The contract, version 1

| Argument | |
|---|---|
| `pipeline_id` | required |
| `cursor` | `next_cursor` of the last page you have handled; leave it out, or `null`, to start |
| `limit` | 1 to 100, default 50 |

```json
{"version": 1, "pipeline_id": "demo-kafka",
 "events": [{"event_id": "ev11", "task_id": "size", "kind": "source_changed", "signal": "recheck",
             "revision": 8, "reason": "revision_changed", "observed_at": "2026-12-29T18:00:00Z"}],
 "next_cursor": "c11", "has_more": false, "resync_required": false}
```

| `kind` | `signal` | `reason` | |
|---|---|---|---|
| `source_changed` | `recheck` | `revision_changed` | something the task rests on changed, directly or further up |
| `hold_changed` | `recheck` | `hold_changed` | a hold was placed or lifted; a release needs a fresh check too |
| `contract_changed` | `recheck` | `contract_changed` | registered, renewed, revalidated, retired, found to be stale, or run out |
| `expiry_risk` | `advisory` | `expiry_near` | will run out within the horizon |
| `drift_risk` | `advisory` | `drift_high` | the turns done for the task keep drifting away from it |

`revision` is that of the task's contract when the event was recorded, or `null` if
it is not known. A replacement starts at 1 again, so do not compare it with the revision of
a saved plan: check the task and compare its
[`contract_set_id`](README.md#the-same-agreement). Ids and cursors are opaque: compare them for equality, never by order.

[`changes.schema.json`](changes.schema.json) is the JSON Schema of a page.
`tests/fixtures/knowledge_changes_v1/` has one example each for a first call, a page,
a repeated page, warnings only, two pages, a restore, a refusal and an unknown version;
`tests/consistency/feed_client.py` is a small client that knows nothing else.
`benchmarks/integration/phase6a/` has recorded sessions.

If changes cannot be followed, the answer is `{"available": false, "error": CODE}`:

| `error` | |
|---|---|
| `access_denied` | the principal is unknown or not allowed in this pipeline |
| `cursor_rejected` | not a cursor, or one of another principal, pipeline or project |
| `changes_off` | nobody has turned the recording on |
| `visibility_unavailable` | the sidecar is missing, being replaced, or paused after a restore |

A bad `limit` or `pipeline_id` is an error of the call.

## What a client does

1. Ask with the saved cursor. Refuse a page that is malformed or has another
   `version` as a whole, keep the cursor, and treat every task as unchecked.
2. `resync_required`: check **every** task you follow against its live contract. Save
   `next_cursor` only after all checks were possible, then ask on from there. The cursor
   was taken before your check, so nothing that happens during it is missed.
3. Otherwise go through the events, oldest first. `recheck`: check that task before its
   next step. `advisory`: tell somebody; a warning alone is no reason to stop.
4. Save `next_cursor` once the page is durably handled. If you crash before that, the
   page comes again with the same `event_id`s: leave out what you have seen.
5. Ask again at once while `has_more`.

You get `resync_required` without a cursor, with one from before a restore or a `feed on`,
with one whose events were dropped, and while an impact walk is unfinished: then
the tasks it has yet to reach are not known.

Keep checking a contract before every write even while the feed is quiet. The feed
knows about a change only after a worker has seen it, and it can be off.

## What is recorded

An event is written in the transaction of the change itself, so there is none without
its change and no change without its event. Retrying gives the same `event_id`.
Events are kept for each principal and pipeline, and name a task and nothing
else: no source, no value, no reason a reviewer gave, and nothing about other
principals. Access is checked at the moment of delivery.

Older events are dropped by number when new ones are recorded, and by age when the
worker runs. A client that was away for longer is asked to check everything.

### What is behind an event

```bash
ncp knowledge explain --pipeline pipe --event ev_...
```

`explain(guard, event_id)` returns stored links only, from what changed to the task's
contracts and to chunks and decisions that rest on it, and only between things you may
read now. What you may not read is left out silently. It is not part of the MCP tool.

- **Contracts** are the ones the event is about, with the links they had at that moment.
  Both are kept with the event, so a contract that replaces another, or new evidence for
  the same one, does not change the explanation of an earlier event.
- **Links between chunks, and to decisions,** are as the store has them now. They only
  start at chunks that were behind the event.
- `"complete": false` means the walk behind the event, or this search, was cut short, or
  the event was recorded without its contracts, by a build from before they were kept.
  Such an event is not explained by what the task rests on now.

### Warnings

The maintenance worker looks at the clock, once per contract, contract revision and
deadline: the expiry of the contract, or of a required source, or the age that an
assumption allows it. It reports a deadline within the horizon as `expiry_risk`, and one
that has passed as `contract_changed`, or as `source_changed` if the source itself ran out. A deadline applies when it passes, whether or not
a worker runs: the next check fails.

`drift_risk` needs `[drift] drift_computed_enabled = true`. It is the drift that
`ncp_get_context` measures, for the last `drift_readings` turns of a task that had a
full window of turns before them, all at or above `drift_threshold`. Scores that agents
report are not used. With fewer readings, drift is unknown and nothing is said. The
default of `1.0` means "no word in common with the turns before", three times in a
row. The lexical score is above 0.9 even for turns on the topic, so try a lower
threshold on your own data first; the
[benchmark](../../benchmarks/integration/README.md#following-changes) shows why.

## Going back

- **Stop it**: `ncp knowledge feed off --principal rita --pipeline pipe`, or
  `[knowledge.changes] enabled = false` to take away the tool alone. Events, holds,
  contracts and the witness stay as they are, and all checks go on.
- **An older package**: `ncp knowledge feed remove ...`, then remove the
  `[knowledge.changes]` section, which an older package refuses, and start the older
  version. It could not open the sidecar before `remove`: turning the feed on marks the file
  as schema version 2. The tables stay and are ignored. Everything else about
  [turning protection off](README.md#turning-it-off-again) applies as before.
- **A restore**: protected reads pause, and so does the tool, until a reviewer has run
  `ncp knowledge reopen`. After that, no earlier cursor is continued.

A sidecar on which the feed was never turned on is not changed by the upgrade.

## Limits

- Stop a worker with `SIGTERM` or `SIGINT`, not `SIGKILL`. One that is killed right before a
  commit leaves the sidecar [`unresolved`](README.md#what-a-pause-looks-like): as after a
  restore, reads, writes and this tool pause until a reviewer has run `ncp knowledge reopen`.
  This is not new with the feed.
- Changes made to the store directly are found by the worker, so its interval is the
  delay. See [the latency window](../consistency/contracts.md#the-latency-window).
- One task per event: a change that affects 50 tasks is 50 events.
- Placing a hold may ask for a check of a task that rests on another version of the
  same text. That check then finds nothing.
- Events of tasks that have ended stay until they are dropped by number or age.
