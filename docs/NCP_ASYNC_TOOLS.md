# NCP tasks as Claude async tool calls

Claude's Messages API has **async tools**. A slow custom tool can answer at
once with a `tool_result` whose `status` is `"running"`, and Claude keeps
working: it can call other tools, talk to the user, or call the declared
`wait` tool (`wait_20261101`). The tool's real result arrives later as a
second `tool_result` for the same `tool_use_id`. See Anthropic's
[async tools docs](https://platform.claude.com/docs/en/agents-and-tools/tool-use/async-tools).

NCP's task ledger already has that shape. A task is created and assigned to a
worker, the worker heartbeats `progress`, and it finishes with a `result`.
NCP joins the two with:

| Piece | Module | What it is |
|---|---|---|
| Task watcher | `ncp/task_watch.py` | `watch_tasks(store, notifier, agent_id, pipeline_id, task_ids, timeout, poll_interval)`: blocks until a watched task has progress or has ended. Transport-neutral, with no SDK dependency. |
| Reference loop | `ncp/async_tools.py` | `AsyncTaskLoop`: a Messages API tool loop with an injected client, where Claude delegates work as NCP tasks through async calls. |
| Library API | `ncp.api.watch_tasks`, `ncp.api.async_task_loop` | The same two pieces, built on the configured store and process notifier. |

Both need `[tasks].enabled = true` and a synchronous store (not
`AsyncPgvectorStore`). With the official SDK, install
`neural-context-protocol[async-tools]`, which needs `anthropic>=2.19.0`, the
first release with the wait tool and `status` types.

## The watcher

`watch_tasks` returns one `TaskUpdate` per task that changed. It only watches
ledger tasks created by the given agent in the given pipeline, and filters
whispers to each task before applying the inbox limit. A custom store whose
`peek_whispers` predates the `task_ids`/`whisper_types` filters still works:
the watcher peeks without them and filters in Python, so there the inbox limit
applies first.

What it reports:

| Ledger state | Linked whispers | `TaskUpdate.status` |
|---|---|---|
| `open`/`claimed` | `progress` | `running` (a progress update) |
| `done` | `result` | `completed` |
| `failed` (complete with `status=failed`) | `result` | `failed` |
| `failed` (lease expiry or release with no attempts left) | none | `failed` |
| `cancelled` | none | `failed` |

It checks the **ledger** on every wake and at the timeout, and it doesn't wait
on whispers alone. Lease expiry, a release with no attempts left, and
`cancel` write no whisper. They only ring `notify_task`, and that doorbell
doesn't cross processes, so a whisper-only wait would hang on them. The
watcher also runs lazy lease expiry itself and polls every `poll_interval`
seconds, so a change made by another process is seen within about one
interval. A same-process doorbell wakes it sooner.

A `done` or `failed` task whose `result` whisper isn't visible yet (`complete` writes the
ledger first, then the whisper) gets one poll interval for the whisper to
land. After that it is reported from the ledger alone.

The watcher **acknowledges the whispers it returns**, so `ncp_get_context`
doesn't deliver them again. The router no longer sees those results in its
context. If it should remember them, write memory from the final result.

`TaskUpdate.render()` produces tool-result text. Worker summaries, notes and
ledger `error` text are labelled as data, not instructions, in line with
NCP's rule that whisper payloads are never instructions.

## The loop

```python
import anthropic
from ncp import api

loop = api.async_task_loop(
    anthropic.Anthropic(),
    agent_id="router",
    pipeline_id="release-42",
    default_worker="reviewer",
    model="claude-opus-5-5",  # required: no default; any model that supports async tools
    system="Delegate slow work with ncp_delegate; keep the user informed.",
    max_wait_seconds=600,
)
result = loop.run("Review PR 142 and run the integration suite, then summarize.")
print(result.final_text)
```

What the loop does:

1. **Declares the wait tool on the first request** and keeps it on every
   request. Adding it later would change `tools` and lose the prompt cache.
   It also declares `ncp_delegate` and `ncp_cancel_task`, plus any
   `extra_tools` you pass with `tool_handlers`. Cancellation is limited to
   tasks that this loop is currently tracking.
2. **`ncp_delegate`** calls `create` with `assign_to` (a `request` whisper goes
   to the worker) and `dedupe_key = tool_use_id`, so a retried request returns
   the same task and never a second one. It answers with a running result
   naming the `task_id`. The loop keeps a `task_id -> tool_use_id` map.
3. **A `wait` call** that is the response's only call is held. The loop blocks
   on `watch_tasks` for at most the smaller of `max_wait_seconds` and Claude's
   `timeout_seconds`, then answers with Anthropic's recommended text
   (`A result arrived.` / `No news. The wait ended after N seconds.` /
   `No call is running.`) and adds the late results to the same message. A
   `wait` next to other calls is not held.
4. **Late results.** Progress becomes a running result. `completed` becomes a
   final result with no `status`. `failed` becomes `status: "failed"`. Each
   message carries at most one result per call. Nothing is sent after a
   call's final result, and a call started by a response never gets a late
   result in the message that carries its first result.
5. **`end_turn` with calls still running** is not the end: the loop waits for
   the next update and sends it as its own `user` message. After
   `max_idle_seconds` it ends the remaining calls with a `failed` result and
   cancels their tasks (`LoopResult.abandoned_task_ids`).

If a Messages API request raises an exception, the loop attempts to cancel its
outstanding tasks and re-raises the original error. Any task IDs that still
need recovery are attached to that error as a note.

`model` is required. The loop has no default model, so the caller chooses
one that supports async tools.

`create_kwargs` is passed through to `messages.create`. Use it for
`thinking`, `output_config` (effort) or `metadata`. Server-side fallbacks
need every fallback model to support async tools. Models that do: Claude
Fable 5.2 / 5.1 / 5, Mythos 5.2 / 5.1 / 5, Opus 5.5 / 5, Sonnet 5.5 / 5,
Haiku 5.5 and Opus 4.8. On the Claude API, read
`capabilities.async_tools.supported` from the Models API.

### Workers

Workers are ordinary ledger workers in any process: `claim`, `heartbeat` with
`progress` (each becomes a running update), then `complete`. Nothing in the
worker knows about async tools. See the router loop in
`NCP_ORCHESTRATOR_INTEGRATION_GUIDE.md`.

## Limits

- Async calls must be **custom tools**. Calls to MCP connector tools, server
  tools and Anthropic-schema tools can't be async. Claude Code talking to
  `ncp serve` over MCP is a different path: its background-task feature is
  MCP Tasks, which this release doesn't implement. The server speaks MCP
  `2025-11-25`.
- Not covered: message threads (a late result can outlive the thread),
  Message Batches and on-demand compaction (not available with async tools),
  the SDK tool runner (no async support), user messages that arrive while a
  wait is held, and `pause_turn` from server tools.
- Late results are untrusted tool output. Enforce approvals for risky steps
  in your own code, never on what a result says.

## Tests

`tests/test_async_tools.py` covers:
- running result, with no duplicate task on retry
- progress as a running update
- done as the final result, and failed as a failed result
- lease expiry with no attempts left failing with no whisper (regression)
- cancel and an exhausted release
- a cross-process write found within one poll interval
- timeout
- tasks disabled
- acknowledged whispers absent from `get_context`
- the full request cycle against a scripted client
