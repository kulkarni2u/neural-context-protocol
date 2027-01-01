# Five minutes to repository memory

You need Python 3.11 or later, git, and a repository. No model is called here.
To only watch it work: `python examples/15_lifecycle/demo.py`.

## 1. Bind the repository, once

```bash
cd ~/src/payments
ncp lifecycle setup --repository payments --harness claude-code --harness codex
```

This adds `[lifecycle]` to `.ncp/config.toml` (and `[principals]`, if there are none),
creates the ledger and the consistency sidecar next to the store, and binds the three
to each other. It prints one token for each principal, once. Keep the one of
`reviewer`: it is the only one that can publish. Do not commit `.ncp/`.

A project that has `[principals]` already keeps them. One of them needs the
capability `verify`; name it with `--reviewer`.

```bash
ncp lifecycle status      # "ok": true, or what is wrong and how to fix it
```

## 2. Register the adapter, once per harness

**Python**, around the call that the harness makes anyway:

```python
from ncp.lifecycle import MessagesAdapter, RepositoryMemory

memory = RepositoryMemory.open(principal="claude-code")
adapter = MessagesAdapter()

with memory.task(repo="payments", revision=sha, task_id="PAY-204") as task:
    with task.turn(text=query, max_tokens=500) as turn:
        request = adapter.attach_as_data(messages, turn.context)
        response = provider.send(request, tools=[])
        turn.finish(response, delivered_ids=adapter.sent_ids(request))
```

Give `sent_ids` what the transport really sent, after anything that shortens it.

**NCP makes the call** (`ncp.run`, `ncp.stream`): the same task has `task.run(agent=...,
turn=..., adapter=...)` and `task.stream(...)`. The receipt is `response.receipt`.

**Any other language**: start `ncp lifecycle serve --stdio` as a child process and
write one JSON object on each line.
[`node_harness.mjs`](../../examples/15_lifecycle/node_harness.mjs) is a complete host
without a package.

**Only MCP tools**: `ncp_lifecycle` has the same events. Its delivery is `manual`: a
tool result does not reach the next request unless somebody puts it there.

## 3. Work

A task that ends well can leave a finding:

```python
    task.record("Round money half to even, once, on the invoice total.",
                paths=["billing/rounding.py"], symbols=["round_total"],
                evidence=[{"kind": "test", "ref": "tests/test_rounding.py::test_half_even"}])
```

It is private to that task. With evidence and paths it also waits for a reviewer.

## 4. Verify

```bash
export NCP_REVIEWER_TOKEN=...            # or leave it out and be asked
ncp lifecycle review list
ncp lifecycle review show cand_...
ncp lifecycle review publish cand_... --revision "$(git rev-parse HEAD)" --as-written
```

`--as-written` says that you have read the text and that everybody in the repository
may. Otherwise write it anew with `--statement`. Git has to have the evidence in that
revision.

From now on, a task of any harness in this repository that is about rounding, or about
that file or function, gets the fact in its first request. Other tasks do not.

## 5. After a merge

Git tells NCP which files differ, so a fact whose file or test has changed is withheld
without any report. For a store that has no checkout next to it, and to put the fact
back into the queue, report the merge, for example from CI:

```bash
ncp lifecycle change --from "$OLD_SHA" --to "$NEW_SHA" --principal ci
ncp lifecycle review revalidate fact_... --revision "$NEW_SHA"
```

If nothing has changed since the fact was verified, it stays the fact it is, with its id,
its time and its limit, and the answer says `"decision": "confirmed"`. Any difference, in
the evidence, the subject, the time limit or the reviewer for example, makes a new version
that replaces it. `ncp lifecycle review log` lists every review. A script that may send
the same command twice gives `--request-id`: that counts as one review.

A fact that was published with `--valid-days` ends at that time, whatever is reviewed
meanwhile: a new version ends when the old one would have. Only `--valid-days N`, counted
from now, or `--permanent` changes that, and the answer says `"decision": "renewed"`. Once
its time is over, the fact is not delivered, and `revalidate` and `--supersedes` ask for one
of the two. `valid_until` in the answer, in `review facts` and in `review log` says when it
ends.

`ci` has to be in `[lifecycle] change_principals`. Without `--principal`, the
reviewer's token is used.

## Turn it off

Set `enabled = false` in `[lifecycle]`. `RepositoryMemory.open` then raises
`lifecycle_disabled`, and `serve` answers every request with it. A harness then sends
its request without memory, as both examples do. The store and its memory stay as
they are.
