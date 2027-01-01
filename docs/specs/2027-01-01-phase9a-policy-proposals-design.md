# Phase 9A — Draft a policy from verified incidents

Status: implemented for synthetic cohorts, off by default. [The guide](../intelligence/policy.md)
is the contract; this says why. The first draft of it (`ff81232`) had a model in memory instead of
code. It is gone: the fixtures now come from the service itself.
Read against NCP `97e1623` and Sarathi `8504ff9`.

## What the review of the draft changed

| The draft | Now |
|---|---|
| A new version made the one that runs look stale, so it could not be undone | What runs in a scope is kept with its approval, apart from the latest version. Its rollback is checked against that |
| A known record was answered before its sender was checked | Token, capability and scope first. A stranger learns and changes nothing |
| A policy whose evidence was gone ran on until somebody undid it | Execution in its scope freezes. What is deployed stays on record until a rollback is reported |
| A refused activation was only refused | Kept as a violation, both sides told, the scope frozen until Sarathi has looked |
| 2 to 6 of the open decisions | `policy_event` is a kind of its own; three fresh runs after a rejection; the threshold is 3 and at least 2; the owner revises, others suggest |
| How a human is proven | The owner has a token with `decide_policy`, Sarathi one with `report_policy`, and nobody has both |

## What the review of the code changed

Round 1 on `9f0708f`. Each of these has a test on both stores.

| `9f0708f` | Now |
|---|---|
| An activation had to fit the policy in force, but not the one it was approved for | Approved base, draft, report and policy in force have to be the same. Another policy in force voids the approval |
| A second activation cleared the freeze that a refused one had caused | Only `observed` or the rollback of what runs does |
| A late activation was judged by the time it gave itself | NCP's clock counts as well when a report first arrives |
| An edit took in the runs of a rejected draft again | An incident keeps which proposal spent it. Draft, edit, approval and recheck all leave it out, and a version of the old proposal that still runs keeps it |

Found while fixing these: a refused activation that was sent again after the scope was reconciled would have
been taken as new. It now gets its first answer for good.

**To agree with 9B:** the event `observed` is new. Without it Sarathi could not tell NCP what it has
found after a refused report, and the scope would stay frozen.

Also settled in the code: an approval is for the exact incidents it names, so another report of
the same run does not replace one that is withdrawn.

## What there was, and what was missing

| Need | Before | Gap |
|---|---|---|
| Proposal and decision records | `ncp/intelligence/records.py` refuses both kinds as reserved | Models, and a `policy_event` |
| Keep additive fields | The same file ignores and drops them | Keep them beside the record |
| One identity per record | `ncp/intelligence/ledger.py` dedupes by principal, pipeline, task **and run** too | A decision sent again from a new run would count twice. Key: workspace, project, pipeline, kind, `record_id` |
| History that stays | The same ledger trims its oldest rows | Not a place for decisions |
| One draft in a race | `improvement_attempts` (migration 020) has random ids and no uniqueness | A partial unique index on the group of open proposals |
| Frozen versions | `update_improvement_attempt` (`ncp/stores/sqlite.py:1686`) overwrites text and files | A table whose rows are never updated |
| Valid transitions | Any of four statuses can follow any other; `applied` is approval and activation in one | States of its own |
| Actor, owner, expiry, rollback version, scope by project | No such columns | New columns |
| Confirm, revoke and expire an incident | `ncp/lifecycle`: reviews, revocation, expiry, conflicts | Reuse it. Add the incident's details |
| Count independent incidents | `origins()` (`ncp/lifecycle/findings.py:560`) | **Does not fit, see below** |
| Two hosts | One lifecycle ledger per store; a second host's is refused | Proposals go in the store and not in a sidecar |
| Recheck on a change | Change feed, off by default | Use it as a hint; the fresh read decides |
| Sarathi: approve apart from activate | `ProposalReviewStore.accept` (`src/evolve.py:834`) writes the policy file at once and records no actor | 9B has to split it |
| Sarathi: history | `NCPImprovementTracker` maps its proposal id to `attempt_id` and `problem_id` | Keep both ids as references. Old attempts stay readable and are not turned into proposals |

`origins()` joins reports that share a file. Given three reports of three
different runs, it counts 3 with evidence in three files and 1 with evidence in the same file. Three
deployments that fail the same checklist would be one incident, and F06 would never draft.
It is right for findings, so it should stay, and incidents need an origin of their own.

These gaps needed one migration, `026`.
