# Phase 9A — Draft a policy from verified incidents

Status: **draft for review. Nothing here is implemented, and nothing in `ncp` imports it.**
Work on production paths starts only after the Phase 8.5 gate is released.
Read against NCP `97e1623` and Sarathi `8504ff9`.

NCP owns proposals. Sarathi owns replay, human review and activation. NCP mirrors the
result for the audit. Only the owner named in a proposal can authorize it.

| File | |
|---|---|
| `f06_policy_change.json` | The F06 story, step by step, with the answer to each step |
| `negative_cases.json` | 21 single records and the answer each has to get |
| `digest_vectors.json` | Two payloads, their canonical bytes and digest |
| `proposal.v1`, `decision.v1`, `policy_event.v1` `.schema.json` | Shapes |
| `draft.py` | A model of the rules in memory. It writes the files above; `--check` compares them |

Codex can mock against these files now. Names and bytes can still change until both sides
agree. After that they move to `tests/fixtures/intelligence_v1`, where the manifest gives the
checksums. They are not there yet on purpose: that folder is published, its test refuses a
file the manifest does not list, and the manifest reserves F06 for this phase.

## The contract

### Canonical bytes and digest

`sha256(json(["ncp-policy-proposal/1", payload]))`, where `json` is

- keys sorted by code point, no whitespace, everything outside ASCII as `\uXXXX` in lower case
  (surrogate pairs above U+FFFF), no Unicode normalization;
- whole numbers only, at most 2^53 − 1. A float has more than one spelling;
- times in UTC as `2027-02-01T00:00:00.000000Z`;
- `incident_ids` and `evidence_refs` sorted and without repeats. Anything else is refused, not sorted.

This is what `ncp.consistency.state.digest` does already, so NCP needs no second serializer.
`draft.py` writes the bytes out by itself and compares. A short JavaScript program gave the
same two digests.

The digest covers **exactly the fields of `proposal.v1`**, among them `proposal_id`, `version`
and a `scope` that repeats workspace and project. The envelope is not covered, so the scope in
the payload has to fit it, else `scope_conflict`. A field the receiver does not know is kept
beside the record, shown as not covered, and gives no authority. A field that should decide
something needs `schema_version` 2.

### Records

- **`proposal`**, NCP → Sarathi. Each version is written once. An edit makes the next version and
  puts the proposal back to draft. Earlier versions and their decisions are history.
- **`decision`**, Sarathi → NCP: `approve`, `request_revision` or `reject`. `approve` needs a
  `replay_id`, and one replay counts for one digest.
- **`policy_event`**, Sarathi → NCP: `activated`, `rolled_back`, `retired`. The brief asks for these
  apart from decisions, but only `proposal` and `decision` are reserved. **This third name has to be agreed.**

`rule.applies_when` lists conditions that all have to hold. `requires` names the evidence.

### What counts as one incident

`origin_run_id` is the run the incident first happened in; a retry keeps it. Counted are
distinct origins among incidents that are confirmed, in the same group, whose rule was missing.
Not counted: a mirror (even if its original is unknown or withdrawn), and anything unverified,
revoked, expired or in conflict. If the rule was there and did not run, the answer is
`code_fix` and no proposal.

A group is root cause, workflow, environment and evidence revision within one workspace and
project. It has one open proposal at most. A fourth incident gets the id of that proposal and
makes no version.

### When evidence goes

NCP marks the proposal ineligible and tells Sarathi. It changes no policy. The message can be
late or lost, so before it activates, Sarathi **asks** NCP again. In `f06_policy_change.json`
the policy is already active when r2 is withdrawn: it stays active until the owner rolls it back.

## What there is, and what is missing

| Need | Today | Gap |
|---|---|---|
| Proposal and decision records | `ncp/intelligence/records.py` refuses both kinds as reserved | Models, and a `policy_event` |
| Keep additive fields | The same file ignores and drops them | Keep them beside the record |
| One identity per record | `ncp/intelligence/ledger.py` dedupes by principal, pipeline, task **and run** too | A decision sent again from a new run would count twice. Key: workspace, project, pipeline, kind, `record_id` |
| History that stays | The same ledger trims its oldest rows | Not a place for decisions |
| One draft in a race | `improvement_attempts` (migration 020) has random ids and no uniqueness | A partial unique index on the group of open proposals |
| Frozen versions | `update_improvement_attempt` (`ncp/stores/sqlite.py:1686`) overwrites text and files | A table whose rows are never updated |
| Valid transitions | Any of four statuses can follow any other; `applied` is approval and activation in one | States as in `draft.py` |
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

These gaps need one migration, `026`: incidents, proposals, proposal versions, decisions and events.

## Requirements and tests

"Model" is a step or case in the files here. All of these still need a test of the real
service, on SQLite and on pgvector with Redis.

| Requirement | Model | Test still to write |
|---|---|---|
| Two incidents, no draft; three, one draft | `two_are_not_enough`, `one_draft` | both stores |
| Retries and mirrors | `r1_retry_1..3`, `r1_mirror`, `mirror_of_unknown` | both stores |
| Code fix, not a rule | `rule_did_not_run` | |
| Unverified evidence | `unverified` | also expired, in conflict |
| One draft from two workers | `second_worker` (one after the other) | **two processes at once**, killed between write and answer |
| Retry of a decision, other content | `approve_v1_retry`, `d1_says_something_else` | after a restart and from another run |
| An edit voids the approval | `activate_v2_unapproved`, `activate_v1_late`, `approve_v2_old_replay`, `approve_v2_old_digest` | both stores |
| Actor and owner | `actor_is_not_the_sender`, `sender_is_not_the_owner` | revoked principal |
| Scope and version | `another_workspace`, `scope_in_payload_differs`, `major_version_2` | |
| Evidence withdrawn | `r2_withdrawn`, `evidence_revoked`, `activate_when_evidence_is_gone` | lost message, then fresh read |
| Expiry, policy moved on | `too_late`, `activate_after_expiry`, `policy_moved_on` | with NCP's clock, not the sender's |
| NCP cannot approve | `proposal_handed_in`, `activate_a_draft` | no such method in the service |
| Overlapping or contradicting rules | none | flagged for the reviewer, never resolved |
| Generation off, history readable | `generation_off` | rollback rehearsal |

## Decisions for the owner

1. **How is a human proven?** NCP knows the connection, not the person. If Sarathi connects as one
   principal for everybody, `actor` is only Sarathi's word. Proposed: an owner has a principal of
   their own with a new capability, `decide_policy`. The files assume that. Otherwise NCP's copy is
   an audit note and Sarathi alone authenticates.
2. **The name `policy_event`** for activation, rollback and retirement.
3. **What if Sarathi reports an activation that NCP refuses?** It may have happened. Proposed: refuse
   it, keep it in the audit as a violation, and alert. The model only refuses it.
4. **After a rejection**, may the same incidents draft again? Proposed: no, three new ones are needed.
   The model has no case for it.
5. **The threshold** is 3 and configurable. Proposed: 2 is the lowest value allowed.
6. **Who may edit?** The model lets the owner make a new version. Who may propose an edit is open.

## Order of work once the gate is released

1. Agree on the names and bytes here; publish F06 in `intelligence_v1` and give 9B the commit.
2. Migration 026 and the store methods, both stores.
3. Incidents and grouping, then the one draft.
4. Decisions and events, then the recheck when evidence changes.
5. Race, restart and revocation tests, and the rollback rehearsal. Generation is off by default.
