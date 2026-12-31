# Profiles, and what is on

`[experience] profile` says which defaults a project starts from. It is separate from
`[tools] profile`, which only picks the MCP tools that are advertised.

| Profile | For | What it does |
| --- | --- | --- |
| `legacy` | every project without the table | nothing: the defaults of the package, and every opt-in and opt-out as it was |
| `standard` | new repositories | a fixed token budget; repository memory and [verified findings](../intelligence/findings.md) between the registered harnesses of a bound repository |
| `advanced` | trying something out | the same as `standard`, and the experiments that are named may run |

- **What you set yourself wins**, in the file or the environment. A profile fills in only
  what nobody configured. `[lifecycle] enabled = false` stays false.
- **A profile grants nothing.** Access rules, holds, reviewers and the binding are checked
  as before. It never turns on a provider that costs money, and global facts are published
  by a reviewer only.
- Without a bound repository, `standard` has no repository memory. `ncp lifecycle status`
  says so.
- A profile that does not exist is refused when the configuration is read.
- An installation or an upgrade of the package writes no file.

## A new repository

`ncp lifecycle setup` writes `profile = "standard"` if NCP has kept nothing here before:
no table `[experience]`, `[lifecycle]`, `[knowledge]` or `[intelligence]`, no ledger or
sidecar, no mark in the store, and a store without chunks and turns. Any other project is
bound and otherwise left as it is. If it cannot tell, because the store does not answer,
nothing is written. Repeating the set-up changes nothing.

## An existing project

```bash
ncp lifecycle migrate                 # shows what "standard" would change; writes nothing
ncp lifecycle migrate --apply         # edits the table [experience], and nothing else
ncp lifecycle migrate --rollback      # the same bytes as before, or only that table if the file was edited since
```

The preview has the settings before and after, those that stay because you set them, the
exact edit, and what stands in the way (exit status 1): no valid binding, no
`[principals]`, or an experiment in use that the new profile would stop. Restart servers
and harnesses after `--apply` and after `--rollback`. The ledger and the store are not
touched by either; findings and verifications that were recorded stay.

## Experiments

Each needs all three: `profile = "advanced"`, its name in `[experience] experiments`, and
the switch itself. The name is the authorization, the switch the configuration; one
without the other does nothing, and `status` says which is missing.

| Name | |
| --- | --- |
| `budget.adaptive_allow_expand` | the adaptive budget may be larger than `context_token_budget`, so a call may cost more |
| `intelligence.candidate_enabled` | a request may try the [candidate budget](../intelligence/README.md) |

Under `legacy` both work as they always did, without a name.

## What is in force

`ncp lifecycle status` has `experience`: the profile, and for each setting its value, where
it came from (`file`, `environment`, `profile`, `default`, `policy`) and why. No path,
address or token is in it.

## Controls of phases 1 to 8

What exists, and what this phase does about it. "Decides" is who can turn it on or use it:
the operator edits the configuration, a reviewer has the capability `verify`. A test keeps
the defaults and the names of the tests in this table true.

| Phase | Control and default | Set up with | Needs | Side effects | Decides | Cost | In `standard` | Test |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | dependency contracts and holds: no switch, nothing until a sidecar is created | `python -m ncp.consistency` | a sidecar | writes to the sidecar; a hold hides chunks from protected reads | operator; reviewer for a release | local | on for the shared pipeline, by the set-up | `tests/consistency/test_consistency_quarantine.py::test_release_and_retire_need_a_current_reviewer` |
| 1 | the maintenance worker: only when it is run | `python -m ncp.consistency` | a sidecar | opens and ends holds | operator | local | not run | `tests/consistency/test_consistency_maintenance.py::test_dry_run_is_the_default_and_changes_nothing` |
| 2 | insights: independence, coverage, regret, debt; only when it is run | `ncp knowledge`, `python -m ncp.insights` | a store | none, it reads | operator | local | not run | `tests/insights/test_a2_ablation.py::test_no_calibration_production_write_or_live_provider_by_default` |
| 3 | `knowledge.enabled = false` | `[knowledge]` | sidecar, `[principals]`, access policy | every tool of NCP reads through the guard; others disappear | operator | local | as configured | `tests/integration/test_interfaces.py::test_off_by_default` |
| 4 | `knowledge.strict_checks = false` | `[knowledge]` | `knowledge.enabled` | slower checks of a running answer | operator | local | as configured | `tests/integration/test_checks.py::test_a_check_reads_each_fact_once` |
| 4 | `knowledge.witness = "store"` | `ncp knowledge witness` | `knowledge.enabled` | an older copy of a sidecar is refused | operator; reviewer after a recovery | one small write | as configured | `tests/integration/test_witness.py::test_an_older_copy_put_in_place_by_hand_is_refused_by_a_new_process` |
| 5 | publication of a branch: only on an approval | `python -m ncp.consistency` | a reviewer's approval | writes to a shared pipeline, once | reviewer | local | not used | `tests/integration/test_publication.py::test_a_killed_publication_is_finished_once` |
| 6 | `knowledge.changes.enabled = false` | `[knowledge.changes]`, `ncp knowledge feed on` | `knowledge.enabled` | sidecar schema 2, which older packages refuse | operator and reviewer | local | as configured | `tests/consistency/test_consistency_changes.py::test_off_by_default_and_then_nothing_is_written` |
| 6 | `drift.drift_computed_enabled = false` | `[drift]` | recorded turns | a computed drift score replaces the reported one | operator | local; embeddings if chosen | as configured | `tests/test_drift.py::test_disabled_use_embeddings_never_touches_adapter` |
| 7 | `contract_set_id` and `query_text`: no switch | – | – | fields that older clients ignore | – | local | same | `tests/integration/test_contract_set.py::test_only_a_valid_answer_has_one` |
| 7 | `intelligence.enabled = false` | `[intelligence]` | workspace and project | a ledger of ids and counts | operator; `record_outcome` to report | local | as configured | `tests/intelligence/test_intelligence_trace.py::test_nothing_changes_while_it_is_off` |
| 7 | `intelligence.candidate_enabled = false` | `[intelligence]`, `[experience]` | `intelligence.enabled`, `advanced` | a request may get a smaller budget | operator, twice | may save tokens | off | `tests/lifecycle/test_lifecycle_profiles.py::test_an_experiment_needs_the_profile_its_name_and_its_switch` |
| – | `budget.adaptive_budget_enabled = true` | `[budget]` | – | the budget shrinks for easy turns | operator | saves tokens | **off**, unless it is set | `tests/lifecycle/test_lifecycle_profiles.py::test_standard_fixes_the_budget_unless_somebody_set_it` |
| – | `budget.adaptive_allow_expand = false` | `[budget]`, `[experience]` | `advanced` | the budget may grow | operator, twice | more tokens | off | `tests/lifecycle/test_lifecycle_profiles.py::test_an_experiment_needs_the_profile_its_name_and_its_switch` |
| 7.6 | `lifecycle.enabled = false` | `ncp lifecycle setup` | binding, `[principals]`, sidecar, ledger | receipts in the ledger; findings as private chunks | operator | local; at most 840 tokens a turn | **on** once the repository is bound | `tests/lifecycle/test_lifecycle_contract.py::test_switched_off_it_is_not_there` |
| 7.6 | reviewed publication: only by a reviewer | `ncp lifecycle review` | a reviewer's token | a global chunk that ordinary reads see, too | reviewer | local | same | `tests/lifecycle/test_lifecycle_hosts.py::test_set_up_review_and_status_from_a_plain_project` |
| 7.6 | `lifecycle.change_principals = []` | `[lifecycle]` | `lifecycle.enabled` | these may report a merge, which withdraws facts | operator | local | same | `tests/lifecycle/test_lifecycle_knowledge.py::test_only_a_reviewer_or_a_named_principal_reports_changes` |
| 8A | `experience.profile = "legacy"` | `ncp lifecycle setup`, `ncp lifecycle migrate` | – | defaults only | operator | none | – | `tests/lifecycle/test_lifecycle_profiles.py::test_without_the_table_nothing_changes` |
| 8A | `lifecycle.verified_findings = false` | `[lifecycle]`, `[experience]` | `lifecycle.enabled` | three tables in the ledger; findings of one task may be offered to another that may read them | operator; the receiver checks each | local; no model is called | **on** once the repository is bound | `tests/lifecycle/test_lifecycle_findings.py::test_switched_off_the_contract_is_what_it_was` |

### For a later review

Found while going through the defaults, not changed here because they are no part of
phase 8:

- `calibration.auto_on_outcome = true`: a reported outcome moves the trust of chunks by
  itself. It is bounded and never makes anything verified, but it is an automatic change.
- `consolidation.enabled = true` and `retrieval.edge_expansion = true` change what
  ordinary retrieval returns. Lifecycle contexts use neither.
- `embedding.enabled = true` costs money only with `provider = "openai"`, which nothing
  here sets.
- `knowledge.enabled` stays off in `standard`: it takes tools away from a project that
  uses them. Lifecycle reads are protected without it.
