"""End-to-end CLI, unified report, and storage parity tests for ``ncp.insights``."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from ncp.context_policy import AccessFilter
from ncp.insights.consensus import assess_support, async_assess_support
from ncp.insights.demo import run_demo
from ncp.insights.models import InsightScope
from ncp.insights.report import load_case_and_report
from ncp.insights.snapshot import assert_no_raw_text, capture_snapshot_async, capture_snapshot_sync
from ncp.stores.sqlite import SQLiteStore
from ncp.types import SubconsciousChunk

REPO_ROOT = Path(__file__).resolve().parents[2]
CASE_V1 = REPO_ROOT / "tests" / "insights" / "case_v1.json"


def test_unified_json_and_text_report_from_same_object() -> None:
    report = run_demo(seed=42)
    as_json = report.to_dict()
    as_text = report.to_text()

    assert as_json["consensus"]["roots"] == ["obs_kafka_250_root"]
    assert as_json["consensus"]["status"] in {"CORRELATED", "CONTESTED"}
    assert as_json["consensus"]["independent_count"] == 1
    assert [f["key"] for f in as_json["coverage"]["missing"]] == ["kafka.broker_disk_headroom"]
    assert as_json["regret"]["exclusion_stage"] == "rank"
    assert as_json["regret"]["claimed_saving"] is True
    assert as_json["portability"]["recommendation"]["variant_id"] == "var_facts_500"
    assert as_json["portability"]["abstention"]["abstained"] is True
    assert len(as_json["debt"]["issues"]) >= 1
    assert_no_raw_text(as_json)

    # Plain-text summary comes from the same result object
    assert as_json["portability"]["recommendation"]["variant_id"] in as_text
    assert as_json["portability"]["abstention"]["fallback_reason"] in as_text
    assert as_json["coverage"]["report_key"] in as_text


def test_cli_demo_and_report_commands() -> None:
    demo_proc = subprocess.run(
        [sys.executable, "-m", "ncp.insights", "demo", "--seed", "42", "--format", "json"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    demo_payload = json.loads(demo_proc.stdout)

    rep_proc = subprocess.run(
        [sys.executable, "-m", "ncp.insights", "report", "--input", str(CASE_V1)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    rep_payload = json.loads(rep_proc.stdout)

    assert demo_payload["consensus"] == rep_payload["consensus"]
    assert demo_payload["coverage"] == rep_payload["coverage"]
    assert demo_payload["portability"] == rep_payload["portability"]
    assert demo_payload["debt"] == rep_payload["debt"]

    # Text format check
    text_proc = subprocess.run(
        [sys.executable, "-m", "ncp.insights", "demo", "--seed", "42", "--format", "text"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "NCP Insights Report" in text_proc.stdout
    assert "Context Debt Report" in text_proc.stdout
    assert load_case_and_report(CASE_V1).to_dict()["coverage"] == rep_payload["coverage"]


@pytest.mark.asyncio
async def test_sqlite_and_pgvector_parity_equivalent_fixtures(tmp_path: Path) -> None:
    """Test SQLiteStore and (when live Postgres is enabled) PgvectorStore + AsyncPgvectorStore."""
    as_of = datetime(2026, 12, 25, 18, 0, 0, tzinfo=timezone.utc)
    sqlite_store = SQLiteStore(tmp_path / "parity.db")

    chunks = [
        SubconsciousChunk(
            chunk_id="root_p",
            layer="semantic",
            content="Kafka root 250",
            src="tool_result",
            base_trust=0.9,
            verified=True,
            pipeline_id="pipe_parity",
            conditions=["source_event:evt_root"],
        ),
        SubconsciousChunk(
            chunk_id="rep_1",
            layer="semantic",
            content="Copy 1",
            src="agent_inferred",
            base_trust=0.6,
            verified=False,
            pipeline_id="pipe_parity",
            caused_by="root_p",
            conditions=["source_event:evt_rep1"],
        ),
        SubconsciousChunk(
            chunk_id="rep_2",
            layer="semantic",
            content="Copy 2",
            src="agent_inferred",
            base_trust=0.6,
            verified=False,
            pipeline_id="pipe_parity",
            caused_by="root_p",
            conditions=["source_event:evt_rep2"],
        ),
        SubconsciousChunk(
            chunk_id="hidden_p",
            layer="semantic",
            content="Confidential secret",
            src="user_verified",
            base_trust=0.95,
            verified=True,
            pipeline_id="secret_other",
        ),
    ]
    for c in chunks:
        assert sqlite_store.write(c)

    scope = InsightScope(
        scope_id="pipe_parity",
        policy_revision="pol-v1",
        as_of=as_of,
        visible_pipelines=("pipe_parity",),
        access_filter=AccessFilter(pipelines=frozenset({"pipe_parity"})),
    )
    snap_sqlite = capture_snapshot_sync(
        sqlite_store,
        scope_id="pipe_parity",
        policy_revision="pol-v1",
        as_of=as_of,
        access_filter=scope.access_filter,
        visible_pipelines=scope.visible_pipelines,
        pipeline_id="pipe_parity",
    )
    assert all(o.id != "hidden_p" for o in snap_sqlite.observations)
    res_sqlite = assess_support("claim_p", ["rep_1", "rep_2"], scope, store=sqlite_store)
    assert res_sqlite.roots == ("root_p",)
    assert res_sqlite.independent_count == 1
    assert res_sqlite.status == "CORRELATED"

    if os.environ.get("NCP_RUN_PGVECTOR_INTEGRATION") != "1":
        pytest.skip("Live PostgreSQL not configured (set NCP_RUN_PGVECTOR_INTEGRATION=1 and NCP_PGVECTOR_DSN)")

    from ncp.stores.pgvector import PgvectorStore
    from ncp.stores.pgvector_async import AsyncPgvectorStore

    dsn = os.environ["NCP_PGVECTOR_DSN"]
    pg_sync = PgvectorStore(dsn=dsn, table_prefix="insights_parity_")
    for c in chunks:
        pg_sync.write(c)
    res_pg_sync = assess_support("claim_p", ["rep_1", "rep_2"], scope, store=pg_sync)
    assert res_pg_sync.roots == res_sqlite.roots
    assert res_pg_sync.independent_count == res_sqlite.independent_count
    assert res_pg_sync.status == res_sqlite.status

    pg_async = AsyncPgvectorStore(dsn=dsn, table_prefix="insights_parity_")
    res_pg_async = await async_assess_support("claim_p", ["rep_1", "rep_2"], scope, store=pg_async)
    snap_pg_async = await capture_snapshot_async(
        pg_async,
        scope_id="pipe_parity",
        policy_revision="pol-v1",
        as_of=as_of,
        access_filter=scope.access_filter,
        visible_pipelines=scope.visible_pipelines,
        pipeline_id="pipe_parity",
        seed_ids=["root_p", "rep_1", "rep_2", "hidden_p"],
    )
    assert res_pg_async.roots == res_sqlite.roots
    assert res_pg_async.independent_count == res_sqlite.independent_count
    assert all(o.id != "hidden_p" for o in snap_pg_async.observations)
