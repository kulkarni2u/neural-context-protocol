from __future__ import annotations

import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_readme_positions_host_native_memory_as_complementary() -> None:
    text = (ROOT / "README.md").read_text()
    subsection = text.split("### Host-native memory", 1)[1].split("-----", 1)[0]

    assert "scope varies by provider" in subsection
    assert "may be machine-local or more broadly synchronized" in subsection
    assert "shared repo/runtime agent-to-agent channel" in subsection
    assert "with a shared backend" in subsection


def test_dev_up_script_and_makefile_target_are_present() -> None:
    script = ROOT / "scripts" / "dev_up.sh"
    makefile = ROOT / "Makefile"

    assert script.exists()
    assert os.access(script, os.X_OK)
    script_text = script.read_text()
    assert "scripts/infra_up.sh" in script_text
    assert "MigrationRunner" in script_text
    assert "python3 -m pytest" in script_text

    makefile_text = makefile.read_text()
    assert "dev:" in makefile_text
    assert "scripts/dev_up.sh" in makefile_text


def test_pgvector_integration_script_uses_psycopg3_dependency() -> None:
    script_text = (ROOT / "scripts" / "test_pgvector_integration.sh").read_text()

    assert 'find_spec("psycopg")' in script_text
    assert "import psycopg" in script_text
    assert "psycopg2" not in script_text


def test_ci_has_minimum_python_import_and_benchmark_gates() -> None:
    ci_text = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    assert "minimum-python-import" in ci_text
    assert 'python-version: "3.11"' in ci_text
    assert "python -c \"import ncp" in ci_text
    assert "benchmarks/coding_pipeline/run.py" in ci_text
    assert "benchmarks/needle/run.py" in ci_text


def test_provider_adapter_tests_skip_when_optional_sdks_are_absent() -> None:
    adapter_tests = (ROOT / "tests" / "test_adapters.py").read_text()

    assert 'pytest.importorskip("anthropic"' in adapter_tests
    assert 'pytest.importorskip("openai"' in adapter_tests
    assert 'pytest.importorskip("cohere"' in adapter_tests
    assert 'pytest.importorskip("google.genai"' in adapter_tests
    assert 'pytest.importorskip("mistralai.client"' in adapter_tests


def test_context_engineering_review_cites_primary_source_and_current_cap_count() -> None:
    text = (ROOT / "docs" / "NCP_CONTEXT_ENGINEERING_REVIEW.md").read_text()
    assert "https://claude.com/blog/the-new-rules-of-context-engineering-for-claude-5-generation-models" in text
    assert "Seven model-facing" in text
    assert "provider-specific evaluation" in text


def test_version_parity_across_manifests_and_changelog() -> None:
    import ast
    import json
    import re
    import tomllib

    pyproject_version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]

    tree = ast.parse((ROOT / "ncp" / "version.py").read_text())
    version_py = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__version__":
                    version_py = ast.literal_eval(node.value)

    plugin_version = json.loads(
        (ROOT / "claude-plugin" / ".claude-plugin" / "plugin.json").read_text()
    )["version"]

    assert version_py == pyproject_version
    assert plugin_version == pyproject_version

    changelog = (ROOT / "CHANGELOG.md").read_text()
    heading = re.compile(
        rf"^## \[{re.escape(pyproject_version)}\] - \d{{4}}-\d{{2}}-\d{{2}}\s*$",
        re.MULTILINE,
    )
    assert heading.search(changelog), (
        f"CHANGELOG.md missing dated heading for [{pyproject_version}]"
    )


def test_ci_pgvector_redis_job_covers_all_postgres_and_redis_tests() -> None:
    import re

    ci_text = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    marker = re.compile(
        r"NCP_RUN_PGVECTOR_INTEGRATION"
        r"|NCP_TASKS_PG_DSN"
        r"|NCP_TASKS_REDIS_URL"
        r'|importorskip\(\s*["\'](?:psycopg|psycopg_pool|redis)'
    )
    missing = [
        f"tests/{path.name}"
        for path in sorted((ROOT / "tests").glob("test_*.py"))
        if path.name != Path(__file__).name
        and marker.search(path.read_text())
        and f"tests/{path.name}" not in ci_text
    ]
    assert not missing, f"Postgres/Redis tests missing from ci.yml: {missing}"

