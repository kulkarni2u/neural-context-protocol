"""Task watcher (ncp.task_watch) and the async-tools reference loop (ncp.async_tools)."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

import pytest

from ncp import api
from ncp.async_tools import (
    WAIT_NONE_RUNNING,
    WAIT_RESULT_ARRIVED,
    WAIT_TOOL_TYPE,
    AsyncTaskLoop,
)
from ncp.config import load_config
from ncp.notify import InProcessNotifier
from ncp.stores.sqlite import SQLiteStore
from ncp.task_watch import collect_task_updates, watch_tasks
from ncp.tasks import TaskService, TaskSettings

PIPE = "pipe_async"
BRAIN = "brain"
WORKER = "worker"
SETTINGS = TaskSettings(enabled=True)
MODEL = "model-under-test"


@pytest.fixture
def store(tmp_path: Path) -> SQLiteStore:
    return SQLiteStore(tmp_path / "async.db")


@pytest.fixture
def notifier() -> InProcessNotifier:
    return InProcessNotifier()


def _service(store: SQLiteStore, notifier: Any = None) -> TaskService:
    return TaskService(store, notifier, SETTINGS)


def _create(store: SQLiteStore, notifier: Any = None, **kw: Any) -> str:
    created = _service(store, notifier).create(
        agent_id=BRAIN, pipeline_id=PIPE, slot="work", title="do the thing", assign_to=WORKER, **kw
    )
    return str(created["task"]["task_id"])  # type: ignore[index]


def _claim(store: SQLiteStore, task_id: str, notifier: Any = None, lease: float = 60) -> str:
    claimed = _service(store, notifier).claim(agent_id=WORKER, task_id=task_id, lease_seconds=lease)
    assert claimed["claimed"] is True
    return str(claimed["lease_token"])


def _progress(store: SQLiteStore, task_id: str, token: str, notifier: Any = None, note: str = "half") -> None:
    out = _service(store, notifier).heartbeat(
        task_id=task_id, lease_token=token, progress={"status": "working", "pct": 50, "note": note}
    )
    assert out["ok"] is True


def _complete(store: SQLiteStore, task_id: str, token: str, notifier: Any = None, status: str = "done") -> None:
    out = _service(store, notifier).complete(
        task_id=task_id, lease_token=token, summary="all 12 tests pass", status=status
    )
    assert out["ok"] is True


def _no_whispers_for(store: SQLiteStore, task_id: str) -> bool:
    queued = store.peek_whispers(agent_id=BRAIN, pipeline_id=PIPE, max_items=200, min_confidence=0.0)
    return not [w for w in queued if w.task_id == task_id]


# -- watcher -------------------------------------------------------------


class TestWatchTasks:
    def test_progress_is_a_running_update(self, store: SQLiteStore, notifier: InProcessNotifier) -> None:
        task_id = _create(store, notifier)
        _progress(store, task_id, _claim(store, task_id, notifier), notifier)
        [update] = watch_tasks(store, notifier, BRAIN, PIPE, [task_id], 1.0, 0.25)
        assert update.status == "running" and not update.final
        assert update.progress[0]["pct"] == 50
        assert "still running" in update.render()

    def test_done_is_completed_with_summary(self, store: SQLiteStore) -> None:
        task_id = _create(store)
        token = _claim(store, task_id)
        _progress(store, task_id, token)
        _complete(store, task_id, token)
        [update] = watch_tasks(store, None, BRAIN, PIPE, [task_id], 1.0, 0.25)
        assert update.status == "completed" and update.final
        assert update.result is not None and update.result["summary"] == "all 12 tests pass"
        assert update.progress == []  # superseded by the outcome
        assert _no_whispers_for(store, task_id)

    def test_result_is_not_hidden_by_unrelated_inbox_entries(self, store: SQLiteStore) -> None:
        unrelated = _create(store)
        token = _claim(store, unrelated)
        _complete(store, unrelated, token)
        [result] = store.peek_whispers(agent_id=BRAIN, pipeline_id=PIPE)
        for index in range(200):
            store.emit_whisper(result.model_copy(update={"whisper_id": f"backlog_{index}"}))
        task_id = _create(store)
        _complete(store, task_id, _claim(store, task_id))
        [update] = watch_tasks(store, None, BRAIN, PIPE, [task_id], 0.0)
        assert update.result is not None and update.result["summary"] == "all 12 tests pass"
        assert len(store.peek_whispers(agent_id=BRAIN, pipeline_id=PIPE, max_items=300)) == 201

    def test_store_with_pre_filter_peek_signature_still_works(self, tmp_path: Path) -> None:
        class OldSignatureStore(SQLiteStore):
            def peek_whispers(  # type: ignore[override]
                self, *, agent_id: str, pipeline_id: str | None = None,
                max_items: int = 3, min_confidence: float = 0.60,
            ) -> list[Any]:
                return super().peek_whispers(
                    agent_id=agent_id, pipeline_id=pipeline_id,
                    max_items=max_items, min_confidence=min_confidence,
                )

        old = OldSignatureStore(tmp_path / "old.db")
        other = _create(old)
        _progress(old, other, _claim(old, other), note="other task")
        task_id = _create(old)
        _complete(old, task_id, _claim(old, task_id))
        [update] = watch_tasks(old, None, BRAIN, PIPE, [task_id], 1.0, 0.25)
        assert update.status == "completed"
        assert update.result is not None and update.result["summary"] == "all 12 tests pass"
        assert not _no_whispers_for(old, other)  # another task's whisper is left queued

    def test_watcher_ignores_other_creator_and_pipeline(self, store: SQLiteStore) -> None:
        task_id = _create(store)
        _complete(store, task_id, _claim(store, task_id))
        assert watch_tasks(store, None, "wrong_agent", PIPE, [task_id], 0.0) == []
        assert watch_tasks(store, None, BRAIN, "wrong_pipeline", [task_id], 0.0) == []
        assert not _no_whispers_for(store, task_id)

    def test_complete_failed_is_failed(self, store: SQLiteStore) -> None:
        task_id = _create(store)
        _complete(store, task_id, _claim(store, task_id), status="failed")
        [update] = watch_tasks(store, None, BRAIN, PIPE, [task_id], 1.0, 0.25)
        assert update.status == "failed"

    def test_lease_expiry_without_attempts_fails_with_no_whisper(self, store: SQLiteStore) -> None:
        # Regression: this path writes no whisper, so a whisper-only wait hangs.
        task_id = _create(store, max_attempts=1)
        _claim(store, task_id, lease=1)
        time.sleep(1.2)
        started = time.monotonic()
        [update] = watch_tasks(store, None, BRAIN, PIPE, [task_id], 5.0, 0.25)
        assert time.monotonic() - started < 1.0
        assert update.status == "failed" and update.result is None
        assert update.task["status"] == "failed"
        assert "without a result report" in update.render()

    def test_cancel_is_failed(self, store: SQLiteStore) -> None:
        task_id = _create(store)
        _claim(store, task_id)
        assert _service(store).cancel(agent_id=BRAIN, task_id=task_id)["ok"] is True
        [update] = watch_tasks(store, None, BRAIN, PIPE, [task_id], 1.0, 0.25)
        assert update.status == "failed" and update.task["status"] == "cancelled"
        assert "cancelled" in update.render()

    def test_exhausted_release_is_failed(self, store: SQLiteStore) -> None:
        task_id = _create(store, max_attempts=1)
        token = _claim(store, task_id)
        assert _service(store).release(task_id=task_id, lease_token=token, error="disk full")["ok"] is True
        [update] = watch_tasks(store, None, BRAIN, PIPE, [task_id], 1.0, 0.25)
        assert update.status == "failed"
        assert "disk full" in update.render()

    def test_cross_process_write_wakes_within_one_interval(self, store: SQLiteStore) -> None:
        task_id = _create(store)
        token = _claim(store, task_id)
        watcher_doorbell = InProcessNotifier()  # the writer's doorbell is another process's

        def writer() -> None:
            time.sleep(0.3)
            _complete(store, task_id, token, notifier=InProcessNotifier())

        thread = threading.Thread(target=writer)
        started = time.monotonic()
        thread.start()
        [update] = watch_tasks(store, watcher_doorbell, BRAIN, PIPE, [task_id], 10.0, 0.5)
        elapsed = time.monotonic() - started
        thread.join()
        assert update.status == "completed"
        assert elapsed < 0.3 + 0.5 + 0.5  # write delay + one interval + slack

    def test_same_process_doorbell_wakes_before_the_interval(
        self, store: SQLiteStore, notifier: InProcessNotifier
    ) -> None:
        task_id = _create(store, notifier)
        token = _claim(store, task_id, notifier)
        timer = threading.Timer(0.2, _progress, args=(store, task_id, token, notifier))
        started = time.monotonic()
        timer.start()
        [update] = watch_tasks(store, notifier, BRAIN, PIPE, [task_id], 10.0, 5.0)
        timer.join()
        assert update.status == "running"
        assert time.monotonic() - started < 2.0

    def test_timeout_returns_empty(self, store: SQLiteStore, notifier: InProcessNotifier) -> None:
        task_id = _create(store, notifier)
        _claim(store, task_id, notifier)
        started = time.monotonic()
        assert watch_tasks(store, notifier, BRAIN, PIPE, [task_id], 0.6, 0.25) == []
        assert 0.5 <= time.monotonic() - started < 2.0

    def test_acked_whispers_are_absent_from_get_context(self, tmp_path: Path, store: SQLiteStore) -> None:
        config = load_config(cwd=tmp_path)
        config.values["tasks"]["enabled"] = True
        brain = api.agent(id=BRAIN, role="lead", task="t", slot="s", intent="i", pipeline_id=PIPE)
        task_id = _create(store)
        _progress(store, task_id, _claim(store, task_id), note="marker-unacked")
        # Control: without ack the progress whisper reaches get_context.
        assert collect_task_updates(store, None, agent_id=BRAIN, pipeline_id=PIPE, task_ids=[task_id], ack=False)
        assert "marker-unacked" in api.get_context(agent=brain, store=store, config=config)

        task_id2 = _create(store)
        _progress(store, task_id2, _claim(store, task_id2), note="marker-acked")
        assert watch_tasks(store, None, BRAIN, PIPE, [task_id2], 1.0, 0.25)
        assert "marker-acked" not in api.get_context(agent=brain, store=store, config=config)


# -- loop ----------------------------------------------------------------


def _tool_use(call_id: str, name: str, **args: Any) -> SimpleNamespace:
    return SimpleNamespace(type="tool_use", id=call_id, name=name, input=args)


def _text(text: str) -> SimpleNamespace:
    return SimpleNamespace(type="text", text=text)


def _resp(stop: str, *blocks: Any) -> SimpleNamespace:
    return SimpleNamespace(stop_reason=stop, content=list(blocks))


class FakeClient:
    """``client.messages.create`` driven by a script of callables over the request."""

    def __init__(self, script: list[Callable[[dict[str, Any]], SimpleNamespace]]) -> None:
        self.script = list(script)
        self.requests: list[dict[str, Any]] = []
        self.messages = self

    def create(self, **kwargs: Any) -> SimpleNamespace:
        snapshot = {**kwargs, "messages": [dict(m) for m in kwargs["messages"]]}
        self.requests.append(snapshot)
        return self.script.pop(0)(snapshot)


def _loop(client: FakeClient, store: SQLiteStore, notifier: Any, **kw: Any) -> AsyncTaskLoop:
    return AsyncTaskLoop(
        client, store=store, notifier=notifier, agent_id=BRAIN, pipeline_id=PIPE,
        default_worker=WORKER, settings=SETTINGS, model=MODEL, poll_interval=0.25, max_wait_seconds=10, **kw,
    )


def _blocks(request: dict[str, Any]) -> list[dict[str, Any]]:
    return list(request["messages"][-1]["content"])


class TestAsyncTaskLoop:
    def test_tasks_disabled_is_refused(self, store: SQLiteStore) -> None:
        with pytest.raises(ValueError, match="disabled"):
            AsyncTaskLoop(
                FakeClient([]), store=store, notifier=None, agent_id=BRAIN, pipeline_id=PIPE,
                default_worker=WORKER, settings=TaskSettings(enabled=False), model=MODEL,
            )

    def test_running_result_and_no_duplicate_on_retry(self, store: SQLiteStore) -> None:
        loop = _loop(FakeClient([]), store, None)
        first = loop._delegate("toolu_1", {"title": "run the suite"})
        again = loop._delegate("toolu_1", {"title": "run the suite"})
        assert first["status"] == "running" and again["status"] == "running"
        assert first["content"] == again["content"]
        assert len(store.list_tasks(pipeline_id=PIPE)) == 1
        [task] = store.list_tasks(pipeline_id=PIPE)
        assert task.dedupe_key == "toolu_1" and task.created_by == BRAIN
        [request] = store.drain_whispers(agent_id=WORKER, pipeline_id=PIPE)
        assert request.whisper_type == "request" and request.task_id == task.task_id

    def test_model_is_required_and_sent_as_given(self, store: SQLiteStore) -> None:
        with pytest.raises(TypeError, match="model"):
            AsyncTaskLoop(  # type: ignore[call-arg]
                FakeClient([]), store=store, notifier=None, agent_id=BRAIN, pipeline_id=PIPE,
                default_worker=WORKER, settings=SETTINGS,
            )
        client = FakeClient([lambda r: _resp("end_turn", _text("hi"))])
        _loop(client, store, None).run("hello")
        assert client.requests[0]["model"] == MODEL

    def test_wait_tool_declared_on_first_request(self, store: SQLiteStore) -> None:
        client = FakeClient([lambda r: _resp("end_turn", _text("hi"))])
        result = _loop(client, store, None).run("hello")
        assert result.final_text == "hi" and result.requests == 1
        assert client.requests[0]["tools"][-1] == {"type": WAIT_TOOL_TYPE, "name": "wait", "max_wait_seconds": 10}

    def test_full_cycle_progress_then_final(self, store: SQLiteStore, notifier: InProcessNotifier) -> None:
        state: dict[str, Any] = {}

        def worker_progress() -> None:
            [task] = store.list_tasks(pipeline_id=PIPE)
            state["task_id"] = task.task_id
            state["token"] = _claim(store, task.task_id, notifier)
            _progress(store, task.task_id, state["token"], notifier)

        def step1(r: dict[str, Any]) -> SimpleNamespace:
            return _resp("tool_use", _tool_use("toolu_d", "ncp_delegate", title="run tests"))

        def step2(r: dict[str, Any]) -> SimpleNamespace:
            [block] = _blocks(r)
            assert block["status"] == "running" and block["tool_use_id"] == "toolu_d"
            threading.Timer(0.2, worker_progress).start()
            return _resp("tool_use", _text("Tests started."), _tool_use("toolu_w1", "wait"))

        def step3(r: dict[str, Any]) -> SimpleNamespace:
            wait_answer, late = _blocks(r)
            assert wait_answer == {"type": "tool_result", "tool_use_id": "toolu_w1", "content": WAIT_RESULT_ARRIVED}
            assert late["tool_use_id"] == "toolu_d" and late["status"] == "running"
            assert "50%" in late["content"]
            threading.Timer(0.2, _complete, args=(store, state["task_id"], state["token"], notifier)).start()
            return _resp("tool_use", _tool_use("toolu_w2", "wait", timeout_seconds=5))

        def step4(r: dict[str, Any]) -> SimpleNamespace:
            wait_answer, late = _blocks(r)
            assert wait_answer["content"] == WAIT_RESULT_ARRIVED
            assert late["tool_use_id"] == "toolu_d" and "status" not in late  # final
            assert "all 12 tests pass" in late["content"]
            return _resp("end_turn", _text("All 12 tests pass."))

        client = FakeClient([step1, step2, step3, step4])
        loop = _loop(client, store, notifier)
        result = loop.run("run the tests")
        assert result.final_text == "All 12 tests pass." and result.requests == 4
        assert loop.running == {}
        assert _no_whispers_for(store, state["task_id"])

    def test_end_turn_while_running_sends_late_result_alone(
        self, store: SQLiteStore, notifier: InProcessNotifier
    ) -> None:
        def finish() -> None:
            [task] = store.list_tasks(pipeline_id=PIPE)
            _complete(store, task.task_id, _claim(store, task.task_id, notifier), notifier)

        def step2(r: dict[str, Any]) -> SimpleNamespace:
            threading.Timer(0.2, finish).start()
            return _resp("end_turn", _text("Working on it; ask me anything meanwhile."))

        def step3(r: dict[str, Any]) -> SimpleNamespace:
            [late] = _blocks(r)
            assert late["tool_use_id"] == "toolu_d" and "status" not in late
            assert r["messages"][-2]["role"] == "assistant"
            return _resp("end_turn", _text("Done."))

        client = FakeClient([
            lambda r: _resp("tool_use", _tool_use("toolu_d", "ncp_delegate", title="build")),
            step2,
            step3,
        ])
        result = _loop(client, store, notifier).run("build it")
        assert result.final_text == "Done."

    def test_wait_with_nothing_running_is_answered_at_once(self, store: SQLiteStore) -> None:
        def step2(r: dict[str, Any]) -> SimpleNamespace:
            [answer] = _blocks(r)
            assert answer["content"] == WAIT_NONE_RUNNING
            return _resp("end_turn", _text("ok"))

        client = FakeClient([lambda r: _resp("tool_use", _tool_use("toolu_w", "wait")), step2])
        started = time.monotonic()
        _loop(client, store, None).run("x")
        assert time.monotonic() - started < 1.0

    def test_lease_expiry_ends_the_call_as_failed(self, store: SQLiteStore) -> None:
        def step2(r: dict[str, Any]) -> SimpleNamespace:
            [task] = store.list_tasks(pipeline_id=PIPE)
            _claim(store, task.task_id, lease=1)
            return _resp("tool_use", _tool_use("toolu_w", "wait"))

        def step3(r: dict[str, Any]) -> SimpleNamespace:
            answer, late = _blocks(r)
            assert answer["content"] == WAIT_RESULT_ARRIVED
            assert late["status"] == "failed" and late["tool_use_id"] == "toolu_d"
            return _resp("end_turn", _text("The worker timed out."))

        client = FakeClient([
            lambda r: _resp("tool_use", _tool_use("toolu_d", "ncp_delegate", title="t")),
            step2,
            step3,
        ])
        loop = AsyncTaskLoop(
            client, store=store, notifier=None, agent_id=BRAIN, pipeline_id=PIPE, default_worker=WORKER,
            model=MODEL, settings=TaskSettings(enabled=True, default_max_attempts=1), poll_interval=0.25, max_wait_seconds=10,
        )
        assert loop.run("x").final_text == "The worker timed out."

    def test_cancel_tool_ends_the_delegate_call(self, store: SQLiteStore) -> None:
        def step3(r: dict[str, Any]) -> SimpleNamespace:
            cancel_result, late = _blocks(r)
            assert cancel_result["tool_use_id"] == "toolu_c" and "Cancelled" in cancel_result["content"]
            assert late["tool_use_id"] == "toolu_d" and late["status"] == "failed"
            return _resp("end_turn", _text("Cancelled."))

        def step2(r: dict[str, Any]) -> SimpleNamespace:
            [task] = store.list_tasks(pipeline_id=PIPE)
            return _resp("tool_use", _tool_use("toolu_c", "ncp_cancel_task", task_id=task.task_id))

        client = FakeClient([
            lambda r: _resp("tool_use", _tool_use("toolu_d", "ncp_delegate", title="t")),
            step2,
            step3,
        ])
        loop = _loop(client, store, None)
        loop.run("x")
        assert loop.running == {}

    def test_idle_limit_abandons_and_cancels(self, store: SQLiteStore) -> None:
        client = FakeClient([
            lambda r: _resp("tool_use", _tool_use("toolu_d", "ncp_delegate", title="t")),
            lambda r: _resp("end_turn", _text("waiting")),
            lambda r: _resp("end_turn", _text("gave up")),
        ])
        result = _loop(client, store, None, max_idle_seconds=0.5).run("x")
        [task] = store.list_tasks(pipeline_id=PIPE)
        assert result.abandoned_task_ids == [task.task_id]
        assert task.status == "cancelled"
        [late] = _blocks(client.requests[-1])
        assert late["status"] == "failed"

    def test_cancel_cannot_target_an_unrelated_task(self, store: SQLiteStore) -> None:
        unrelated = _create(store)
        client = FakeClient([
            lambda r: _resp("tool_use", _tool_use("toolu_c", "ncp_cancel_task", task_id=unrelated)),
            lambda r: _resp("end_turn"),
        ])
        _loop(client, store, None).run("x")
        [result] = _blocks(client.requests[-1])
        assert result["status"] == "failed"
        assert store.get_task(unrelated).status == "open"

    def test_api_error_after_delegation_cancels_task(self, store: SQLiteStore) -> None:
        error = RuntimeError("Messages API unavailable")

        def fail(_request: dict[str, Any]) -> Any:
            raise error

        client = FakeClient([
            lambda r: _resp("tool_use", _tool_use("toolu_d", "ncp_delegate", title="t")),
            fail,
        ])
        loop = _loop(client, store, None)
        with pytest.raises(RuntimeError) as exc:
            loop.run("x")
        assert exc.value is error
        [task] = store.list_tasks(pipeline_id=PIPE)
        assert task.status == "cancelled"
        assert loop.running == {}

    def test_reserved_tool_names_rejected(self, store: SQLiteStore) -> None:
        with pytest.raises(ValueError, match="reserved"):
            _loop(FakeClient([]), store, None, extra_tools=[{"name": "wait"}], tool_handlers={"wait": str})


class TestApiWrappers:
    def test_api_watch_tasks_and_loop_factory(self, tmp_path: Path, store: SQLiteStore) -> None:
        config = load_config(cwd=tmp_path)
        config.values["tasks"]["enabled"] = True
        task_id = _create(store)
        _complete(store, task_id, _claim(store, task_id))
        [update] = api.watch_tasks(
            agent_id=BRAIN, pipeline_id=PIPE, task_ids=[task_id], timeout=1.0, store=store, config=config
        )
        assert update.status == "completed"
        loop = api.async_task_loop(
            FakeClient([]), agent_id=BRAIN, pipeline_id=PIPE, default_worker=WORKER, model=MODEL,
            store=store, config=config, max_wait_seconds=30,
        )
        assert loop.tools[-1]["max_wait_seconds"] == 30 and loop.poll_interval > 0
        assert loop.model == MODEL
        with pytest.raises(TypeError, match="model"):
            api.async_task_loop(  # type: ignore[call-arg]
                FakeClient([]), agent_id=BRAIN, pipeline_id=PIPE, default_worker=WORKER,
                store=store, config=config,
            )

    def test_api_refuses_when_tasks_disabled(self, tmp_path: Path, store: SQLiteStore) -> None:
        config = load_config(cwd=tmp_path)
        config.values["tasks"]["enabled"] = False
        with pytest.raises(ValueError):
            api.watch_tasks(agent_id=BRAIN, pipeline_id=PIPE, task_ids=["x"], store=store, config=config)


def test_example_14_runs_offline(capsys: pytest.CaptureFixture[str]) -> None:
    import importlib.util

    path = Path(__file__).resolve().parents[1] / "examples" / "14_async_tools.py"
    spec = importlib.util.spec_from_file_location("ncp_example_14_async_tools", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.main()
    out = capsys.readouterr().out
    assert "status=running: Started NCP task" in out
    assert "(ledger status: done)" in out and "4 requests; stop_reason=end_turn" in out
