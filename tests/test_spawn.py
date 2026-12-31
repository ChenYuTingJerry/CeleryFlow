"""Flows must work in a worker that starts its pool children with spawn.

billiard 4.3 made spawn the default on macOS (Windows always uses it). A spawned
child doesn't inherit the parent's memory. It gets the app by unpickling it, so
it works on a rebuilt copy, not on the ``app`` object in the user's module.

Two things have to hold (#22): the app can be pickled, and the copy gets the
same flows as the app it was made from, and no other app's.
"""
from __future__ import annotations

import logging
import os
import pickle
import subprocess
import sys
from pathlib import Path

import celery
import pytest

from celeryflow import CeleryFlow, EventTask, FlowBuilder


def _flow(name: str, *steps: str) -> dict:
    return {"main-flows": [{"name": name, "flows": [{"task": step} for step in steps]}]}


def _rebuild(app: CeleryFlow) -> CeleryFlow:
    return pickle.loads(pickle.dumps(app))


def _steps(app: CeleryFlow, name: str) -> list[str]:
    return [step.task for step in app.tasks[name].task_list]


def test_app_survives_pickling(eager_app):
    copy = _rebuild(eager_app)

    assert type(copy) is CeleryFlow
    assert copy is not eager_app
    assert copy.worker_name == copy.main == "test_worker"
    assert copy.conf.broker_url == "memory://"


def test_rebuilt_app_logs_task_lifecycle(caplog, monkeypatch):
    monkeypatch.setattr(EventTask, "logger", None)
    logger = logging.getLogger("celeryflow.spawn")
    with CeleryFlow("spawn_worker", logger=logger) as app, _rebuild(app) as rebuilt:

        @rebuilt.task(name="spawn.echo", base=EventTask, shared=False)
        def echo(payload):
            return payload

        with caplog.at_level(logging.INFO, logger=logger.name):
            echo.on_success({}, "task-id", ({},), {})

    assert any(r.name == logger.name and r.task_name == "spawn.echo" for r in caplog.records)


def test_rebuilt_app_has_the_flows(eager_app):
    FlowBuilder.from_dict(eager_app, _flow("RebuiltFlow", "order.a", "order.b"))

    assert _steps(_rebuild(eager_app), "RebuiltFlow") == ["order.a", "order.b"]


def test_rebuilt_app_uses_the_latest_duplicate(eager_app):
    FlowBuilder.from_dict(eager_app, _flow("RebuiltDuplicate", "order.a"))
    with pytest.warns(UserWarning, match="RebuiltDuplicate"):
        FlowBuilder.from_dict(eager_app, _flow("RebuiltDuplicate", "order.b"))

    assert _steps(_rebuild(eager_app), "RebuiltDuplicate") == ["order.b"]


def test_rebuilt_apps_keep_their_own_flow_of_the_same_name():
    first, second = CeleryFlow("first"), CeleryFlow("second")
    FlowBuilder.from_dict(first, _flow("SharedName", "order.a"))
    FlowBuilder.from_dict(second, _flow("SharedName", "order.b"))

    assert _steps(_rebuild(first), "SharedName") == ["order.a"]
    assert _steps(_rebuild(second), "SharedName") == ["order.b"]


def test_rebuilt_app_runs_the_flow_that_replaced_a_plain_task(eager_app):
    @eager_app.task(name="Replaced", base=EventTask)
    def replaced(payload):
        return payload

    with pytest.warns(UserWarning, match="Replaced"):
        FlowBuilder.from_dict(eager_app, _flow("Replaced", "order.a"))

    assert _steps(_rebuild(eager_app), "Replaced") == ["order.a"]


class LaterConfig:
    task_default_queue = "celery"


def test_rebuilt_app_keeps_flows_when_config_is_loaded_later(eager_app):
    FlowBuilder.from_dict(eager_app, _flow("ConfigLater", "order.a"))
    eager_app.config_from_object(LaterConfig)

    assert _steps(_rebuild(eager_app), "ConfigLater") == ["order.a"]


WORKER_MODULE = """
import os
from celeryflow import CeleryFlow, EventTask, FlowBuilder

ROOT = os.environ["SPAWN_TEST_ROOT"]
CASE = os.environ["SPAWN_TEST_CASE"]


def make_app(name):
    new = CeleryFlow(name)
    new.conf.update(
        broker_url="filesystem://",
        broker_transport_options={
            "data_folder_in": ROOT + "/queue",
            "data_folder_out": ROOT + "/queue",
            "control_folder": ROOT + "/control",
        },
        result_backend="file://" + ROOT + "/results",
        # So this tests spawn on Linux too, where fork is the default.
        worker_pool_start_method="spawn",
    )

    @new.task(name="order.mark", base=EventTask)
    def mark(payload):
        return {**payload, "marked": payload.get("marked", 0) + 1}

    return new


def build(target, *steps):
    FlowBuilder.from_dict(target, {"main-flows": [
        {"name": "SpawnFlow", "flows": list(steps)},
    ]})


app = make_app("spawn_worker_app")
mark = {"task": "order.mark"}
if CASE == "basic":
    build(app, mark, {"task": "order.mark", "condition": {"sn": {"$eq": "x"}}})
elif CASE == "two_apps":
    # Another app in the same process has a flow with the same name.
    build(make_app("other_app"), mark, mark, mark)
    build(app, mark, mark)
elif CASE == "replaces_plain_task":
    @app.task(name="SpawnFlow", base=EventTask)
    def plain(payload):
        return {"plain": True}

    build(app, mark, mark)

if __name__ == "__main__":
    print(app.tasks["SpawnFlow"].delay({"sn": "x"}).get(timeout=30))
"""


@pytest.mark.integration
@pytest.mark.skipif(
    celery.VERSION < (5, 7),
    reason="Celery itself can't run tasks in spawned children before 5.7",
)
@pytest.mark.parametrize("case", ["basic", "two_apps", "replaces_plain_task"])
def test_flow_runs_on_a_real_spawn_worker(tmp_path: Path, case: str) -> None:
    """Start ``celery worker`` as its own process and send it a flow.

    Every case must run the two-step flow of ``app``: a flow of the same name on
    another app, or a plain task it replaced, must not reach the worker.

    ``start_worker`` (used in test_integration_worker.py) runs tasks in a thread
    of the test process, so it never pickles the app. The filesystem broker
    works across processes without a service like Redis.
    """
    for folder in ("queue", "control", "results"):
        (tmp_path / folder).mkdir()
    (tmp_path / "spawn_worker_app.py").write_text(WORKER_MODULE)
    pythonpath = os.pathsep.join(filter(None, [str(tmp_path), os.environ.get("PYTHONPATH")]))
    env = {
        **os.environ,
        "SPAWN_TEST_ROOT": str(tmp_path),
        "SPAWN_TEST_CASE": case,
        "PYTHONPATH": pythonpath,
    }

    log = tmp_path / "worker.log"
    with log.open("w") as stream:
        worker = subprocess.Popen(
            [sys.executable, "-m", "celery", "-A", "spawn_worker_app", "worker", "-c", "1"],
            cwd=tmp_path, env=env, stdout=stream, stderr=subprocess.STDOUT,
        )
        try:
            try:
                call = subprocess.run(
                    [sys.executable, "spawn_worker_app.py"],
                    cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60,
                )
            except subprocess.TimeoutExpired:
                pytest.fail(f"no result within 60 s\n--- worker log\n{log.read_text()}")
        finally:
            worker.terminate()
            try:
                worker.wait(timeout=20)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait()

    assert call.returncode == 0, f"{call.stderr}\n--- worker log\n{log.read_text()}"
    assert call.stdout.strip() == "{'sn': 'x', 'marked': 2}"
