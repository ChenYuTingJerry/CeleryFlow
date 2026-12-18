"""A step's condition must hold when the sending worker doesn't know the step (#32).

Two apps, each served by its own ``celery worker`` process on its own queue.
App A owns the flows and ``a.*``; app B owns ``b.*`` and listens on ``qb``.
Neither app registers the other's tasks, which is what happens when each
worker imports only its own domain.

Before #32 the condition was checked only in ``EventTask.apply_async`` on the
sender. A sender without the step registered falls back to ``app.send_task``,
so the check never ran and the gated step ran anyway.

The workers are separate processes because two workers in one process share
``current_app``, and the solo pool looks tasks up there. The filesystem broker
works across processes without a service like Redis.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

APPS_MODULE = """
import enum
import os

from celeryflow import CeleryFlow, EventTask, FlowBuilder

ROOT = os.environ["XAPP_TEST_ROOT"]


class Color(enum.Enum):
    RED = "red"


def make_app(name):
    app = CeleryFlow(name)
    app.conf.update(
        broker_url="filesystem://",
        broker_transport_options={
            "data_folder_in": ROOT + "/queue",
            "data_folder_out": ROOT + "/queue",
            "control_folder": ROOT + "/control",
        },
        result_backend="file://" + ROOT + "/results",
        task_routes={"b.*": {"queue": "qb"}},
    )
    return app


def step(app, name):
    @app.task(name=name, base=EventTask)
    def run(payload):
        return {**payload, "trail": [*payload["trail"], name]}


GATE = {"x": {"$eq": 1}}
"""

APP_A = """
from xapp_common import GATE, Color, FlowBuilder, make_app, step

app = make_app("app_a")
step(app, "a.s1")
step(app, "a.s3")
FlowBuilder.from_dict(app, {"main-flows": [
    # condition on a step that only app B has
    {"name": "GateOnOtherApp", "flows": [
        {"task": "a.s1"}, {"task": "b.b1", "condition": GATE}]},
    # condition on A's step, sent by B's worker, which doesn't know it
    {"name": "GateAfterOtherApp", "flows": [
        {"task": "a.s1"}, {"task": "b.b1"}, {"task": "a.s3", "condition": GATE}]},
    # a gated step on app B that retries once
    {"name": "GateOnRetry", "flows": [
        {"task": "a.s1"}, {"task": "b.retry", "condition": GATE}]},
    # gated steps on app B that change the payload before they retry: the
    # retry isn't checked again, so the flow finishes
    {"name": "RetryNewArgs", "flows": [
        {"task": "a.s1"}, {"task": "b.retry_args", "condition": GATE}]},
    {"name": "RetryInPlace", "flows": [
        {"task": "a.s1"}, {"task": "b.retry_in_place", "condition": GATE}]},
    # a step after a retry keeps its own condition and is still checked
    {"name": "RetryThenGate", "flows": [
        {"task": "a.s1"}, {"task": "b.retry_args"}, {"task": "a.s3", "condition": GATE}]},
    # a condition the app's serializer (json) can't carry to app B
    {"name": "Unencodable", "flows": [
        {"task": "a.s1"}, {"task": "b.b1", "condition": {"c": {"$eq": Color.RED}}}]},
]})
"""

APP_B = """
from xapp_common import EventTask, make_app, step

app = make_app("app_b")
step(app, "b.b1")


@app.task(name="b.retry", base=EventTask, bind=True)
def retry_once(self, payload):
    if self.request.retries == 0:
        raise self.retry(countdown=0, max_retries=1)
    return {**payload, "trail": [*payload["trail"], "b.retry"]}


@app.task(name="b.retry_args", base=EventTask, bind=True)
def retry_with_new_args(self, payload):
    if self.request.retries == 0:
        raise self.retry(args=({**payload, "x": 2},), countdown=0, max_retries=1)
    return {**payload, "trail": [*payload["trail"], "b.retry_args"]}


@app.task(name="b.retry_in_place", base=EventTask, bind=True)
def retry_after_change_in_place(self, payload):
    if self.request.retries == 0:
        payload["x"] = 2  # a plain retry resends request.args, which is this dict
        raise self.retry(countdown=0, max_retries=1)
    return {**payload, "trail": [*payload["trail"], "b.retry_in_place"]}
"""

CALLER = """
import json

from app_a import app

CASES = [
    ("GateOnOtherApp", 1), ("GateOnOtherApp", 2),
    ("GateAfterOtherApp", 1), ("GateAfterOtherApp", 2),
    ("GateOnRetry", 1), ("GateOnRetry", 2),
    ("RetryNewArgs", 1), ("RetryInPlace", 1), ("RetryThenGate", 1),
    ("Unencodable", None),
]
out = {}
for flow, x in CASES:
    try:
        value = app.tasks[flow].delay({"x": x, "c": "blue", "trail": []}).get(timeout=30)
        out[f"{flow} x={x}"] = {"trail": value["trail"]}
    except Exception as exc:
        out[f"{flow} x={x}"] = {"error": type(exc).__name__, "args": [repr(a) for a in exc.args]}
print(json.dumps(out))
"""


def _worker(tmp_path: Path, env: dict, module: str, queue: str, log: Path) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "celery", "-A", module, "worker",
         "-P", "solo", "-Q", queue, "--without-mingle", "--without-gossip"],
        cwd=tmp_path, env=env, stdout=log.open("w"), stderr=subprocess.STDOUT,
    )


def _stop(worker: subprocess.Popen) -> None:
    worker.terminate()
    try:
        worker.wait(timeout=20)
    except subprocess.TimeoutExpired:
        worker.kill()
        worker.wait()


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> dict:
    tmp_path = tmp_path_factory.mktemp("xapp")
    for folder in ("queue", "control", "results"):
        (tmp_path / folder).mkdir()
    for name, text in (
        ("xapp_common.py", APPS_MODULE), ("app_a.py", APP_A),
        ("app_b.py", APP_B), ("caller.py", CALLER),
    ):
        (tmp_path / name).write_text(text)
    pythonpath = os.pathsep.join(filter(None, [str(tmp_path), os.environ.get("PYTHONPATH")]))
    env = {**os.environ, "XAPP_TEST_ROOT": str(tmp_path), "PYTHONPATH": pythonpath}

    logs = {"a": tmp_path / "worker_a.log", "b": tmp_path / "worker_b.log"}
    workers = [
        _worker(tmp_path, env, "app_a", "celery", logs["a"]),
        _worker(tmp_path, env, "app_b", "qb", logs["b"]),
    ]
    try:
        try:
            call = subprocess.run(
                [sys.executable, "caller.py"],
                cwd=tmp_path, env=env, capture_output=True, text=True, timeout=240,
            )
        except subprocess.TimeoutExpired:
            pytest.fail("no results within 240 s\n" + _logs(logs))
    finally:
        for worker in workers:
            _stop(worker)
    assert call.returncode == 0, f"{call.stderr}\n{_logs(logs)}"
    return json.loads(call.stdout.strip().splitlines()[-1])


def _logs(logs: dict) -> str:
    return "\n".join(f"--- worker {k}\n{p.read_text()}" for k, p in logs.items())


@pytest.mark.parametrize(
    ("flow", "trail"),
    [
        ("GateOnOtherApp", ["a.s1", "b.b1"]),
        ("GateAfterOtherApp", ["a.s1", "b.b1", "a.s3"]),
        ("GateOnRetry", ["a.s1", "b.retry"]),
    ],
)
def test_condition_passes_across_apps(results: dict, flow: str, trail: list) -> None:
    assert results[f"{flow} x=1"] == {"trail": trail}


@pytest.mark.parametrize("flow", ["GateOnOtherApp", "GateAfterOtherApp", "GateOnRetry"])
def test_condition_blocks_across_apps(results: dict, flow: str) -> None:
    assert results[f"{flow} x=2"] == {
        "error": "ConditionFailed",
        "args": ["'x'", "2", "{'$eq': 1}"],
    }


@pytest.mark.parametrize(
    ("flow", "trail"),
    [("RetryNewArgs", ["a.s1", "b.retry_args"]), ("RetryInPlace", ["a.s1", "b.retry_in_place"])],
)
def test_retry_is_not_checked_again(results: dict, flow: str, trail: list) -> None:
    # The payload no longer matches after the retry. Celery copies the headers
    # into a retry; if the condition came along, the check would fail inside
    # retry(), Celery would reject the message and the caller would wait forever.
    assert results[f"{flow} x=1"] == {"trail": trail}


def test_step_after_retry_is_still_checked(results: dict) -> None:
    assert results["RetryThenGate x=1"] == {
        "error": "ConditionFailed",
        "args": ["'x'", "2", "{'$eq': 1}"],
    }


def test_unencodable_condition_fails_closed(results: dict) -> None:
    assert results["Unencodable x=None"]["error"] == "ConditionHeaderError"
