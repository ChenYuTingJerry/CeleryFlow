"""Normal Celery tasks work as flow steps, without ``base=EventTask`` (#34).

A ``CeleryFlow`` app puts the condition check on each of its tasks. A task with
no base class of its own is an ``EventTask``. A task with one keeps that class,
and only the check goes in front of it.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from pathlib import Path

import celery
import pytest
from celery import Celery, Task, shared_task
from celery.app.base import app_has_custom
from celery.contrib.abortable import AbortableTask

from celeryflow import CeleryFlow, EventTask, FlowBuilder
from celeryflow.exceptions import ConditionFailed, FlowDefinitionError

GATE = {"ok": {"$eq": True}}


def _gated_flow(app: Celery, task: str) -> None:
    FlowBuilder.from_dict(app, {"main-flows": [
        {"name": "Gated", "flows": [{"task": task, "condition": GATE}]},
    ]})


class PlainBase(Task):
    """A user's own base class. It knows nothing about CeleryFlow."""

    logger = "the user's logger"
    hooks: list[str] = []

    def on_success(self, retval, task_id, args, kwargs):
        self.hooks.append("on_success")


class ClassTask(PlainBase):
    name = "plain.class_based"

    def run(self, payload):
        return {**payload, "ran": True}


def _add_task(app: CeleryFlow, kind: str) -> str:
    """Add a task of this kind to ``app`` and return its name."""
    name = f"plain.{kind}"

    def body(payload):
        return {**payload, "ran": True}

    if kind == "decorator":
        app.task(name=name)(body)
    elif kind == "own_base":
        app.task(name=name, base=PlainBase)(body)
    elif kind == "shared":
        shared_task(name=name)(body)
    elif kind == "class_based":
        app.register_task(ClassTask())
    return name


KINDS = ["decorator", "own_base", "shared", "class_based"]


@pytest.mark.parametrize("kind", KINDS)
def test_condition_is_checked_in_execute_flow(eager_app, kind):
    _gated_flow(eager_app, _add_task(eager_app, kind))

    assert eager_app.execute_flow("Gated", {"ok": True}).get() == {"ok": True, "ran": True}
    with pytest.raises(ConditionFailed):
        eager_app.execute_flow("Gated", {"ok": False}).get()


def test_task_without_a_base_is_an_event_task(eager_app):
    name = _add_task(eager_app, "decorator")

    assert isinstance(eager_app.tasks[name], EventTask)


def test_own_base_keeps_its_attributes_and_hooks(eager_app):
    PlainBase.hooks.clear()
    task = eager_app.tasks[_add_task(eager_app, "own_base")]

    assert isinstance(task, PlainBase)
    assert not isinstance(task, EventTask)
    assert task.logger == "the user's logger"
    task.delay({}).get()
    assert PlainBase.hooks == ["on_success"]


def test_class_based_task_runs_its_own_run(eager_app):
    registered = eager_app.register_task(ClassTask())

    assert registered is eager_app.tasks["plain.class_based"]
    assert isinstance(registered, ClassTask)
    assert registered.delay({"n": 1}).get() == {"n": 1, "ran": True}


def test_own_base_can_have_a_narrow_apply_async(eager_app):
    seen = []

    class Narrow(Task):
        def apply_async(self, args=None, kwargs=None, **options):
            seen.append(sorted(options))
            return super().apply_async(args, kwargs, **options)

    @eager_app.task(name="plain.narrow", base=Narrow)
    def narrow(payload):
        return payload

    assert narrow.apply_async(({"n": 1},), countdown=0).get() == {"n": 1}
    assert seen == [["countdown"]]


def test_apply_async_passes_arguments_the_way_they_came(eager_app):
    class Tenant(Task):
        def apply_async(self, *args, **options):
            kwargs = {**(options.pop("kwargs", None) or {}), "tenant": "t1"}
            return super().apply_async(*args, kwargs=kwargs, **options)

    @eager_app.task(name="plain.tenant", base=Tenant)
    def tenant(**kwargs):
        return kwargs

    assert tenant.apply_async(kwargs={"a": 1}).get() == {"a": 1, "tenant": "t1"}


def test_class_based_task_keeps_its_own_class_bound(eager_app):
    class Report(Task):
        name = "plain.report"

        def run(self, payload):
            return payload

    eager_app.register_task(Report())
    Celery("created_later")  # becomes the current app

    assert Report().app is eager_app


def test_task_can_set_attributes_event_task_has_too(eager_app):
    @eager_app.task(name="plain.attributes", bind=True)
    def attributes(self):
        self.description, self.task_name = "mine", "also mine"
        return [self.description, self.task_name]

    assert attributes.delay().get() == ["mine", "also mine"]


def test_class_from_app_task_gets_only_the_check(eager_app):
    class Mine(eager_app.Task):
        def _log(self, message):  # EventTask has a method with this name
            return message

    @eager_app.task(name="plain.from_app_task", base=Mine, bind=True)
    def from_app_task(self):
        return self._log("mine")

    assert not isinstance(eager_app.tasks["plain.from_app_task"], EventTask)
    assert from_app_task.delay().get() == "mine"


def test_task_class_that_celery_picks_is_kept(eager_app):
    """Celery's Django fixup sets ``task_cls`` like this, after the app is created."""
    assert not app_has_custom(eager_app, "task_cls")  # or the fixup does nothing
    app = CeleryFlow("fixup", broker="memory://", set_as_current=False)
    app.task_cls = "celery.contrib.abortable:AbortableTask"

    @app.task(name="plain.fixup", shared=False)
    def fixup(payload):
        return payload

    assert isinstance(app.tasks["plain.fixup"], EventTask)
    assert isinstance(app.tasks["plain.fixup"], AbortableTask)


def test_app_wide_task_cls_is_checked_too():
    app = CeleryFlow("own_task_cls", task_cls=PlainBase, broker="memory://")

    @app.task(name="plain.app_wide")
    def app_wide(payload):
        return payload

    _gated_flow(app, "plain.app_wide")

    assert isinstance(app.tasks["plain.app_wide"], PlainBase)
    assert not isinstance(app.tasks["plain.app_wide"], EventTask)
    with pytest.raises(ConditionFailed):
        app.execute_flow("Gated", {"ok": False})


def test_event_task_is_not_wrapped_again(eager_app):
    class Mine(EventTask):
        pass

    @eager_app.task(name="plain.mine", base=Mine)
    def mine(payload):
        return payload

    assert type(eager_app.tasks["plain.mine"]).__mro__[1] is Mine


def test_celery_builtin_tasks_do_not_log(eager_app):
    """``celery.chord_unlock`` retries every second, so it would flood the log."""
    assert not isinstance(eager_app.tasks["celery.chord_unlock"], EventTask)


def test_condition_nobody_checks_is_an_error():
    """A plain Celery app doesn't add the check, so refuse to run the step."""
    app = Celery("plain_celery", set_as_current=False)
    app.conf.update(task_always_eager=True, broker_url="memory://",
                    result_backend="cache+memory://")
    ran = []

    @app.task(name="plain.unchecked", shared=False)
    def unchecked(payload):
        ran.append(payload)
        return payload

    _gated_flow(app, "plain.unchecked")

    with pytest.raises(FlowDefinitionError, match="plain.unchecked"):
        app.tasks["Gated"].delay({"ok": False}).get()
    assert ran == []


def test_execute_flow_refuses_a_condition_nobody_checks(eager_app):
    # A plain dict insert skips CeleryFlow, so this task has no check.
    other = Celery("elsewhere", set_as_current=False)
    unchecked = other.register_task(ClassTask())
    eager_app.tasks.register(unchecked)
    _gated_flow(eager_app, "plain.class_based")

    with pytest.raises(FlowDefinitionError, match="plain.class_based"):
        eager_app.execute_flow("Gated", {"ok": True})


def test_event_task_logs_for_a_plain_task(eager_app, caplog, monkeypatch):
    monkeypatch.setattr(EventTask, "logger", logging.getLogger("plain"))
    name = _add_task(eager_app, "decorator")

    with caplog.at_level(logging.INFO, logger="plain"):
        eager_app.tasks[name].delay({}).get()

    assert [record.message for record in caplog.records] == ["decorator End"]


# ---------------------------------------------------------------------------
# Real ``celery worker`` processes. ``.delay()`` is tested here, because a flow's
# ``get()`` doesn't work with ``task_always_eager``.

WORKER_MODULE = '''
import os

from celery import Task, shared_task
from celeryflow import CeleryFlow, FlowBuilder

ROOT = os.environ["PLAIN_TEST_ROOT"]
app = CeleryFlow("plain_worker_app")
app.conf.update(
    broker_url="filesystem://",
    broker_transport_options={
        "data_folder_in": ROOT + "/queue",
        "data_folder_out": ROOT + "/queue",
        "control_folder": ROOT + "/control",
        "polling_interval": 0.1,
    },
    result_backend="file://" + ROOT + "/results",
    worker_pool_start_method="spawn",
    imports=("plain_worker_app",),  # a spawned child has to find the tasks
)


class Base(Task):
    logger = "mine"

    def on_success(self, retval, task_id, args, kwargs):
        with open(ROOT + "/hooks", "a") as f:
            f.write(self.name + "\\n")


class OwnCall(Task):
    def __call__(self, *args, **kwargs):
        return {**self.run(*args, **kwargs), "own_call": True}


@app.task(name="p.decorator")
def decorator(payload):
    return {**payload, "ran": True}


@app.task(name="p.own_base", base=Base, bind=True)
def own_base(self, payload):
    return {**payload, "ran": True, "logger": self.logger, "has_id": bool(self.request.id)}


@app.task(name="p.own_call", base=OwnCall)
def own_call(payload):
    return {**payload, "ran": True}


@app.task(name="p.retry", base=Base, bind=True)
def retry(self, payload):
    # The new payload doesn't match the condition. A retry isn't checked again.
    if self.request.retries == 0:
        raise self.retry(args=({**payload, "ok": False},), countdown=0, max_retries=1)
    return {**payload, "ran": True}


@app.task(name="p.self_call", bind=True)
def self_call(self, payload):
    # The second call doesn't match the condition. Only the step is checked.
    if payload["ok"]:
        return self({**payload, "ok": False})
    return {**payload, "ran": True}


@shared_task(name="p.shared")
def shared(payload):
    return {**payload, "ran": True}


class ClassTask(Base):
    name = "p.class_based"

    def run(self, payload):
        return {**payload, "ran": True}


app.register_task(ClassTask())
TASKS = ["decorator", "own_base", "own_call", "retry", "self_call", "shared", "class_based"]
FlowBuilder.from_dict(app, {"main-flows": [
    {"name": "F_" + t, "flows": [{"task": "p." + t, "condition": {"ok": {"$eq": True}}}]}
    for t in TASKS
]})
'''

CALLER = '''
import json

from celery import Celery
from plain_worker_app import ROOT, TASKS, app

# Sends steps by name, like a worker of another app that doesn't know them.
other = Celery("other_app", set_as_current=False)
other.conf.update(app.conf.changes)
header = {"celeryflow_condition": {"ok": {"$eq": True}}}


def outcome(send):
    try:
        return send().get(timeout=20)
    except Exception as exc:
        return type(exc).__name__


out = {}
for t in TASKS:
    out[t] = {
        "match": outcome(lambda: app.tasks["F_" + t].delay({"ok": True})),
        "no match": outcome(lambda: app.tasks["F_" + t].delay({"ok": False})),
        "other app, match": outcome(
            lambda: other.send_task("p." + t, ({"ok": True},), headers=header)),
        "other app, no match": outcome(
            lambda: other.send_task("p." + t, ({"ok": False},), headers=header)),
    }
print(json.dumps(out))
'''


def _run_on_worker(tmp_path: Path, *worker_args: str) -> dict:
    for folder in ("queue", "control", "results"):
        (tmp_path / folder).mkdir()
    (tmp_path / "plain_worker_app.py").write_text(WORKER_MODULE)
    (tmp_path / "plain_caller.py").write_text(CALLER)
    pythonpath = os.pathsep.join(filter(None, [str(tmp_path), os.environ.get("PYTHONPATH")]))
    env = {**os.environ, "PLAIN_TEST_ROOT": str(tmp_path), "PYTHONPATH": pythonpath}
    log = tmp_path / "worker.log"
    with log.open("w") as stream:
        worker = subprocess.Popen(
            [sys.executable, "-m", "celery", "-A", "plain_worker_app", "worker",
             "--without-mingle", "--without-gossip", *worker_args],
            cwd=tmp_path, env=env, stdout=stream, stderr=subprocess.STDOUT,
        )
        try:
            call = subprocess.run(
                [sys.executable, "plain_caller.py"],
                cwd=tmp_path, env=env, capture_output=True, text=True, timeout=180,
            )
        except subprocess.TimeoutExpired:
            pytest.fail(f"no results within 180 s\n--- worker log\n{log.read_text()}")
        finally:
            worker.terminate()
            try:
                worker.wait(timeout=20)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait()
    assert call.returncode == 0, f"{call.stderr}\n--- worker log\n{log.read_text()}"
    results = json.loads(call.stdout.strip().splitlines()[-1])
    results["hooks"] = set((tmp_path / "hooks").read_text().split())
    return results


RAN = {"ok": True, "ran": True}
EXPECTED = {
    "decorator": RAN,
    "own_base": {**RAN, "logger": "mine", "has_id": True},
    "own_call": {**RAN, "own_call": True},
    "retry": {"ok": False, "ran": True},
    "self_call": {"ok": False, "ran": True},
    "shared": RAN,
    "class_based": RAN,
}


@pytest.fixture(scope="module")
def solo_results(tmp_path_factory) -> dict:
    return _run_on_worker(tmp_path_factory.mktemp("plain_solo"), "-P", "solo")


@pytest.mark.integration
@pytest.mark.parametrize("task", EXPECTED)
def test_plain_task_on_a_real_worker(solo_results, task):
    assert solo_results[task] == {
        "match": EXPECTED[task],
        "no match": "ConditionFailed",
        "other app, match": EXPECTED[task],
        "other app, no match": "ConditionFailed",
    }


@pytest.mark.integration
def test_own_hooks_run_on_a_real_worker(solo_results):
    assert solo_results["hooks"] == {"p.own_base", "p.retry", "p.class_based"}


@pytest.mark.integration
@pytest.mark.skipif(
    celery.VERSION < (5, 7),
    reason="Celery itself can't run tasks in spawned children before 5.7",
)
def test_plain_tasks_on_a_real_spawn_worker(tmp_path):
    results = _run_on_worker(tmp_path, "-c", "1")

    # Celery doesn't add class based tasks to the app it rebuilds in the child.
    assert results["class_based"]["match"] == "NotRegistered"
    for task in EXPECTED.keys() - {"class_based"}:
        assert results[task] == {
            "match": EXPECTED[task],
            "no match": "ConditionFailed",
            "other app, match": EXPECTED[task],
            "other app, no match": "ConditionFailed",
        }
