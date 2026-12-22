"""A flow's ``get()`` must return when a step has ``ignore_result=True`` (#29).

Celery writes nothing for such a step. If it is the last step, or if it fails,
nobody writes the flow's id, and the caller waits forever. The worker that ran
the step now writes the flow's end state instead.

Two apps, each with its own ``celery worker`` process, as in
``test_cross_app_condition.py``. App A owns the flows and ``a.*``, app B owns
``b.*``. The processes matter: with a worker in a thread of the test process,
Celery 5.3 and 5.4 run the entry task with an empty nested request.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

COMMON = """
import os

from celery import Task
from celeryflow import CeleryFlow, EventTask, FlowBuilder

ROOT = os.environ["IGNORED_TEST_ROOT"]


def make_app(name):
    app = CeleryFlow(name)
    app.conf.update(
        broker_url=os.environ.get("IGNORED_TEST_BROKER", "filesystem://"),
        result_backend=os.environ.get("IGNORED_TEST_BACKEND", "file://" + ROOT + "/results"),
        task_routes={"b.*": {"queue": "ignored_b"}, "*": {"queue": "ignored_a"}},
    )
    if app.conf.broker_url.startswith("filesystem"):
        app.conf.broker_transport_options = {
            "data_folder_in": ROOT + "/queue",
            "data_folder_out": ROOT + "/queue",
            "control_folder": ROOT + "/control",
        }
    return app


def ran(payload, name):
    with open(ROOT + "/ran.txt", "a") as f:
        f.write(payload["flow"] + " " + name + "\\n")


def add_steps(app, prefix):
    def step(name, **options):
        options.setdefault("base", EventTask)
        return app.task(name=prefix + name, **options)

    @step("ok")
    def ok(payload):
        ran(payload, prefix + "ok")
        return payload

    @step("ignored", ignore_result=True)
    def ignored(payload):
        ran(payload, prefix + "ignored")
        return payload

    @step("ignored_object", ignore_result=True)
    def ignored_object(payload):
        ran(payload, prefix + "ignored_object")
        return object()  # json can't encode it

    @step("ignored_fails", ignore_result=True)
    def ignored_fails(payload):
        ran(payload, prefix + "ignored_fails")
        raise ValueError("boom")

    @step("ignored_retries", ignore_result=True, bind=True)
    def ignored_retries(self, payload):
        ran(payload, prefix + "ignored_retries")
        if self.request.retries == 0:
            raise self.retry(countdown=0, max_retries=1)
        return payload

    @step("plain_ignored", ignore_result=True, base=Task)
    def plain_ignored(payload):
        ran(payload, prefix + "plain_ignored")
        return payload

    @step("plain_ignored_fails", ignore_result=True, base=Task)
    def plain_ignored_fails(payload):
        ran(payload, prefix + "plain_ignored_fails")
        raise ValueError("boom")


class BrokenHook(EventTask):
    def on_success(self, *args, **kwargs):
        raise RuntimeError("the hook failed, not the step")
"""

APP_A = """
import time

from celery import chain
from ignored_common import BrokenHook, EventTask, FlowBuilder, add_steps, make_app, ran

app = make_app("app_a")
add_steps(app, "a.")


@app.task(name="a.broken_hook", base=BrokenHook, ignore_result=True)
def broken_hook(payload):
    ran(payload, "a.broken_hook")
    return payload


class BlockedFlowInHook(EventTask):
    def on_success(self, *args, **kwargs):
        app.execute_flow("Blocked", {"flow": "Blocked", "x": 2})


@app.task(name="a.blocked_flow_in_hook", base=BlockedFlowInHook, ignore_result=True)
def blocked_flow_in_hook(payload):
    ran(payload, "a.blocked_flow_in_hook")
    return payload


@app.task(name="a.starts_side_job", base=EventTask, bind=True)
def starts_side_job(self, payload):
    # Copying the headers is how trace ids are passed on by hand.
    app.tasks["a.ignored_fails"].apply_async(
        ({**payload, "flow": "TheSideJob"},), headers=dict(self.request.headers or {}))
    ran(payload, "a.starts_side_job")
    return payload


class BlockedChainInHook(EventTask):
    def on_success(self, retval, *args, **kwargs):
        chain(
            app.signature("a.ok", args=(retval,), options={"condition": GATE}),
            app.signature("a.ok"),
        ).apply_async()


@app.task(name="a.blocked_chain_in_hook", base=BlockedChainInHook, ignore_result=True)
def blocked_chain_in_hook(payload):
    ran(payload, "a.blocked_chain_in_hook")
    return payload


@app.task(name="a.sends_bad_value", base=EventTask, ignore_result=True)
def sends_bad_value(payload):
    ran(payload, "a.sends_bad_value")
    app.tasks["a.ok"].delay(object())  # json can't encode it


@app.task(name="a.starts_bad_side_job", base=EventTask, bind=True)
def starts_bad_side_job(self, payload):
    app.tasks["a.sends_bad_value"].apply_async(
        ({**payload, "flow": "TheBadSideJob"},), headers=dict(self.request.headers or {}))
    ran(payload, "a.starts_bad_side_job")
    return payload


@app.task(name="a.two_args", base=EventTask)
def two_args(payload, missing):
    ran(payload, "a.two_args")
    return payload


@app.task(name="a.slow", base=EventTask)
def slow(payload):
    time.sleep(2)  # long enough for the caller to see a wrong early answer
    ran(payload, "a.slow")
    return payload


@app.task(name="a.count")
def count(values):
    return len(values)


GATE = {"x": {"$eq": 1}}
FLOWS = {
    "LastIgnores": ["a.ok", "a.ignored"],
    "LastIgnoresObject": ["a.ok", "a.ignored_object"],
    "LastIgnoresFails": ["a.ok", "a.ignored_fails"],
    "LastIgnoresRetries": ["a.ok", "a.ignored_retries"],
    "MiddleIgnores": ["a.ok", "a.ignored", "a.ok"],
    "MiddleIgnoresFails": ["a.ok", "a.ignored_fails", "a.ok"],
    "MiddleIgnoresObject": ["a.ok", "a.ignored_object", "a.ok"],
    "PlainLastIgnores": ["a.ok", "a.plain_ignored"],
    "PlainMiddleFails": ["a.ok", "a.plain_ignored_fails", "a.ok"],
    "OtherAppLastIgnores": ["a.ok", "b.ignored"],
    "OtherAppMiddleFails": ["a.ok", "b.ignored_fails", "a.ok"],
    "BlockedAfterIgnored": ["a.ignored", ("a.ok", GATE), "a.ok"],
    "WrongOperatorAfterIgnored": ["a.ignored", ("a.ok", {"x": {"$nope": 1}}), "a.ok"],
    "CannotSendAfterIgnored": ["a.ignored", "a.two_args"],
    # flows used as steps: last, and in the middle with a failure inside
    "InnerLast": ["a.ok", "LastIgnores"],
    "InnerFails": ["a.ok", "MiddleIgnoresFails", "a.ok"],
    "LastBrokenHook": ["a.ok", "a.broken_hook"],
    "Blocked": [("a.ok", GATE)],
}
# These keep running after something next to them fails. A wrong error is only
# there until a.slow finishes and overwrites it, so the caller runs them one at
# a time and is already waiting in get().
ALONE = {
    "BrokenHook": ["a.broken_hook", "a.slow"],
    "BlockedFlowInHook": ["a.blocked_flow_in_hook", "a.slow"],
    "BlockedChainInHook": ["a.blocked_chain_in_hook", "a.slow"],
    "SideJob": ["a.starts_side_job", "a.slow"],
    "BadSideJob": ["a.starts_bad_side_job", "a.slow"],
}
FlowBuilder.from_dict(app, {"main-flows": [
    {"name": name, "flows": [
        {"task": s} if isinstance(s, str) else {"task": s[0], "condition": s[1]}
        for s in steps]}
    for name, steps in {**FLOWS, **ALONE}.items()
]})
"""

APP_B = """
from ignored_common import add_steps, make_app

app = make_app("app_b")
add_steps(app, "b.")
"""

CALLER = """
import json
import time

from app_a import ALONE, FLOWS, app
from celery import chain, chord, group
from ignored_common import ROOT


def steps_run(flow):
    with open(ROOT + "/ran.txt") as f:
        return [line.split()[1] for line in f if line.split()[0] == flow]


def send(flow, label=None, **options):
    return app.tasks[flow].apply_async(({"flow": label or flow, "x": 2},), **options)


def signature(flow, label):
    return app.signature(flow, args=({"flow": label, "x": 2},))


def wait_for(label, count):
    deadline = time.time() + 20
    while len(steps_run(label)) < count and time.time() < deadline:
        time.sleep(0.2)


out = {}
sent = {flow: send(flow) for flow in FLOWS}
# get() can't show that nothing was stored, so look at the state of these three.
quiet = {
    "CallerIgnores": send("LastIgnores", "CallerIgnores", ignore_result=True),
    "CallerIgnoresFailure": send(
        "LastIgnoresFails", "CallerIgnoresFailure", ignore_result=True),
    "PlainChain": chain(
        app.signature("a.ok", args=({"flow": "PlainChain"},)),
        app.signature("a.ignored_fails"),
    ).apply_async(),
}
# Flows inside Celery's own group(), chain() and chord().
together = {
    "InGroup": group(signature("LastIgnores", "InGroup") for _ in range(2)).apply_async(),
    "InChain": chain(
        signature("LastIgnores", "InChain"), app.signature("a.ok")).apply_async(),
    "InChainFails": chain(
        signature("LastIgnoresFails", "InChainFails"), app.signature("a.ok")).apply_async(),
    "InChord": chord(signature("LastIgnores", "InChord") for _ in range(2))(
        app.signature("a.count")),
}
for flow in [*FLOWS, *ALONE]:
    result = sent.get(flow) or send(flow)
    try:
        value = result.get(timeout=20)
        out[flow] = {"value": value and value["flow"]}
    except Exception as exc:
        out[flow] = {"error": type(exc).__name__}
    out[flow]["ran"] = steps_run(flow)

for label, result in together.items():
    try:
        out[label] = {"value": result.get(timeout=20)}
    except Exception as exc:
        out[label] = {"error": type(exc).__name__}
    out[label]["ran"] = sorted(steps_run(label))

for label, result in quiet.items():
    wait_for(label, 2)
wait_for("TheSideJob", 1)
time.sleep(1)
for label, result in quiet.items():
    out[label] = {"ran": steps_run(label), "state": app.AsyncResult(result.id).state}
out["TheSideJob"] = {"ran": steps_run("TheSideJob")}
print(json.dumps(out))
"""


def _worker(tmp_path: Path, env: dict, module: str, queue: str, log: Path) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "celery", "-A", module, "worker", "-P", "solo",
         "-Q", queue, "-n", f"{queue}@test", "--without-mingle", "--without-gossip"],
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
    tmp_path = tmp_path_factory.mktemp("ignored")
    for folder in ("queue", "control", "results"):
        (tmp_path / folder).mkdir()
    for name, text in (
        ("ignored_common.py", COMMON), ("app_a.py", APP_A),
        ("app_b.py", APP_B), ("caller.py", CALLER),
    ):
        (tmp_path / name).write_text(text)
    (tmp_path / "ran.txt").touch()
    pythonpath = os.pathsep.join(filter(None, [str(tmp_path), os.environ.get("PYTHONPATH")]))
    env = {**os.environ, "IGNORED_TEST_ROOT": str(tmp_path), "PYTHONPATH": pythonpath}

    logs = {"a": tmp_path / "worker_a.log", "b": tmp_path / "worker_b.log"}
    workers = [
        _worker(tmp_path, env, "app_a", "ignored_a", logs["a"]),
        _worker(tmp_path, env, "app_b", "ignored_b", logs["b"]),
    ]
    try:
        try:
            call = subprocess.run(
                [sys.executable, "caller.py"],
                cwd=tmp_path, env=env, capture_output=True, text=True, timeout=330,
            )
        except subprocess.TimeoutExpired:
            pytest.fail("no results within 330 s\n" + _logs(logs))
    finally:
        for worker in workers:
            _stop(worker)
    assert call.returncode == 0, f"{call.stderr}\n{_logs(logs)}"
    return json.loads(call.stdout.strip().splitlines()[-1])


def _logs(logs: dict) -> str:
    return "\n".join(f"--- worker {k}\n{p.read_text()}" for k, p in logs.items())


@pytest.mark.parametrize(
    ("flow", "ran"),
    [
        ("LastIgnores", ["a.ok", "a.ignored"]),
        ("LastIgnoresObject", ["a.ok", "a.ignored_object"]),
        ("LastIgnoresRetries", ["a.ok", "a.ignored_retries", "a.ignored_retries"]),
        ("PlainLastIgnores", ["a.ok", "a.plain_ignored"]),
        ("InnerLast", ["a.ok", "a.ok", "a.ignored"]),
    ],
)
def test_last_step_ignores_its_result(results: dict, flow: str, ran: list) -> None:
    assert results[flow] == {"value": None, "ran": ran}


def test_last_step_on_another_app_ignores_its_result(results: dict) -> None:
    # Celery 5.6.3 stores the real value here: app A doesn't know the task, so
    # it sends ignore_result=False, and from 5.6.3 the message wins.
    assert results["OtherAppLastIgnores"]["value"] in (None, "OtherAppLastIgnores")
    assert results["OtherAppLastIgnores"]["ran"] == ["a.ok", "b.ignored"]


@pytest.mark.parametrize(
    ("flow", "ran"),
    [
        ("LastIgnoresFails", ["a.ok", "a.ignored_fails"]),
        ("MiddleIgnoresFails", ["a.ok", "a.ignored_fails"]),
        ("PlainMiddleFails", ["a.ok", "a.plain_ignored_fails"]),
        ("OtherAppMiddleFails", ["a.ok", "b.ignored_fails"]),
        ("InnerFails", ["a.ok", "a.ok", "a.ignored_fails"]),
    ],
)
def test_failure_of_an_ignoring_step_reaches_the_caller(
    results: dict, flow: str, ran: list
) -> None:
    assert results[flow] == {"error": "ValueError", "ran": ran}


def test_value_the_next_step_cannot_receive_reaches_the_caller(results: dict) -> None:
    assert results["MiddleIgnoresObject"] == {
        "error": "EncodeError",
        "ran": ["a.ok", "a.ignored_object"],
    }


def test_blocked_step_after_an_ignoring_step_reaches_the_caller(results: dict) -> None:
    assert results["BlockedAfterIgnored"] == {"error": "ConditionFailed", "ran": ["a.ignored"]}


@pytest.mark.parametrize("flow", ["WrongOperatorAfterIgnored", "CannotSendAfterIgnored"])
def test_next_step_that_cannot_be_sent_reaches_the_caller(results: dict, flow: str) -> None:
    result = results[flow]
    assert result["ran"] == ["a.ignored"]
    assert result.get("error") not in (None, "TimeoutError"), result


def test_ignoring_step_in_the_middle_does_not_end_the_flow(results: dict) -> None:
    assert results["MiddleIgnores"] == {
        "value": "MiddleIgnores",
        "ran": ["a.ok", "a.ignored", "a.ok"],
    }


def test_error_in_a_hook_does_not_end_the_flow(results: dict) -> None:
    # The step succeeded and the next one is already on its way.
    assert results["BrokenHook"] == {
        "value": "BrokenHook",
        "ran": ["a.broken_hook", "a.slow"],
    }


def test_error_in_the_last_steps_hook_ends_the_flow(results: dict) -> None:
    # Celery 5.7 counts the step as done. Older versions treat it as an error.
    result = results["LastBrokenHook"]
    assert result.pop("ran") == ["a.ok", "a.broken_hook"]
    assert result in ({"value": None}, {"error": "RuntimeError"})


def test_blocked_flow_in_a_hook_does_not_end_this_flow(results: dict) -> None:
    assert results["BlockedFlowInHook"] == {
        "value": "BlockedFlowInHook",
        "ran": ["a.blocked_flow_in_hook", "a.slow"],
    }


def test_blocked_chain_in_a_hook_does_not_end_this_flow(results: dict) -> None:
    # The hook's chain isn't this flow, although it was sent from one of its steps.
    assert results["BlockedChainInHook"] == {
        "value": "BlockedChainInHook",
        "ran": ["a.blocked_chain_in_hook", "a.slow"],
    }


def test_side_job_that_sends_a_bad_value_does_not_end_the_flow(results: dict) -> None:
    assert results["BadSideJob"] == {
        "value": "BadSideJob",
        "ran": ["a.starts_bad_side_job", "a.slow"],
    }


def test_failed_side_job_with_copied_headers_does_not_end_the_flow(results: dict) -> None:
    assert results["TheSideJob"] == {"ran": ["a.ignored_fails"]}
    assert results["SideJob"] == {"value": "SideJob", "ran": ["a.starts_side_job", "a.slow"]}


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("InGroup", {"value": [None, None], "ran": ["a.ignored"] * 2 + ["a.ok"] * 2}),
        ("InChain", {
            "value": {"flow": "InChain", "x": 2}, "ran": ["a.ignored", "a.ok", "a.ok"]}),
        ("InChainFails", {"error": "ValueError", "ran": ["a.ignored_fails", "a.ok"]}),
        ("InChord", {"value": 2, "ran": ["a.ignored"] * 2 + ["a.ok"] * 2}),
    ],
)
def test_flow_inside_celerys_own_group_chain_and_chord(
    results: dict, label: str, expected: dict
) -> None:
    assert results[label] == expected


@pytest.mark.parametrize(
    ("label", "ran"),
    [
        ("CallerIgnores", ["a.ok", "a.ignored"]),
        ("CallerIgnoresFailure", ["a.ok", "a.ignored_fails"]),
        ("PlainChain", ["a.ok", "a.ignored_fails"]),  # not a flow: leave it to Celery
    ],
)
def test_nothing_is_stored(results: dict, label: str, ran: list) -> None:
    assert results[label] == {"ran": ran, "state": "PENDING"}


CHORD_APP = """
import os

from celery import chord
from celeryflow import CeleryFlow, EventTask, FlowBuilder

app = CeleryFlow("chord_app")
app.conf.update(
    broker_url="filesystem://",
    broker_transport_options={
        "data_folder_in": "queue", "data_folder_out": "queue", "control_folder": "control"},
    result_backend=os.environ["CHORD_TEST_REDIS"],
    result_expires=60,
)


@app.task(name="ok", base=EventTask)
def ok(payload):
    return payload


@app.task(name="ignored", base=EventTask, ignore_result=True)
def ignored(payload):
    return payload


@app.task(name="body")
def body(values):
    return len(values)


FlowBuilder.from_dict(app, {"main-flows": [{"name": "Blocked", "flows": [
    {"task": "ignored"}, {"task": "ok", "condition": {"x": {"$eq": 1}}}, {"task": "ok"}]}]})
"""

CHORD_CALLER = """
from chord_app import app, body, chord, ok

flow = app.signature("Blocked", args=({"x": 2},))
try:
    print(chord([flow, ok.s({"x": 2})])(body.s()).get(timeout=20))
except Exception as exc:
    print(type(exc).__name__)
"""


def test_blocked_flow_in_a_chord_still_ends_the_chord(tmp_path: Path, redis_url: str) -> None:
    # Only the Redis backend counts a chord's parts. If our error is stored
    # first, Celery 5.7 takes this part as already counted and never ends the chord.
    for folder in ("queue", "control"):
        (tmp_path / folder).mkdir()
    (tmp_path / "chord_app.py").write_text(CHORD_APP)
    (tmp_path / "caller.py").write_text(CHORD_CALLER)
    pythonpath = os.pathsep.join(filter(None, [str(tmp_path), os.environ.get("PYTHONPATH")]))
    env = {**os.environ, "CHORD_TEST_REDIS": redis_url, "PYTHONPATH": pythonpath}
    log = tmp_path / "worker.log"
    worker = _worker(tmp_path, env, "chord_app", "celery", log)
    try:
        call = subprocess.run(
            [sys.executable, "caller.py"],
            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60,
        )
    finally:
        _stop(worker)
    assert call.stdout.strip() == "ChordError", f"{call.stderr}\n{log.read_text()}"
