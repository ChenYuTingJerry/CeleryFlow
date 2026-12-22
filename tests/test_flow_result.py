"""When the worker that opens a flow marks its steps with the flow's id (#29).

``test_ignored_step_result.py`` covers the rest on real workers.
"""
from __future__ import annotations

from types import SimpleNamespace

import celery
import pytest

from celeryflow import CeleryFlow, ConditionFailed, EventTask, FlowBuilder, _flow_result
from celeryflow._flow_result import FLOW_ID_HEADER, _ignores_result


@pytest.fixture
def open_flow(monkeypatch):
    """Run the entry task's body with a given request; return each step's headers."""
    app = CeleryFlow("flow_result", broker="memory://", set_as_current=False)

    @app.task(name="step", base=EventTask)
    def step(payload):
        return payload

    FlowBuilder.from_dict(app, {"main-flows": [
        {"name": "F", "flows": [
            {"task": "step"}, {"task": "step", "condition": {"x": {"$eq": 1}}}]},
    ]})
    entry = app.tasks["F"]
    sent = []
    monkeypatch.setattr(type(entry), "replace", lambda self, sig: sent.append(sig))

    def run(**request):
        entry.push_request(**request)
        try:
            entry.run({"x": 1})
        finally:
            entry.pop_request()
        return [task.options.get("headers") or {} for task in sent.pop().tasks]

    return run


# Celery 5.7 sends None when the caller used send_task() and said nothing.
@pytest.mark.parametrize("ignore_result", [False, None])
def test_every_step_gets_the_flow_id(open_flow, ignore_result):
    headers = open_flow(id="F1", ignore_result=ignore_result)
    assert [h[FLOW_ID_HEADER] for h in headers] == ["F1", "F1"]


def test_the_condition_header_is_kept(open_flow):
    headers = open_flow(id="F1", ignore_result=False)
    assert set(headers[1]) == {"celeryflow_condition", FLOW_ID_HEADER}


@pytest.mark.parametrize(
    "request_fields",
    [
        {"id": "F1", "ignore_result": True},
        {"id": "F1", "ignore_result": False, "is_eager": True},
    ],
    ids=["caller ignores the result", "eager"],
)
def test_steps_are_not_marked_when_nobody_reads_the_backend(open_flow, request_fields):
    assert all(FLOW_ID_HEADER not in h for h in open_flow(**request_fields))


def test_marking_one_run_does_not_leak_into_the_next(open_flow):
    open_flow(id="F1", ignore_result=False)
    assert all(FLOW_ID_HEADER not in h for h in open_flow(id="F2", ignore_result=True))


@pytest.mark.skipif(celery.VERSION < (5, 6, 3), reason="the task's own setting wins")
def test_celerys_own_rule_for_ignore_result_is_used():
    # It's internal to Celery. If it moves, the fallback would be wrong without any error.
    assert _ignores_result.__module__.startswith("celery.")


def test_an_error_says_which_steps_were_not_sent():
    app = CeleryFlow("unsent", broker="memory://", set_as_current=False)
    step = app.task(name="step", base=EventTask)(_same)
    rest = [step.s().set(task_id="C")]
    with pytest.raises(ConditionFailed) as failed:
        step.apply_async(({"x": 2},), task_id="B", chain=rest, condition={"x": {"$eq": 1}})
    assert failed.value.unsent_step_ids == ["B", "C"]
    with pytest.raises(TypeError) as failed:
        step.apply_async((), task_id="B", chain=rest)  # an argument is missing
    assert failed.value.unsent_step_ids == ["B", "C"]


# The handlers, with a backend that only records what is stored. The flow is F1.

@pytest.fixture
def make_step():
    app = CeleryFlow("handlers", broker="memory://", set_as_current=False)

    def make(ignore_result):
        step = app.task(name=f"step_{ignore_result}", base=EventTask,
                        ignore_result=ignore_result)(_same)
        step.stored = []
        step.backend = SimpleNamespace(
            store_result=lambda task_id, result, state, **_: step.stored.append((task_id, state)))
        return step

    return make


def _request(ignore_result, **fields):
    return {"id": "F1", FLOW_ID_HEADER: "F1", "ignore_result": ignore_result, **fields}


@pytest.mark.parametrize("ignore_result", [True, False])
def test_only_an_ignoring_step_stores_the_end_state(make_step, ignore_result):
    # Celery stores the result of a normal step. Storing None would replace it.
    step = make_step(ignore_result)
    step.push_request(**_request(ignore_result))
    try:
        _flow_result._on_step_success(step)
        _flow_result._on_step_failure(step, ValueError(), None)
    finally:
        step.pop_request()
    _flow_result._on_error_outside_the_step(step, _request(ignore_result), ValueError(), None)
    expected = [("F1", "SUCCESS"), ("F1", "FAILURE"), ("F1", "FAILURE")]
    assert step.stored == (expected if ignore_result else [])


@pytest.mark.parametrize(
    ("unsent", "later", "stored"),
    [
        (["B", "F1"], {}, [("F1", "FAILURE")]),
        (["X8", "Y9"], {}, []),  # a chain that a hook sent
        (["B", "F1"], {"chord": {}}, []),  # Celery ends the chord itself
    ],
    ids=["this flow", "another chain", "in a chord"],
)
def test_error_after_a_middle_step(make_step, unsent, later, stored):
    step = make_step(True)
    error = ValueError()
    error.unsent_step_ids = unsent
    chain = [{"options": {"task_id": "F1", **later}}]
    _flow_result._on_error_outside_the_step(
        step, _request(True, id="A", chain=chain), error, None)
    assert step.stored == stored


def _same(payload):
    return payload
