"""When the worker that opens a flow marks its steps with the flow's id (#29).

``test_ignored_step_result.py`` covers the rest on real workers.
"""
from __future__ import annotations

import celery
import pytest

from celeryflow import CeleryFlow, ConditionFailed, EventTask, FlowBuilder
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


@pytest.mark.parametrize(("options", "blocked"), [({}, False), ({"chain": []}, True)])
def test_a_failed_condition_says_if_it_blocked_the_next_step(options, blocked):
    # Celery passes ``chain`` only when it sends a step of a chain. Without it,
    # the condition belongs to something a hook or the caller sent.
    app = CeleryFlow("blocked", broker="memory://", set_as_current=False)
    step = app.task(name="step", base=EventTask)(_same)
    with pytest.raises(ConditionFailed) as failed:
        step.apply_async(({"x": 2},), condition={"x": {"$eq": 1}}, **options)
    assert failed.value.blocked_next_step is blocked


def _same(payload):
    return payload
