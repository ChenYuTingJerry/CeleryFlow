"""``execute_flow()`` and ``EventTask.apply()`` must check conditions (#16).

``execute_flow()`` runs the chain in-process with ``apply()``, which never
goes through ``apply_async()``. Before #16 the condition gate lived only in
``apply_async()``, so a gated step always ran here.
"""
from __future__ import annotations

import pytest

from celeryflow import CeleryFlow, FlowBuilder
from celeryflow.exceptions import ConditionFailed
from celeryflow.tasks import EventTask

GATE = {"customer_type": {"$eq": "returning"}}


@pytest.fixture
def lazy_app() -> CeleryFlow:
    """An app without ``task_always_eager``: ``execute_flow()`` must not need it."""
    app = CeleryFlow("test_lazy")
    app.conf.update(broker_url="memory://", result_backend="cache+memory://")
    return app


@pytest.fixture(params=["eager_app", "lazy_app"])
def app(request) -> CeleryFlow:
    return request.getfixturevalue(request.param)


@pytest.fixture
def ran(app) -> list[str]:
    """Register head / gated / tail steps and return the list of steps that ran."""
    calls: list[str] = []

    def make(name):
        # shared=False: a shared task with the same name would reach the
        # other parametrized app and record into an earlier test's list.
        @app.task(name=f"order.{name}", base=EventTask, shared=False)
        def step(payload):
            calls.append(name)
            return {**payload, name: True}

        return step

    for name in ("head", "gated", "tail"):
        make(name)
    return calls


def _flow(app, gated_first=False):
    steps = [{"task": "order.head"}, {"task": "order.gated", "condition": GATE}, {"task": "order.tail"}]
    if gated_first:
        steps = steps[1:]
    FlowBuilder.from_dict(app, {"main-flows": [{"name": "F", "flows": steps}]})


def test_failing_condition_stops_the_flow(app, ran):
    _flow(app)

    with pytest.raises(ConditionFailed) as caught:
        app.execute_flow("F", {"customer_type": "new"})

    assert ran == ["head"]
    assert caught.value.args == ("customer_type", "new", GATE["customer_type"])


def test_failing_condition_on_the_first_step(app, ran):
    _flow(app, gated_first=True)

    with pytest.raises(ConditionFailed):
        app.execute_flow("F", {"customer_type": "new"})

    assert ran == []


def test_matching_condition_runs_every_step(app, ran):
    _flow(app)

    result = app.execute_flow("F", {"customer_type": "returning"}).get()

    assert ran == ["head", "gated", "tail"]
    assert result == {"customer_type": "returning", "head": True, "gated": True, "tail": True}


def test_apply_checks_the_condition(app, ran):
    with pytest.raises(ConditionFailed):
        app.tasks["order.gated"].apply(args=({"customer_type": "new"},), condition=GATE)

    assert ran == []


def test_apply_without_a_condition_still_runs(app, ran):
    result = app.tasks["order.gated"].apply(args=({"customer_type": "new"},))

    assert result.get() == {"customer_type": "new", "gated": True}


def test_a_flow_inside_a_flow_runs_every_step(app, ran):
    FlowBuilder.from_dict(app, {"main-flows": [
        {"name": "Inner", "flows": [{"task": "order.gated"}, {"task": "order.tail"}]},
        {"name": "Outer", "flows": [{"task": "order.head"}, {"task": "Inner"}]},
    ]})

    result = app.execute_flow("Outer", {}).get()

    assert ran == ["head", "gated", "tail"]
    assert result == {"head": True, "gated": True, "tail": True}


def test_apply_on_a_flow_runs_every_step(app, ran):
    FlowBuilder.from_dict(app, {"main-flows": [
        {"name": "F", "flows": [{"task": "order.head"}, {"task": "order.tail"}]},
    ]})

    result = app.tasks["F"].apply(args=({},)).get()

    assert ran == ["head", "tail"]
    assert result == {"head": True, "tail": True}
