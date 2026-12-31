"""Tests for EventTask — condition gating, logging, and chain manipulation."""
from __future__ import annotations

import logging

import pytest
from celery import Task, current_task
from celery.app import trace

from celeryflow import CeleryFlow, EventTask
from celeryflow.exceptions import ConditionFailed


class TestEventTaskCondition:
    def test_apply_async_passes_when_condition_met(self, eager_app):
        @eager_app.task(name="check.passes", base=EventTask)
        def t(payload):
            return payload

        result = t.apply_async(args=({"sn": "1234"},), condition={"sn": {"$eq": "1234"}})
        assert result.get() == {"sn": "1234"}

    def test_apply_async_raises_when_condition_fails(self, eager_app):
        @eager_app.task(name="check.fails", base=EventTask)
        def t(payload):
            return payload

        with pytest.raises(ConditionFailed) as exc_info:
            t.apply_async(args=({"sn": "9999"},), condition={"sn": {"$eq": "1234"}})
        assert exc_info.value.field == "sn"
        assert exc_info.value.value == "9999"

    def test_condition_field_missing_passes_through(self, eager_app):
        """A condition on a field absent from the payload should not block."""
        @eager_app.task(name="check.missing", base=EventTask)
        def t(payload):
            return payload

        result = t.apply_async(args=({"other": "x"},), condition={"sn": {"$eq": "1234"}})
        assert result.get() == {"other": "x"}


class TestEventTaskLogging:
    def test_each_app_uses_its_own_logger(self, caplog, monkeypatch):
        monkeypatch.setattr(EventTask, "logger", None)
        with (
            CeleryFlow("one", logger=logging.getLogger("celeryflow.one")) as one,
            CeleryFlow("two", logger=logging.getLogger("celeryflow.two")) as two,
            CeleryFlow("quiet") as quiet,
        ):
            for app in (one, two, quiet):
                app.conf.update(
                    broker_url="memory://",
                    result_backend="cache+memory://",
                )

            @one.task(name="one.echo", base=EventTask, shared=False)
            def echo_one(payload):
                return payload

            @two.task(name="two.echo", base=EventTask, shared=False)
            def echo_two(payload):
                return payload

            @quiet.task(name="quiet.echo", base=EventTask, shared=False)
            def echo_quiet(payload):
                return payload

            with caplog.at_level(logging.DEBUG, logger="celeryflow"):
                for task in (echo_one, echo_two, echo_quiet):
                    assert task.apply(args=({},)).get() == {}

        assert {(r.task_name, r.name) for r in caplog.records if r.name.startswith("celeryflow")} == {
            ("one.echo", "celeryflow.one"),
            ("two.echo", "celeryflow.two"),
        }

    def test_task_logger_can_override_app_logger(self, caplog, monkeypatch):
        monkeypatch.setattr(EventTask, "logger", None)

        class LoggedTask(EventTask):
            logger = logging.getLogger("celeryflow.task")

        with CeleryFlow("one", logger=logging.getLogger("celeryflow.app")) as app:
            app.conf.update(broker_url="memory://", result_backend="cache+memory://")

            @app.task(name="one.echo", base=LoggedTask, shared=False)
            def echo(payload):
                return payload

            with caplog.at_level(logging.DEBUG, logger="celeryflow"):
                assert echo.apply(args=({},)).get() == {}

        assert {r.name for r in caplog.records if r.name.startswith("celeryflow")} == {
            "celeryflow.task"
        }

    def test_bind_logger_records_lifecycle(self, eager_app, caplog):
        EventTask.bind_logger(logging.getLogger("celeryflow.test"))
        try:
            @eager_app.task(name="log.task", base=EventTask)
            def t(payload):
                return payload

            with caplog.at_level(logging.DEBUG, logger="celeryflow.test"):
                t.apply(args=({"hello": "world"},))

            messages = [r.message for r in caplog.records]
            assert any("Start" in m for m in messages)
            assert any("End" in m for m in messages)
        finally:
            EventTask.logger = None

    def test_log_record_with_task_id_does_not_break_task(self, eager_app, monkeypatch, caplog):
        factory = logging.getLogRecordFactory()

        def with_task_id(*args, **kwargs):
            record = factory(*args, **kwargs)
            record.task_id = "from-factory"
            return record

        logger = logging.getLogger("celeryflow.collision")
        monkeypatch.setattr(EventTask, "logger", logger)

        @eager_app.task(name="log.collision", base=EventTask)
        def echo(payload):
            return payload

        logging.setLogRecordFactory(with_task_id)
        try:
            with caplog.at_level(logging.DEBUG, logger=logger.name):
                assert echo.apply(args=({"n": 3},)).get() == {"n": 3}
        finally:
            logging.setLogRecordFactory(factory)

    def test_broken_handler_does_not_hide_task_error(self, eager_app, monkeypatch):
        logger = logging.getLogger("celeryflow.broken")
        monkeypatch.setattr(EventTask, "logger", logger)

        def broken(*args, **kwargs):
            raise OSError("log unavailable")

        monkeypatch.setattr(logger, "error", broken)

        @eager_app.task(name="log.failure", base=EventTask)
        def fail(payload):
            raise ValueError("task error")

        with pytest.raises(ValueError, match="task error"):
            fail.apply(args=({},), throw=False).get()

    def test_no_logger_is_silent(self, eager_app, caplog):
        EventTask.logger = None

        @eager_app.task(name="log.silent", base=EventTask)
        def t(payload):
            return payload

        with caplog.at_level(logging.DEBUG):
            t.apply(args=({"hello": "world"},))

        # nothing from celeryflow.*
        assert not [r for r in caplog.records if r.name.startswith("celeryflow")]


def run_directly(task, payload):
    return task(payload)


def run_with_apply(task, payload):
    return task.apply(args=(payload,)).get()


def run_with_worker_code(task, payload):
    """Run ``task`` the way a worker process does, with Celery's patches on."""
    app, task_id = task.app, f"worker-{task.name}"
    app.finalize()
    trace.setup_worker_optimizations(app)
    try:
        tracer = trace.build_tracer(task.name, app.tasks[task.name], app=app, eager=False)
        tracer(task_id, (payload,), {}, {"id": task_id, "is_eager": False})
    finally:
        trace.reset_worker_optimizations(app)
    return app.backend.get_result(task_id)


class TestEventTaskRequest:
    """The body must see the request the task was started with.

    ``Task.__call__`` can push a second one, and Celery's docs say to call
    ``self.run`` from a custom ``__call__`` instead. A direct call still needs
    ``Task.__call__``, and another class's ``__call__`` must still run.
    """

    def test_the_body_sees_the_current_request(self, eager_app):
        @eager_app.task(name="request.seen", base=EventTask, bind=True)
        def t(self, payload):
            return self.request.id, len(self.request_stack)

        t.push_request(id="abc", called_directly=False)
        try:
            assert t({}) == ("abc", 1)
        finally:
            t.pop_request()

    def test_a_retry_under_apply_runs_the_step_again(self, eager_app):
        # With this on, Celery raises Retry instead of running the task again.
        eager_app.conf.task_eager_propagates = False
        attempts = []

        @eager_app.task(name="request.retry", base=EventTask, bind=True)
        def t(self, payload):
            attempts.append(self.request.retries)
            if not attempts[1:]:
                raise self.retry(countdown=0)
            return payload

        assert t.apply(args=({"x": 1},)).get() == {"x": 1}
        assert attempts == [0, 1]

    def test_a_direct_call_gets_its_own_request(self, eager_app):
        seen = []

        @eager_app.task(name="request.direct", base=EventTask, bind=True)
        def t(self, payload):
            leftover = getattr(self.request, "mark", None)
            self.request.mark = "set"
            seen.append((self.request.args, current_task.name, leftover))
            return self.request.id, self.request.called_directly

        assert t({"x": 1}) == (None, True)
        assert t({"x": 2}) == (None, True)
        assert seen == [
            (({"x": 1},), "request.direct", None),
            (({"x": 2},), "request.direct", None),
        ]

    def test_a_direct_call_inside_another_task_gets_its_own_request(self, eager_app):
        @eager_app.task(name="request.inner", base=EventTask, bind=True)
        def inner(self, payload):
            return self.request.args, current_task.name

        @eager_app.task(name="request.outer", base=EventTask)
        def outer(payload):
            return inner({"x": 2}), current_task.name

        result = outer.apply(args=({"x": 1},)).get()

        assert result == ((({"x": 2},), "request.inner"), "request.outer")

    @pytest.mark.parametrize("run", [run_directly, run_with_apply, run_with_worker_code])
    def test_a_task_that_calls_itself_gets_a_new_request(self, eager_app, run):
        @eager_app.task(name="request.batch", base=EventTask, bind=True)
        def t(self, payload):
            if "items" in payload:
                inner = [self({"item": i}) for i in payload["items"]]
                return [inner, list(self.request.args)]
            return list(self.request.args)

        payload = {"items": [1, 2]}

        assert run(t, payload) == [[[{"item": 1}], [{"item": 2}]], [payload]]

    @pytest.mark.parametrize("run", [run_directly, run_with_apply, run_with_worker_code])
    def test_another_class_in_the_mro_still_runs(self, eager_app, run):
        opened = []

        class ContextTask(Task):
            def __call__(self, *args, **kwargs):
                opened.append(self.name)
                return self.run(*args, **kwargs)

        class Both(EventTask, ContextTask):
            pass

        @eager_app.task(name="request.context", base=Both)
        def t(payload):
            return payload

        assert run(t, {"x": 1}) == {"x": 1}
        assert opened == ["request.context"]

    def test_keyword_arguments_reach_the_body(self, eager_app):
        @eager_app.task(name="request.kwargs", base=EventTask)
        def t(payload, extra=None):
            return payload, extra

        assert t({"x": 1}, extra=2) == ({"x": 1}, 2)
        assert t.apply(args=({"x": 1},), kwargs={"extra": 2}).get() == ({"x": 1}, 2)


class TestEventTaskProperties:
    def test_task_name_strips_dotted_prefix(self, eager_app):
        @eager_app.task(name="some.module.do_thing", base=EventTask)
        def t(payload):
            return payload

        assert t.task_name == "do_thing"
        assert t.description == "do thing"
