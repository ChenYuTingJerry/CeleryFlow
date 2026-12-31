"""Celery Task base classes used by celeryflow.

Three layers:

* :class:`FlowTask` — primitive base class for flow tasks. The runtime chain
  splicing that expands a flow entry task into its pipeline lives in the
  builder's entry task via Celery's ``Task.replace``; this class carries the
  shared structured-logging extras helper.
* :class:`ConditionGate` checks a step's condition before the step runs. It
  works in front of any Celery task class.
* :class:`EventTask` adds the condition check, structured logging hooks
  (success / failure / retry), and JSON-safe serialization of payloads.

None of them assumes anything about the business domain. Set a logger on
``CeleryFlow`` for app-specific lifecycle events, or use
``EventTask.bind_logger`` to set a default.
"""
from __future__ import annotations

import json
import logging
from functools import cached_property
from typing import Any

from celery import Task

from celeryflow._flow_result import mark_unsent
from celeryflow._header import HEADER, decode_condition, received_condition, take_condition
from celeryflow.conditions import check_conditions
from celeryflow.encoding import CeleryFlowJSONEncoder
from celeryflow.exceptions import ConditionFailed


class FlowTask(Task):
    """Base class for flow tasks.

    Provides the structured-logging extras helper shared with
    :class:`EventTask`. The runtime chain splicing that expands a flow entry
    task into its pipeline lives in the builder's entry task, which uses
    Celery's public ``Task.replace``.
    """

    abstract = True

    def run(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover - placeholder
        return None

    def get_base_extra(self, payload: Any = None) -> dict[str, Any]:
        """Build the structured-logging extras for the current task invocation."""
        extra = {
            "task_id": self.request.id,
            "process_id": self.request.root_id,
            "parent_id": self.request.parent_id,
            "task_name": self.name,
        }
        if isinstance(payload, dict):
            cid = payload.get("correlation_id")
            if cid:
                extra["correlation_id"] = cid
        return extra


def _extract_payload(args: tuple, kwargs: dict) -> Any:
    """Best-effort payload extraction for callbacks.

    Convention: payload is either ``args[0]`` (most common — chain hands the
    previous task's return value as the first positional arg) or the
    ``payload`` keyword.
    """
    if args:
        return args[0]
    return kwargs.get("payload")


class ConditionGate:
    """Checks a step's condition. Goes in front of a Celery task class.

    :class:`EventTask` includes it. A ``CeleryFlow`` app also puts it in front
    of a user's own task class (#34), so it must not get in the way of that
    class: it has no attributes and no hooks, and it passes every call on.

    A step's condition comes from the flow definition. The worker that opens
    the flow puts it in the step's ``celeryflow_condition`` header. It is
    checked in two places, and a failing condition raises
    :class:`celeryflow.exceptions.ConditionFailed`, so the step and the steps
    after it don't run:

    * the sender, in ``apply_async`` / ``apply``, when it has the task
      registered. The header is taken off, so the step isn't checked twice.
    * the receiver, in ``__call__``, before the task body. This covers a sender
      that doesn't know the task, for example a step owned by another app
      (#32).

    The old ``condition`` dispatch option is still read by the sender.

    A retry isn't checked again: the condition is checked once, when the step
    first starts. See :meth:`signature_from_request`.
    """

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        _check_received_condition(self, args, kwargs)
        return _run_body(self, super().__call__, args, kwargs)

    # Both methods pass the arguments on the way they came, because a user's
    # class may have a different signature. The payload is in ``args``.
    def apply_async(self, *call_args: Any, **options: Any) -> Any:
        try:
            args = call_args[0] if call_args else options.get("args")
            _check_condition(args, take_condition(options, self.app.conf.accept_content))
            return super().apply_async(*call_args, **options)
        except Exception as exc:
            # If this was a flow's next step, the flow stops here (#29).
            task_id = call_args[2] if len(call_args) > 2 else options.get("task_id")
            mark_unsent(exc, task_id, options.get("chain"))
            raise

    def apply(self, *call_args: Any, **options: Any) -> Any:
        # chain(...).apply() and execute_flow() run each step through apply(),
        # never apply_async(), so the gate has to live here too (#16).
        args = call_args[0] if call_args else options.get("args")
        _check_condition(args, take_condition(options, self.app.conf.accept_content))
        return super().apply(*call_args, **options)

    def signature_from_request(self, request: Any = None, *args: Any, **kwargs: Any) -> Any:
        """Build the signature Celery sends to retry this task, without its condition.

        Celery copies the request's headers into a retry, so this step's
        condition header would come back and be checked again, against a
        payload that may have changed. A failing check inside ``retry`` becomes
        ``Reject(requeue=False)`` and the caller waits forever. Celery 5.7 also
        uses this method to retry a task after its worker was lost. Later steps
        keep their own headers in ``request.chain``, so they're still checked.
        """
        sig = super().signature_from_request(request, *args, **kwargs)
        headers = sig.options.get("headers")
        if headers and HEADER in headers:
            headers = {k: v for k, v in headers.items() if k != HEADER}
            if headers:
                sig.options["headers"] = headers
            else:
                del sig.options["headers"]
        return sig


class EventTask(ConditionGate, FlowTask):
    """Flow task with condition gating and lifecycle logging.

    A task subclass or instance can set its own ``logger`` attribute.
    Otherwise the app's logger takes precedence over the default set by
    :meth:`bind_logger`.

    A ``CeleryFlow`` app uses this class for every task that doesn't set its own
    ``base``. On a plain ``Celery`` app, pass ``base=EventTask`` yourself.

    The condition check comes from :class:`ConditionGate`.
    """

    abstract = True
    logger: logging.Logger | None = None

    @classmethod
    def bind_logger(cls, logger: logging.Logger) -> None:
        """Set the logger for this task class, or the default on EventTask."""
        cls.logger = logger

    # ------------------------------------------------------------------
    # public properties. Not ``property``: a user's task has to be able to set
    # attributes with these names.

    @cached_property
    def task_name(self) -> str:
        """Short name (the last dotted component of ``self.name``)."""
        return self.name[self.name.rfind(".") + 1 :]

    @cached_property
    def description(self) -> str:
        """Human-readable description used in log messages."""
        return self.task_name.replace("_", " ")

    # ------------------------------------------------------------------
    # Celery hooks

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        _check_received_condition(self, args, kwargs)
        payload = _extract_payload(args, kwargs)
        self._log("debug", f"{self.description} Start", payload, input=payload)
        return _run_body(self, super(ConditionGate, self).__call__, args, kwargs)

    def on_success(self, retval: Any, task_id: str, args: tuple, kwargs: dict) -> None:
        payload = _extract_payload(args, kwargs)
        self._log("info", f"{self.description} End", payload, output=retval)

    def on_failure(self, exc, task_id, args, kwargs, einfo) -> None:  # type: ignore[override]
        payload = _extract_payload(args or (), kwargs or {})
        self._log("error", f"{self.description} Failed", payload, reason=str(exc))

    def on_retry(self, exc, task_id, args, kwargs, einfo) -> None:  # type: ignore[override]
        payload = _extract_payload(args or (), kwargs or {})
        self._log("warning", f"{self.description} Retry", payload, reason=str(exc))

    # ------------------------------------------------------------------
    # internal helpers

    def _get_logger(self) -> logging.Logger | None:
        if "logger" not in vars(self):
            for task_class in type(self).__mro__:
                if task_class is EventTask:
                    app_logger = getattr(self.app, "_celeryflow_logger", None)
                    return self.logger if app_logger is None else app_logger
                if "logger" in vars(task_class):
                    break
        return self.logger

    def _log(self, level: str, message: str, payload: Any, **extras: Any) -> None:
        logger = self._get_logger()
        if logger is None:
            return
        extra = self.get_base_extra(payload)
        for k, v in extras.items():
            try:
                extra[k] = json.dumps(v, ensure_ascii=False, cls=CeleryFlowJSONEncoder)
            except (TypeError, ValueError):
                extra[k] = repr(v)
        try:
            getattr(logger, level)(message, extra=extra)
        except Exception:
            # A record factory can already own a field such as task_id, or a
            # handler can fail. Neither should change the task's outcome.
            return


def _check_received_condition(task: Any, args: tuple, kwargs: dict) -> None:
    """Check the condition that came with the message ``task`` is running, if any.

    Only once per message: a task that calls itself comes here again, with other
    arguments, and that call isn't a step.
    """
    request = task.request
    value = received_condition(request)
    if value is None or getattr(request, "_celeryflow_checked", False):
        return
    request._celeryflow_checked = True
    condition = decode_condition(value, task.app.conf.accept_content)
    _check_condition((_extract_payload(args, kwargs),), condition)


def _run_body(task: Any, parent: Any, args: tuple, kwargs: dict) -> Any:
    """Run the task body. ``parent`` is the next ``__call__`` after ours."""
    # Celery says to call self.run here, not super().__call__:
    # https://docs.celeryq.dev/en/stable/userguide/application.html#abstract-tasks
    # These cases still need super().__call__:
    request = task.request_stack.top
    if (
        request is None  # a direct call, task(payload)
        or request.called_directly  # a direct call that calls itself
        or getattr(request, "_protected", False)  # a running task that calls itself
        or parent.__func__ is not Task.__call__  # another class has its own __call__
    ):
        return parent(*args, **kwargs)
    request._protected = 1  # Celery's worker uses this flag the same way
    return task.run(*args, **kwargs)


def _check_condition(args: tuple | list | None, condition: dict[str, Any] | None) -> None:
    """Raise :class:`ConditionFailed` if ``condition`` doesn't match the payload.

    The payload is ``args[0]``. A field missing from the payload counts as
    passing.
    """
    if not condition:
        return
    payload = (args or (None,))[0]
    if not isinstance(payload, dict):
        return
    # evaluate all clauses; the first failing clause raises
    for field, statements in condition.items():
        if field in payload and not check_conditions({field: payload[field]}, {field: statements}):
            raise ConditionFailed(field, payload[field], statements)
