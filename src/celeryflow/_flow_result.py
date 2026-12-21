"""Write a flow's end state when its step has ``ignore_result=True`` (#29).

The caller of a flow waits on the flow's task id. Celery gives that id to the
last step, so the last step's result is the flow's result. A step that ignores
its result stores nothing. If it is the last step, or if it fails, nobody
writes the flow's id and ``get()`` waits forever.

The worker that opens a flow puts the flow's id in a header on each step. The
worker that runs an ignoring step compares that id with the step's own id:

* the step succeeded and the ids match: it was the last step, so store
  ``SUCCESS`` with ``None``;
* the step succeeded and the ids differ: the flow goes on, so do nothing;
* the step raised, or the next step couldn't be sent: the flow stops here, so
  store the error.

The step's return value isn't stored or encoded here. These are signal handlers,
not ``EventTask`` methods, so they also cover steps that use Celery's plain
``Task``, and a subclass can't turn them off by accident.
"""
from __future__ import annotations

from typing import Any

from celery import Task, signals, states
from celery.app.task import Context

try:
    # Celery 5.6.3 and newer: the message's ignore_result wins over the task's.
    from celery.app.trace import get_actual_ignore_result as _ignores_result
except ImportError:

    def _ignores_result(task: Task, request: Any) -> bool:
        return task.ignore_result


FLOW_ID_HEADER = "celeryflow_flow_id"


def put_flow_id_in_header(step: Any, flow_id: str) -> Any:
    """Tell the worker that runs ``step`` which flow it belongs to."""
    options = dict(step.options)
    options["headers"] = {**(options.get("headers") or {}), FLOW_ID_HEADER: flow_id}
    step["options"] = options
    return step


def _flow_id(request: Any) -> str | None:
    value = getattr(request, FLOW_ID_HEADER, None)
    if value is None:
        value = (getattr(request, "headers", None) or {}).get(FLOW_ID_HEADER)
    return value


def _step_ids(chain: Any) -> list[str]:
    """The task ids of the steps in a message's ``chain``."""
    ids = [(sig.get("options") or {}).get("task_id") for sig in chain or []]
    return [task_id for task_id in ids if task_id]


def mark_unsent(exc: BaseException, task_id: str | None, chain: Any) -> None:
    """Note on ``exc`` which steps won't run because this one couldn't be sent.

    A hook can send tasks of its own, and they can fail the same way. With the
    ids, the handlers below can tell if it was this flow that stopped.
    """
    exc.unsent_step_ids = [task_id, *_step_ids(chain)]


def _flow_was_not_sent_on(request: Any, exc: BaseException) -> bool:
    """True if ``exc`` kept the flow's last step from being sent."""
    return _flow_id(request) in getattr(exc, "unsent_step_ids", ())


def _store_error(task: Task, request: Any, exc: BaseException, einfo: Any) -> None:
    """Store ``exc`` for the flow and for every later step that won't run now.

    The later ids matter when the flow is itself part of a longer chain: that
    chain's caller waits on the id of its last task.
    """
    flow_id = _flow_id(request)
    if flow_id is None:
        return
    for task_id in dict.fromkeys([flow_id, *_step_ids(request.chain)]):
        task.backend.store_result(
            task_id, exc, states.FAILURE, traceback=getattr(einfo, "traceback", None)
        )


@signals.task_success.connect
def _on_step_success(sender: Task, **_: Any) -> None:
    request = sender.request
    flow_id = _flow_id(request)
    if flow_id is None or flow_id != request.id:
        return
    if _ignores_result(sender, request):
        sender.backend.store_result(flow_id, None, states.SUCCESS, request=request)


@signals.task_failure.connect
def _on_step_failure(sender: Task, exception: BaseException, einfo: Any, **_: Any) -> None:
    request = sender.request
    if not _ignores_result(sender, request):
        return  # Celery stores the error
    # A step can start a side job and copy its own headers to it. That job
    # carries the flow's id too, but it isn't a step, so it must not end the
    # flow. A real step is the last one, or the last one comes after it. Celery
    # 5.5 and older take the next step out of the chain before they send it, so
    # also look at the steps that weren't sent.
    is_step = _flow_id(request) in [request.id, *_step_ids(request.chain)]
    if is_step or _flow_was_not_sent_on(request, exception):
        _store_error(sender, request, exception, einfo)


@signals.task_internal_error.connect
def _on_error_outside_the_step(
    sender: Task, request: Any, exception: BaseException, einfo: Any, **_: Any
) -> None:
    """The step's body succeeded, then something after it raised.

    If the next step couldn't be sent, the flow stops here. If it was a hook
    such as ``on_success``, the next step is already on its way, so only the
    last step may end the flow. ``request`` is a plain dict here: Celery has
    already dropped the task's request.
    """
    context = Context(request or {})
    if not _ignores_result(sender, context):
        return
    if any("chord" in (sig.get("options") or {}) for sig in context.chain or []):
        # The flow is part of a chord. Celery ends the chord right after this,
        # but 5.7 skips it if the step already has an error stored.
        return
    is_last = context.id and _flow_id(context) == context.id
    if is_last or _flow_was_not_sent_on(context, exception):
        _store_error(sender, context, exception, einfo)
