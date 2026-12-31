"""The ``CeleryFlow`` Celery subclass.

A thin wrapper that adds:

* Task-name normalisation — strips a ``{worker_name}.tasks.`` prefix so the
  declared task name matches the short name used in flow definitions
  (``order.task_a`` instead of ``my_worker.tasks.order.task_a``).
* The condition check on every task, so a flow step can be a normal
  ``@app.task`` (:meth:`CeleryFlow._gated`).
* :meth:`execute_flow` — convenience for synchronously running a registered
  flow against a payload, useful for tests and ad-hoc invocations.
"""
from __future__ import annotations

import inspect
import logging
from typing import Any

from celery import Celery, Task, chain
from celery.utils.imports import symbol_by_name

from celeryflow.tasks import ConditionGate, EventTask


class CeleryFlow(Celery):
    """Celery app with flow-aware task naming and helpers."""

    def __init__(
        self,
        worker_name: str,
        *args: Any,
        config_obj: Any | None = None,
        logger: logging.Logger | None = None,
        flows: dict[str, list[Any]] | None = None,
        **kwargs: Any,
    ) -> None:
        self.worker_name = worker_name
        self._celeryflow_logger = logger
        # Flows built on this app, by name. Carried through pickling so a
        # spawned pool child can register them on its rebuilt copy.
        self._celeryflow_flows: dict[str, list[Any]] = dict(flows or {})
        self._pre_text = f"{worker_name}.tasks."
        super().__init__(worker_name, *args, **kwargs)
        if self._celeryflow_flows:
            self.on_after_finalize.connect(self._install_flows, weak=False)
        if config_obj is not None:
            self.config_from_object(config_obj)

    def __reduce_keys__(self) -> dict[str, Any]:
        # Celery pickles an app as ``cls(**__reduce_keys__())``. A pool that
        # starts workers with spawn (billiard 4.3+ on macOS, always on
        # Windows) sends the app this way, and ``worker_name`` is required.
        keys = super().__reduce_keys__()
        keys["worker_name"] = keys.pop("main")
        keys["flows"] = self._celeryflow_flows
        keys["logger"] = self._celeryflow_logger
        return keys

    def _install_flows(self, sender: Any = None, **_: Any) -> None:
        from celeryflow.builder import FlowBuilder

        for name, steps in self._celeryflow_flows.items():
            FlowBuilder._add_entry_task(self, name, steps)

    @staticmethod
    def _gated(base: type, gate: type = ConditionGate) -> type:
        """Return ``base`` with the condition check in front of it (#34).

        A user's own class gets only the check, not the whole ``EventTask``: that
        would hide the class's ``logger``, hooks and ``run``.
        """
        if issubclass(base, ConditionGate):
            return base
        return type(base.__name__, (gate, base), {
            "__module__": base.__module__,
            "__qualname__": base.__qualname__,
            "__doc__": base.__doc__,
        })

    def _default_base(self) -> type:
        """The class for a task without ``base=``.

        It isn't set as ``task_cls``, because Celery's Django fixup only adds its
        ``DjangoTask`` if ``task_cls`` is still Celery's own.
        """
        picked_by_celery = symbol_by_name(self.task_cls).__module__.startswith("celery.")
        return self._gated(self.Task, EventTask if picked_by_celery else ConditionGate)

    def _task_from_fun(  # type: ignore[override]
        self,
        fun: Any,
        name: str | None = None,
        base: type | None = None,
        bind: bool = False,
        **options: Any,
    ) -> Any:
        """Celery builds every ``@app.task`` and ``@shared_task`` here."""
        # Celery's own tasks stay as they are. ``celery.chord_unlock`` retries
        # every second, and each retry would be logged.
        if fun.__module__ != "celery.app.builtins":
            base = self._gated(base) if base else self._default_base()
        return super()._task_from_fun(fun, name=name, base=base, bind=bind, **options)

    def register_task(self, task: Any, **options: Any) -> Any:
        """Register a class based task, with the condition check in front of its class."""
        task = task() if inspect.isclass(task) else task
        if issubclass(type(task), Task):  # not a proxy for another app's task
            # Celery binds only the new class, so bind the user's class here.
            # Without it, ``MyTask().delay()`` uses whichever app is current.
            type(task).bind(self)
            # Change the class, not the object: the caller may keep a reference to it.
            task.__class__ = self._gated(type(task))
        return super().register_task(task, **options)

    def gen_task_name(self, name: str, module: str) -> str:  # type: ignore[override]
        if module.startswith(self._pre_text):
            module = module[len(self._pre_text) :]
        return super().gen_task_name(name, module)

    def execute_flow(self, flow_name: str, payload: Any) -> Any:
        """Run a registered flow in this process against ``payload``.

        Each step runs inline with ``apply()``. No worker and no broker are
        needed, and ``task_always_eager`` doesn't matter. A step whose
        condition doesn't match raises :class:`~celeryflow.exceptions.ConditionFailed`
        here, and that step and the ones after it don't run. If the last step
        is another flow and the condition is inside it, this returns a failed
        result and ``.get()`` raises instead. Returns the result of the last step.
        """
        from celeryflow.builder import require_condition_check

        task = self.tasks[flow_name]
        steps = list(task.task_list)
        if not steps:
            return payload
        for step in steps:
            require_condition_check(self, step)
        return chain(*steps).apply(args=(payload,))
