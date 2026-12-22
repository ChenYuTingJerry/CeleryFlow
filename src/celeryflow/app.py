"""The ``CeleryFlow`` Celery subclass.

A thin wrapper that adds:

* Task-name normalisation — strips a ``{worker_name}.tasks.`` prefix so the
  declared task name matches the short name used in flow definitions
  (``order.task_a`` instead of ``my_worker.tasks.order.task_a``).
* :meth:`execute_flow` — convenience for synchronously running a registered
  flow against a payload, useful for tests and ad-hoc invocations.
"""
from __future__ import annotations

import logging
from typing import Any

from celery import Celery, chain

from celeryflow.tasks import EventTask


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
        # Flows built on this app, by name. Carried through pickling so a
        # spawned pool child can register them on its rebuilt copy.
        self._celeryflow_flows: dict[str, list[Any]] = dict(flows or {})
        self._pre_text = f"{worker_name}.tasks."
        super().__init__(worker_name, *args, **kwargs)
        if self._celeryflow_flows:
            self.on_after_finalize.connect(self._install_flows, weak=False)
        if config_obj is not None:
            self.config_from_object(config_obj)
        if logger is not None:
            EventTask.bind_logger(logger)

    def __reduce_keys__(self) -> dict[str, Any]:
        # Celery pickles an app as ``cls(**__reduce_keys__())``. A pool that
        # starts workers with spawn (billiard 4.3+ on macOS, always on
        # Windows) sends the app this way, and ``worker_name`` is required.
        keys = super().__reduce_keys__()
        keys["worker_name"] = keys.pop("main")
        keys["flows"] = self._celeryflow_flows
        return keys

    def _install_flows(self, sender: Any = None, **_: Any) -> None:
        from celeryflow.builder import FlowBuilder

        for name, steps in self._celeryflow_flows.items():
            FlowBuilder._add_entry_task(self, name, steps)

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
        task = self.tasks[flow_name]
        steps = list(task.task_list)
        if not steps:
            return payload
        return chain(*steps).apply(args=(payload,))
