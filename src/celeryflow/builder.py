"""Build runtime flow entry tasks from declarative definitions.

A *flow definition* is a list of step descriptors. Each step is either a
direct task reference::

    {"name": "order.task_a"}
    {"name": "order.task_b", "condition": {"sn": {"$eq": "1234"}}}

…or a nested workflow reference::

    {"flow": "common_preprocess"}

The builder resolves nested ``flow`` references against a registry of
named workflows (``work-flows`` in YAML / ``flow-definitions`` in JSON,
both supported), expands them inline, and registers a single Celery task
per top-level flow. When that entry task runs, it replaces itself with the
resolved chain through Celery's ``Task.replace``.
"""
from __future__ import annotations

import glob
import importlib
import json
import sys
import warnings
from pathlib import Path
from typing import Any

from celery import Celery, Task, chain, signature

from celeryflow._flow_result import put_flow_id_in_header
from celeryflow._header import HEADER, encode_condition
from celeryflow.exceptions import ConditionHeaderError, FlowDefinitionError
from celeryflow.tasks import ConditionGate, EventTask


class FlowBuilder:
    """Stateless helper for translating flow definitions into Celery tasks.

    Designed for one-shot use — call :meth:`from_dict` / :meth:`from_yaml` /
    :meth:`from_json` against a Celery app to register the flow tasks. Each
    call clears the builder's internal workflow map, so repeated calls with
    different configs don't bleed into each other.
    """

    def __init__(self) -> None:
        self._flow_map: dict[str, list[Any]] = {}

    # ------------------------------------------------------------------
    # public entry points

    @classmethod
    def from_dict(
        cls,
        app: Celery,
        config: dict[str, Any],
        *,
        worker_name: str | None = None,
    ) -> FlowBuilder:
        """Build flows from an in-memory configuration dict.

        Expected schema (both the modern ``work-flows``/``main-flows`` shape
        and the legacy ``flow-definitions``/``flows`` shape are accepted)::

            {
              "tasks": ["order"],                  # modules to import; optional
              "work-flows": [                      # named workflows; optional
                {"name": "wf_a", "tasks": [...]},
              ],
              "flow-definitions": {                # alternative shape (CeleryFlow JSON)
                "test_flow": [{"name": "..."}, ...],
              },
              "main-flows": [                      # top-level entry flows
                {"name": "TestFlow",
                 "flows": [{"flow": "wf_a"}, {"task": "order.task_c"}]},
              ],
              "flows": {                           # alternative shape (CeleryFlow JSON)
                "TestFlow": {"type": "flow", "name": "test_flow"},
              },
            }
        """
        builder = cls()
        builder._parse_tasks(config.get("tasks") or [], worker_name=worker_name)
        builder._flow_map.update(builder._parse_work_flows(config.get("work-flows") or []))
        builder._flow_map.update(cls._normalize_flow_definitions(config.get("flow-definitions") or {}))

        # Support both shapes for the top-level entries
        if "main-flows" in config:
            builder._parse_main_flows(app, config["main-flows"])
        if "flows" in config:
            builder._parse_legacy_flows(app, config["flows"])
        return builder

    @classmethod
    def from_yaml(
        cls,
        app: Celery,
        path: str | Path,
        *,
        worker_name: str | None = None,
    ) -> FlowBuilder:
        """Load one or more YAML files (glob pattern supported) and build."""
        try:
            import yaml  # type: ignore[import-untyped]
        except ImportError as exc:  # pragma: no cover - exercised via extras
            raise ImportError(
                "PyYAML is required for FlowBuilder.from_yaml; "
                "install celeryflow with the 'yaml' extra, e.g. pip install celeryflow[yaml]"
            ) from exc

        files = sorted(glob.glob(str(path), recursive=True)) or [str(path)]
        merged: dict[str, Any] = {}
        for f in files:
            with open(f) as stream:
                conf = yaml.safe_load(stream) or {}
            merged = _deep_merge(merged, conf)
        return cls.from_dict(app, merged, worker_name=worker_name)

    @classmethod
    def from_json(
        cls,
        app: Celery,
        path: str | Path,
        *,
        worker_name: str | None = None,
    ) -> FlowBuilder:
        """Load one or more JSON files (glob pattern supported) and build."""
        files = sorted(glob.glob(str(path), recursive=True)) or [str(path)]
        merged: dict[str, Any] = {}
        for f in files:
            with open(f) as stream:
                conf = json.load(stream)
            merged = _deep_merge(merged, conf)
        return cls.from_dict(app, merged, worker_name=worker_name)

    # ------------------------------------------------------------------
    # legacy CeleryFlow-style flow-definitions normalisation

    @staticmethod
    def _normalize_flow_definitions(flow_defs: dict[str, list[dict[str, Any]]]) -> dict[str, list[Any]]:
        """Turn CeleryFlow's ``flow-definitions`` shape into the signature list shape."""
        result: dict[str, list[Any]] = {}
        for name, steps in flow_defs.items():
            sigs: list[Any] = []
            for step in steps:
                if "name" not in step:
                    raise FlowDefinitionError(
                        f"flow-definitions[{name!r}] step missing required 'name' key: {step!r}"
                    )
                options: dict[str, Any] = {}
                if "condition" in step:
                    options["condition"] = step["condition"]
                sig = signature(step["name"], options=options) if options else signature(step["name"])
                sigs.append(sig)
            result[name] = sigs
        return result

    # ------------------------------------------------------------------
    # parsing helpers

    def _parse_main_flows(self, app: Celery, flows: list[dict[str, Any]]) -> None:
        for attr in flows:
            self._build_main_flow(app, attr["name"], attr.get("flows", []))

    def _parse_legacy_flows(self, app: Celery, flows: dict[str, dict[str, Any]]) -> None:
        """Handle the CeleryFlow JSON ``flows: {Name: {type, name}}`` shape."""
        for name, spec in flows.items():
            kind = spec.get("type")
            if kind == "flow":
                target = spec["name"]
                if target not in self._flow_map:
                    raise FlowDefinitionError(f"flow {name!r} references unknown definition {target!r}")
                # re-wrap as a main-flow body
                self._build_main_flow(app, name, [{"flow": target}])
            elif kind == "task":
                self._build_main_flow(app, name, [{"task": spec["name"]}])
            else:
                raise FlowDefinitionError(f"flow {name!r} has unknown type {kind!r}")

    def _build_main_flow(self, app: Celery, name: str, items: list[dict[str, Any]]) -> None:
        tasks: list[Any] = []
        for item in items:
            if "task" in item:
                options: dict[str, Any] = {}
                if "condition" in item:
                    options["condition"] = item["condition"]
                sig = (
                    signature(item["task"], options=options)
                    if options
                    else signature(item["task"])
                )
                tasks.append(sig)
            elif "flow" in item:
                ref = item["flow"]
                if ref not in self._flow_map:
                    raise FlowDefinitionError(f"flow {name!r} references unknown flow {ref!r}")
                tasks.extend(self._flow_map[ref])
            else:
                raise FlowDefinitionError(f"flow {name!r} has invalid step: {item!r}")
        self._register_flow(app, name, tasks)

    @staticmethod
    def _parse_work_flows(work_flows: list[dict[str, Any]]) -> dict[str, list[Any]]:
        result: dict[str, list[Any]] = {}
        for attr in work_flows:
            name = attr["name"]
            sigs: list[Any] = []
            for t in attr.get("tasks", []):
                if isinstance(t, dict):
                    options: dict[str, Any] = {}
                    if "condition" in t:
                        options["condition"] = t["condition"]
                    sig = signature(t["name"], options=options) if options else signature(t["name"])
                else:
                    sig = signature(t)
                sigs.append(sig)
            result[name] = sigs
        return result

    @staticmethod
    def _parse_tasks(modules: list[str], *, worker_name: str | None) -> None:
        """Import the listed task modules so their @app.task decorators run."""
        for mod in modules:
            if worker_name:
                importlib.import_module(f"{worker_name}.tasks.{mod}")
            else:
                importlib.import_module(mod)

    @staticmethod
    def _register_flow(app: Celery, name: str, steps: list[Any]) -> Task:
        """Register the entry task for flow ``name``, replacing what has that name."""
        if name in app.tasks:
            warnings.warn(
                f"Flow {name!r} uses a name that is already registered on this app. "
                "The new flow replaces the earlier one. Give each flow a unique name.",
                UserWarning,
                stacklevel=_outside_stacklevel(),
            )
        flows = getattr(app, "_celeryflow_flows", None)
        if flows is not None:
            flows[name] = steps
        return FlowBuilder._add_entry_task(app, name, steps)

    @staticmethod
    def _add_entry_task(app: Celery, name: str, steps: list[Any]) -> Task:
        # ``shared=False`` keeps the flow on this app only. With ``shared=True``
        # Celery would add it to every app it sets up later in the process,
        # where it could replace another app's task of the same name.
        if name in app.tasks:
            app.tasks.unregister(name)
        return app.task(
            name=name, base=EventTask, bind=True, shared=False, lazy=False, task_list=steps
        )(_build_entry_task())


def _outside_stacklevel() -> int:
    """``stacklevel`` that makes a warning point at the first caller outside celeryflow."""
    # Python 3.12+: use warnings.warn(skip_file_prefixes=...) instead (#28).
    frame = sys._getframe(1)
    level = 1
    while frame is not None and frame.f_globals.get("__name__", "").split(".")[0] == "celeryflow":
        frame = frame.f_back
        level += 1
    return level


def _build_entry_task():
    """Factory for the runtime entry-task ``run`` method.

    Captured here as a closure so it has access to the resolved ``task_list``
    via ``self`` (``FlowBuilder._register_flow`` sets ``task_list`` as a class
    attribute).

    The body of the flow is spliced in with Celery's public ``Task.replace``:
    it ends the entry task and continues with the flow chain, inheriting any
    downstream chain the entry task itself was part of. On a worker ``replace``
    dispatches the chain itself (it does not rely on the entry task's return
    value being threaded), which is why it works where hand-mutating
    ``self.request.chain`` did not (before 0.2.0): that change could land on a
    nested request, which is popped before the tracer reads the outer one.
    """

    def entry_run(self, *args: Any, **kwargs: Any) -> Any:
        if "payload" in kwargs:
            payload = kwargs["payload"]
        elif len(args) == 1:
            payload = args[0]
        elif len(args) == 2:
            payload = args[1]
        else:
            payload = None

        # Clone so the shared task_list signatures are never mutated across
        # invocations. Feed the incoming payload into the first step, mirroring
        # execute_flow's chain(*steps).apply(args=(payload,)).
        steps = [_put_condition_in_header(self.app, step.clone()) for step in self.task_list]
        if not steps:
            return payload
        request = self.request
        if request.id and not request.ignore_result and not request.is_eager:
            # The caller may wait for the result, so the flow's id must get an
            # end state even if a step ignores its own result (#29).
            steps = [put_flow_id_in_header(step, request.id) for step in steps]
        steps[0] = steps[0].clone(args=(payload,))
        return self.replace(chain(*steps))

    return entry_run


def require_condition_check(app: Celery, step: Any) -> None:
    """Refuse a step whose condition nothing would check (#34).

    This happens on a plain ``Celery`` app, where a task needs ``base=EventTask``.
    A task that isn't registered here may belong to another app, so it can't be
    judged here. Tasks can be registered after the flow is built, so this runs
    when the flow runs.
    """
    task = app.tasks.get(step.task)
    if step.options.get("condition") and task is not None and not isinstance(task, ConditionGate):
        raise FlowDefinitionError(
            f"step {step.task!r} has a condition, but its task doesn't check conditions. "
            "Use a CeleryFlow app, or set base=EventTask on the task."
        )


def _put_condition_in_header(app: Celery, step: Any) -> Any:
    """Add a step's ``condition`` to its condition header (#32).

    The header rides with the step in the chain to every later hop, so the
    worker that receives the step can check it, whoever sends it. It is
    encoded with the serializer of the step's message body: the task's own
    when it is registered here, the app's otherwise.

    The step keeps the ``condition`` option too, so a 0.2.0 worker that
    sends the step during a rolling upgrade still checks it. A sender that
    reads the header takes both off. The old option goes away in 0.3.0.

    If that serializer can't encode the condition and the task is registered
    here, the step keeps only the ``condition`` option, as in 0.2.0. That
    works when this app sends the step itself (the first step). For a later
    step the option rides in the message body of the steps before it, the
    same serializer can't encode it there either, and dispatch fails with
    kombu's ``EncodeError``. If the task isn't registered here, nothing could
    check it, so this raises :class:`ConditionHeaderError` instead.
    """
    condition = step.options.get("condition")
    if not condition:
        return step
    require_condition_check(app, step)
    task = app.tasks.get(step.task)
    serializer = task.serializer if task is not None else app.conf.task_serializer
    try:
        value = encode_condition(condition, serializer)
    except ConditionHeaderError as exc:
        if task is not None:
            return step
        raise ConditionHeaderError(
            f"step {step.task!r} runs on another app, and its condition can't be sent "
            f"there: {exc}. Use values the serializer can carry (for json: a list "
            "instead of a set, an Enum's value instead of the Enum)."
        ) from exc
    options = dict(step.options)
    options["headers"] = {**(options.get("headers") or {}), HEADER: value}
    step["options"] = options
    return step


def _deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    """Merge ``overlay`` into ``base`` non-destructively, recursing into dicts."""
    out = dict(base)
    for k, v in overlay.items():
        if k in out and isinstance(out[k], dict) and isinstance(v, dict):
            out[k] = _deep_merge(out[k], v)
        elif k in out and isinstance(out[k], list) and isinstance(v, list):
            out[k] = out[k] + v
        else:
            out[k] = v
    return out
