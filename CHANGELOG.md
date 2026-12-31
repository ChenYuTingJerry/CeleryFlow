# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- A flow step can be a normal Celery task, without `base=EventTask` (#34). A
  `CeleryFlow` app now adds the condition check to each of its tasks:
  `@app.task`, `@shared_task` and class based tasks added with
  `app.register_task()`. Before this, a condition on a task without
  `base=EventTask` was ignored, and the step ran. **Such a condition now counts,
  so a flow that ran to the end before can stop with `ConditionFailed`.**
  - A task with no class of its own (no `base`, and no `task_cls` on the app) is
    now an `EventTask`. If you use `EventTask.bind_logger()`, these tasks are
    logged too, with their payload and return value.
  - A task with its own class keeps its attributes, hooks and logger. It gets
    only the check. The check is a small class in front of yours, so
    `type(task)` is now a subclass of your class, also for a class based task.
  - `condition` is now a reserved option name in `apply_async()` on these tasks.
  - On a plain `Celery` app you still need `base=EventTask`. A condition on a
    task without it now stops the flow with `FlowDefinitionError`.

### Fixed

- A logging error, such as a log record factory already setting `task_id`,
  no longer fails a task or masks its original error (#57).
- `CeleryFlow(logger=...)` now sets the logger for that app only (#58). Before
  this, two apps in one process shared the logger of the last one created. The
  app's logger now wins over `EventTask.bind_logger()`, which is the default for
  apps without one.

## [0.2.1] - 2026-12-23

### Fixed

- A `ConditionFailed` raised on a worker now comes back out of
  `result.get()` as `ConditionFailed`, with `field`, `value` and
  `statements` set (#15). Before this, callers got the parent class
  `CeleryFlowError`, so `except ConditionFailed` never matched. The
  exception passed only a formatted message to `Exception.__init__`, and
  Celery rebuilds a stored exception with `cls(*args)`, which failed and
  fell back to a parent class. `args` now holds the constructor arguments
  and the message comes from `__str__`. `str(exc)` is unchanged.
- Flows now run on a worker that starts pool processes with spawn (the
  default on macOS since billiard 4.3), on Celery 5.7 or newer (#22). A
  spawned process gets the app by unpickling it. `CeleryFlow` couldn't be
  pickled, so the worker never started, and the rebuilt app had no flows,
  so calling one would have failed with `NotRegistered`. A `CeleryFlow` app
  now takes its flows along when it's pickled. Flows built on a plain
  `Celery` app are still missing under spawn. Older Celery versions can't
  run any task in a spawned process with billiard 4.3. Linux uses fork by
  default and was not affected.
- `app.execute_flow()` now checks conditions (#16). It runs each step in
  this process with `apply()`, and the check only ran in `apply_async()`,
  so a gated step always ran. A condition that doesn't match now raises
  `ConditionFailed` from `execute_flow()`, and that step and the ones after
  it don't run. The same check covers `EventTask.apply()` and
  `chain(...).apply()`. The `execute_flow()` docstring said it needed
  `task_always_eager` or a worker; it needs neither.
- A step's condition is now checked when the worker that sends the step
  doesn't have its task registered (#32). This is the normal case when a
  flow calls a task or flow owned by another app, served by its own worker,
  and for the step after such a step. Celery then sends the step by name
  with `send_task`, which skips `EventTask.apply_async`, so the step ran
  with no check and no error. The worker that opens a flow now puts each
  step's condition in a `celeryflow_condition` message header, encoded with
  the step's serializer, and the receiving `EventTask` checks it before the
  task body. The receiver reads the header only in a format its
  `accept_content` allows. When the receiver finds that the condition
  doesn't match, the failure is recorded on the gated step itself (it is
  marked FAILURE and `task_failure` fires for it), not on the step before
  it. The sender still checks the condition when it knows the task, as
  before, and then the failure is still recorded on the task that sends
  it: the step before it, or the flow's entry task. A retry of a step isn't
  checked again, as before. The step also keeps the old `condition`
  option, so a 0.2.0 worker that sends it during a rolling upgrade still
  checks it. A 0.2.0 worker that receives a step from a sender that doesn't
  know the task still skips the condition: upgrade every worker to get the
  fix. The old option will be removed in 0.3.0.
- Running a flow in the current process no longer skips steps on Celery 5.3 and
  5.4 (#36). This release doesn't support those versions any more, see Changed.
- `get()` on a flow no longer waits forever when a step has
  `ignore_result=True` (#29). Celery stores nothing for such a step, so if it
  was the last step, or if it failed, nobody wrote the flow's result. The
  worker that runs the step now stores the flow's end state, but not the
  step's return value.
  - The last step ignores its result: `get()` returns `None`. On Celery 5.6.3,
    a last step on another app still returns its real value.
  - An ignoring step raises, or the step after it can't be sent (for example,
    its condition doesn't match): `get()` raises that error.
  - You call the flow with `apply_async(ignore_result=True)`: nothing extra is
    stored.

  `get()` still waits forever in these cases, so always pass a `timeout`:
  - The worker has no `result_backend`, or a different one from the caller's.
  - A worker still runs CeleryFlow 0.2.0 or older.
  - Before Celery 5.7: the step hits its hard time limit, or its process is
    killed.
  - Before Celery 5.7: the broker is down when a step with
    `ignore_result=True` sends the next step, and that step isn't an
    `EventTask` registered on this worker.
  - The worker sets `task_ignore_result=True`, and a `task:` step names
    another flow that is the last step or fails (#39).
  - Your last step calls `self.replace(other.s())`, and `other` has
    `ignore_result=True`.
  - Your step has `ignore_result=True` and raises `Reject(requeue=False)`.

  The last two come from code you write inside a task, not from the flow
  definition.
- `celeryflow[redis]` now asks for the redis-py versions that Celery supports.
  Before, it allowed redis-py 4.5 and newer, but kombu 5.7.0 stops with
  `VersionMismatch` on anything below 6.1.0. A new install got a recent
  redis-py and worked. A project that pinned an older one didn't.

### Added

- `ConditionHeaderError` (a `CeleryFlowError`). It is raised when a step's
  condition can't go to another app's worker: the serializer can't encode
  it (with the default `json` serializer, for example a `set` or an
  `Enum`), or the receiving worker can't read it. Before #32 such a
  condition was not checked at all on that path. A condition that can't be
  encoded on a step that this app has registered works as in 0.2.0: it is
  checked when this app sends that step, and dispatch fails with kombu's
  `EncodeError` when the step comes later in the flow.

### Changed

- CeleryFlow now needs Celery 5.6.3 or newer (#21). Before, it allowed 5.3 and
  newer. On 5.5.3 and older, when the condition of a flow's last step didn't
  match, `get()` waited forever. Celery took that step out of the chain before
  sending it, so nothing marked it as failed. The 5.6 releases before 5.6.3
  have the same code. CI now also runs the tests on the lowest allowed
  versions.
- Registering a flow under a name that is already taken on the same app now
  gives a `UserWarning`. The new flow still replaces the earlier one, as
  before. If you run with warnings as errors (`-W error`, or pytest
  `filterwarnings = error`), this now raises.

## [0.2.0] - 2026-07-21

### Removed

- `FlowTask.insert_to_chain`. The flow entry task now splices via
  `Task.replace` (see Fixed), so this method was unused, and it reached into
  Celery request/canvas internals (`self.request.chain`, `canvas._chain`).
  Removing it drops that coupling. This is why the next release is a minor
  bump.

### Fixed

- Dispatching a flow entry task to a worker on its own now runs the flow
  body. Before this, sending a flow with `.delay()` / `.apply_async()`
  returned the payload unchanged and none of the steps ran. The entry task
  spliced the flow by mutating `self.request.chain`, but `EventTask`'s
  lifecycle-logging `__call__` makes the worker run the entry task through a
  nested request, so that mutation was dropped before the worker's tracer
  read it. The flow body now uses Celery's public `Task.replace`, which
  dispatches the chain itself instead of relying on that mutation.
  `execute_flow()` (in-process) and flows dispatched as part of a larger
  chain were not affected.

## [0.1.1] - 2026-06-01

### Fixed

- Flow entry tasks are now bound to the app when registered, so a real
  Celery worker can boot with flows registered. Before this, registering
  any flow crashed the worker at startup with
  `AttributeError: 'NoneType' object has no attribute 'push'`. Eager mode
  and `execute_flow()` were not affected.
- Per-step conditions on `main-flows` inline tasks are now carried into
  the task signature options. Before this, a condition set on an inline
  task inside a main flow was dropped at build time.

## [0.1.0] - 2026-05-16

First stable release. No code changes since `0.1.0a1`. Promoted to
PyPI after verifying the full release pipeline through TestPyPI
(workflow trigger, OIDC publish, clean-venv install, quickstart run).

## [0.1.0a1] - 2026-05-15

First pre-release. Published to TestPyPI to dry-run the release
pipeline (Trusted Publisher OIDC, tag-driven workflow) before the
v0.1.0 stable release.

### Added

- `CeleryFlow`: `Celery` subclass that strips the
  `{worker_name}.tasks.` prefix from task names and provides an
  `execute_flow()` helper.
- `FlowTask` and `EventTask` base classes. `FlowTask` owns the
  chain-splicing logic. `EventTask` adds optional condition gating
  and lifecycle logging (`Start` / `End` / `Retry` / `Failed`).
- `FlowBuilder`: registers flow tasks from a Python dict, a YAML
  file, or a JSON file. Glob patterns and config merging supported.
  Accepts both the modern `work-flows` + `main-flows` schema and a
  legacy `flow-definitions` + `flows` schema.
- Mongo-style condition operators: `$eq`, `$ne`, `$gt`, `$gte`,
  `$lt`, `$lte`, `$in`, `$nin`. Extensible through
  `register_operator()`.
- `CeleryFlowJSONEncoder`: JSON encoder that handles `Decimal`,
  `Enum`, and `datetime` / `date`.
- `StringConvert` / `DictConvert`: recursive snake_case / camelCase
  conversion helpers.
- `__version__` resolved dynamically from package metadata so
  `pyproject.toml` is the single source of truth.
- 39 unit tests, 2 integration tests (Redis-backed), GitHub Actions
  CI across Python 3.11 / 3.12 / 3.13.

[Unreleased]: https://github.com/ChenYuTingJerry/CeleryFlow/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/ChenYuTingJerry/CeleryFlow/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/ChenYuTingJerry/CeleryFlow/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/ChenYuTingJerry/CeleryFlow/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/ChenYuTingJerry/CeleryFlow/releases/tag/v0.1.0
[0.1.0a1]: https://github.com/ChenYuTingJerry/CeleryFlow/releases/tag/v0.1.0a1
