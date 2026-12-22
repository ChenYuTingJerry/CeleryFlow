# CeleryFlow

[![PyPI](https://img.shields.io/pypi/v/celeryflow.svg)](https://pypi.org/project/celeryflow/)
[![Python](https://img.shields.io/pypi/pyversions/celeryflow.svg)](https://pypi.org/project/celeryflow/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![CI](https://github.com/ChenYuTingJerry/CeleryFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/ChenYuTingJerry/CeleryFlow/actions/workflows/ci.yml)

**For Celery users who outgrew `chain()` and `group()` but don't want
to move to Temporal or Prefect.**

CeleryFlow lets you describe a multi-step Celery workflow as a YAML
(or JSON, or Python dict) config, with optional per-step conditions
based on the payload. The flows you define become regular Celery
tasks, so your existing broker, workers, monitoring, and retry
behavior keep working unchanged.

If you're starting from scratch and don't already have Celery in
production, you probably want one of the dedicated workflow engines
([Temporal](https://temporal.io/), [Prefect](https://www.prefect.io/),
[Dagster](https://dagster.io/), [Hatchet](https://hatchet.run/)) over
this. They each have their own worker model, persistence layer, and UI.
CeleryFlow exists for the case where you already have Celery, have
already invested in it, and just want a cleaner way to compose tasks.

I built a version of this internally for an e-commerce platform and
ran it in production for several years. This is the open-source
rewrite with the business-specific bits stripped out.

## What you get

- Define flows in YAML, JSON, or a Python dict.
- Reuse named sub-flows inside larger flows.
- Stop a flow when the payload doesn't match a step's condition, like
  `{"sn": {"$eq": "1234"}}`. Conditions use Mongo-style operators
  (`$eq`, `$ne`, `$in`, `$gte`, etc.), and you can add your own.
- Optional structured logging on start / success / failure / retry.
- The flows are still regular Celery tasks. Retries, routing, Flower,
  and any monitoring you already have keep working.

## What you don't get

CeleryFlow is intentionally small. It doesn't add:

- A separate server / orchestrator process (everything runs in your
  existing Celery workers).
- A web UI (Flower or your existing Celery dashboard still applies).
- Durable execution / workflow replay (if your worker dies mid-flow,
  you're at Celery's mercy, not CeleryFlow's).
- Cross-language workflows (Python only, like Celery itself).

If you need any of the above, you probably want Temporal or Prefect
instead.

## Install

```bash
pip install celeryflow              # core
pip install "celeryflow[yaml]"      # if you want YAML configs
pip install "celeryflow[redis]"     # if you want Redis as the broker
```

Python 3.11 or newer. During development I use
[uv](https://docs.astral.sh/uv/), but you don't need it to install the
package.

## Quickstart

```python
from celeryflow import CeleryFlow, EventTask, FlowBuilder

app = CeleryFlow("my_worker")
app.conf.update(broker_url="redis://localhost:6379/0",
                result_backend="redis://localhost:6379/0")

# 1. Write some tasks.
@app.task(name="order.validate", base=EventTask)
def validate(payload):
    assert "sn" in payload
    return payload

@app.task(name="order.charge", base=EventTask)
def charge(payload):
    payload["charged"] = True
    return payload

@app.task(name="order.notify", base=EventTask)
def notify(payload):
    payload["notified"] = True
    return payload
```

2. Describe the flow. CeleryFlow accepts the definition in three
formats — a Python dict, a YAML file, or a JSON file. Pick whichever
fits your project.

Option A — Python dict, inline:

```python
FlowBuilder.from_dict(app, {
    "work-flows": [
        {"name": "checkout", "tasks": ["order.validate", "order.charge"]},
    ],
    "main-flows": [
        {
            "name": "PlaceOrder",
            "flows": [
                {"flow": "checkout"},
                {"task": "order.notify"},
            ],
        },
    ],
})
```

Option B — YAML file:

```yaml
# flows.yaml
work-flows:
  - name: checkout
    tasks:
      - order.validate
      - order.charge

main-flows:
  - name: PlaceOrder
    flows:
      - flow: checkout
      - task: order.notify
```

```python
FlowBuilder.from_yaml(app, "flows.yaml")
# Globs work too — multiple files get merged:
FlowBuilder.from_yaml(app, "config/flows/*.yaml")
```

Option C — JSON file:

```json
{
  "work-flows": [
    {"name": "checkout", "tasks": ["order.validate", "order.charge"]}
  ],
  "main-flows": [
    {
      "name": "PlaceOrder",
      "flows": [
        {"flow": "checkout"},
        {"task": "order.notify"}
      ]
    }
  ]
}
```

```python
FlowBuilder.from_json(app, "flows.json")
```

All three produce the same `PlaceOrder` task. Then run it:

```python
# 3. Run it.
result = app.execute_flow("PlaceOrder", {"sn": "1234"})
print(result.get())
# -> {"sn": "1234", "charged": True, "notified": True}
```

### Conditional steps

```python
FlowBuilder.from_dict(app, {
    "main-flows": [
        {
            "name": "RefundFlow",
            "flows": [
                {"task": "order.validate"},
                # Only charge when it's a new subscription worth >= 100.
                {"task": "order.charge",
                 "condition": {"buy_action": {"$eq": "NEW_SUBSCRIPTION"},
                               "amount":     {"$gte": 100}}},
            ],
        },
    ],
})
```

When a condition doesn't match, the flow stops. That step and the steps
after it don't run, and you get `celeryflow.exceptions.ConditionFailed`
from `result.get()`. `execute_flow()` usually raises it right away. If the
last step is another flow and the condition is inside that flow, it returns
a failed result instead, so always call `.get()` on what it returns.

Conditions are only checked on tasks with `base=EventTask`. On any other
task the condition is ignored.

You can't skip one step and carry on with the rest. A `link_error` on the
flow call does run, but the flow doesn't resume.

### Adding your own operator

```python
from celeryflow.conditions import register_operator

register_operator("$startswith",
                  lambda actual, expected: isinstance(actual, str)
                                            and actual.startswith(expected))
```

### Logging

```python
import logging
from celeryflow import EventTask

EventTask.bind_logger(logging.getLogger("orders"))
```

Each task call logs `Start` (at `DEBUG`), `End` (`INFO`), `Retry`
(`WARNING`) or `Failed` (`ERROR`). A logger set to `INFO` won't show
`Start`. The log records carry `task_id`, `process_id`, `parent_id`,
`task_name`, and a `correlation_id` if the payload has one.

## Development

```bash
git clone https://github.com/ChenYuTingJerry/CeleryFlow.git
cd CeleryFlow
uv sync --all-extras

# Unit tests (no broker needed):
uv run pytest -m "not integration"

# Integration tests (need Redis):
docker compose up -d
uv run pytest -m integration
docker compose down

# Lint:
uv run ruff check src tests
```

## Project layout

```
celeryflow/
├── src/celeryflow/
│   ├── __init__.py        public API
│   ├── app.py             CeleryFlow Celery subclass
│   ├── builder.py         FlowBuilder — parses and registers flows
│   ├── tasks.py           FlowTask / EventTask base classes
│   ├── conditions.py      condition operators
│   ├── encoding.py        JSON encoder (Decimal / Enum / datetime)
│   ├── utils.py           StringConvert / DictConvert
│   └── exceptions.py
├── tests/
├── docker-compose.yml     Redis for integration tests
└── pyproject.toml
```

## If you already use Celery

Your `@app.task` definitions, broker, workers, and monitoring all keep
working. One thing can change: the names Celery generates for your tasks
(see [Task names](#task-names)). The three things CeleryFlow adds are:

- `CeleryFlow(...)` — a `Celery` subclass. Use it instead of `Celery`.
  Takes a `worker_name` and, apart from task names, behaves the same.
- `EventTask` — a `Task` subclass. Pass `base=EventTask` to tasks you
  want in a flow. (You can also use it on every task if you just want
  the logging.)
- `FlowBuilder.from_*` — registers an entry task per flow. When that
  entry task runs, it splices the rest of the flow into the chain.

So a minimal switch looks like:

```python
# before
from celery import Celery
app = Celery("my_worker", broker="redis://...")

@app.task
def step_a(payload): ...

@app.task
def step_b(payload): ...
```

```python
# after
from celeryflow import CeleryFlow, EventTask, FlowBuilder
app = CeleryFlow("my_worker", broker="redis://...")

@app.task(name="step_a", base=EventTask)
def step_a(payload): ...

@app.task(name="step_b", base=EventTask)
def step_b(payload): ...

FlowBuilder.from_dict(app, {
    "main-flows": [
        {"name": "MyFlow",
         "flows": [{"task": "step_a"}, {"task": "step_b"}]},
    ],
})

app.execute_flow("MyFlow", {"sn": "1234"})
```

You can adopt it bit by bit. Flows live alongside any `chain()` /
`group()` / `chord()` you already build by hand.

### Task names

A flow finds its steps by task name, so the name in the flow has to match
the registered name exactly. The example above sets `name=` for that
reason. If your tasks are already in use, set `name=` to their current full
name and use that name in the flow. Otherwise the old name stops working.

Without `name=`, Celery builds the name from the module. `CeleryFlow` then
removes a leading `{worker_name}.tasks.`. With `CeleryFlow("shop")`:

| Module | Function | Task name |
| --- | --- | --- |
| `shop.tasks.order` | `charge` | `order.charge` |
| `shop.tasks` | `charge` | `shop.tasks.charge` |
| `billing.jobs` | `charge` | `billing.jobs.charge` |

The first row is a rename if you're switching from `Celery`. Code that uses
the old name (`send_task`, `task_routes`, a beat schedule) has to change, or
you can set `name="shop.tasks.order.charge"` to keep it.

## License

MIT. See [LICENSE](LICENSE).
