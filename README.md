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

If you don't already run Celery in production, a dedicated workflow engine
is probably a better choice. CeleryFlow is for teams that already have
Celery and just want a cleaner way to compose tasks.

Two other projects also add flows to Celery.
[celery-director](https://github.com/ovh/celery-director) has a web UI,
keeps each run in a SQL database and can run steps in parallel, but it has
no conditions. [Selinon](https://github.com/selinon/selinon) has branches,
joins and fallbacks, and polls between steps. CeleryFlow is simpler: it only
runs steps in a straight line, with no polling and no database of its own.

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

- Parallel steps, branches or fallbacks. A flow is a straight line.
- A separate server / orchestrator process (everything runs in your
  existing Celery workers).
- A web UI (Flower or your existing Celery dashboard still applies).
- Durable execution / workflow replay (if your worker dies mid-flow,
  you're at Celery's mercy, not CeleryFlow's).
- Cross-language workflows (Python only, like Celery itself).

For branches, parallel steps or a web UI on top of Celery, look at the two
projects above. For durable execution or other languages, look at Temporal.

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
from celeryflow import CeleryFlow, FlowBuilder

app = CeleryFlow("my_worker")
app.conf.update(broker_url="redis://localhost:6379/0",
                result_backend="redis://localhost:6379/0")

# 1. Write some tasks.
@app.task(name="order.validate")
def validate(payload):
    assert "sn" in payload
    return payload

@app.task(name="order.charge")
def charge(payload):
    payload["charged"] = True
    return payload

@app.task(name="order.notify")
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

`execute_flow()` runs every step in the current process, which is handy for
tests. To run the flow on your workers, start one
(`celery -A your_module worker`) and call the flow like any Celery task:

```python
flow = app.tasks["PlaceOrder"]
result = flow.delay({"sn": "1234"})
print(result.get(timeout=30))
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

The step runs without a check in these cases:

- The payload doesn't have the field. A missing field counts as a match.
- The payload isn't a dict, for example because the step before it forgot
  to return the payload and returned `None`
  ([#42](https://github.com/ChenYuTingJerry/CeleryFlow/issues/42)).
- The task belongs to another app, and that app is a plain `Celery` app where
  the task doesn't have `base=EventTask`.
- The step is a retry. Only the first try is checked, even if the retry uses a
  different payload.
- The condition is on a `flow:` item
  ([#45](https://github.com/ChenYuTingJerry/CeleryFlow/issues/45)). Put it on
  the first task inside that sub-flow instead.

If you build flows on a plain `Celery` app, set `base=EventTask` on the task
of each step that has a condition. Without it, the flow stops with `FlowDefinitionError`.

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
from celeryflow import CeleryFlow

app = CeleryFlow("orders", logger=logging.getLogger("orders"))
```

An app's logger applies only to its tasks. `EventTask.bind_logger(...)` sets a
default for tasks without an app logger, and assigning a task's `logger`
overrides both.

Each task call logs `Start` (at `DEBUG`), `End` (`INFO`), `Retry`
(`WARNING`) or `Failed` (`ERROR`). A logger set to `INFO` won't show
`Start`. The log records carry `task_id`, `process_id`, `parent_id`,
`task_name`, and a `correlation_id` if the payload has one. They also carry
the payload and the return value, so think about private data first.

This covers every task on a `CeleryFlow` app, except tasks whose `base` is
a class of your own that isn't an `EventTask`.

## Known limits

### Always pass a timeout to `get()`

`result.get()` can wait forever, so use `result.get(timeout=...)`. The
timeout only stops the waiting, not the flow. These are the common causes:

- The whole worker is killed while it runs a step.
- The name of the first step or a middle step isn't registered on the
  worker. Check the names in your flow first.
- The result backend is `rpc://`, which flows don't support.
- You used `flow.map()`. See [Not supported](#not-supported).

Some cases with `ignore_result=True` wait forever too. The
[changelog](https://github.com/ChenYuTingJerry/CeleryFlow/blob/master/CHANGELOG.md) lists them.

### Keep the payload small

Each message carries the whole payload and all the steps that haven't run
yet. Celery also stores every step's return value in the result backend. Redis
deletes them after one day by default
([`result_expires`](https://docs.celeryq.dev/en/stable/userguide/configuration.html#result-expires)).
SQL database, MongoDB and filesystem backends only delete old results if you
run `celery beat`. Without it, they stay forever.

Put big data in your own store and pass its id:

```python
@app.task(name="report.build")
def build(payload):
    key = f"reports/{payload['order_id']}"
    storage.save(key, build_report(payload["order_id"]))
    payload["report_key"] = key  # the id, not the report
    return payload

@app.task(name="report.send")
def send(payload):
    send_email(storage.load(payload["report_key"]))
    return payload
```

- Keep the fields that your conditions use in the payload.
- Cleaning up the store is your job. Keep the data longer than the flow can
  take, including retries and time in the queue.
- A retried step reads the data again, and it may have changed.

Brokers limit the size of a message. The limit counts the whole encoded
message, not only your payload. Check the docs for yours:
[Amazon SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html),
[Azure Service Bus](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas),
[Kafka](https://kafka.apache.org/41/configuration/broker-configs/) (`message.max.bytes`),
[RabbitMQ](https://www.rabbitmq.com/docs/configure) (`max_message_size`),
[Redis](https://redis.io/docs/latest/develop/data-types/strings/). Redis
also keeps every queued message in memory.

### macOS workers

We recommend Celery 5.7 or newer if you run workers on macOS. With a recent
billiard (4.3 or newer), macOS starts worker processes with spawn, and older
Celery versions can't run any task that way. Under spawn:

- Build your flows on a `CeleryFlow` app. A plain `Celery` app loses them.
- Call `register_operator()` at the top level of a module that defines your
  tasks. A worker process may never import the app module.
- If you subclass `CeleryFlow` and write your own `__init__`, accept
  `**kwargs` and pass them to `super().__init__()`. Celery uses them to
  rebuild the app in each worker process.

### Not supported

- More than one argument. A flow takes the payload and nothing else, and you
  get no error: `flow.delay(a, b)` runs with `b`, and `flow.delay(order_id=5)`
  runs with `None`.
- `queue=` for the whole flow. `flow.apply_async(queue="x")` only moves the
  entry task. Use `task_routes` for the steps.
- `flow.map([...])`. Only the first item runs, and `get()` waits forever. Use
  `group(flow.s(p) for p in payloads)`.
- Stopping a flow with `result.revoke()`. It only stops the last step. The
  steps before it still run.
- `task_always_eager` with `flow.delay()`. In tests, use `execute_flow()`.
- `execute_flow()` inside a task. It raises `RuntimeError`. Use `flow.delay()`
  there.
- `execute_flow()` outside the main thread, if a `task:` step names another
  main flow. Sub-flows in a `flow:` item work.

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
- The condition check, on every task of the app. A task with its own `base`
  class keeps that class. Other tasks also get the [logging](#logging), which is
  off until you bind a logger.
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
from celeryflow import CeleryFlow, FlowBuilder
app = CeleryFlow("my_worker", broker="redis://...")

@app.task(name="step_a")
def step_a(payload): ...

@app.task(name="step_b")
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
