"""Exception hierarchy used by celeryflow."""
from __future__ import annotations


class CeleryFlowError(Exception):
    """Base exception for all celeryflow errors."""


class ConditionFailed(CeleryFlowError):
    """Raised when a step's condition doesn't match the payload.

    The worker that sends the step raises this before the step is queued, if it
    has the task registered. Otherwise the worker that receives the step raises
    it before the task body runs. ``execute_flow()`` raises it in the current
    process, or from ``.get()`` on its result if the condition is inside a flow
    that is the last step. In all three cases that step and the steps after it don't run.

    ``args`` holds the constructor arguments ``(field, value, statements)``.
    Celery rebuilds a stored exception by calling ``cls(*args)``, so keeping
    them there lets ``result.get()`` raise ``ConditionFailed`` itself instead
    of falling back to a parent class.
    """

    def __init__(self, field: str, value: object, statements: dict[str, object]) -> None:
        super().__init__(field, value, statements)
        self.field = field
        self.value = value
        self.statements = statements

    def __str__(self) -> str:
        return (
            f"Condition check failed on field {self.field!r}: value={self.value!r} "
            f"did not satisfy {self.statements!r}"
        )


class FlowDefinitionError(CeleryFlowError):
    """Raised when a flow definition is malformed."""


class ConditionHeaderError(CeleryFlowError):
    """Raised when a step's condition can't be sent to, or read by, another worker.

    A condition travels to the worker that runs the step in a message header,
    encoded with the serializer of the step's message body: the step task's
    own when the app that opens the flow has it registered, the app's
    otherwise. If the serializer can't encode it (for
    example a ``set`` or an ``Enum`` with the default ``json`` serializer), or
    the receiving worker doesn't accept the format, the step doesn't run.
    """
