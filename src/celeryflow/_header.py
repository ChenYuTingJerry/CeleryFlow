"""Carry a step's condition to the worker that runs the step (#32).

The worker that opens a flow puts each step's condition in a message header,
so the worker that receives the step can check it even when the worker that
sends the step doesn't know the task.

On the wire the header is one ASCII string: a small JSON envelope with a
version, the content type and encoding from kombu's serializer registry, and
the encoded condition in base64. The condition is encoded with the same
serializer as the step's message body, so it is compared with the payload in
the same form. The receiver decodes it only with a content type that its own
``accept_content`` allows. Celery checks ``accept_content`` on the body only,
so this check has to be done here.
"""
from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Iterable
from typing import Any

from kombu.exceptions import ContentDisallowed, DecodeError, EncodeError, SerializerNotInstalled
from kombu.serialization import dumps, loads, prepare_accept_content

from celeryflow.exceptions import ConditionHeaderError

HEADER = "celeryflow_condition"
VERSION = 1


def encode_condition(condition: dict[str, Any], serializer: str) -> str:
    """Encode ``condition`` for the header with ``serializer``."""
    try:
        content_type, content_encoding, data = dumps(condition, serializer=serializer)
    except (EncodeError, SerializerNotInstalled) as exc:
        raise ConditionHeaderError(
            f"the {serializer!r} serializer can't encode the condition {condition!r}: {exc}"
        ) from exc
    if isinstance(data, str):
        data = data.encode(content_encoding or "utf-8")
    envelope = {
        "v": VERSION,
        "ct": content_type,
        "ce": content_encoding,
        "d": base64.b64encode(data).decode("ascii"),
    }
    return json.dumps(envelope, separators=(",", ":"))


def decode_condition(value: Any, accept: Iterable[str] | None) -> dict[str, Any]:
    """Return the condition carried by a header value.

    A plain dict is returned as it is: it comes from a sender that didn't
    encode it (a signature built by hand, or a rolling upgrade). Anything that
    can't be read raises :class:`ConditionHeaderError`, so the step doesn't run.
    """
    if isinstance(value, dict):
        return value
    try:
        envelope = json.loads(value)
        if envelope["v"] != VERSION:
            raise ConditionHeaderError(f"unknown condition header version {envelope['v']!r}")
        data = base64.b64decode(envelope["d"], validate=True)
        condition = loads(
            data, envelope["ct"], envelope["ce"], accept=prepare_accept_content(accept)
        )
    except ConditionHeaderError:
        raise
    except (
        TypeError, ValueError, KeyError, binascii.Error,
        ContentDisallowed, DecodeError, SerializerNotInstalled,
    ) as exc:
        raise ConditionHeaderError(f"can't read the condition header: {exc!r}") from exc
    if not isinstance(condition, dict):
        raise ConditionHeaderError(f"the condition header holds {type(condition).__name__}")
    return condition


def take_condition(options: dict[str, Any], accept: Iterable[str] | None) -> dict[str, Any] | None:
    """Remove the condition from dispatch ``options`` and return it.

    Reads the header first, then the old ``condition`` option. The ``headers``
    dict is copied, not changed in place: Celery merges options shallowly, so
    it may be shared with a signature that is sent again later (a retry).
    """
    legacy = options.pop("condition", None)
    headers = options.get("headers")
    if not headers or HEADER not in headers:
        return legacy
    headers = dict(headers)
    value = headers.pop(HEADER)
    if headers:
        options["headers"] = headers
    else:
        options.pop("headers")
    return decode_condition(value, accept)


def received_condition(request: Any) -> Any:
    """The condition header of the message being run, or ``None``."""
    value = getattr(request, HEADER, None)
    if value is None:
        value = (getattr(request, "headers", None) or {}).get(HEADER)
    return value
