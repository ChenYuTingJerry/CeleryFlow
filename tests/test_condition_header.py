"""Unit tests for the condition header (#32): encoding, reading and checking it."""
from __future__ import annotations

import enum

import pytest
from celery import signature

from celeryflow import EventTask
from celeryflow._header import HEADER, decode_condition, encode_condition, take_condition
from celeryflow.builder import _put_condition_in_header
from celeryflow.exceptions import ConditionFailed, ConditionHeaderError

GATE = {"sn": {"$eq": "1234"}}


class Color(enum.Enum):
    RED = "red"


# ---------------------------------------------------------------------------
# encode / decode


def test_json_round_trip_is_one_ascii_string():
    value = encode_condition(GATE, "json")
    assert isinstance(value, str)
    assert value.isascii()
    assert decode_condition(value, ["json"]) == GATE


def test_pickle_round_trip_keeps_a_tuple():
    condition = {"p": {"$eq": (1, 2)}}
    value = encode_condition(condition, "pickle")
    assert decode_condition(value, ["pickle", "json"]) == condition


def test_json_turns_a_tuple_into_a_list_like_the_body():
    value = encode_condition({"p": {"$eq": (1, 2)}}, "json")
    assert decode_condition(value, ["json"]) == {"p": {"$eq": [1, 2]}}


def test_a_format_the_receiver_does_not_accept_is_refused():
    value = encode_condition(GATE, "pickle")
    with pytest.raises(ConditionHeaderError):
        decode_condition(value, ["json"])


@pytest.mark.parametrize(
    "value", ["not json", '{"v": 2, "ct": "application/json", "ce": "utf-8", "d": ""}', "[]", 7]
)
def test_a_header_that_cannot_be_read_is_refused(value):
    with pytest.raises(ConditionHeaderError):
        decode_condition(value, ["json"])


def test_a_header_that_does_not_hold_a_dict_is_refused():
    with pytest.raises(ConditionHeaderError):
        decode_condition(encode_condition(["sn"], "json"), ["json"])  # type: ignore[arg-type]


def test_a_plain_dict_is_used_as_it_is():
    assert decode_condition(GATE, ["json"]) == GATE


def test_a_condition_json_cannot_carry_is_refused():
    with pytest.raises(ConditionHeaderError, match="json"):
        encode_condition({"c": {"$in": {"red", "blue"}}}, "json")


# ---------------------------------------------------------------------------
# take_condition


def test_take_condition_copies_the_headers():
    headers = {HEADER: encode_condition(GATE, "json"), "other": "kept"}
    options = {"headers": headers}
    assert take_condition(options, ["json"]) == GATE
    assert options == {"headers": {"other": "kept"}}
    assert HEADER in headers  # the original dict is untouched


def test_take_condition_drops_empty_headers():
    options = {"headers": {HEADER: encode_condition(GATE, "json")}}
    take_condition(options, ["json"])
    assert options == {}


def test_take_condition_takes_both_and_prefers_the_header():
    options = {"condition": {"old": {"$eq": 1}}, "headers": {HEADER: encode_condition(GATE, "json")}}
    assert take_condition(options, ["json"]) == GATE
    assert options == {}


def test_take_condition_still_reads_the_old_option():
    options = {"condition": GATE}
    assert take_condition(options, ["json"]) == GATE
    assert options == {}


# ---------------------------------------------------------------------------
# EventTask checks


@pytest.fixture
def gated(eager_app):
    @eager_app.task(name="order.gated", base=EventTask, shared=False)
    def gated(payload):
        return payload

    return gated


def test_sender_checks_the_header(gated):
    headers = {HEADER: encode_condition(GATE, "json")}
    assert gated.apply_async(args=({"sn": "1234"},), headers=headers).get() == {"sn": "1234"}
    with pytest.raises(ConditionFailed):
        gated.apply_async(args=({"sn": "9999"},), headers=headers)


def test_a_signature_sent_twice_is_checked_twice(eager_app, gated):
    sig = signature("order.gated", app=eager_app, headers={HEADER: encode_condition(GATE, "json")})
    for _ in range(2):
        with pytest.raises(ConditionFailed):
            sig.apply_async(args=({"sn": "9999"},))


def test_receiver_checks_the_header_before_the_body(gated):
    ran = []
    gated.run = lambda payload: ran.append(payload)
    gated.push_request(headers={HEADER: encode_condition(GATE, "json")})
    try:
        with pytest.raises(ConditionFailed):
            gated({"sn": "9999"})
    finally:
        gated.pop_request()
    assert ran == []


def test_receiver_refuses_a_header_it_cannot_read(gated):
    gated.push_request(headers={HEADER: encode_condition(GATE, "pickle")})
    try:
        with pytest.raises(ConditionHeaderError):
            gated({"sn": "1234"})
    finally:
        gated.pop_request()


def test_a_task_without_a_header_is_not_checked(gated):
    assert gated({"sn": "9999"}) == {"sn": "9999"}


# ---------------------------------------------------------------------------
# entry_run: _put_condition_in_header


def test_a_step_without_a_condition_is_left_alone(eager_app):
    step = signature("order.other")
    assert _put_condition_in_header(eager_app, step) is step
    assert step.options == {}


def test_condition_goes_into_the_header_and_stays_in_the_option(eager_app):
    step = signature("order.other", options={"condition": GATE, "headers": {"x": 1}})
    packed = _put_condition_in_header(eager_app, step.clone())
    # The old option stays for 0.2.0 senders during a rolling upgrade.
    assert packed.options["condition"] == GATE
    assert packed.options["headers"]["x"] == 1
    assert decode_condition(packed.options["headers"][HEADER], ["json"]) == GATE
    assert step.options == {"condition": GATE, "headers": {"x": 1}}  # the flow's copy is untouched


def test_a_registered_step_uses_its_own_serializer(eager_app):
    @eager_app.task(name="order.pickled", base=EventTask, serializer="pickle", shared=False)
    def pickled(payload):
        return payload

    packed = _put_condition_in_header(
        eager_app, signature("order.pickled", options={"condition": {"p": {"$eq": (1, 2)}}})
    )
    value = packed.options["headers"][HEADER]
    assert decode_condition(value, ["pickle"]) == {"p": {"$eq": (1, 2)}}


def test_an_unencodable_condition_on_a_registered_step_keeps_the_option(gated, eager_app):
    condition = {"c": {"$eq": Color.RED}}
    packed = _put_condition_in_header(
        eager_app, signature("order.gated", options={"condition": condition})
    )
    assert packed.options == {"condition": condition}


def test_an_unencodable_condition_on_another_apps_step_fails_closed(eager_app):
    step = signature("other_app.step", options={"condition": {"c": {"$in": {"red"}}}})
    with pytest.raises(ConditionHeaderError, match="other_app.step"):
        _put_condition_in_header(eager_app, step)


# ---------------------------------------------------------------------------
# retry


def test_a_retry_drops_only_this_steps_condition_header(gated):
    from celery.app.task import Context

    request = Context(
        id="t1", args=({"sn": "9999"},), kwargs={}, retries=0,
        headers={HEADER: encode_condition(GATE, "json"), "trace": "abc"},
    )
    sig = gated.signature_from_request(request, retries=1)
    assert sig.options["headers"] == {"trace": "abc"}
    assert request.headers[HEADER]  # the request itself isn't changed


def test_a_retry_with_only_the_condition_header_has_no_headers(gated):
    from celery.app.task import Context

    request = Context(
        id="t1", args=({"sn": "9999"},), kwargs={}, retries=0,
        headers={HEADER: encode_condition(GATE, "json")},
    )
    assert "headers" not in gated.signature_from_request(request, retries=1).options
