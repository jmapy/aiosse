# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

# pyright: reportPrivateUsage=false
# MessageEvent keeps the named tuple's underscored methods: _asdict and so on.
import copy
import pickle
from typing import cast

import pytest
from multidict import MultiDict

from aiosse import MessageEvent
from aiosse.machine import RawEvent


def full() -> MessageEvent:
    """Return an event with every field set."""
    return MessageEvent(
        "7", "hello", "update", 3000, MultiDict([("foo", "bar")]), [" note"]
    )


def raw(*fields: tuple[str, str], comments: tuple[str, ...] = ()) -> RawEvent:
    return RawEvent(MultiDict(fields), list(comments))


# --- Fields -------------------------------------------------------------


def test_fields_are_attributes() -> None:
    event = full()
    assert event.last_event_id == "7"
    assert event.data == "hello"
    assert event.event == "update"
    assert event.reconnection_time == 3000
    assert event.extra_fields == MultiDict([("foo", "bar")])
    assert event.comments == [" note"]


@pytest.mark.parametrize(
    "name",
    ["last_event_id", "data", "event", "reconnection_time", "extra_fields", "comments"],
)
def test_fields_are_read_only(name: str) -> None:
    event = full()
    with pytest.raises(AttributeError):
        setattr(event, name, None)


def test_extra_fields_and_comments_are_optional() -> None:
    event = MessageEvent(None, "x", "message", None)
    assert event.extra_fields == MultiDict()
    assert event.comments == []


def test_empty_containers_are_made_once() -> None:
    event = MessageEvent(None, "x", "message", None)
    event.extra_fields.add("foo", "bar")
    event.comments.append("kept")
    assert event.extra_fields == MultiDict([("foo", "bar")])
    assert event.comments == ["kept"]


def test_repr_names_every_field() -> None:
    assert repr(full()) == (
        "MessageEvent(last_event_id='7', data='hello', event='update', "
        f"reconnection_time=3000, extra_fields={MultiDict([('foo', 'bar')])!r}, "
        "comments=[' note'])"
    )


# --- Comparing ----------------------------------------------------------


def test_events_with_the_same_fields_are_equal() -> None:
    assert full() == full()
    assert MessageEvent(None, "x", "message", None) == MessageEvent(
        None, "x", "message", None, MultiDict(), []
    )


@pytest.mark.parametrize(
    "other",
    [
        MessageEvent(
            "8", "hello", "update", 3000, MultiDict([("foo", "bar")]), [" note"]
        ),
        MessageEvent(
            "7", "bye", "update", 3000, MultiDict([("foo", "bar")]), [" note"]
        ),
        MessageEvent(
            "7", "hello", "other", 3000, MultiDict([("foo", "bar")]), [" note"]
        ),
        MessageEvent(
            "7", "hello", "update", None, MultiDict([("foo", "bar")]), [" note"]
        ),
        MessageEvent(
            "7", "hello", "update", 3000, MultiDict([("foo", "baz")]), [" note"]
        ),
        MessageEvent("7", "hello", "update", 3000, MultiDict([("foo", "bar")]), []),
    ],
    ids=[
        "last_event_id",
        "data",
        "event",
        "reconnection_time",
        "extra_fields",
        "comments",
    ],
)
def test_events_that_differ_in_a_field_are_not_equal(other: MessageEvent) -> None:
    assert full() != other


def test_an_event_equals_the_tuple_of_its_fields() -> None:
    fields = ("7", "hello", "update", 3000, MultiDict([("foo", "bar")]), [" note"])
    assert full() == fields
    assert full() != fields[:4]
    assert full() != (
        "7",
        "other",
        "update",
        3000,
        MultiDict([("foo", "bar")]),
        [" note"],
    )


@pytest.mark.parametrize("other", ["hello", 7, None, ["7", "hello", "update"]])
def test_an_event_equals_nothing_else(other: object) -> None:
    assert full() != other


def test_events_are_not_hashable() -> None:
    with pytest.raises(TypeError, match="unhashable"):
        _ = hash(full())


# --- What it keeps of the named tuple it once was -----------------------


def test_unpacks_in_field_order() -> None:
    last_event_id, data, event_type, reconnection_time, extra_fields, comments = full()
    assert last_event_id == "7"
    assert data == "hello"
    assert event_type == "update"
    assert reconnection_time == 3000
    assert extra_fields == MultiDict([("foo", "bar")])
    assert comments == [" note"]


def test_has_a_length_and_indexes() -> None:
    event = full()
    assert len(event) == 6
    assert event[1] == "hello"
    assert event[-1] == [" note"]
    assert event[:3] == ("7", "hello", "update")
    with pytest.raises(IndexError):
        _ = event[6]


def test_lists_its_field_names() -> None:
    assert MessageEvent._fields == (
        "last_event_id",
        "data",
        "event",
        "reconnection_time",
        "extra_fields",
        "comments",
    )
    assert MessageEvent.__match_args__ == MessageEvent._fields


def test_matches_by_position_and_by_name() -> None:
    match full():
        case MessageEvent(last_event_id, data, "update", comments=comments):
            assert (last_event_id, data, comments) == ("7", "hello", [" note"])
        case _:
            pytest.fail("The event did not match its own fields.")


def test_asdict_maps_names_to_fields() -> None:
    assert full()._asdict() == {
        "last_event_id": "7",
        "data": "hello",
        "event": "update",
        "reconnection_time": 3000,
        "extra_fields": MultiDict([("foo", "bar")]),
        "comments": [" note"],
    }


def test_replace_returns_a_changed_copy() -> None:
    event = full()
    changed = event._replace(data="bye", reconnection_time=None)
    assert changed == (
        "7",
        "bye",
        "update",
        None,
        MultiDict([("foo", "bar")]),
        [" note"],
    )
    assert event.data == "hello"


def test_replace_refuses_unknown_names() -> None:
    with pytest.raises(ValueError, match=r"unexpected field names: \['colour'\]"):
        _ = full()._replace(colour="red")


def test_make_builds_an_event_from_its_fields() -> None:
    assert MessageEvent._make(["7", "hello", "update", 3000]) == MessageEvent(
        "7", "hello", "update", 3000
    )
    assert MessageEvent._make(full()) == full()


class Tagged(MessageEvent):
    """A subclass, as a caller might write."""


def test_replace_and_make_keep_a_subclass() -> None:
    event = Tagged("7", "hello", "update", 3000)
    assert type(event._replace(data="bye")) is Tagged
    assert type(Tagged._make(event)) is Tagged


@pytest.mark.parametrize(
    "event", [full(), MessageEvent(None, "x", "message", None)], ids=["full", "bare"]
)
def test_survives_pickling_and_copying(event: MessageEvent) -> None:
    unpickled = cast("object", pickle.loads(pickle.dumps(event)))  # noqa: S301
    assert isinstance(unpickled, MessageEvent)
    assert unpickled == event
    assert copy.copy(event) == event
    assert copy.deepcopy(event) == event


# --- interpret(): the spec's dispatch step, for raw events --------------


def test_interpret_reads_the_fields_of_a_block() -> None:
    block = raw(
        ("event", "update"),
        ("data", "line1"),
        ("id", "7"),
        ("retry", "3000"),
        ("foo", "bar"),
        ("data", "line2"),
        ("foo", "again"),
        comments=(" note",),
    )
    event, last_event_id, reconnection_time = MessageEvent.interpret(block, None)
    assert event == MessageEvent(
        "7",
        "line1\nline2",
        "update",
        3000,
        MultiDict([("foo", "bar"), ("foo", "again")]),
        [" note"],
    )
    assert last_event_id == "7"
    assert reconnection_time == 3000


def test_interpret_defaults() -> None:
    event, last_event_id, reconnection_time = MessageEvent.interpret(
        raw(("data", "x")), "5"
    )
    assert event == MessageEvent("5", "x", "message", None)
    assert last_event_id == "5"
    assert reconnection_time is None


def test_interpret_makes_no_event_without_data() -> None:
    # The id and the reconnection time still take effect.
    block = raw(("event", "update"), ("id", "7"), ("retry", "3000"))
    assert MessageEvent.interpret(block, "5") == (None, "7", 3000)
    assert MessageEvent.interpret(raw(comments=(" keep-alive",)), "5") == (
        None,
        "5",
        None,
    )


def test_interpret_dispatches_empty_data() -> None:
    event, _, _ = MessageEvent.interpret(raw(("data", "")), None)
    assert event == MessageEvent(None, "", "message", None)


def test_interpret_reads_an_empty_event_type_as_message() -> None:
    event, _, _ = MessageEvent.interpret(raw(("event", ""), ("data", "x")), None)
    assert event is not None
    assert event.event == "message"


def test_interpret_resets_the_id_with_an_empty_one() -> None:
    event, last_event_id, _ = MessageEvent.interpret(
        raw(("id", ""), ("data", "x")), "5"
    )
    assert event is not None
    assert event.last_event_id == ""
    assert last_event_id == ""


def test_interpret_ignores_an_id_with_a_null_character() -> None:
    event, last_event_id, _ = MessageEvent.interpret(
        raw(("id", "2\x003"), ("data", "x")), "5"
    )
    assert event is not None
    assert event.last_event_id == "5"
    assert last_event_id == "5"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("3000", 3000),
        ("0", 0),
        ("007", 7),
        ("12345678901234567890123", 12345678901234567890123),
        ("", None),
        ("1.5", None),
        ("-1", None),
        ("+1", None),
        (" 5", None),
        ("12a", None),
        # Digits, but not ASCII ones: ARABIC-INDIC DIGIT THREE, SUPERSCRIPT TWO.
        ("\u0663", None),
        ("\u00b2", None),
    ],
)
def test_interpret_takes_only_ascii_digits_as_retry(
    value: str, expected: int | None
) -> None:
    event, _, reconnection_time = MessageEvent.interpret(
        raw(("retry", value), ("data", "x")), None
    )
    assert reconnection_time == expected
    assert event is not None
    assert event.reconnection_time == expected


def test_from_raw_returns_the_event_alone() -> None:
    assert MessageEvent.from_raw(raw(("id", "7"), ("data", "x")), None) == (
        MessageEvent("7", "x", "message", None)
    )
    assert MessageEvent.from_raw(raw(("id", "7")), None) is None
