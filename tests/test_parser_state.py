# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

"""The parser's own interface: its arguments, limits, state and raw events."""

import pytest
from multidict import MultiDict

from aiosse import MessageEvent, SSEStateMachine
from aiosse.machine import ONE_MEGABYTE, EventState, LastAction, RawEvent

THREE_EVENTS = b"data: a\r\n\r\ndata: b\r\n\r\ndata: c\r\n\r\n"


def data_of(events: list[MessageEvent]) -> list[str]:
    return [event.data for event in events]


# --- feed(): arguments --------------------------------------------------


@pytest.mark.parametrize("start", [-1, 4])
def test_feed_refuses_a_start_outside_the_data(start: int) -> None:
    machine = SSEStateMachine()
    with pytest.raises(ValueError, match=f"within the 3 bytes of data, not {start}"):
        _ = machine.feed(b"abc", start)


def test_feed_reads_nothing_from_the_end_of_the_data() -> None:
    machine = SSEStateMachine()
    assert machine.feed(b"data: a\n\n", 9) == []
    assert machine.feed(b"") == []
    assert machine.position == 0
    assert machine.state is EventState.NOT_STARTED


@pytest.mark.parametrize("limit", [0, -1])
def test_feed_refuses_a_limit_below_one(limit: int) -> None:
    machine = SSEStateMachine()
    with pytest.raises(ValueError, match=f"limit must be at least 1, not {limit}"):
        _ = machine.feed(b"data: a\n\n", 0, limit)


@pytest.mark.parametrize("data", [None, "data: a\n\n", bytearray(b"data: a\n\n")])
def test_feed_and_injest_take_only_bytes(data: object) -> None:
    machine = SSEStateMachine()
    with pytest.raises(TypeError, match="expected bytes"):
        _ = machine.feed(data)  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match="expected bytes"):
        machine.injest(data)  # pyright: ignore[reportArgumentType]


# --- feed(): a limit on the events per call -----------------------------


def test_feed_stops_at_its_limit_and_says_where() -> None:
    machine = SSEStateMachine()
    assert data_of(machine.feed(THREE_EVENTS, 0, 2)) == ["a", "b"]
    assert machine.position == 22
    assert data_of(machine.feed(THREE_EVENTS, machine.position, 2)) == ["c"]
    assert machine.position == len(THREE_EVENTS)


def test_feed_without_a_limit_reads_everything() -> None:
    machine = SSEStateMachine()
    assert data_of(machine.feed(THREE_EVENTS)) == ["a", "b", "c"]
    assert machine.position == len(THREE_EVENTS)


def test_position_cannot_be_assigned() -> None:
    machine = SSEStateMachine()
    with pytest.raises(AttributeError):
        machine.position = 3  # pyright: ignore[reportAttributeAccessIssue]


def test_feed_resumes_in_an_equal_copy_of_the_data() -> None:
    # Resuming in the very object it stopped in is a shortcut, not a need.
    machine = SSEStateMachine()
    copy = bytes(bytearray(THREE_EVENTS))
    assert copy is not THREE_EVENTS
    assert data_of(machine.feed(THREE_EVENTS, 0, 1)) == ["a"]
    assert data_of(machine.feed(copy, machine.position, 1)) == ["b"]
    assert data_of(machine.feed(copy, machine.position)) == ["c"]


def test_feed_may_leave_the_rest_of_its_data_for_other_data() -> None:
    machine = SSEStateMachine()
    assert data_of(machine.feed(THREE_EVENTS, 0, 1)) == ["a"]
    assert data_of(machine.feed(b"data: x\n\ndata: y\n\n")) == ["x", "y"]
    # The same object again, from its start: not a continuation.
    assert data_of(machine.feed(THREE_EVENTS, 0, 1)) == ["a"]
    assert data_of(machine.feed(THREE_EVENTS, 11)) == ["b", "c"]


def test_feed_stops_at_its_limit_before_a_line_end_split_over_two_feeds() -> None:
    machine = SSEStateMachine()
    stream = b"data: a\r\rdata: b\r\r"
    assert data_of(machine.feed(stream, 0, 1)) == ["a"]
    assert data_of(machine.feed(stream, machine.position, 1)) == ["b"]
    assert machine.position == len(stream)
    # The stream's last CR may be half of a CRLF: the LF belongs to it.
    assert data_of(machine.feed(b"\ndata: c\n\n")) == ["c"]


# --- feed(): what it shares between events ------------------------------


def test_a_repeated_event_type_is_the_same_string() -> None:
    machine = SSEStateMachine()
    first, second, third = machine.feed(
        b"event: tick\ndata: 1\n\nevent: tick\ndata: 2\n\nevent: tock\ndata: 3\n\n"
    )
    assert first.event is second.event
    assert third.event == "tock"


def test_events_do_not_share_their_containers() -> None:
    machine = SSEStateMachine()
    first, second = machine.feed(b"data: a\n\ndata: b\n\n")
    first.comments.append("mine")
    first.extra_fields.add("foo", "bar")
    assert second.comments == []
    assert second.extra_fields == MultiDict()


# --- feed(): when the id and the reconnection time take effect ----------


def test_retry_takes_effect_at_once_and_id_when_its_block_ends() -> None:
    machine = SSEStateMachine()
    assert machine.feed(b"retry: 500\nid: 4\n") == []
    assert machine.reconnection_time == 500
    assert machine.last_event_id is None
    assert machine.feed(b"\n") == []
    assert machine.last_event_id == "4"


def test_last_event_id_and_reconnection_time_can_be_set() -> None:
    machine = SSEStateMachine()
    machine.last_event_id = "41"
    machine.reconnection_time = None
    (event,) = machine.feed(b"data: a\n\n")
    assert event.last_event_id == "41"
    assert event.reconnection_time is None


# --- The limit on an event's size ---------------------------------------


def test_the_default_limit_is_a_megabyte() -> None:
    machine = SSEStateMachine()
    assert machine.max_payload_size == ONE_MEGABYTE == 1_000_000
    (event,) = machine.feed(b"data: " + b"x" * (ONE_MEGABYTE - 4) + b"\n\n")
    assert len(event.data) == ONE_MEGABYTE - 4
    with pytest.raises(ValueError, match="exceeded the limit of 1000000 bytes"):
        _ = machine.feed(b"data: " + b"x" * (ONE_MEGABYTE - 3) + b"\n\n")


def test_names_and_values_count_against_the_limit() -> None:
    machine = SSEStateMachine(10)
    assert data_of(machine.feed(b"data: 123456\n\n")) == ["123456"]
    with pytest.raises(ValueError, match="exceeded the limit of 10 bytes"):
        _ = machine.feed(b"data: 1234567\n\n")


@pytest.mark.parametrize(
    "stream",
    [
        b"data: 12\ndata: 3\n\n",
        b"abcde: 123456\ndata\n\n",
        b"id: 12345\ndata\n\n",
        b":1234567\ndata\n\n",
        b":12345678901\n",
    ],
    ids=["data-lines", "other-field", "id", "comment-and-data", "comment"],
)
def test_every_line_of_an_event_counts_against_the_limit(stream: bytes) -> None:
    machine = SSEStateMachine(10)
    with pytest.raises(ValueError, match="exceeded the limit of 10 bytes"):
        _ = machine.feed(stream)


def test_the_limit_is_for_each_event() -> None:
    machine = SSEStateMachine(10)
    stream = b"data: 123456\n\n" * 3 + b"foo: 123456\n\n" * 3 + b":1234567890\n\n" * 3
    assert data_of(machine.feed(stream)) == ["123456"] * 3
    assert machine.total_payload_size == 0


def test_a_byte_order_mark_the_colon_and_its_space_do_not_count() -> None:
    machine = SSEStateMachine(10)
    assert data_of(machine.feed(b"\xef\xbb\xbfdata: 123456\n\n")) == ["123456"]


def test_total_payload_size_counts_the_event_being_read() -> None:
    machine = SSEStateMachine()
    assert machine.feed(b"data: 12\n: 345\nfoo\n") == []
    assert machine.total_payload_size == 6 + 4 + 3
    _ = machine.feed(b"\n")
    assert machine.total_payload_size == 0


def test_a_line_without_an_end_is_limited_too() -> None:
    machine = SSEStateMachine(10)
    # Five bytes more than the limit may wait: a line can be that much longer
    # than what it counts for.
    assert machine.feed(b"x" * 15) == []
    with pytest.raises(ValueError, match="exceeded the limit of 10 bytes"):
        _ = machine.feed(b"x")


def test_a_line_without_an_end_shares_the_limit_with_the_lines_before() -> None:
    machine = SSEStateMachine(10)
    assert machine.feed(b"data: 12\n") == []
    with pytest.raises(ValueError, match="exceeded the limit of 10 bytes"):
        _ = machine.feed(b"x" * 10)


def test_max_payload_size_can_be_changed() -> None:
    machine = SSEStateMachine(10)
    machine.max_payload_size = 11
    assert data_of(machine.feed(b"data: 1234567\n\n")) == ["1234567"]


def test_reset_recovers_from_an_event_over_the_limit() -> None:
    machine = SSEStateMachine(10)
    with pytest.raises(ValueError, match="exceeded the limit"):
        _ = machine.feed(b"data: 1234567\n")
    machine.reset()
    assert data_of(machine.feed(b"data: ok\n\n")) == ["ok"]


def test_invalid_utf8_is_an_error() -> None:
    machine = SSEStateMachine()
    with pytest.raises(UnicodeDecodeError):
        _ = machine.feed(b"data: \xff\n\n")


# --- Lines and data larger than the parser's buffers --------------------
#
# The parser keeps the memory of a line cut by the end of a chunk, and of data
# of several lines, for the next one. It gives the memory back once it grew
# large, or after a run of lines that needed little of it. None of that may
# show in what is read.


def test_reads_cut_lines_of_any_size_in_any_order() -> None:
    machine = SSEStateMachine(10_000_000)
    sizes = [300_000, *[5000] * 12, *[5] * 12, 70_000, *[100] * 12, 5000, 300_000]
    for number, size in enumerate(sizes):
        letter = bytes([ord("a") + number % 26])
        stream = b"data: " + letter * size + b"\n\n"
        # Each line arrives in at least three pieces.
        piece = min(16_384, len(stream) // 3)
        events: list[MessageEvent] = []
        for start in range(0, len(stream), piece):
            events += machine.feed(stream[start : start + piece])
        assert data_of(events) == [letter.decode() * size], f"line {number}"


def test_reads_data_of_any_number_of_lines_in_any_order() -> None:
    machine = SSEStateMachine(10_000_000)
    counts = [300_000, *[2500] * 12, *[2] * 12, 20_000, *[30] * 12, 2500, 300_000]
    for number, count in enumerate(counts):
        lines = [f"{number}:{line}" for line in range(count)]
        stream = "".join(f"data: {line}\n" for line in lines).encode() + b"\n"
        assert data_of(machine.feed(stream)) == ["\n".join(lines)], f"event {number}"


# --- state and last_action ----------------------------------------------


def test_state_follows_the_line_being_read() -> None:
    machine = SSEStateMachine()
    assert machine.state is EventState.NOT_STARTED
    steps = [
        (b"da", EventState.WRITING_FIELD_NAME),
        (b"ta", EventState.WRITING_FIELD_NAME),
        (b": x", EventState.WRITING_FIELD_VALUE),
        (b"\r", EventState.CARRIGE_RETURNED),
        (b"\n", EventState.START_OF_LINE),
        (b": c", EventState.WRITING_COMMENT),
        (b"\n", EventState.START_OF_LINE),
        (b"\n", EventState.START_OF_LINE),
    ]
    for chunk, state in steps:
        _ = machine.feed(chunk)
        assert machine.state is state, chunk


def test_last_action_follows_what_injest_read() -> None:
    machine = SSEStateMachine()
    assert machine.last_action is LastAction.NONE
    steps = [
        (b"\n", LastAction.NONE),
        (b": c\n", LastAction.WROTE_COMMENT),
        (b"foo: 1\n", LastAction.WROTE_FIELD),
        (b"da", LastAction.APPENED_DATA),
        (b"ta: x\r", LastAction.WROTE_FIELD),
        (b"\n\n", LastAction.NONE),
    ]
    for chunk, action in steps:
        machine.injest(chunk)
        assert machine.last_action is action, chunk


# --- reset() ------------------------------------------------------------


def test_reset_forgets_the_unfinished_event_and_line() -> None:
    machine = SSEStateMachine()
    assert data_of(
        machine.feed(b"data: a\n\nevent: e\ndata: b\ndata: c\nfoo: 1\nda")
    ) == ["a"]
    machine.reset()
    assert machine.state is EventState.NOT_STARTED
    assert machine.total_payload_size == 0
    assert machine.feed(b"data: d\n\n") == [MessageEvent(None, "d", "message", None)]


def test_reset_keeps_what_outlives_a_connection() -> None:
    machine = SSEStateMachine()
    _ = machine.feed(b"id: 1\nretry: 5\ndata: a\n\nid: 2\ndata: b\n")
    machine.reset()
    assert machine.last_event_id == "1"
    assert machine.reconnection_time == 5
    # The id of the block that never ended is forgotten with it.
    assert machine.feed(b"data: c\n\n") == [MessageEvent("1", "c", "message", None)]


def test_a_stream_after_reset_may_start_with_a_byte_order_mark() -> None:
    machine = SSEStateMachine()
    assert data_of(machine.feed(b"\xef\xbb\xbfdata: a\n\n")) == ["a"]
    machine.reset()
    assert data_of(machine.feed(b"\xef\xbb\xbfdata: b\n\n")) == ["b"]


def test_reset_forgets_a_carriage_return_waiting_for_its_line_feed() -> None:
    machine = SSEStateMachine()
    _ = machine.feed(b"data: a\r")
    machine.reset()
    # Not the other half of a CRLF any more: a blank line of the new stream.
    assert machine.feed(b"\ndata: b\n\n") == [MessageEvent(None, "b", "message", None)]


def test_reset_forgets_where_a_limited_feed_stopped() -> None:
    machine = SSEStateMachine()
    assert data_of(machine.feed(THREE_EVENTS, 0, 1)) == ["a"]
    machine.reset()
    assert data_of(machine.feed(THREE_EVENTS, 11)) == ["b", "c"]


# --- injest(): raw events -----------------------------------------------


def test_injest_collects_each_block_as_a_raw_event() -> None:
    machine = SSEStateMachine()
    machine.injest(b": note\nevent: update\ndata: a\nfoo\ndata: b\n\ndata: c\n\n")
    assert machine.event_cache == [
        RawEvent(
            MultiDict([("event", "update"), ("data", "a"), ("foo", ""), ("data", "b")]),
            [" note"],
        ),
        RawEvent(MultiDict([("data", "c")]), []),
    ]


def test_injest_keeps_a_block_of_comments_and_skips_blank_lines() -> None:
    machine = SSEStateMachine()
    machine.injest(b"\n\n: keep-alive\n\n\n\n")
    assert machine.event_cache == [RawEvent(MultiDict(), [" keep-alive"])]


def test_injest_holds_the_block_being_read_in_its_buffers() -> None:
    machine = SSEStateMachine()
    machine.injest(b"data: a\n\nfoo: 1\n: c\nfoo: 2\npart")
    assert machine.field_buffer == MultiDict([("foo", "1"), ("foo", "2")])
    assert machine.comment_buffer == [" c"]
    assert machine.total_payload_size == 4 + 2 + 4
    assert len(machine.event_cache) == 1
    machine.injest(b"\n\n")
    assert machine.field_buffer == MultiDict()
    assert machine.comment_buffer == []
    assert machine.total_payload_size == 0
    assert machine.event_cache[1] == RawEvent(
        MultiDict([("foo", "1"), ("foo", "2"), ("part", "")]), [" c"]
    )


def test_injest_reads_nothing_from_no_bytes() -> None:
    machine = SSEStateMachine()
    machine.injest(b"")
    assert machine.event_cache == []
    assert machine.state is EventState.NOT_STARTED


def test_injest_has_the_same_size_limit() -> None:
    machine = SSEStateMachine(10)
    machine.injest(b"data: 123456\n\ndata: 123456\n\n")
    assert len(machine.event_cache) == 2
    with pytest.raises(ValueError, match="exceeded the limit of 10 bytes"):
        machine.injest(b"data: 1234567\n\n")


def test_complete_event_ends_the_block_as_it_is() -> None:
    machine = SSEStateMachine()
    machine.injest(b"data: a\n: c\n")
    machine.complete_event()
    assert machine.event_cache == [RawEvent(MultiDict([("data", "a")]), [" c"])]
    assert machine.field_buffer == MultiDict()
    assert machine.comment_buffer == []
    assert machine.total_payload_size == 0
    # Even an empty one.
    machine.complete_event()
    assert machine.event_cache[1] == RawEvent(MultiDict(), [])


def test_reset_keeps_the_raw_events_and_empties_the_buffers() -> None:
    machine = SSEStateMachine()
    machine.injest(b"data: a\n\nfoo: 1\n: c\npart")
    machine.reset()
    assert machine.event_cache == [RawEvent(MultiDict([("data", "a")]), [])]
    assert machine.field_buffer == MultiDict()
    assert machine.comment_buffer == []
    assert machine.last_action is LastAction.NONE
    assert machine.state is EventState.NOT_STARTED


def test_the_buffers_and_the_cache_can_be_replaced() -> None:
    machine = SSEStateMachine()
    machine.injest(b"data: a\n\ndata: b\n")
    machine.event_cache = []
    machine.field_buffer = MultiDict([("event", "mine")])
    machine.comment_buffer = [" mine"]
    machine.injest(b"\n")
    assert machine.event_cache == [RawEvent(MultiDict([("event", "mine")]), [" mine"])]
