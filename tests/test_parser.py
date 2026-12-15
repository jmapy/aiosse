# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

"""
What the parser reads from a stream, whatever way the stream arrives.

Each case is a stream with its correct reading under the WHATWG spec
(https://html.spec.whatwg.org/multipage/server-sent-events.html). Every case
is fed whole, cut in two at each byte, a byte at a time, in a few chunk sizes,
with a limit on the events per call, and through ``injest()``: the reading
must be the same each time.
"""

from dataclasses import dataclass

import pytest
from multidict import MultiDict

from aiosse import MessageEvent, SSEStateMachine


def ev(
    data: str,
    event: str = "message",
    last_event_id: str | None = None,
    retry: int | None = None,
    extra: tuple[tuple[str, str], ...] = (),
    comments: tuple[str, ...] = (),
) -> MessageEvent:
    return MessageEvent(
        last_event_id, data, event, retry, MultiDict(extra), list(comments)
    )


@dataclass(frozen=True)
class Case:
    name: str
    stream: bytes
    events: tuple[MessageEvent, ...]
    last_event_id: str | None = None
    """The parser's last event ID once the stream is read."""
    reconnection_time: int | None = None
    """The last valid ``retry`` of the stream."""


UNICODE = "héllo wörld 日本語 🎉"
SEPARATORS = "ab\u0085c\u000cd\u2028e"

CASES = (
    # --- Data
    Case("data", b"data: hello\n\n", (ev("hello"),)),
    Case("two-events", b"data: a\n\ndata: b\n\n", (ev("a"), ev("b"))),
    Case("data-lines-join-with-lf", b"data: a\ndata: b\n\n", (ev("a\nb"),)),
    Case(
        "three-data-lines",
        b"data: line1\ndata: line2\ndata: line3\n\n",
        (ev("line1\nline2\nline3"),),
    ),
    Case("empty-data-line-between", b"data: a\ndata\ndata: c\n\n", (ev("a\n\nc"),)),
    Case(
        "one-line-after-several",
        b"data: a\ndata: b\n\ndata: c\n\ndata: d\ndata: e\ndata: f\n\n",
        (ev("a\nb"), ev("c"), ev("d\ne\nf")),
    ),
    Case("data-without-colon", b"data\n\n", (ev(""),)),
    Case("two-data-without-colon", b"data\ndata\n\n", (ev("\n"),)),
    Case("data-with-empty-value", b"data:\n\n", (ev(""),)),
    Case("data-with-only-a-space", b"data: \n\n", (ev(""),)),
    Case("nul-in-data", b"data: a\x00b\n\n", (ev("a\x00b"),)),
    # --- The space after the colon
    Case("no-space", b"data:x\n\n", (ev("x"),)),
    Case("two-spaces", b"data:  x\n\n", (ev(" x"),)),
    Case("trailing-space", b"data: x \n\n", (ev("x "),)),
    Case("tab-is-kept", b"data:\tx\n\n", (ev("\tx"),)),
    Case("colon-in-value", b"data: a:b: c\n\n", (ev("a:b: c"),)),
    # --- Line ends
    Case("crlf", b"data: a\r\n\r\ndata: b\r\n\r\n", (ev("a"), ev("b"))),
    Case("cr", b"data: a\r\rdata: b\r\r", (ev("a"), ev("b"))),
    Case(
        "mixed-line-ends",
        b"data: a\r\n\r\ndata: b\n\ndata: c\r\rdata: d\n\r\ndata: e\r\n\n",
        (ev("a"), ev("b"), ev("c"), ev("d"), ev("e")),
    ),
    Case("lf-cr-are-two-line-ends", b"data: a\n\rdata: b\n\r", (ev("a"), ev("b"))),
    Case("blank-lines-first", b"\n\n\r\n\rdata: x\n\n", (ev("x"),)),
    Case(
        "many-blank-lines", b"data: a\n\n\n\n\r\r\r\n\ndata: b\n\n", (ev("a"), ev("b"))
    ),
    # --- Event types
    Case("event-type", b"event: update\ndata: x\n\n", (ev("x", "update"),)),
    Case("event-after-data", b"data: x\nevent: update\n\n", (ev("x", "update"),)),
    Case("last-event-type-wins", b"event: a\nevent: b\ndata: x\n\n", (ev("x", "b"),)),
    Case("empty-event-type", b"event:\ndata: x\n\n", (ev("x"),)),
    Case("event-type-without-colon", b"event\ndata: x\n\n", (ev("x"),)),
    Case(
        "event-type-does-not-carry-over",
        b"event: update\ndata: a\n\ndata: b\n\n",
        (ev("a", "update"), ev("b")),
    ),
    Case(
        "repeated-event-types",
        b"event: tick\ndata: 1\n\nevent: tick\ndata: 2\n\nevent: tock\ndata: 3\n\n"
        b"event: tic\ndata: 4\n\nevent: tick\ndata: 5\n\n",
        (
            ev("1", "tick"),
            ev("2", "tick"),
            ev("3", "tock"),
            ev("4", "tic"),
            ev("5", "tick"),
        ),
    ),
    Case(
        "block-without-data",
        b"event: ignored\nfoo: bar\n: note\n\ndata: x\n\n",
        (ev("x"),),
    ),
    # --- Comments
    Case(
        "comments",
        b": keep-alive\n\n: hello\ndata: x\n:bye\n\n",
        (ev("x", comments=(" hello", "bye")),),
    ),
    Case("empty-comment", b":\ndata: x\n\n", (ev("x", comments=("",)),)),
    Case(
        "comment-that-looks-like-a-field",
        b":data: no\ndata: yes\n\n",
        (ev("yes", comments=("data: no",)),),
    ),
    Case(
        "comments-do-not-carry-over",
        b": one\ndata: a\n\ndata: b\n\n",
        (ev("a", comments=(" one",)), ev("b")),
    ),
    # --- Other fields
    Case(
        "unknown-fields",
        b"foo: bar\ndata: x\nbaz\nfoo: again\n\n",
        (ev("x", extra=(("foo", "bar"), ("baz", ""), ("foo", "again"))),),
    ),
    Case(
        "field-names-are-case-sensitive",
        b"DATA: a\nData: b\ndata: x\nEvent: c\nID: d\nRetry: 5\n\n",
        (
            ev(
                "x",
                extra=(
                    ("DATA", "a"),
                    ("Data", "b"),
                    ("Event", "c"),
                    ("ID", "d"),
                    ("Retry", "5"),
                ),
            ),
        ),
    ),
    Case(
        "names-close-to-the-known-ones",
        b"date: 1\ndatax: 2\ndat: 3\nix: 4\nxd: 5\ni: 6\nidx: 7\nevenx: 8\nretrx: 9\n"
        b"data: x\n\n",
        (
            ev(
                "x",
                extra=(
                    ("date", "1"),
                    ("datax", "2"),
                    ("dat", "3"),
                    ("ix", "4"),
                    ("xd", "5"),
                    ("i", "6"),
                    ("idx", "7"),
                    ("evenx", "8"),
                    ("retrx", "9"),
                ),
            ),
        ),
    ),
    Case(
        "space-before-the-colon",
        b"data : no\ndata: yes\n\n",
        (ev("yes", extra=(("data ", "no"),)),),
    ),
    Case("line-of-a-space", b" \ndata: x\n\n", (ev("x", extra=((" ", ""),)),)),
    Case(
        "fields-do-not-carry-over",
        b"foo: bar\ndata: a\n\ndata: b\n\n",
        (ev("a", extra=(("foo", "bar"),)), ev("b")),
    ),
    # --- Event IDs
    Case(
        "id-carries-over",
        b"id: 1\ndata: a\n\ndata: b\n\n",
        (ev("a", last_event_id="1"), ev("b", last_event_id="1")),
        last_event_id="1",
    ),
    Case(
        "id-after-data",
        b"data: a\nid: 9\n\n",
        (ev("a", last_event_id="9"),),
        last_event_id="9",
    ),
    Case(
        "last-id-wins",
        b"id: 1\nid: 2\ndata: a\n\n",
        (ev("a", last_event_id="2"),),
        last_event_id="2",
    ),
    Case(
        "empty-id-resets",
        b"id: 1\ndata: a\n\nid\ndata: b\n\nid:\ndata: c\n\n",
        (
            ev("a", last_event_id="1"),
            ev("b", last_event_id=""),
            ev("c", last_event_id=""),
        ),
        last_event_id="",
    ),
    Case(
        "id-without-data",
        b"id: 5\n\ndata: x\n\n",
        (ev("x", last_event_id="5"),),
        last_event_id="5",
    ),
    Case(
        "id-with-nul-is-ignored",
        b"id: 1\ndata: a\n\nid: 2\x003\ndata: b\n\n",
        (ev("a", last_event_id="1"), ev("b", last_event_id="1")),
        last_event_id="1",
    ),
    Case(
        "id-with-nul-after-a-good-one",
        b"id: 1\nid: \x00\ndata: a\n\n",
        (ev("a", last_event_id="1"),),
        last_event_id="1",
    ),
    Case(
        "id-in-an-unfinished-block",
        b"id: 1\ndata: a\n\nid: 2\ndata: b\n",
        (ev("a", last_event_id="1"),),
        last_event_id="1",
    ),
    # --- Reconnection times
    Case(
        "retry",
        b"retry: 3000\ndata: a\n\ndata: b\n\n",
        (ev("a", retry=3000), ev("b")),
        reconnection_time=3000,
    ),
    Case("retry-without-data", b"retry: 250\n\n", (), reconnection_time=250),
    Case(
        "retry-in-an-unfinished-block",
        b"data: a\n\nretry: 250\n",
        (ev("a"),),
        reconnection_time=250,
    ),
    Case(
        "retry-zero", b"retry: 0\ndata: a\n\n", (ev("a", retry=0),), reconnection_time=0
    ),
    Case(
        "retry-with-leading-zeros",
        b"retry:007\ndata: a\n\n",
        (ev("a", retry=7),),
        reconnection_time=7,
    ),
    Case(
        "retry-of-18-digits",
        b"retry: 999999999999999999\ndata: a\n\n",
        (ev("a", retry=999999999999999999),),
        reconnection_time=999999999999999999,
    ),
    Case(
        "retry-of-19-digits",
        b"retry: 9999999999999999999\ndata: a\n\n",
        (ev("a", retry=9999999999999999999),),
        reconnection_time=9999999999999999999,
    ),
    Case(
        "invalid-retry-is-ignored",
        "retry: 1.5\nretry: -1\nretry\nretry: 12a\nretry:  5\nretry: \u0663\n"
        "retry: /\nretry: :\ndata: a\n\n".encode(),
        (ev("a"),),
    ),
    Case(
        "invalid-retry-keeps-the-last-valid-one",
        b"retry: 100\nretry: soon\ndata: a\n\n",
        (ev("a", retry=100),),
        reconnection_time=100,
    ),
    Case(
        "last-retry-wins",
        b"retry: 100\nretry: 200\ndata: a\n\n",
        (ev("a", retry=200),),
        reconnection_time=200,
    ),
    # --- Encoding
    Case("byte-order-mark", b"\xef\xbb\xbfdata: x\n\n", (ev("x"),)),
    Case("byte-order-mark-alone", b"\xef\xbb\xbf\ndata: x\n\n", (ev("x"),)),
    Case(
        "byte-order-mark-before-a-comment",
        b"\xef\xbb\xbf: note\ndata: x\n\n",
        (ev("x", comments=(" note",)),),
    ),
    Case(
        "only-one-byte-order-mark",
        b"\xef\xbb\xbfdata: x\n\n\xef\xbb\xbfdata: y\ndata: z\n\n",
        (ev("x"), ev("z", extra=(("\ufeffdata", "y"),))),
    ),
    Case(
        "byte-order-mark-on-the-second-line",
        b"\n\xef\xbb\xbfdata: y\ndata: z\n\n",
        (ev("z", extra=(("\ufeffdata", "y"),)),),
    ),
    Case("unicode", f"data: {UNICODE}\n\n".encode(), (ev(UNICODE),)),
    Case(
        "unicode-separators-are-data",
        f"data: {SEPARATORS}\n\n".encode(),
        (ev(SEPARATORS),),
    ),
    Case(
        "unicode-everywhere",
        "event: épreuve\nid: ü1\n: ça\ndata: x\nclé: valeur\n\n".encode(),
        (
            ev(
                "x",
                "épreuve",
                "ü1",
                extra=(("clé", "valeur"),),
                comments=(" ça",),
            ),
        ),
        last_event_id="ü1",
    ),
    # --- The end of a stream
    Case("unfinished-event", b"data: a\n\ndata: b\n", (ev("a"),)),
    Case("unfinished-line", b"data: a\n\ndata: b", (ev("a"),)),
    Case("nothing", b"", ()),
    # --- Everything at once
    Case(
        "a-full-event",
        b": note\nevent: update\nid: 7\nretry: 3000\nfoo: bar\ndata: a\ndata: b\n\n",
        (ev("a\nb", "update", "7", 3000, (("foo", "bar"),), (" note",)),),
        last_event_id="7",
        reconnection_time=3000,
    ),
    Case(
        "many-events",
        b"".join(b"event: tick\nid: %d\ndata: n%d\n\n" % (i, i) for i in range(300)),
        tuple(ev(f"n{i}", "tick", str(i)) for i in range(300)),
        last_event_id="299",
    ),
)

cases = pytest.mark.parametrize("case", CASES, ids=[case.name for case in CASES])
"""Run a test once per case."""


def feed_in_chunks(case: Case, size: int) -> tuple[list[MessageEvent], SSEStateMachine]:
    machine = SSEStateMachine()
    events: list[MessageEvent] = []
    for start in range(0, len(case.stream), size):
        chunk = case.stream[start : start + size]
        events += machine.feed(chunk)
        assert machine.position == len(chunk)
    return events, machine


def check(case: Case, events: list[MessageEvent], machine: SSEStateMachine) -> None:
    assert events == list(case.events)
    assert machine.last_event_id == case.last_event_id
    assert machine.reconnection_time == case.reconnection_time


@cases
def test_reads_a_stream_fed_whole(case: Case) -> None:
    machine = SSEStateMachine()
    events = machine.feed(case.stream)
    assert machine.position == len(case.stream)
    check(case, events, machine)


@cases
def test_reads_a_stream_cut_anywhere(case: Case) -> None:
    for cut in range(1, len(case.stream)):
        machine = SSEStateMachine()
        events = machine.feed(case.stream[:cut]) + machine.feed(case.stream[cut:])
        assert events == list(case.events), f"cut at byte {cut}"
        assert machine.last_event_id == case.last_event_id, f"cut at byte {cut}"
        assert machine.reconnection_time == case.reconnection_time, f"cut at byte {cut}"


@cases
@pytest.mark.parametrize("size", [1, 2, 3, 7, 16])
def test_reads_a_stream_fed_in_chunks(case: Case, size: int) -> None:
    events, machine = feed_in_chunks(case, size)
    check(case, events, machine)


@cases
@pytest.mark.parametrize("limit", [1, 2, 5])
def test_reads_a_stream_a_few_events_at_a_time(case: Case, limit: int) -> None:
    machine = SSEStateMachine()
    events: list[MessageEvent] = []
    position = 0
    calls = 0
    while position < len(case.stream):
        batch = machine.feed(case.stream, position, limit)
        assert len(batch) <= limit
        assert machine.position > position
        position = machine.position
        events += batch
        calls += 1
    check(case, events, machine)
    # Only the last call may stop short of the limit.
    assert calls <= len(case.events) // limit + 1


@cases
def test_reads_a_stream_from_an_offset(case: Case) -> None:
    machine = SSEStateMachine()
    padded = b"data: skipped\n\n" + case.stream
    events = machine.feed(padded, 15)
    assert machine.position == len(padded)
    check(case, events, machine)


@cases
@pytest.mark.parametrize("size", [1, 5, 1 << 20], ids=["bytewise", "fives", "whole"])
def test_injest_reads_the_same_events(case: Case, size: int) -> None:
    machine = SSEStateMachine()
    for start in range(0, len(case.stream), size):
        machine.injest(case.stream[start : start + size])

    events: list[MessageEvent] = []
    last_event_id = None
    for raw in machine.event_cache:
        event, last_event_id, _ = MessageEvent.interpret(raw, last_event_id)
        if event is not None:
            events.append(event)
    assert events == list(case.events)
