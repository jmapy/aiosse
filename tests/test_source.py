# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

"""``EventSource`` on a fake session: its requests, its events, its reconnecting."""

import asyncio

import pytest
from aiohttp import ClientConnectionError, ClientPayloadError, ClientTimeout

from aiosse import (
    DisconnectionError,
    EventSource,
    InvalidResponseError,
    MessageEvent,
)
from aiosse import source as source_module
from aiosse.source import STREAM_TIMEOUT
from tests.fakes import (
    URL,
    FakeResponse,
    FakeSession,
    as_session,
    connect,
    data_of,
    no_content,
    read,
)

NO_CONTENT_MESSAGE = "Connection succeeded, but server returned 204."


async def enter(source: EventSource) -> None:
    async with source:
        pass


# --- The request --------------------------------------------------------


async def test_asks_for_an_event_stream() -> None:
    source = EventSource(URL)
    session = connect(source, FakeResponse())
    await enter(source)
    (request,) = session.requests
    assert request.url == URL
    assert dict(request.headers) == {
        "Accept": "text/event-stream",
        "Cache-Control": "no-cache",
    }
    assert request.options == {}


async def test_headers_of_the_caller_win_whatever_their_case() -> None:
    headers = {"accept": "application/json", "Authorization": "Bearer token"}
    source = EventSource(URL, headers=headers)
    session = connect(source, FakeResponse())
    await enter(source)
    (request,) = session.requests
    assert request.headers.getall("Accept") == ["application/json"]
    assert request.headers["Authorization"] == "Bearer token"
    assert request.headers["Cache-Control"] == "no-cache"
    assert headers == {"accept": "application/json", "Authorization": "Bearer token"}


async def test_passes_the_other_options_to_the_request() -> None:
    timeout = ClientTimeout(total=5)
    source = EventSource(URL, params={"topic": "news"}, timeout=timeout)
    session = connect(source, FakeResponse())
    await enter(source)
    (request,) = session.requests
    assert request.options == {"params": {"topic": "news"}, "timeout": timeout}
    assert source.http_kwargs == {"params": {"topic": "news"}, "timeout": timeout}


async def test_makes_one_session_that_only_limits_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sessions: list[FakeSession] = []
    timeouts: list[ClientTimeout] = []

    def make_session(*, timeout: ClientTimeout) -> FakeSession:
        timeouts.append(timeout)
        session = FakeSession(
            FakeResponse(b"data: a\n\n"), FakeResponse(b"data: b\n\n"), no_content()
        )
        sessions.append(session)
        return session

    monkeypatch.setattr(source_module, "ClientSession", make_session)
    async with EventSource(URL) as source:
        events, _ = await read(source)

    assert data_of(events) == ["a", "b"]
    (timeout,) = timeouts
    assert timeout is STREAM_TIMEOUT
    assert (timeout.total, timeout.sock_connect) == (None, 30)
    (session,) = sessions
    assert len(session.requests) == 3
    assert session.close_calls == 1


async def test_uses_the_session_of_the_caller_and_leaves_it_open() -> None:
    response = FakeResponse(b"data: a\n\n")
    session = FakeSession(response, FakeResponse(b"data: b\n\n"), no_content())
    async with EventSource(URL, session=as_session(session)) as source:
        events, error = await read(source)

    # Every request, the reconnections too, and it is the caller's to close.
    assert data_of(events) == ["a", "b"]
    assert str(error) == NO_CONTENT_MESSAGE
    assert len(session.requests) == 3
    assert source.closed
    assert response.closed
    assert session.close_calls == 0


async def test_a_session_of_the_caller_is_left_open_when_connecting_fails() -> None:
    session = FakeSession(ClientConnectionError("refused"))

    with pytest.raises(ClientConnectionError):
        await enter(EventSource(URL, session=as_session(session)))

    assert session.close_calls == 0


async def test_a_stream_on_a_session_of_the_caller_only_limits_connecting() -> None:
    # Whatever the session's own timeout, which is for requests that end.
    session = FakeSession(FakeResponse())
    await enter(EventSource(URL, session=as_session(session)))
    (request,) = session.requests
    assert request.options == {"timeout": STREAM_TIMEOUT}


async def test_a_timeout_of_the_caller_wins_on_their_session_too() -> None:
    timeout = ClientTimeout(total=5)
    session = FakeSession(FakeResponse())
    await enter(EventSource(URL, session=as_session(session), timeout=timeout))
    (request,) = session.requests
    assert request.options == {"timeout": timeout}


# --- The response -------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "content_type"),
    [
        (500, "text/event-stream"),
        (404, "text/html"),
        (200, "text/html"),
        (200, "application/json"),
        (201, "text/event-stream"),
        (301, "text/event-stream"),
    ],
)
async def test_refuses_a_response_that_is_not_an_event_stream(
    status: int, content_type: str
) -> None:
    source = EventSource(URL)
    response = FakeResponse(
        b"data: not an event\n\n", status=status, content_type=content_type
    )
    session = connect(source, response)

    with pytest.raises(InvalidResponseError) as caught:
        await enter(source)

    assert caught.value.status == status
    assert caught.value.content_type == content_type
    assert str(caught.value) == (
        f"Expected a 200 text/event-stream response, got {status} {content_type}."
    )
    assert response.content.reads == []
    assert response.closed
    assert session.closed
    assert source.closed
    assert len(session.requests) == 1


async def test_refuses_no_content() -> None:
    source = EventSource(URL)
    response = no_content()
    session = connect(source, response)

    with pytest.raises(DisconnectionError) as caught:
        await enter(source)

    assert type(caught.value) is DisconnectionError
    assert str(caught.value) == NO_CONTENT_MESSAGE
    assert response.closed
    assert session.closed


async def test_closes_its_session_when_connecting_fails() -> None:
    source = EventSource(URL)
    error = ClientConnectionError("refused")
    session = connect(source, error)

    with pytest.raises(ClientConnectionError) as caught:
        await enter(source)

    # The first connection is not retried: the error is the caller's.
    assert caught.value is error
    assert len(session.requests) == 1
    assert session.closed
    assert source.closed


async def test_closes_its_session_when_connecting_is_cancelled() -> None:
    source = EventSource(URL)
    session = connect(source, asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await enter(source)

    assert session.closed


# --- Events -------------------------------------------------------------


async def test_yields_the_events_of_a_read() -> None:
    source = EventSource(URL)
    _ = connect(
        source,
        FakeResponse(b": note\nevent: update\nid: 7\ndata: a\ndata: b\n\ndata: c\n\n"),
        no_content(),
    )
    async with source:
        events, error = await read(source)

    assert events == [
        MessageEvent("7", "a\nb", "update", None, None, [" note"]),
        MessageEvent("7", "c", "message", None),
    ]
    assert str(error) == NO_CONTENT_MESSAGE


async def test_yields_events_that_span_reads() -> None:
    source = EventSource(URL)
    response = FakeResponse(
        b": keep-alive\n\n", b"data: he", b"llo\n", b"\ndata: a\n\ndata: b", b"\n\n"
    )
    _ = connect(source, response, no_content())
    async with source:
        events, _ = await read(source)

    assert data_of(events) == ["hello", "a", "b"]
    # One read more than the response had: the empty one that ended it.
    assert response.content.reads == [EventSource.READ_SIZE] * 6


async def test_yields_every_event_of_a_large_read_in_order() -> None:
    stream = b"".join(b"id: %d\ndata: n%d\n\n" % (i, i) for i in range(1000))
    source = EventSource(URL)
    _ = connect(source, FakeResponse(stream), no_content())
    async with source:
        events, _ = await read(source)

    assert data_of(events) == [f"n{i}" for i in range(1000)]


async def test_last_event_id_is_that_of_the_event_just_yielded() -> None:
    # Events are parsed ahead, a batch at a time; the id is not.
    stream = b"".join(b"id: %d\ndata: x\n\n" % i for i in range(200))
    source = EventSource(URL, close_event="end")
    _ = connect(source, FakeResponse(stream + b"event: end\ndata\n\n"))
    assert source.last_event_id is None
    count = 0
    async with source:
        async for event in source:
            assert source.last_event_id == event.last_event_id
            count += 1

    assert count == 201
    assert source.last_event_id == "199"


async def test_reads_as_much_at_a_time_as_read_size_says() -> None:
    class SmallReads(EventSource):
        READ_SIZE = 16

    source = SmallReads(URL)
    response = FakeResponse(b"data: a\n\n")
    _ = connect(source, response, no_content())
    async with source:
        _ = await read(source)

    assert EventSource.READ_SIZE == 10_000
    assert response.content.reads == [16, 16]


async def test_limits_the_size_of_an_event() -> None:
    source = EventSource(URL, max_event_size=10)
    _ = connect(source, FakeResponse(b"data: 123456\n\n", b"data: 1234567\n\n"))
    received: list[str] = []
    async with source:
        with pytest.raises(ValueError, match="exceeded the limit of 10 bytes"):  # noqa: PT012
            async for event in source:
                received.append(event.data)  # noqa: PERF401

    assert received == ["123456"]


async def test_allows_events_of_a_megabyte_by_default() -> None:
    source = EventSource(URL)
    megabyte = b"data: " + b"x" * 999_996 + b"\n\n"
    _ = connect(source, FakeResponse(megabyte, b"data: " + b"x" * 999_997 + b"\n\n"))
    sizes: list[int] = []
    async with source:
        with pytest.raises(ValueError, match="exceeded the limit of 1000000 bytes"):  # noqa: PT012
            async for event in source:
                sizes.append(len(event.data))  # noqa: PERF401

    assert sizes == [999_996]


# --- Closing ------------------------------------------------------------


async def test_yields_nothing_unless_connected() -> None:
    source = EventSource(URL)
    session = connect(source, FakeResponse(b"data: a\n\n"))
    assert not source.closed
    assert await read(source) == ([], None)
    assert session.requests == []

    await enter(source)
    assert source.closed
    assert await read(source) == ([], None)
    assert len(session.requests) == 1


async def test_leaving_the_context_closes_the_response_and_the_session() -> None:
    source = EventSource(URL)
    response = FakeResponse(b"data: a\n\n", b"data: b\n\n")
    session = connect(source, response)
    async with source:
        async for event in source:
            assert event.data == "a"
            assert not source.closed
            break

    assert source.closed
    assert response.close_calls == 1
    assert session.close_calls == 1


async def test_does_not_close_what_is_closed_already() -> None:
    source = EventSource(URL)
    response = FakeResponse(b"data: a\n\n")
    session = connect(source, response)
    async with source:
        # As aiohttp marks a response whose last byte has arrived, and as a
        # session would be if something else had closed it.
        response.closed = True
        session.closed = True

    assert source.closed
    assert response.close_calls == 0
    assert session.close_calls == 0


async def test_close_event_ends_the_stream_with_that_event() -> None:
    source = EventSource(URL, close_event="end")
    response = FakeResponse(
        b"data: a\n\nevent: ending\ndata: b\n\nevent: end\ndata: bye\n\ndata: late\n\n",
        b"data: later\n\n",
    )
    session = connect(source, response)
    async with source:
        events, error = await read(source)
        assert source.closed
        assert response.close_calls == 1
        assert session.close_calls == 1
        assert await read(source) == ([], None)

    assert error is None
    assert [(event.event, event.data) for event in events] == [
        ("message", "a"),
        ("ending", "b"),
        ("end", "bye"),
    ]
    assert len(session.requests) == 1
    assert response.close_calls == 1
    assert session.close_calls == 1


async def test_close_event_may_come_after_many_events() -> None:
    stream = b"data: x\n\n" * 150 + b"event: end\ndata: bye\n\n" + b"data: late\n\n" * 5
    source = EventSource(URL, close_event="end")
    _ = connect(source, FakeResponse(stream))
    async with source:
        events, error = await read(source)

    assert error is None
    assert data_of(events) == ["x"] * 150 + ["bye"]


# --- Reconnecting -------------------------------------------------------


async def test_reconnects_when_the_response_ends() -> None:
    source = EventSource(URL)
    first = FakeResponse(b"id: 1\ndata: a\n\n")
    second = FakeResponse(b"id: 2\ndata: b\n\n")
    session = connect(source, first, second, no_content())
    async with source:
        events, error = await read(source)

    assert data_of(events) == ["a", "b"]
    assert [request.url for request in session.requests] == [URL] * 3
    assert session.last_event_ids == [None, "1", "2"]
    assert first.close_calls == 1
    assert second.close_calls == 1
    # 204 tells the client to stop.
    assert type(error) is DisconnectionError
    assert str(error) == NO_CONTENT_MESSAGE
    assert session.closed
    assert source.closed


@pytest.mark.parametrize(
    "error",
    [ClientPayloadError("cut off"), ClientConnectionError("reset")],
    ids=["payload", "connection"],
)
async def test_reconnects_when_reading_fails(error: Exception) -> None:
    source = EventSource(URL)
    first = FakeResponse(b"id: 1\ndata: a\n\n", error)
    session = connect(source, first, FakeResponse(b"data: b\n\n"), no_content())
    async with source:
        events, _ = await read(source)

    assert data_of(events) == ["a", "b"]
    assert session.last_event_ids == [None, "1", "1"]
    assert first.close_calls == 1


async def test_keeps_reconnecting_while_connecting_fails() -> None:
    source = EventSource(URL)
    session = connect(
        source,
        FakeResponse(b"data: a\n\n"),
        ClientConnectionError("refused"),
        ClientConnectionError("refused"),
        ClientConnectionError("refused"),
        FakeResponse(b"data: b\n\n"),
        no_content(),
    )
    async with source:
        events, _ = await read(source)

    assert data_of(events) == ["a", "b"]
    assert len(session.requests) == 6


async def test_reconnects_even_if_closing_the_old_response_fails() -> None:
    source = EventSource(URL)
    first = FakeResponse(b"data: a\n\n")
    first.close_error = ClientConnectionError("already gone")
    _ = connect(source, first, FakeResponse(b"data: b\n\n"), no_content())
    async with source:
        events, _ = await read(source)

    assert data_of(events) == ["a", "b"]


async def test_drops_the_event_a_response_ended_in() -> None:
    source = EventSource(URL)
    session = connect(
        source,
        FakeResponse(b"id: 1\ndata: a\n\nid: 2\nevent: update\ndata: unfinished\n"),
        FakeResponse(b"data: b\n\n"),
        no_content(),
    )
    async with source:
        events, _ = await read(source)

    assert events == [
        MessageEvent("1", "a", "message", None),
        MessageEvent("1", "b", "message", None),
    ]
    assert session.last_event_ids == [None, "1", "1"]


async def test_sends_the_id_of_a_block_without_data() -> None:
    source = EventSource(URL)
    session = connect(
        source, FakeResponse(b"id: 5\n\n"), FakeResponse(b"data: a\n\n"), no_content()
    )
    async with source:
        events, _ = await read(source)

    assert events == [MessageEvent("5", "a", "message", None)]
    assert session.last_event_ids == [None, "5", "5"]


async def test_sends_no_id_once_the_server_has_reset_it() -> None:
    source = EventSource(URL)
    session = connect(
        source,
        FakeResponse(b"id: 1\ndata: a\n\n"),
        FakeResponse(b"id\ndata: b\n\n"),
        FakeResponse(b"data: c\n\n"),
        no_content(),
    )
    async with source:
        events, _ = await read(source)

    assert [event.last_event_id for event in events] == ["1", "", ""]
    assert session.last_event_ids == [None, "1", None, None]


async def test_starts_from_a_last_event_id_set_by_the_caller() -> None:
    source = EventSource(URL)
    source.last_event_id = "41"
    session = connect(
        source, FakeResponse(b"data: a\n\nid: 42\ndata: b\n\n"), no_content()
    )
    async with source:
        events, _ = await read(source)

    assert [event.last_event_id for event in events] == ["41", "42"]
    assert session.last_event_ids == ["41", "42"]


async def test_ends_on_a_response_that_is_no_event_stream_when_reconnecting() -> None:
    source = EventSource(URL)
    session = connect(
        source,
        FakeResponse(b"data: a\n\n"),
        FakeResponse(b"<html>", status=503, content_type="text/html"),
    )
    async with source:
        events, error = await read(source)

    assert data_of(events) == ["a"]
    assert isinstance(error, InvalidResponseError)
    assert (error.status, error.content_type) == (503, "text/html")
    assert session.closed
    assert source.closed


# --- Giving up ----------------------------------------------------------


async def test_reconnects_without_end_by_default() -> None:
    source = EventSource(URL)
    assert source.retry_maximum is None
    session = connect(source, *[FakeResponse() for _ in range(50)], no_content())
    async with source:
        events, error = await read(source)

    assert events == []
    assert str(error) == NO_CONTENT_MESSAGE
    assert len(session.requests) == 51


async def test_gives_up_after_retry_maximum_attempts_in_a_row() -> None:
    source = EventSource(URL, retry_maximum=2)
    refused = ClientConnectionError("refused again")
    session = connect(
        source,
        FakeResponse(b"data: a\n\n"),
        ClientConnectionError("refused"),
        refused,
    )
    async with source:
        events, error = await read(source)

        assert data_of(events) == ["a"]
        assert type(error) is DisconnectionError
        assert str(error) == "Reached 2 retries, ending connection."
        assert error.__cause__ is refused
        assert len(session.requests) == 3
        assert session.closed
        assert source.closed


async def test_gives_up_at_once_with_a_retry_maximum_of_zero() -> None:
    source = EventSource(URL, retry_maximum=0)
    response = FakeResponse(b"data: a\n\n")
    session = connect(source, response)
    async with source:
        events, error = await read(source)

    assert data_of(events) == ["a"]
    assert str(error) == "Reached 0 retries, ending connection."
    # The response just ended: no error caused this.
    assert error is not None
    assert error.__cause__ is None
    assert len(session.requests) == 1
    assert response.closed


async def test_counts_retries_anew_after_anything_was_read() -> None:
    source = EventSource(URL, retry_maximum=1)
    session = connect(
        source,
        FakeResponse(b"data: a\n\n"),
        # Not even an event: any bytes show the connection works.
        FakeResponse(b": keep-alive\n"),
        FakeResponse(b"data: b\n\n", ClientPayloadError("cut off")),
        # The one retry allowed, and it gets nothing.
        FakeResponse(),
    )
    async with source:
        events, error = await read(source)

    assert data_of(events) == ["a", "b"]
    assert str(error) == "Reached 1 retries, ending connection."
    assert len(session.requests) == 4


# --- Waiting to reconnect -----------------------------------------------


async def test_reconnects_at_once_by_default(sleeps: list[float]) -> None:
    source = EventSource(URL)
    assert source.retry_delay is None
    _ = connect(
        source, FakeResponse(b"data: a\n\n"), FakeResponse(b"data: b\n\n"), no_content()
    )
    async with source:
        events, _ = await read(source)

    assert data_of(events) == ["a", "b"]
    assert sleeps == []


async def test_waits_as_long_as_the_server_asked_before_each_attempt(
    sleeps: list[float],
) -> None:
    source = EventSource(URL)
    _ = connect(
        source,
        FakeResponse(b"retry: 250\ndata: a\n\n"),
        ClientConnectionError("refused"),
        FakeResponse(b"data: b\n\n"),
        no_content(),
    )
    async with source:
        events, _ = await read(source)

    assert [event.reconnection_time for event in events] == [250, None]
    assert source.retry_delay == 0.25
    # After the first response, the failed attempt and the second response.
    assert sleeps == [0.25, 0.25, 0.25]


async def test_takes_the_wait_from_a_block_without_data(sleeps: list[float]) -> None:
    source = EventSource(URL)
    _ = connect(source, FakeResponse(b"retry: 1500\n\n"), no_content())
    async with source:
        events, _ = await read(source)

    assert events == []
    assert sleeps == [1.5]


async def test_takes_the_wait_from_the_last_retry_received(sleeps: list[float]) -> None:
    source = EventSource(URL)
    _ = connect(
        source,
        FakeResponse(b"retry: 100\ndata: a\n\n", b"retry: 200\n\n", b"retry: soon\n\n"),
        FakeResponse(b"retry: 3000\ndata: b\n\n"),
        no_content(),
    )
    async with source:
        _ = await read(source)

    assert sleeps == [0.2, 3.0]


async def test_a_retry_of_zero_reconnects_at_once(sleeps: list[float]) -> None:
    source = EventSource(URL)
    _ = connect(
        source,
        FakeResponse(b"retry: 500\ndata: a\n\n"),
        FakeResponse(b"retry: 0\ndata: b\n\n"),
        no_content(),
    )
    async with source:
        _ = await read(source)

    assert sleeps == [0.5]
    assert source.retry_delay == 0


async def test_waits_as_long_as_the_caller_set(sleeps: list[float]) -> None:
    source = EventSource(URL)
    source.retry_delay = 2
    _ = connect(source, FakeResponse(b"data: a\n\n"), no_content())
    async with source:
        _ = await read(source)

    assert sleeps == [2]


async def test_does_not_wait_before_giving_up(sleeps: list[float]) -> None:
    source = EventSource(URL, retry_maximum=1)
    _ = connect(
        source,
        FakeResponse(b"retry: 250\ndata: a\n\n"),
        ClientConnectionError("refused"),
    )
    async with source:
        _, error = await read(source)

    assert str(error) == "Reached 1 retries, ending connection."
    assert sleeps == [0.25]
