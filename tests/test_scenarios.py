# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

"""
``EventSource`` and aiohttp against a real server on loopback.

What the fake session cannot show: how aiohttp reports a response that ends,
is cut off or cannot be had at all, and what goes over the wire.
"""

import pytest
from aiohttp import ClientConnectionError, ClientConnectorError, ClientSession

from aiosse import DisconnectionError, EventSource, InvalidResponseError
from tests.fakes import Answer, data_of, read, serving


async def test_reads_events_that_arrive_with_the_end_of_the_response() -> None:
    answer = Answer((b"data: 1\n\ndata: 2\n\ndata: 3\n\n",))
    async with serving(answer) as server, EventSource(server.url) as source:
        events, error = await read(source)

    assert data_of(events) == ["1", "2", "3"]
    # The server had one answer: the second request got 204, which ends it.
    assert type(error) is DisconnectionError
    assert len(server.requests) == 2


async def test_sends_the_headers_of_an_event_source() -> None:
    async with (
        serving(Answer((b"data: a\n\n",))) as server,
        EventSource(
            server.url, headers={"Authorization": "Bearer t"}, params={"topic": "news"}
        ) as source,
    ):
        _ = await read(source)

    request = server.requests[0]
    assert request.path == "/events?topic=news"
    assert request.headers["Accept"] == "text/event-stream"
    assert request.headers["Cache-Control"] == "no-cache"
    assert request.headers["Authorization"] == "Bearer t"
    assert "Last-Event-ID" not in request.headers


async def test_streams_over_a_session_of_the_caller_which_stays_usable() -> None:
    answers = [Answer((b"data: a\n\n",)), Answer((b"data: b\n\n",))]
    headers = {"Authorization": "Bearer t"}
    async with serving(*answers) as server, ClientSession(headers=headers) as session:
        async with EventSource(
            server.url, session=session, close_event="message"
        ) as source:
            first, _ = await read(source)
        # Closed by neither the stream's end nor leaving it: the next uses it too.
        assert not session.closed
        async with EventSource(
            server.url, session=session, close_event="message"
        ) as source:
            second, _ = await read(source)
        assert not session.closed

    assert data_of(first + second) == ["a", "b"]
    # What the session adds to its requests is on the stream's.
    assert [r.headers["Authorization"] for r in server.requests] == ["Bearer t"] * 2
    assert all(r.headers["Accept"] == "text/event-stream" for r in server.requests)


async def test_resumes_after_the_server_ends_the_response() -> None:
    async with (
        serving(
            Answer((b"id: 1\ndata: a\n\n", b"id: 2\ndata: b\n\n")),
            Answer((b"id: 3\ndata: c\n\n",)),
        ) as server,
        EventSource(server.url) as source,
    ):
        events, _ = await read(source)

    assert data_of(events) == ["a", "b", "c"]
    assert server.last_event_ids == [None, "2", "3"]


async def test_resumes_after_the_connection_drops_mid_response() -> None:
    async with (
        serving(
            Answer((b"id: 1\ndata: a\n\n", b"id: 2\ndata: cut o"), end="drop"),
            Answer((b"data: b\n\n",)),
        ) as server,
        EventSource(server.url) as source,
    ):
        events, _ = await read(source)

    assert data_of(events) == ["a", "b"]
    assert server.last_event_ids == [None, "1", "1"]


async def test_close_event_hangs_up_on_a_stream_the_server_holds_open() -> None:
    answer = Answer((b"data: a\n\n", b"event: end\ndata: bye\n\n"), end="hold")
    async with (
        serving(answer) as server,
        EventSource(server.url, close_event="end") as source,
    ):
        events, error = await read(source)
        _ = await server.hung_up.wait()

    assert error is None
    assert data_of(events) == ["a", "bye"]
    assert len(server.requests) == 1


async def test_reads_a_long_stream_sent_in_pieces() -> None:
    stream = b"".join(b"id: %d\ndata: event %d\n\n" % (i, i) for i in range(5000))
    stream += b"event: end\ndata\n\n"
    pieces = tuple(
        stream[start : start + 1500] for start in range(0, len(stream), 1500)
    )
    async with (
        serving(Answer(pieces, end="hold")) as server,
        EventSource(server.url, close_event="end") as source,
    ):
        events, _ = await read(source)

    assert data_of(events) == [f"event {i}" for i in range(5000)] + [""]
    assert source.last_event_id == "4999"
    assert len(server.requests) == 1


@pytest.mark.parametrize(
    "content_type",
    ["text/event-stream; charset=utf-8", "Text/Event-Stream", "text/event-stream;x=y"],
)
async def test_accepts_an_event_stream_however_its_type_is_written(
    content_type: str,
) -> None:
    answer = Answer((b"data: a\n\n",), content_type=content_type)
    async with serving(answer) as server, EventSource(server.url) as source:
        events, _ = await read(source)

    assert data_of(events) == ["a"]


@pytest.mark.parametrize(
    ("answer", "status", "content_type"),
    [
        (Answer((b"data: an error page\n\n",), status=500), 500, "text/event-stream"),
        (
            Answer((b"data: a web page\n\n",), content_type="text/html"),
            200,
            "text/html",
        ),
        (
            Answer(
                (b'{"error": "no such stream"}',), "finish", 404, "application/json"
            ),
            404,
            "application/json",
        ),
    ],
    ids=["error-status", "wrong-content-type", "both"],
)
async def test_fails_on_a_response_that_is_no_event_stream(
    answer: Answer, status: int, content_type: str
) -> None:
    async with serving(answer) as server:
        source = EventSource(server.url)
        with pytest.raises(InvalidResponseError) as caught:
            _ = await source.__aenter__()

    assert (caught.value.status, caught.value.content_type) == (status, content_type)
    assert source.closed
    # Not asked a second time.
    assert len(server.requests) == 1


async def test_fails_when_the_server_cannot_be_reached() -> None:
    async with serving() as server:
        url = server.url
    # Nothing listens there any more.
    source = EventSource(url)
    with pytest.raises(ClientConnectionError):
        _ = await source.__aenter__()

    assert source.closed


async def test_gives_up_on_a_server_that_went_away() -> None:
    answer = Answer((b"retry: 1\ndata: a\n\n",), end="hold")
    async with (
        serving(answer) as server,
        EventSource(server.url, retry_maximum=3) as source,
    ):
        received: list[str] = []
        with pytest.raises(DisconnectionError, match="Reached 3 retries") as caught:  # noqa: PT012
            async for event in source:
                received.append(event.data)
                await server.stop()

    assert received == ["a"]
    assert isinstance(caught.value.__cause__, ClientConnectorError)
    assert source.closed
