# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

"""
What the tests run ``EventSource`` against, so that none needs a network.

``FakeSession`` stands in for aiohttp's ``ClientSession`` at
``EventSource._session``: each request and each read of a response is answered
from a script and recorded. ``StreamServer`` is a real HTTP/1.1 server on
loopback, for the scenario tests, which run aiohttp itself against what a
server does: ending a response, dropping the connection, holding it open.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import TYPE_CHECKING, Literal, Self, cast

from multidict import CIMultiDict

from aiosse import DisconnectionError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable
    from types import TracebackType

    from aiohttp import ClientSession

    from aiosse import EventSource, MessageEvent

URL = "https://events.example/stream"

type Read = bytes | Exception
"""What one read of a response body returns or raises."""


class FakeStream:
    """A response body: each read is answered by the next item of a script."""

    def __init__(self, script: Iterable[Read]) -> None:
        self.script: list[Read] = list(script)
        self.reads: list[int] = []
        """The size asked for by each read."""

    async def read(self, n: int) -> bytes:
        self.reads.append(n)
        if not self.script:
            # The response is over: nothing, however often it is read.
            return b""
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class FakeResponse:
    """A response whose body ends once every scripted read is done."""

    def __init__(
        self,
        *body: Read,
        status: int = HTTPStatus.OK,
        content_type: str = "text/event-stream",
    ) -> None:
        self.status: int = status
        self.content_type: str = content_type
        self.content: FakeStream = FakeStream(body)
        self.closed: bool = False
        self.close_calls: int = 0
        self.close_error: Exception | None = None
        """Raised by ``close()``, after the response counts as closed."""

    def close(self) -> None:
        self.close_calls += 1
        self.closed = True
        if self.close_error is not None:
            raise self.close_error


def no_content() -> FakeResponse:
    """Return the response that tells a client to stop reconnecting."""
    return FakeResponse(
        status=HTTPStatus.NO_CONTENT, content_type="application/octet-stream"
    )


type Reply = FakeResponse | BaseException
"""What a request is answered with: a response, or an error to raise."""


@dataclass
class Request:
    url: str
    headers: CIMultiDict[str]
    options: dict[str, object]
    """The other options of the request, such as ``params``."""


class FakeSession:
    """Answers each ``get()`` with the next reply; one too many fails the test."""

    def __init__(self, *replies: Reply) -> None:
        self.replies: list[Reply] = list(replies)
        self.requests: list[Request] = []
        self.closed: bool = False
        self.close_calls: int = 0

    async def get(
        self, url: str, *, headers: CIMultiDict[str], **options: object
    ) -> FakeResponse:
        self.requests.append(Request(url, headers.copy(), options))
        if not self.replies:
            msg = f"Request {len(self.requests)} to {url} was not expected."
            raise AssertionError(msg)
        reply = self.replies.pop(0)
        if isinstance(reply, BaseException):
            raise reply
        return reply

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True

    @property
    def last_event_ids(self) -> list[str | None]:
        """Return the ``Last-Event-ID`` header of each request, in order."""
        return [request.headers.get("Last-Event-ID") for request in self.requests]


def as_session(session: FakeSession) -> ClientSession:
    """Pass a fake session for a real one, as a caller gives ``EventSource`` theirs."""
    return cast("ClientSession", cast("object", session))


def connect(source: EventSource, *replies: Reply) -> FakeSession:
    """Give ``source`` a fake session that answers its requests with ``replies``."""
    session = FakeSession(*replies)
    source._session = as_session(session)  # pyright: ignore[reportPrivateUsage]  # noqa: SLF001
    return session


async def read(
    source: EventSource,
) -> tuple[list[MessageEvent], DisconnectionError | None]:
    """
    Read ``source`` to its end.

    Return its events, and the error it ended with if it gave up on the
    stream, as opposed to having been closed.
    """
    events: list[MessageEvent] = []
    try:
        # Not a comprehension: the events read so far outlive an error.
        async for event in source:
            events.append(event)  # noqa: PERF401
    except DisconnectionError as error:
        return events, error
    return events, None


def data_of(events: list[MessageEvent]) -> list[str]:
    return [event.data for event in events]


# --- A real server on loopback, for the scenario tests ----------------------

TIMEOUT = 30
"""Seconds a scenario may take. Only a failing one ever waits this long."""


@dataclass(frozen=True)
class Answer:
    """One response of a ``StreamServer``."""

    body: tuple[bytes, ...] = ()
    """Sent as one HTTP chunk each."""
    end: Literal["finish", "drop", "hold"] = "finish"
    """
    What follows the body.

    ``finish`` ends the response properly, ``drop`` cuts the connection in the
    middle of it, and ``hold`` keeps it open until the client goes away, as a
    live stream would be.
    """
    status: int = HTTPStatus.OK
    content_type: str = "text/event-stream"


@dataclass
class Received:
    path: str
    headers: CIMultiDict[str]


@dataclass
class StreamServer:
    """
    Serves one scripted answer per request, on a port of its own.

    Once the answers run out it says 204 No Content, which tells an event
    source to stop: a client that reconnects more often than a test expects
    ends there, and the test fails on what it received.
    """

    answers: list[Answer]
    requests: list[Received] = field(default_factory=list[Received])
    hung_up: asyncio.Event = field(default_factory=asyncio.Event)
    """Set when the client of a held stream has gone away."""
    _server: asyncio.Server | None = None
    _clients: set[asyncio.StreamWriter] = field(
        default_factory=set[asyncio.StreamWriter]
    )

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.stop()

    async def stop(self) -> None:
        """Stop listening and drop every connection; a later connect is refused."""
        assert self._server is not None
        self._server.close()
        # What Server.close_clients() does, which Python 3.12 doesn't have
        for writer in self._clients:
            writer.close()
        await self._server.wait_closed()

    @property
    def url(self) -> str:
        assert self._server is not None
        port = cast("int", self._server.sockets[0].getsockname()[1])
        return f"http://127.0.0.1:{port}/events"

    @property
    def last_event_ids(self) -> list[str | None]:
        """Return the ``Last-Event-ID`` header of each request, in order."""
        return [request.headers.get("Last-Event-ID") for request in self.requests]

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._clients.add(writer)
        # A client that has gone away is what some scenarios are about.
        with suppress(ConnectionError):
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            request_line, *header_lines = head.rstrip().split("\r\n")
            headers = CIMultiDict(
                (name, value.strip())
                for name, _, value in (line.partition(":") for line in header_lines)
            )
            self.requests.append(Received(request_line.split(" ")[1], headers))

            if not self.answers:
                writer.write(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            else:
                answer = self.answers.pop(0)
                await self._answer(answer, reader, writer)
            writer.close()
            await writer.wait_closed()

    async def _answer(
        self,
        answer: Answer,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        writer.write(
            (
                f"HTTP/1.1 {answer.status} {HTTPStatus(answer.status).phrase}\r\n"
                f"Content-Type: {answer.content_type}\r\n"
                "Transfer-Encoding: chunked\r\n"
                "Connection: close\r\n\r\n"
            ).encode()
        )
        for chunk in answer.body:
            writer.write(b"%x\r\n%b\r\n" % (len(chunk), chunk))
        await writer.drain()
        if answer.end == "hold":
            # Nothing more is sent: this returns when the client hangs up.
            _ = await reader.read()
            self.hung_up.set()
        elif answer.end == "finish":
            writer.write(b"0\r\n\r\n")
        # For "drop", the response just stops, without its last chunk.


@asynccontextmanager
async def serving(*answers: Answer) -> AsyncIterator[StreamServer]:
    """Run a ``StreamServer`` with these answers, for at most ``TIMEOUT`` seconds."""
    async with asyncio.timeout(TIMEOUT), StreamServer(list(answers)) as server:
        yield server
