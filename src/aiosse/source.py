# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

import asyncio
from collections.abc import AsyncIterable, AsyncIterator
from contextlib import suppress
from http import HTTPStatus
from types import TracebackType
from typing import Self, Unpack, override

from aiohttp import (
    ClientConnectionError,
    ClientPayloadError,
    ClientSession,
    ClientTimeout,
)
from aiohttp.client import _RequestOptions  # pyright: ignore[reportPrivateUsage]
from multidict import CIMultiDict

from .events import MessageEvent
from .machine import SSEStateMachine


class DisconnectionError(RuntimeError):
    """The stream has ended and will not reconnect."""


class InvalidResponseError(DisconnectionError):
    """
    The server did not answer with an event stream.

    The spec calls this failing the connection: nothing in the response is read
    as events, and no reconnection is attempted.
    """

    def __init__(self, status: int, content_type: str) -> None:
        self.status = status
        self.content_type = content_type
        super().__init__(
            f"Expected a 200 text/event-stream response, got {status} {content_type}."
        )


# A stream lives as long as the server keeps it open, so unlike aiohttp's
# default (5 minutes in total) only connecting is time-limited. A `timeout`
# passed to EventSource still applies to its requests.
STREAM_TIMEOUT = ClientTimeout(total=None, sock_connect=30)

# Request headers the spec asks for; headers passed to EventSource win.
SSE_HEADERS = {"Accept": "text/event-stream", "Cache-Control": "no-cache"}

# Events are built at most this many at a time, so a read full of small events
# never exists as thousands of event objects at once.
EVENT_BATCH = 64


class EventSource(AsyncIterable[MessageEvent]):
    # The most bytes taken from the connection at a time. Raising it speeds up
    # events larger than this (by a third at 256 KiB, for 64 KiB events) and
    # nothing else, while a busy stream holds up to twice this much more
    # memory: the bytes read and the events made of them.
    READ_SIZE = 10000

    def __init__(
        self,
        url: str,
        max_event_size: int | None = None,
        retry_maximum: int | None = None,
        close_event: str | None = None,
        *,
        session: ClientSession | None = None,
        **http_kwargs: Unpack[_RequestOptions],
    ) -> None:
        self._machine = (
            SSEStateMachine()
            if max_event_size is None
            else SSEStateMachine(max_event_size)
        )
        self.http_kwargs = http_kwargs
        self.url = url

        # A session of the caller's makes the requests, with its connector,
        # cookies and middlewares, and is theirs to close.
        self._session: ClientSession | None = session
        self._own_session: bool = session is None
        self._connection = None
        self.last_event_id: str | None = None

        self.retry_delay: float | None = None
        self.retry_maximum: int | None = retry_maximum
        self._retry_count: int = 0

        self.close_event: str | None = close_event
        self.closed: bool = False

    async def _start_connection(self) -> None:
        if self._session is None:
            self._session = ClientSession(timeout=STREAM_TIMEOUT)

        # Built per request: Last-Event-ID is sent only while it is set, so a
        # server that resets it with an empty `id` gets no stale value.
        headers = CIMultiDict(SSE_HEADERS)
        if user_headers := self.http_kwargs.get("headers"):
            headers.update(user_headers)
        if self.last_event_id:
            headers["Last-Event-ID"] = self.last_event_id
        options = self.http_kwargs.copy()
        options["headers"] = headers
        if not self._own_session:
            # Its timeout is for ordinary requests, which end: aiohttp's default
            # would cut a stream off after 5 minutes.
            _ = options.setdefault("timeout", STREAM_TIMEOUT)

        response = await self._session.get(self.url, **options)
        if (
            response.status != HTTPStatus.OK
            or response.content_type != "text/event-stream"
        ):
            # Any other response (an error page, HTML, JSON) fails the
            # connection, as the spec says: no events, and no reconnecting.
            response.close()
            await self._close_connection()
            if response.status == HTTPStatus.NO_CONTENT:
                msg = "Connection succeeded, but server returned 204."
                raise DisconnectionError(msg)
            raise InvalidResponseError(response.status, response.content_type)
        self._connection = response
        # A new stream: whatever the last one left unfinished is discarded.
        # Events without an id of their own carry the last one seen so far.
        self._machine.reset()
        self._machine.last_event_id = self.last_event_id

    async def __aenter__(self) -> Self:
        try:
            await self._start_connection()
        except BaseException:
            # __aexit__ does not run when entering fails: close the session here.
            await self._close_connection()
            raise
        return self

    async def _close_connection(self) -> None:
        self.closed = True
        if self._connection:
            if not self._connection.closed:
                self._connection.close()
            self._connection = None
        if self._session and self._own_session:
            if not self._session.closed:
                await self._session.close()
            self._session = None

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self._close_connection()

    async def _read_stream(self) -> bytes:
        """Return the next bytes of the stream, reconnecting whenever it ends."""
        while True:
            try:
                if self._connection is None:
                    await self._start_connection()
                assert self._connection is not None
                # Read before asking whether the response is over: aiohttp
                # marks it closed once its last byte has arrived, while events
                # may still be waiting in its buffer.
                buffer = await self._connection.content.read(self.READ_SIZE)
            except (ClientConnectionError, ClientPayloadError) as error:
                # ClientPayloadError: the connection dropped mid-response.
                await self._prepare_reconnect(error)
                continue
            if buffer:
                self._retry_count = 0
                return buffer
            # An empty read: the server ended the response. Reconnect.
            await self._prepare_reconnect(None)

    async def _prepare_reconnect(self, cause: Exception | None) -> None:
        """Drop the connection, then wait to reconnect or give up."""
        if self._connection is not None:
            with suppress(ClientConnectionError):
                self._connection.close()
            self._connection = None
        self._retry_count += 1

        if self.retry_maximum is not None and self._retry_count > self.retry_maximum:
            msg = f"Reached {self.retry_maximum} retries, ending connection."
            await self._close_connection()
            raise DisconnectionError(msg) from cause

        # A retry of 0 means reconnect at once, the same as no delay at all.
        if self.retry_delay:
            await asyncio.sleep(self.retry_delay)

    @override
    async def __aiter__(self) -> AsyncIterator[MessageEvent]:
        machine = self._machine
        while self._connection and not self.closed:
            buffer = await self._read_stream()
            close_event = self.close_event
            size = len(buffer)
            position = 0
            while position < size:
                events = machine.feed(buffer, position, EVENT_BATCH)
                position = machine.position
                for event in events:
                    # Kept in step with what was yielded, not with what was
                    # parsed ahead: a consumer may checkpoint on it.
                    self.last_event_id = event.last_event_id
                    if close_event is not None and event.event == close_event:
                        await self._close_connection()
                        yield event
                        return
                    yield event

            # The id and retry fields apply even to blocks without data.
            self.last_event_id = machine.last_event_id
            if machine.reconnection_time is not None:
                self.retry_delay = machine.reconnection_time / 1000
                machine.reconnection_time = None
