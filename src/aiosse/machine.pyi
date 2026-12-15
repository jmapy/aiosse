# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

from collections.abc import Iterable, Iterator
from enum import Enum
from typing import ClassVar, NamedTuple, Self, SupportsIndex, overload, override

from multidict import MultiDict

# What a field of a MessageEvent holds.
type _Field = str | int | MultiDict[str] | list[str] | None

class EventState(Enum):
    NOT_STARTED = 0
    START_OF_LINE = 1
    CARRIGE_RETURNED = 2
    WRITING_COMMENT = 3
    WRITING_FIELD_NAME = 4
    WRITING_FIELD_VALUE = 5

class LastAction(Enum):
    NONE = 0
    WROTE_FIELD = 1
    WROTE_COMMENT = 2
    APPENED_DATA = 3

class RawEvent(NamedTuple):
    fields: MultiDict[str]
    comments: list[str]

ONE_MEGABYTE: int = 1000000

# An event read from a stream. It is a C type, not a tuple, but unpacks,
# indexes and compares like the named tuple it once was.
class MessageEvent:
    _fields: ClassVar[tuple[str, ...]]
    __match_args__ = (
        "last_event_id",
        "data",
        "event",
        "reconnection_time",
        "extra_fields",
        "comments",
    )
    __hash__: ClassVar[None]  # pyright: ignore[reportIncompatibleMethodOverride]

    def __init__(
        self,
        last_event_id: str | None,
        data: str,
        event: str,
        reconnection_time: int | None,
        extra_fields: MultiDict[str] | None = None,
        comments: list[str] | None = None,
    ) -> None: ...
    @property
    def last_event_id(self) -> str | None: ...
    @property
    def data(self) -> str: ...
    @property
    def event(self) -> str: ...
    @property
    def reconnection_time(self) -> int | None: ...
    # The fields other than `data`, `event`, `id` and `retry`, and the comment
    # lines that came with the event. Each is created empty when first read.
    @property
    def extra_fields(self) -> MultiDict[str]: ...
    @property
    def comments(self) -> list[str]: ...
    @override
    def __eq__(self, other: object) -> bool: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[_Field]: ...
    @overload
    def __getitem__(self, index: SupportsIndex) -> _Field: ...
    @overload
    def __getitem__(self, index: slice) -> tuple[_Field, ...]: ...
    def _asdict(self) -> dict[str, _Field]: ...
    def _replace(self, **changes: _Field) -> Self: ...
    @classmethod
    def _make(cls, iterable: Iterable[_Field]) -> Self: ...
    # Read a raw event the way the spec's dispatch step does. Returns the
    # event to dispatch (None when it has no data), the last event ID and the
    # reconnection time; the last two take effect even without an event.
    @classmethod
    def interpret(
        cls, raw: RawEvent, last_event_id: str | None
    ) -> tuple[Self | None, str | None, int | None]: ...
    @classmethod
    def from_raw(cls, raw: RawEvent, last_event_id: str | None) -> Self | None: ...

class SSEStateMachine:
    # feed(): the last event ID as of the last completed block, and the last
    # `retry` value read (in milliseconds).
    last_event_id: str | None
    reconnection_time: int | None

    # injest(): the fields and comments of the block being read, and the
    # completed blocks.
    field_buffer: MultiDict[str]
    comment_buffer: list[str]
    event_cache: list[RawEvent]

    max_payload_size: int
    total_payload_size: int

    def __init__(self, max_payload_size: int = ...) -> None: ...
    @property
    def state(self) -> EventState: ...
    @property
    def last_action(self) -> LastAction: ...
    # Where in its data the last feed() stopped: the end, unless it reached
    # its limit.
    @property
    def position(self) -> int: ...
    def feed(
        self, data: bytes, start: int = 0, limit: int = ...
    ) -> list[MessageEvent]: ...
    def reset(self) -> None: ...
    def complete_event(self) -> None: ...
    def injest(self, data: bytes) -> None: ...
