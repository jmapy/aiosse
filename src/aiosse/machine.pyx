# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

# cython: boundscheck=False, wraparound=False, language_level=3
"""
The Server-Sent Events parser.

One scanner splits the stream into lines; two front ends read them:

* ``feed()`` builds finished ``MessageEvent`` objects. This is what
  ``EventSource`` uses, and the fast path.
* ``injest()`` collects the fields of each block, uninterpreted, as a
  ``RawEvent`` in ``event_cache``.

Use one or the other on a given stream: they keep separate event state.

What makes ``feed()`` fast: line ends are found with ``memchr``; a line that
lies within one chunk is decoded straight from that chunk, without a copy
(only a line cut by the end of a chunk is buffered); and an event is built in
C, with no intermediate field mapping. ``MessageEvent`` is a C type for the
same reason: the parser fills one in directly, and an event without extra
fields or comments, which is nearly every event, carries no container for them.
"""

cimport cython
from cpython.bytes cimport PyBytes_AS_STRING, PyBytes_GET_SIZE
from cpython.mem cimport PyMem_Free, PyMem_Realloc
from cpython.pyport cimport PY_SSIZE_T_MAX
from cpython.unicode cimport PyUnicode_AsUTF8AndSize, PyUnicode_DecodeUTF8
from libc.string cimport memchr, memcmp, memcpy

from enum import Enum
from typing import NamedTuple

from multidict import MultiDict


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

ONE_MEGABYTE = 1000000

cdef enum _LastAction:
    _NONE = 0
    _WROTE_FIELD = 1
    _WROTE_COMMENT = 2

cdef enum:
    _LF = 0x0A
    _CR = 0x0D
    _SPACE = 0x20
    _COLON = 0x3A
    # A raw line is at most this much longer than what counts against the
    # event size limit: a byte order mark, the colon and the space after it.
    _LINE_OVERHEAD = 5
    # An emptied buffer keeps its memory for the next line: growing it anew
    # for every large line cost a fifth of the throughput of 64 KiB events.
    # It is freed if it grew beyond _KEEP_CAPACITY, or if it is larger than
    # _SPARE_CAPACITY and was at most a quarter used _SPARE_USES times in a
    # row, so that one large event does not hold memory for a stream's life.
    _KEEP_CAPACITY = 262144
    _SPARE_CAPACITY = 4096
    _SPARE_USES = 8

cdef str _MESSAGE = "message"
cdef tuple _FIELDS = (
    "last_event_id",
    "data",
    "event",
    "reconnection_time",
    "extra_fields",
    "comments",
)


@cython.freelist(64)
cdef class MessageEvent:
    """
    An event read from a stream.

    Its fields are read-only attributes: ``last_event_id``, ``data``,
    ``event``, ``reconnection_time``, ``extra_fields`` and ``comments``.

    It was a named tuple once, and still unpacks, indexes and compares like
    one, and has ``_fields``, ``_asdict()``, ``_replace()`` and ``_make()``.
    It is not a ``tuple``, though.
    """

    cdef readonly object last_event_id
    cdef readonly object data
    cdef readonly object event
    cdef readonly object reconnection_time
    # None until asked for, when there are none: most events have neither,
    # and the two empty containers cost more to make than the event itself.
    cdef object _extra_fields
    cdef object _comments

    _fields = _FIELDS
    __match_args__ = _FIELDS

    def __init__(
        self,
        last_event_id,
        data,
        event,
        reconnection_time,
        extra_fields=None,
        comments=None,
    ):
        self.last_event_id = last_event_id
        self.data = data
        self.event = event
        self.reconnection_time = reconnection_time
        self._extra_fields = extra_fields
        self._comments = comments

    @property
    def extra_fields(self):
        """The fields other than ``data``, ``event``, ``id`` and ``retry``."""
        if self._extra_fields is None:
            self._extra_fields = MultiDict()
        return self._extra_fields

    @property
    def comments(self):
        """The comment lines that came with the event."""
        if self._comments is None:
            self._comments = []
        return self._comments

    def __repr__(self):
        return (
            f"{type(self).__name__}("
            f"last_event_id={self.last_event_id!r}, "
            f"data={self.data!r}, "
            f"event={self.event!r}, "
            f"reconnection_time={self.reconnection_time!r}, "
            f"extra_fields={self.extra_fields!r}, "
            f"comments={self.comments!r})"
        )

    def __eq__(self, other):
        if isinstance(other, MessageEvent):
            return _astuple(self) == _astuple(<MessageEvent>other)
        if isinstance(other, tuple):
            return _astuple(self) == other
        return NotImplemented

    # As the named tuple was, because of its two containers.
    __hash__ = None

    def __len__(self):
        return 6

    def __iter__(self):
        return iter(_astuple(self))

    def __getitem__(self, index):
        return (<object>_astuple(self))[index]

    def __reduce__(self):
        return type(self), (
            self.last_event_id,
            self.data,
            self.event,
            self.reconnection_time,
            self._extra_fields,
            self._comments,
        )

    def _asdict(self):
        return dict(zip(_FIELDS, _astuple(self)))

    def _replace(self, **changes):
        values = self._asdict()
        unexpected = [name for name in changes if name not in values]
        if unexpected:
            raise ValueError(f"Got unexpected field names: {unexpected!r}")
        values.update(changes)
        return type(self)(**values)

    @classmethod
    def _make(cls, iterable):
        return cls(*iterable)

    @classmethod
    def interpret(cls, raw, last_event_id):
        """
        Read a raw event the way the spec's dispatch step does.

        Return the event to dispatch (None when it has no data), the last event
        ID and the reconnection time. The ID and the reconnection time take
        effect even when no event is dispatched.
        """
        event_type = None
        data = []
        reconnection_time = None
        extra_fields = None

        for key, value in raw.fields.items():
            if key == "data":
                data.append(value)
            elif key == "event":
                event_type = value
            elif key == "id":
                if "\x00" not in value:
                    last_event_id = value
            elif key == "retry":
                if value.isascii() and value.isdigit():
                    reconnection_time = int(value)
            else:
                if extra_fields is None:
                    extra_fields = MultiDict()
                extra_fields.add(key, value)

        if not data:
            return None, last_event_id, reconnection_time

        event = cls(
            last_event_id,
            "\n".join(data),
            event_type or _MESSAGE,
            reconnection_time,
            extra_fields,
            raw.comments,
        )
        return event, last_event_id, reconnection_time

    @classmethod
    def from_raw(cls, raw, last_event_id):
        return cls.interpret(raw, last_event_id)[0]


# A function, not a method: a C method would add a method table pointer to
# every event.
cdef tuple _astuple(MessageEvent event):
    return (
        event.last_event_id,
        event.data,
        event.event,
        event.reconnection_time,
        event.extra_fields,
        event.comments,
    )


cdef struct _Buffer:
    char* data
    Py_ssize_t size
    Py_ssize_t capacity
    # How many times in a row it was emptied at most a quarter used.
    int spare


cdef int _reserve(_Buffer* buffer, Py_ssize_t size) except -1:
    """Make room for ``size`` more bytes."""
    cdef Py_ssize_t needed = buffer.size + size
    cdef Py_ssize_t capacity
    cdef char* grown
    if needed > buffer.capacity:
        # An eighth of headroom, as bytearray takes: measured as fast as
        # doubling here, with a third less memory held for a large line.
        capacity = needed + (needed >> 3) + 16
        if capacity < 256:
            capacity = 256
        grown = <char*>PyMem_Realloc(buffer.data, capacity)
        if grown == NULL:
            raise MemoryError
        buffer.data = grown
        buffer.capacity = capacity
    return 0


cdef inline int _append(_Buffer* buffer, const char* data, Py_ssize_t size) except -1:
    if size:
        _reserve(buffer, size)
        memcpy(buffer.data + buffer.size, data, size)
        buffer.size += size
    return 0


cdef inline void _release(_Buffer* buffer) noexcept:
    PyMem_Free(buffer.data)
    buffer.data = NULL
    buffer.size = 0
    buffer.capacity = 0
    buffer.spare = 0


cdef inline void _clear(_Buffer* buffer) noexcept:
    """Empty the buffer, keeping its memory unless that looks wasteful."""
    if buffer.capacity > _SPARE_CAPACITY:
        if buffer.size > buffer.capacity // 4:
            buffer.spare = 0
        else:
            buffer.spare += 1
        if buffer.capacity > _KEEP_CAPACITY or buffer.spare >= _SPARE_USES:
            _release(buffer)
    buffer.size = 0


cdef inline const char* _find(const char* start, const char* end, int byte) noexcept:
    """Return where ``byte`` first is in [start, end), or ``end``."""
    cdef const char* found = <const char*>memchr(start, byte, end - start)
    return end if found == NULL else found


cdef object _reconnection_time(const char* value, Py_ssize_t size):
    """Return a ``retry`` value as an int, or None unless it is ASCII digits."""
    cdef Py_ssize_t i
    cdef long long number = 0
    if size == 0:
        return None
    for i in range(size):
        if value[i] < 0x30 or value[i] > 0x39:
            return None
    if size > 18:  # may not fit a long long
        return int(PyUnicode_DecodeUTF8(value, size, NULL))
    for i in range(size):
        number = number * 10 + (value[i] - 0x30)
    return number


cdef class SSEStateMachine:
    cdef:
        # --- The scanner, shared by feed() and injest() ---
        # A line cut off by the end of a chunk, until the rest of it arrives.
        _Buffer _line
        # False until the first line, which may start with a byte order mark.
        bint _started
        # The last chunk ended in CR: an LF opening the next one belongs to it.
        bint _skip_lf

        # --- feed(): the event being read ---
        bint _has_data
        # The data: a str while it is one line, else the lines joined by LF.
        object _data
        _Buffer _data_lines
        object _event_type
        object _event_id
        object _event_retry
        object _extra
        list _comments
        # The last event type seen, reused while events repeat it.
        object _type_cache

        public object last_event_id
        public object reconnection_time
        readonly Py_ssize_t position
        # While a feed() stopped at its limit: the data it was reading and
        # where its next LF and CR are, so that resuming does not search the
        # rest of the data again on every call.
        object _chunk
        Py_ssize_t _next_lf
        Py_ssize_t _next_cr

        # --- injest(): the block being read ---
        _LastAction _last_action
        public object field_buffer
        public list comment_buffer
        public list event_cache

        # Bytes buffered for the event being read, and the most allowed.
        public Py_ssize_t max_payload_size
        public Py_ssize_t total_payload_size

    def __init__(self, max_payload_size: int = ONE_MEGABYTE) -> None:
        self._started = False
        self._skip_lf = False

        self._has_data = False
        self.last_event_id = None
        self.reconnection_time = None
        self.position = 0

        self._last_action = _NONE
        self.field_buffer = MultiDict()
        self.comment_buffer = []
        self.event_cache = []

        self.max_payload_size = max_payload_size
        self.total_payload_size = 0

    def __dealloc__(self):
        PyMem_Free(self._line.data)
        PyMem_Free(self._data_lines.data)

    @property
    def state(self):
        if not self._started and self._line.size == 0:
            return EventState.NOT_STARTED
        if self._line.size == 0:
            if self._skip_lf:
                return EventState.CARRIGE_RETURNED
            return EventState.START_OF_LINE
        if self._line.data[0] == _COLON:
            return EventState.WRITING_COMMENT
        if memchr(self._line.data, _COLON, self._line.size) != NULL:
            return EventState.WRITING_FIELD_VALUE
        return EventState.WRITING_FIELD_NAME

    @property
    def last_action(self):
        if self._line.size:
            return LastAction.APPENED_DATA
        return LastAction(self._last_action)

    def reset(self) -> None:
        """
        Forget the unfinished line and event, as a new connection requires.

        What outlives a connection is kept: ``last_event_id``,
        ``reconnection_time`` and the events already in ``event_cache``.
        """
        _release(&self._line)
        self._started = False
        self._skip_lf = False
        self._chunk = None
        self._reset_event()
        _release(&self._data_lines)
        self._event_id = None
        self._last_action = _NONE
        self.field_buffer = MultiDict()
        self.comment_buffer = []

    def feed(
        self,
        bytes data not None,
        Py_ssize_t start=0,
        Py_ssize_t limit=PY_SSIZE_T_MAX,
    ) -> list:
        """
        Parse ``data[start:]``, the next bytes of the stream, into events.

        Return the events completed, in order. With ``limit``, stop after that
        many events: ``position`` then says where in ``data`` to resume, by
        passing it as ``start``. Without, all of ``data`` is always consumed.

        As the spec has it, a ``retry`` field sets ``reconnection_time`` at
        once, and an ``id`` field sets ``last_event_id`` when its block ends,
        whether or not the block had data to make an event of.
        """
        cdef Py_ssize_t size = PyBytes_GET_SIZE(data)
        cdef list events = []
        cdef bint resuming = data is self._chunk and start == self.position
        if start < 0 or start > size:
            msg = f"start must be within the {size} bytes of data, not {start}."
            raise ValueError(msg)
        if limit < 1:
            msg = f"limit must be at least 1, not {limit}."
            raise ValueError(msg)
        if start < size:
            start = self._scan(
                PyBytes_AS_STRING(data), start, size, events, limit, resuming
            )
        self.position = start
        self._chunk = data if start < size else None
        return events

    def injest(self, bytes data not None) -> None:
        cdef Py_ssize_t size = PyBytes_GET_SIZE(data)
        if size:
            self._scan(PyBytes_AS_STRING(data), 0, size, None, PY_SSIZE_T_MAX, False)

    cpdef void complete_event(self):
        self.event_cache.append(
            RawEvent(
                self.field_buffer,
                self.comment_buffer
            )
        )
        self.field_buffer = MultiDict()
        self.comment_buffer = []
        self.total_payload_size = 0

    # --- The scanner ---

    cdef Py_ssize_t _scan(
        self,
        const char* base,
        Py_ssize_t start,
        Py_ssize_t size,
        list events,
        Py_ssize_t limit,
        bint resuming,
    ) except -1:
        """
        Read the lines of ``base[start:size]``; return where reading stopped.

        ``events`` receives the events for feed(); it is None for injest().
        Reading stops at ``size`` unless ``limit`` events were reached first.
        ``resuming`` says this continues the scan that last stopped at a limit.
        """
        cdef const char* p = base + start
        cdef const char* end = base + size
        cdef const char* lf
        cdef const char* cr
        cdef const char* eol
        cdef bint dispatched

        if self._skip_lf:
            self._skip_lf = False
            if p[0] == _LF:
                p += 1

        # Where the next LF and CR are. Each is searched for again only once
        # the scan has passed it, so a stream with a single kind of line end
        # is never searched twice for the other.
        if resuming:
            lf = base + self._next_lf
            cr = base + self._next_cr
        else:
            lf = _find(p, end, _LF)
            cr = _find(p, end, _CR)
        while p < end:
            if lf < p:
                lf = _find(p, end, _LF)
            if cr < p:
                cr = _find(p, end, _CR)
            eol = lf if lf < cr else cr
            if eol == end:
                self._hold(p, end - p)
                break

            if self._line.size:
                self._hold(p, eol - p)
                dispatched = self._read_line(self._line.data, self._line.size, events)
                _clear(&self._line)
            else:
                dispatched = self._read_line(p, eol - p, events)

            p = eol + 1
            if eol[0] == _CR:
                if p == end:
                    self._skip_lf = True
                elif p[0] == _LF:
                    p += 1
            if dispatched and len(events) >= limit:
                self._next_lf = lf - base
                self._next_cr = cr - base
                return p - base
        return size

    cdef int _hold(self, const char* data, Py_ssize_t size) except -1:
        """Keep the start of a line whose end has not arrived yet."""
        # Checked here too, so an endless line cannot grow without bound.
        if (
            self._line.size + size - _LINE_OVERHEAD
            > self.max_payload_size - self.total_payload_size
        ):
            self._too_large()
        return _append(&self._line, data, size)

    cdef inline int _grow(self, Py_ssize_t size) except -1:
        """Count ``size`` more bytes of the current event against the limit."""
        self.total_payload_size += size
        if self.total_payload_size > self.max_payload_size:
            self._too_large()
        return 0

    cdef int _too_large(self) except -1:
        msg = f"Event exceeded the limit of {self.max_payload_size} bytes."
        raise ValueError(msg)

    cdef int _read_line(self, const char* line, Py_ssize_t size, list events) except -1:
        """Read one line, without its line end; return whether it made an event."""
        cdef const char* colon
        cdef const char* value
        cdef Py_ssize_t name_size
        cdef Py_ssize_t value_size

        if not self._started:
            self._started = True
            # The stream is UTF-8: skip one leading byte order mark.
            if size >= 3 and memcmp(line, b"\xef\xbb\xbf", 3) == 0:
                line += 3
                size -= 3

        if size == 0:
            if events is not None:
                return self._dispatch(events)
            if self._last_action != _NONE:
                self.complete_event()
                self._last_action = _NONE
            return 0

        if line[0] == _COLON:
            self._grow(size - 1)
            if events is None:
                self.comment_buffer.append(PyUnicode_DecodeUTF8(line + 1, size - 1, NULL))
                self._last_action = _WROTE_COMMENT
            else:
                if self._comments is None:
                    self._comments = []
                self._comments.append(PyUnicode_DecodeUTF8(line + 1, size - 1, NULL))
            return 0

        colon = <const char*>memchr(line, _COLON, size)
        if colon == NULL:
            # A line without a colon is a field with an empty value.
            name_size = size
            value = line + size
            value_size = 0
        else:
            name_size = colon - line
            value = colon + 1
            value_size = size - name_size - 1
            # One space after the colon is not part of the value.
            if value_size and value[0] == _SPACE:
                value += 1
                value_size -= 1
        self._grow(name_size + value_size)

        if events is None:
            # add(), not [] =: a field may repeat, e.g. one `data` per line.
            self.field_buffer.add(
                PyUnicode_DecodeUTF8(line, name_size, NULL),
                PyUnicode_DecodeUTF8(value, value_size, NULL),
            )
            self._last_action = _WROTE_FIELD
        else:
            self._read_field(line, name_size, value, value_size)
        return 0

    # --- feed(): from fields to events, as the spec's processing model ---

    cdef int _read_field(
        self,
        const char* name,
        Py_ssize_t name_size,
        const char* value,
        Py_ssize_t value_size,
    ) except -1:
        cdef const char* first
        cdef Py_ssize_t first_size

        if name_size == 4 and memcmp(name, b"data", 4) == 0:
            if not self._has_data:
                self._has_data = True
                self._data = PyUnicode_DecodeUTF8(value, value_size, NULL)
                return 0
            if self._data is not None:
                # A second line: from here on the lines are joined as bytes
                # and decoded once, when the event is complete.
                first = PyUnicode_AsUTF8AndSize(self._data, &first_size)
                _append(&self._data_lines, first, first_size)
                self._data = None
            _reserve(&self._data_lines, value_size + 1)
            self._data_lines.data[self._data_lines.size] = _LF
            memcpy(self._data_lines.data + self._data_lines.size + 1, value, value_size)
            self._data_lines.size += value_size + 1
        elif name_size == 2 and name[0] == 0x69 and name[1] == 0x64:  # id
            # An id with a NULL character is ignored.
            if memchr(value, 0, value_size) == NULL:
                self._event_id = PyUnicode_DecodeUTF8(value, value_size, NULL)
        elif name_size == 5 and memcmp(name, b"event", 5) == 0:
            self._event_type = self._type(value, value_size)
        elif name_size == 5 and memcmp(name, b"retry", 5) == 0:
            retry = _reconnection_time(value, value_size)
            if retry is not None:
                self._event_retry = retry
                self.reconnection_time = retry
        else:
            if self._extra is None:
                self._extra = MultiDict()
            self._extra.add(
                PyUnicode_DecodeUTF8(name, name_size, NULL),
                PyUnicode_DecodeUTF8(value, value_size, NULL),
            )
        return 0

    cdef object _type(self, const char* value, Py_ssize_t size):
        """Return an event type as a str, the same object while it repeats."""
        cdef const char* cached
        cdef Py_ssize_t cached_size
        if self._type_cache is not None:
            cached = PyUnicode_AsUTF8AndSize(self._type_cache, &cached_size)
            if cached_size == size and memcmp(cached, value, size) == 0:
                return self._type_cache
        self._type_cache = PyUnicode_DecodeUTF8(value, size, NULL)
        return self._type_cache

    cdef int _dispatch(self, list events) except -1:
        """End the block at a blank line; return whether it made an event."""
        cdef bint dispatched = self._has_data
        cdef MessageEvent event
        if self._event_id is not None:
            self.last_event_id = self._event_id
            self._event_id = None

        if dispatched:
            if self._data is None:
                self._data = PyUnicode_DecodeUTF8(
                    self._data_lines.data, self._data_lines.size, NULL
                )
                _clear(&self._data_lines)
            # Filled in directly: __init__ is for callers in Python.
            event = <MessageEvent>MessageEvent.__new__(MessageEvent)
            event.last_event_id = self.last_event_id
            event.data = self._data
            event.event = self._event_type or _MESSAGE
            event.reconnection_time = self._event_retry
            event._extra_fields = self._extra
            event._comments = self._comments
            events.append(event)
        self._reset_event()
        return dispatched

    cdef inline void _reset_event(self) noexcept:
        self._has_data = False
        self._data = None
        self._event_type = None
        self._event_retry = None
        self._extra = None
        self._comments = None
        self.total_payload_size = 0
