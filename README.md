# aiosse

An asyncio client for
[Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html),
built on aiohttp. `EventSource` opens a stream and yields its events, and when
the server ends the stream or the connection drops, it reconnects the way the
spec says a browser does: it sends `Last-Event-ID` to resume where it left off,
after waiting as long as the server's `retry` field asked.

- Follows the WHATWG spec: line endings, field parsing, event IDs, a byte order
  mark, UTF-8 split across reads, and failing the connection on a response
  that isn't an event stream.
- Fast: the parser, `SSEStateMachine`, is written in Cython, and can be used on
  its own.
- Works with your own aiohttp `ClientSession`, and its connector, cookies and
  middlewares.
- Typed.

## Installation

```sh
pip install aiosse
```

aiosse needs Python 3.12 or later. There are wheels for Linux (glibc and musl,
on x86_64 and aarch64), macOS (Intel and Apple silicon) and Windows (x64 and
ARM64); elsewhere pip builds it from source, which needs a C compiler.

## Quick start

```python
import asyncio

from aiosse import EventSource


async def main() -> None:
    async with EventSource("https://example.com/events", retry_maximum=5) as source:
        async for event in source:
            print(event.event, event.data)


asyncio.run(main())
```

The loop runs for as long as the stream does, across reconnections;
`retry_maximum=5` gives up, with a `DisconnectionError`, after five failed
reconnections in a row.

## API

<details>
<summary>The full API, all of it importable from <code>aiosse</code></summary>

### `EventSource`

```python
EventSource(
    url: str,
    max_event_size: int | None = None,
    retry_maximum: int | None = None,
    close_event: str | None = None,
    *,
    session: aiohttp.ClientSession | None = None,
    **http_kwargs,
)
```

A stream of events from `url`, read with GET requests. Enter it with
`async with`, which connects, then iterate over it with `async for` for its
events, as `MessageEvent` objects.

- `max_event_size`: the most bytes one event may hold; a larger one raises
  `ValueError` from the iteration. A megabyte (1,000,000 bytes) by default.
- `retry_maximum`: how many failed reconnections in a row to make before giving
  up with `DisconnectionError`. By default there is no limit.
- `close_event`: an event type that ends the stream: the event is yielded, then
  the connection closed.
- `session`: an aiohttp `ClientSession` to make the requests with, which stays
  open when the stream ends: it is yours to close. Without one, `EventSource`
  makes a session of its own and closes it.
- `http_kwargs`: passed on to aiohttp's request, such as `headers`, `params`
  or `timeout`. Requests carry `Accept: text/event-stream` and
  `Cache-Control: no-cache` unless your `headers` say otherwise.

**Connecting.** A response other than `200 OK` with the content type
`text/event-stream` fails the connection, as the spec says: no events are read
from it, nothing is retried, and `InvalidResponseError` is raised (or
`DisconnectionError` for `204 No Content`). If the server can't be reached when
entering, aiohttp's `ClientConnectionError` is raised.

**Reconnecting.** When the server ends the response, or the connection drops,
the iteration reconnects and goes on: it sends the `Last-Event-ID` of the last
event yielded, after waiting as long as the server's last `retry` field asked
(at once if it sent none). Each read that brings data resets the count of
failed reconnections.

**Timeouts.** A stream lasts as long as the server keeps it open, so only
connecting is time-limited (to 30 seconds), unless you pass a `timeout`. That
holds on a session of yours too, whose own timeout is meant for requests that
end.

Attributes:

- `url`, `retry_maximum`, `close_event`: as given.
- `last_event_id` (`str | None`): the ID of the last event yielded, sent as
  `Last-Event-ID` when reconnecting.
- `retry_delay` (`float | None`): the seconds to wait before reconnecting, from
  the server's last `retry` field; None until it sends one.
- `closed` (`bool`): whether the stream has ended.
- `READ_SIZE` (class attribute, `int`): the most bytes read from the
  connection at a time, 10,000.

### `MessageEvent`

An event read from a stream. Its fields are read-only attributes:

- `last_event_id` (`str | None`): the last event ID as of this event, from its
  own `id` field or an earlier event's.
- `data` (`str`): the event's `data` lines, joined by `\n`.
- `event` (`str`): the event type, `"message"` when the event had none.
- `reconnection_time` (`int | None`): the event's `retry` field, in
  milliseconds.
- `extra_fields` (`multidict.MultiDict[str]`): any other fields, in order.
- `comments` (`list[str]`): the comment lines (those starting with `:`) that
  came with the event, after the colon.

It behaves like the named tuple it once was: it unpacks, indexes, compares
equal to an event with the same fields, matches `case MessageEvent(...)`
patterns, pickles, and has `_fields`, `_asdict()`, `_replace()` and `_make()`.
It isn't hashable.

### `SSEStateMachine`

```python
SSEStateMachine(max_payload_size: int = 1_000_000)
```

The parser `EventSource` uses, for streams you read yourself. Feed it the
bytes of one stream as they arrive, cut anywhere:

```python
machine = SSEStateMachine()
for chunk in chunks:
    for event in machine.feed(chunk):
        print(event.data)
```

- `feed(data: bytes, start: int = 0, limit: int = ...) -> list[MessageEvent]`:
  parse `data[start:]` and return the events it completes, in order. With
  `limit`, stop after that many events; `position` then says where to resume,
  by passing it back as `start`.
- `position` (`int`): where in its data the last `feed()` stopped.
- `last_event_id` (`str | None`): the last event ID as of the last block read,
  whether or not it had data to make an event of. Set it before feeding a
  stream to resume from an ID.
- `reconnection_time` (`int | None`): the last `retry` value read, in
  milliseconds.
- `max_payload_size` (`int`): the most bytes one event may hold; feeding a
  larger one raises `ValueError`.
- `reset()`: forget the unfinished line and event, as a new connection to the
  stream requires. `last_event_id` and `reconnection_time` are kept.

A second front end, `injest(data: bytes)`, collects the fields of each event
uninterpreted, as `RawEvent(fields, comments)` named tuples (from
`aiosse.machine`) appended to `event_cache`.
`MessageEvent.interpret(raw, last_event_id)` reads one the way the spec's
dispatch step does, and returns the event (None when it has no data), the
last event ID and the reconnection time. Use one front end or the other on a
given stream.

### Exceptions

- `DisconnectionError` (a `RuntimeError`): the stream has ended and won't
  reconnect. Raised after `retry_maximum` failed reconnections in a row, with
  the last failure as its `__cause__`, or when the server answers
  `204 No Content`.
- `InvalidResponseError` (a `DisconnectionError`): the server answered with
  something other than a `200 OK` event stream. Its `status` and
  `content_type` say what it was.

</details>

## License

aiosse is released under the
[MIT License](https://github.com/jmapy/aiosse/blob/main/LICENSE). Copyright
(c) 2026 Nathan Zilora.

## Contributing

Bug reports and pull requests are welcome: open an
[issue](https://github.com/jmapy/aiosse/issues) or a
[pull request](https://github.com/jmapy/aiosse/pulls) on GitHub. A pull
request needs CI to pass, which includes every test at 100% line and branch
coverage, so a change comes with tests for what it adds.

### Setting up

The easiest way is the Nix flake: with direnv, run `direnv allow` once, or
otherwise `nix develop`. The shell provides Python (the version in
`.python-version`), uv and a C compiler; the first time, it runs `uv sync`,
which installs the dependencies from `uv.lock` and compiles the parser. It also
installs a pre-commit hook that formats your changes and runs ruff,
basedpyright and the tests.

Without Nix, uv and a C compiler (on Windows, the Visual Studio Build Tools) are
enough: `uv sync` does the rest.

```sh
uv run pytest           # the tests, in parallel; -n0 runs them in one process, for a debugger
uv run pytest --cov     # with the coverage report
uv run ruff check .     # lint, and `uv run ruff format .` to format
uv run basedpyright     # type-check
nix flake check         # all of it, sandboxed, failing below 100% coverage
```

The tests need no network: `tests/fakes.py` has a fake aiohttp session, which
answers each request and read from a script, and a small HTTP server on
loopback that ends a response, drops the connection or holds it open. The
parser is tested on streams with a known reading under the spec, each fed
whole, cut at every byte and in chunks. Coverage is measured for the Python
modules; the Cython parser, `src/aiosse/machine.pyx`, is tested but not
measured. `uv run` compiles it again whenever it changes, so the tests never run
against a stale build. Nix only sees files tracked by git, so `git add` new
files before running `nix` commands.

### CI and releases

GitHub Actions runs `.github/workflows/ci.yml` for every pull request and every
push. It runs Build (`build.yml`), which makes the sdist and, with
cibuildwheel, the wheels for each supported Python and platform, then Test
(`test.yml`), which runs ruff, basedpyright and every test at 100% coverage,
and installs each wheel on its own, on the platform it is for, to run the
suite against it. `[tool.cibuildwheel]` in `pyproject.toml` sets which wheels
are built, and `uvx cibuildwheel --platform linux` builds the Linux ones
locally, in Docker.

To release, bump `version` in `pyproject.toml`, merge it to `main`, and push a
tag of the same version, such as `0.1.4`, on that commit. CI then builds and
tests it again, checks that the tag is the version and is on `main`, and
publishes the sdist and the wheels to PyPI through trusted publishing.
