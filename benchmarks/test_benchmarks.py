"""Benchmarks, measured by CodSpeed on every commit.

Each one is parametrised by event loop, so a run records what changed since the
last commit. `pytest-codspeed` does not run coroutines, so every benchmark is
driven through `run_until_complete` on a loop the fixture owns; loop construction
stays outside the measurement.

Do not compare the loops by the `Time (best)` column. `pytest-codspeed` 5.0.3
divides by `iter_per_round` twice - once building the stats and again rendering
the table - and picks that divisor per row from the row's own warmup, so a ratio
between two rows is scaled by a number that has nothing to do with either. It
reported this loop as 0.86x uvloop on `echo_roundtrips` when interleaved
measurement puts it at 1.09x. `compare.py` is the harness for that question.

The HTTP benchmarks are not here. They need a server process and an external load
generator, which is not something a benchmark harness can measure in-process -
see `uvicorn_bench.py`, `aiohttp_bench.py` and `write_batching.py`.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import gc
import math
import os
import socket
import threading
import time
from collections.abc import Callable, Coroutine, Iterator, Sequence
from contextlib import ExitStack
from typing import Never

import pytest
from pytest_codspeed import BenchmarkFixture

import zuvloop
from benchmarks.ready_io import (
    ReadinessSample,
    idle_connections,
    paused_connections,
    ready_chain,
    socket_readiness,
)

Factory = Callable[[], asyncio.AbstractEventLoop]

LOOPS: dict[str, Factory | None] = {"asyncio": None, "zuvloop": zuvloop.new_event_loop}
try:
    import uvloop
except ImportError:  # pragma: no cover - uvloop is an optional bench dependency
    pass
else:
    LOOPS["uvloop"] = uvloop.new_event_loop


@pytest.fixture(params=list(LOOPS), ids=list(LOOPS))
def loop(request: pytest.FixtureRequest) -> Iterator[asyncio.AbstractEventLoop]:
    factory = LOOPS[request.param]
    loop = factory() if factory is not None else asyncio.new_event_loop()
    yield loop
    loop.close()


def drive(loop: asyncio.AbstractEventLoop, work: Callable[[], Coroutine[None, None, None]]) -> Callable[[], None]:
    return lambda: loop.run_until_complete(work())


# ---------------------------------------------------------------------------
# scheduling


@pytest.mark.benchmark
def test_call_soon(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    iterations = 10_000

    async def work() -> None:
        done = loop.create_future()
        seen = 0

        def step() -> None:
            nonlocal seen
            seen += 1
            if seen == iterations:
                done.set_result(None)

        for _ in range(iterations):
            loop.call_soon(step)
        await done

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_call_soon_small_bursts(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """A hundred callbacks a turn, so every handle is freed before the garbage collector runs."""
    turns = 100

    async def work() -> None:
        for _ in range(turns):
            for _ in range(100):
                loop.call_soon(_noop)
            await asyncio.sleep(0)

    benchmark(drive(loop, work))


@pytest.mark.benchmark
@pytest.mark.parametrize("iterations", [100_000, 1_000_000], ids=["100k", "1m"])
def test_call_soon_large_queue(
    benchmark: BenchmarkFixture,
    loop: asyncio.AbstractEventLoop,
    iterations: int,
) -> None:
    """Schedule the full queue before draining it, exposing handle allocation cost."""

    async def work() -> None:
        done = loop.create_future()
        seen = 0

        def step() -> None:
            nonlocal seen
            seen += 1
            if seen == iterations:
                done.set_result(None)

        for _ in range(iterations):
            loop.call_soon(step)
        await done

    benchmark(drive(loop, work))


@pytest.mark.benchmark
@pytest.mark.parametrize("empty_context", [True, False], ids=["empty-context", "context-with-a-variable"])
def test_call_soon_large_queue_with_gc(
    benchmark: BenchmarkFixture,
    loop: asyncio.AbstractEventLoop,
    empty_context: bool,
) -> None:
    """The large queue with the garbage collector running, which `pytest-codspeed` turns off while it measures.

    The collector walks every tracked object a pending callback leaves behind, so this is the only
    benchmark here that sees that cost. A callback scheduled from a context that holds a variable
    copies it, which leaves the collector one more object to walk than an empty context does.
    """
    iterations = 100_000
    context = contextvars.Context()
    if not empty_context:
        context.run(contextvars.ContextVar[int]("held").set, 1)

    async def work() -> None:
        done = loop.create_future()
        seen = 0

        def step() -> None:
            nonlocal seen
            seen += 1
            if seen == iterations:
                done.set_result(None)

        for _ in range(iterations):
            loop.call_soon(step)
        await done

    def run() -> None:
        was_enabled = gc.isenabled()
        gc.enable()
        try:
            context.run(loop.run_until_complete, work())
        finally:
            if not was_enabled:
                gc.disable()

    benchmark(run)


@pytest.mark.benchmark
def test_call_soon_threadsafe(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Cross-thread scheduling, where the 3.14 handle contract sets the price."""
    iterations = 10_000

    async def work() -> None:
        done = loop.create_future()

        def worker() -> None:
            for _ in range(iterations):
                loop.call_soon_threadsafe(_noop)
            loop.call_soon_threadsafe(done.set_result, None)

        thread = threading.Thread(target=worker)
        thread.start()
        await done
        thread.join()

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_threadsafe_flood_timer_fairness(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Bounded producer flood around a 10 ms timer, with cleanup between samples."""
    delay = 0.01
    producers = 4
    limit_per_producer = 250_000
    accepted_samples: list[int] = []

    class Flood:
        def __init__(self) -> None:
            self.stop = threading.Event()
            self.gate = threading.Event()
            self.accepted = [0] * producers
            self.started = 0.0
            self.fired = 0.0
            self.threads = [
                threading.Thread(target=self.produce, args=(index,), daemon=True) for index in range(producers)
            ]

        def produce(self, index: int) -> None:
            self.gate.wait()
            count = 0
            while count < limit_per_producer and not self.stop.is_set():
                loop.call_soon_threadsafe(_noop)
                count += 1
            self.accepted[index] = count

        def timer_fired(self) -> None:
            self.stop.set()
            self.fired = loop.time()
            loop.stop()

    def setup() -> tuple[tuple[Flood], dict[str, int]]:
        flood = Flood()
        for thread in flood.threads:
            thread.start()
        return (flood,), {}

    def measure(flood: Flood) -> float:
        flood.started = loop.time()
        loop.call_later(delay, flood.timer_fired)
        flood.gate.set()
        loop.run_forever()
        return flood.fired - flood.started

    def teardown(flood: Flood) -> None:
        try:
            flood.stop.set()
            flood.gate.set()
        finally:
            for thread in flood.threads:
                thread.join()

        # Every producer has stopped, so this FIFO marker runs after every
        # callback it accepted and leaves the next benchmark sample clean.
        drained: asyncio.Future[None] = loop.create_future()
        loop.call_soon(drained.set_result, None)
        loop.run_until_complete(drained)
        accepted_samples.append(sum(flood.accepted))

    latency = benchmark.pedantic(measure, setup=setup, teardown=teardown, rounds=10)
    assert latency >= delay or math.isclose(latency, delay, abs_tol=1e-9)
    assert accepted_samples
    assert all(0 < accepted <= producers * limit_per_producer for accepted in accepted_samples)


@pytest.mark.benchmark
def test_call_soon_args(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Arguments are where the handle layout shows: asyncio packs a tuple per call."""
    iterations = 10_000

    async def work() -> None:
        done = loop.create_future()
        seen = 0

        def step(_a: int, _b: int, _c: int) -> None:
            nonlocal seen
            seen += 1
            if seen == iterations:
                done.set_result(None)

        for _ in range(iterations):
            loop.call_soon(step, 1, 2, 3)
        await done

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_ready_batch(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Drain a prebuilt ready queue without timing scheduling or deallocation."""
    iterations = 100_000
    # zuvloop defers the copy of an empty context to the drain, so schedule from one that holds a variable.
    context = contextvars.Context()
    context.run(contextvars.ContextVar[int]("held").set, 1)

    def setup() -> tuple[tuple[asyncio.Future[None], list[asyncio.Handle]], dict[str, int]]:
        done = loop.create_future()
        handles = context.run(lambda: [loop.call_soon(_noop) for _ in range(iterations)])
        handles.append(loop.call_soon(done.set_result, None))
        return (done, handles), {}

    def measure(done: asyncio.Future[None], _handles: list[asyncio.Handle]) -> None:
        loop.run_until_complete(done)

    def teardown(_done: asyncio.Future[None], handles: list[asyncio.Handle]) -> None:
        handles.clear()

    benchmark.pedantic(measure, setup=setup, teardown=teardown, rounds=7)


@pytest.mark.benchmark
def test_timer_schedule_cancel(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Schedule then cancel, never firing: timer bookkeeping on its own."""
    iterations = 10_000

    async def work() -> None:
        for _ in range(iterations):
            loop.call_later(30, _noop).cancel()

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_timer_rounds(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Run one zero-delay timer per loop turn until the chain completes."""
    iterations = 10_000

    async def work() -> None:
        done = loop.create_future()
        remaining = iterations

        def step() -> None:
            nonlocal remaining
            remaining -= 1
            if remaining == 0:
                done.set_result(None)
            else:
                loop.call_later(0, step)

        loop.call_later(0, step)
        await done

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_timer_due_batch(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Drain a prebuilt batch of due timers without timing allocation or deallocation."""
    iterations = 100_000

    def setup() -> tuple[tuple[asyncio.Future[None], list[asyncio.TimerHandle]], dict[str, int]]:
        done = loop.create_future()
        deadline = loop.time() + 0.5
        handles = [loop.call_at(deadline, _noop) for _ in range(iterations)]
        sentinel_deadline = deadline + 0.01
        handles.append(loop.call_at(sentinel_deadline, done.set_result, None))
        if not all(math.isfinite(handle.when()) for handle in handles):
            raise RuntimeError("timer returned a non-finite deadline")
        time.sleep(max(0.0, sentinel_deadline - loop.time()) + 0.001)
        return (done, handles), {}

    def measure(done: asyncio.Future[None], _handles: list[asyncio.TimerHandle]) -> None:
        loop.run_until_complete(done)

    def teardown(_done: asyncio.Future[None], handles: list[asyncio.TimerHandle]) -> None:
        handles.clear()

    benchmark.pedantic(measure, setup=setup, teardown=teardown, rounds=7)


@pytest.mark.benchmark
def test_loop_iterations(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """One callback per turn, so the poll is included in every iteration."""

    async def work() -> None:
        for _ in range(1_000):
            await asyncio.sleep(0)

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_create_future(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    async def work() -> None:
        for _ in range(10_000):
            loop.create_future()

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_future_wakeup(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    async def work() -> None:
        for _ in range(10_000):
            future: asyncio.Future[None] = loop.create_future()
            loop.call_soon(future.set_result, None)
            await future

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_tasks(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Create, schedule and finish a batch of tasks that each yield once."""

    async def tiny_task() -> None:
        await asyncio.sleep(0)

    async def work() -> None:
        await asyncio.gather(*(tiny_task() for _ in range(5_000)))

    benchmark(drive(loop, work))


@pytest.mark.benchmark
@pytest.mark.parametrize("factory", LOOPS.values(), ids=LOOPS)
def test_parallel_event_loops(
    benchmark: BenchmarkFixture,
    factory: Factory | None,
) -> None:
    """Four independent loops run CPU-bound callbacks in parallel."""
    workers = 4
    iterations = 1_000_000

    def setup() -> tuple[tuple[list[asyncio.AbstractEventLoop], threading.Barrier, list[int]], dict[str, int]]:
        loops = [(factory or asyncio.new_event_loop)() for _ in range(workers)]
        barrier = threading.Barrier(workers)
        results: list[int] = []
        for loop in loops:

            def compute(loop: asyncio.AbstractEventLoop = loop) -> None:
                result = 0
                for value in range(iterations):
                    result = (result + value) & 0xFFFFFFFF
                results.append(result)
                loop.stop()

            loop.call_soon(compute)
        return (loops, barrier, results), {}

    def measure(
        loops: list[asyncio.AbstractEventLoop],
        barrier: threading.Barrier,
        results: list[int],
    ) -> None:
        def run(loop: asyncio.AbstractEventLoop) -> None:
            barrier.wait()
            loop.run_forever()

        list(executor.map(run, loops))
        assert len(set(results)) == 1

    def teardown(
        loops: list[asyncio.AbstractEventLoop],
        barrier: threading.Barrier,
        results: list[int],
    ) -> None:
        del barrier, results
        for loop in loops:
            loop.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        barrier = threading.Barrier(workers + 1)
        started = [executor.submit(barrier.wait) for _ in range(workers)]
        barrier.wait()
        for future in started:
            future.result()
        benchmark.pedantic(measure, setup=setup, teardown=teardown, rounds=5)


@pytest.mark.benchmark
@pytest.mark.parametrize("connection_count", [0, 1, 250])
def test_ready_chain_with_idle_connections(
    benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop, connection_count: int
) -> None:
    with idle_connections(loop, connection_count):
        benchmark(lambda: loop.run_until_complete(ready_chain()))


@pytest.mark.benchmark
@pytest.mark.parametrize("connection_count", [1, 250])
@pytest.mark.skipif(os.name == "nt", reason="Windows loopback takes any write whole; nothing pauses the protocol")
def test_ready_chain_with_paused_connections(
    benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop, connection_count: int
) -> None:
    """Loop turns while connections sit paused: what a paused connection costs the others."""
    with paused_connections(loop, connection_count):
        benchmark(lambda: loop.run_until_complete(ready_chain()))


@pytest.mark.benchmark
@pytest.mark.parametrize("callback_ns", [0, 100_000], ids=["fast", "100us"])
@pytest.mark.skipif(os.name == "nt", reason="The asyncio ProactorEventLoop does not support add_reader")
def test_socket_readiness_with_ready_chain(
    benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop, callback_ns: int
) -> None:
    reader, writer = socket.socketpair()
    with reader, writer, ExitStack() as stack:
        reader.setblocking(False)
        writer.setblocking(False)

        def setup() -> tuple[tuple[Callable[[], ReadinessSample]], dict[str, Never]]:
            measure = stack.enter_context(socket_readiness(loop, reader, writer, callback_ns))
            return (measure,), {}

        def teardown(measure: Callable[[], ReadinessSample]) -> None:
            stack.close()

        sample = benchmark.pedantic(lambda measure: measure(), setup=setup, teardown=teardown, rounds=5)
    assert len(sample.latency_ns) == 200
    assert len(sample.callbacks_before_read) == 200


# ---------------------------------------------------------------------------
# networking


@pytest.mark.benchmark
def test_echo_roundtrips(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    payload = os.urandom(1024)
    roundtrips = 2_000

    class EchoServer(asyncio.Protocol):
        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport

        def data_received(self, data: bytes) -> None:
            self.transport.write(data)  # type: ignore[attr-defined]

    class EchoClient(asyncio.Protocol):
        def __init__(self) -> None:
            self.pending = 0
            self.remaining = roundtrips
            self.done = loop.create_future()

        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport
            transport.write(payload)  # type: ignore[attr-defined]

        def data_received(self, data: bytes) -> None:
            self.pending += len(data)
            while self.pending >= len(payload):
                self.pending -= len(payload)
                self.remaining -= 1
                if self.remaining == 0:
                    self.done.set_result(None)
                    return
                self.transport.write(payload)  # type: ignore[attr-defined]

    server = loop.run_until_complete(loop.create_server(EchoServer, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    async def work() -> None:
        transport, client = await loop.create_connection(EchoClient, "127.0.0.1", port)
        await client.done
        transport.close()

    try:
        benchmark(drive(loop, work))
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


@pytest.mark.benchmark
def test_stream_echo_roundtrips(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """`test_echo_roundtrips` through `asyncio.streams`: a reader, a writer and a task on each side."""
    payload = os.urandom(1024)
    roundtrips = 2_000

    async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while data := await reader.read(64 * 1024):
            writer.write(data)
            await writer.drain()
        writer.close()

    server = loop.run_until_complete(asyncio.start_server(echo, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    async def work() -> None:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        for _ in range(roundtrips):
            writer.write(payload)
            await writer.drain()
            await reader.readexactly(len(payload))
        writer.close()
        await writer.wait_closed()

    try:
        benchmark(drive(loop, work))
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


@pytest.mark.benchmark
def test_split_response_write(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """A response sent as a header write plus a body write, as ASGI does it.

    A loop that sends each write as it arrives spends a syscall per piece.
    """
    head, body = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n", b"ok"
    responses = 1_000

    class Server(asyncio.Protocol):
        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport

        def data_received(self, data: bytes) -> None:
            for _ in range(data.count(b"\n")):
                self.transport.write(head)  # type: ignore[attr-defined]
                self.transport.write(body)  # type: ignore[attr-defined]

    class Client(asyncio.Protocol):
        def __init__(self) -> None:
            self.seen = 0
            self.remaining = responses
            self.done = loop.create_future()

        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport
            transport.write(b"\n")  # type: ignore[attr-defined]

        def data_received(self, data: bytes) -> None:
            self.seen += len(data)
            while self.seen >= len(head) + len(body):
                self.seen -= len(head) + len(body)
                self.remaining -= 1
                if self.remaining == 0:
                    self.done.set_result(None)
                    return
                self.transport.write(b"\n")  # type: ignore[attr-defined]

    server = loop.run_until_complete(loop.create_server(Server, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    async def work() -> None:
        transport, client = await loop.create_connection(Client, "127.0.0.1", port)
        await client.done
        transport.close()

    try:
        benchmark(drive(loop, work))
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


@pytest.mark.benchmark
def test_ingest_boundary(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Receive a 64 KiB body plus typical HTTP headers, then acknowledge it."""
    headers = (
        b"POST / HTTP/1.1\r\n"
        b"host: 127.0.0.1\r\n"
        b"content-type: application/octet-stream\r\n"
        b"content-length: 65536\r\n"
        b"x-padding: " + b"x" * 144 + b"\r\n\r\n"
    )
    assert len(headers) == 256
    payload = headers + b"x" * (64 * 1024)
    requests = 500

    class Server(asyncio.Protocol):
        def __init__(self) -> None:
            self.pending = 0

        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport

        def data_received(self, data: bytes) -> None:
            self.pending += len(data)
            while self.pending >= len(payload):
                self.pending -= len(payload)
                self.transport.write(b"x")  # type: ignore[attr-defined]

    class Client(asyncio.Protocol):
        def __init__(self) -> None:
            self.remaining = requests
            self.done = loop.create_future()

        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport
            transport.write(payload)  # type: ignore[attr-defined]

        def data_received(self, data: bytes) -> None:
            for _ in data:
                self.remaining -= 1
                if self.remaining == 0:
                    self.done.set_result(None)
                    return
                self.transport.write(payload)  # type: ignore[attr-defined]

    server = loop.run_until_complete(loop.create_server(Server, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    async def work() -> None:
        transport, client = await loop.create_connection(Client, "127.0.0.1", port)
        await client.done
        transport.close()

    try:
        benchmark(drive(loop, work))
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


@pytest.mark.benchmark
@pytest.mark.parametrize("buffer_count", [4, 8], ids=["4-buffers", "8-buffers"])
def test_writelines_roundtrips(
    benchmark: BenchmarkFixture,
    loop: asyncio.AbstractEventLoop,
    buffer_count: int,
) -> None:
    payload_size = 128
    fragments = tuple(b"x" * (payload_size // buffer_count) for _ in range(buffer_count))
    connections = 64
    responses = 100

    class Server(asyncio.Protocol):
        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport

        def data_received(self, data: bytes) -> None:
            for _ in data:
                self.transport.writelines(fragments)  # type: ignore[attr-defined]

    class Client(asyncio.Protocol):
        def __init__(self) -> None:
            self.seen = 0
            self.remaining = responses
            self.done = loop.create_future()

        def connection_made(self, transport: asyncio.BaseTransport) -> None:
            self.transport = transport
            transport.write(b"\n")  # type: ignore[attr-defined]

        def data_received(self, data: bytes) -> None:
            self.seen += len(data)
            while self.seen >= payload_size:
                self.seen -= payload_size
                self.remaining -= 1
                if self.remaining == 0:
                    self.done.set_result(None)
                    return
                self.transport.write(b"\n")  # type: ignore[attr-defined]

    server = loop.run_until_complete(loop.create_server(Server, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    async def work() -> None:
        pairs = await asyncio.gather(*(loop.create_connection(Client, "127.0.0.1", port) for _ in range(connections)))
        await asyncio.gather(*(client.done for _transport, client in pairs))
        for transport, _client in pairs:
            transport.close()

    try:
        benchmark.pedantic(drive(loop, work), rounds=10)
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


@pytest.mark.benchmark
def test_bulk_stream(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """Bulk transfer with flow control engaged."""
    chunk = b"x" * 65536
    total = 16 << 20

    class Sink(asyncio.Protocol):
        def __init__(self) -> None:
            self.received = 0
            self.done = loop.create_future()
            sinks.append(self)

        def data_received(self, data: bytes) -> None:
            self.received += len(data)
            if self.received >= total and not self.done.done():
                self.done.set_result(None)

    sinks: list[Sink] = []
    server = loop.run_until_complete(loop.create_server(Sink, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    async def work() -> None:
        sinks.clear()
        transport, _protocol = await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
        sent = 0
        while sent < total:
            transport.write(chunk)
            sent += len(chunk)
            if transport.get_write_buffer_size() > (4 << 20):
                await asyncio.sleep(0)
        await sinks[0].done
        transport.close()

    try:
        benchmark(drive(loop, work))
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


@pytest.mark.benchmark
def test_getaddrinfo_literal(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    """An address literal, which is what `create_connection` is handed most often."""

    async def work() -> None:
        for _ in range(200):
            await loop.getaddrinfo("127.0.0.1", 80, type=socket.SOCK_STREAM)

    benchmark(drive(loop, work))


@pytest.mark.benchmark
@pytest.mark.parametrize("loop", ["asyncio", "zuvloop"], indirect=True)
def test_concurrent_local_address_resolution(
    benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Model DNS blocking versus overlap, not resolver speed.

    Each connection incurs 20 ms at the synchronous bind or async resolver
    boundary. Moving between those paths is the intended behavior change.
    """
    delay = 0.02
    blocking_resolutions = 0
    async_resolutions = 0
    completed_connections = 0
    original_bind = socket.socket.bind
    original_getaddrinfo = loop.getaddrinfo
    server = loop.run_until_complete(loop.create_server(asyncio.Protocol, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    def bind(sock: socket.socket, address: tuple[str, int]) -> None:
        nonlocal blocking_resolutions
        if address[0] == "localhost":
            blocking_resolutions += 1
            time.sleep(delay)
        original_bind(sock, address)

    async def getaddrinfo(
        host: str | bytes | None, port: str | bytes | int | None, **kwargs: int
    ) -> Sequence[tuple[int, int, int, str, tuple[str, int] | tuple[str, int, int, int] | tuple[int, bytes]]]:
        nonlocal async_resolutions
        if host == "localhost":
            async_resolutions += 1
            await asyncio.sleep(delay)
        return await original_getaddrinfo(host, port, **kwargs)

    async def connect() -> None:
        nonlocal completed_connections
        transport, _ = await loop.create_connection(asyncio.Protocol, "127.0.0.1", port, local_addr=("localhost", 0))
        transport.close()
        completed_connections += 1

    async def work() -> None:
        await asyncio.gather(*(connect() for _ in range(5)))

    monkeypatch.setattr(socket.socket, "bind", bind)
    monkeypatch.setattr(loop, "getaddrinfo", getaddrinfo)
    try:
        benchmark.pedantic(drive(loop, work), rounds=5, iterations=1)
        assert completed_connections > 0
        assert (blocking_resolutions, async_resolutions) in ((completed_connections, 0), (0, completed_connections))
    finally:
        server.close()
        loop.run_until_complete(server.wait_closed())


# ---------------------------------------------------------------------------
# processes


@pytest.mark.benchmark
def test_process_spawn(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    async def work() -> None:
        for _ in range(20):
            process = await asyncio.create_subprocess_exec(
                "/usr/bin/true",
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await process.wait()

    benchmark(drive(loop, work))


@pytest.mark.benchmark
def test_process_pipe(benchmark: BenchmarkFixture, loop: asyncio.AbstractEventLoop) -> None:
    payload = b"p" * (1 << 20)

    async def work() -> None:
        process = await asyncio.create_subprocess_exec(
            "/bin/cat",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _stderr = await process.communicate(payload)
        assert stdout == payload

    benchmark(drive(loop, work))


def _noop() -> None:
    pass
