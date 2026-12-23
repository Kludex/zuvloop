from __future__ import annotations

import asyncio
import gc
import socket
import sys
from typing import Literal, Never

import pytest

from tests.conftest import collect_contexts, running_loop
from zuvloop import new_event_loop

pytestmark = pytest.mark.anyio
requires_unix_sockets = pytest.mark.skipif(sys.platform == "win32", reason="Windows has no Unix sockets")


async def test_sock_recv_and_sendall() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    try:
        await loop.sock_sendall(left, b"payload")
        assert await loop.sock_recv(right, 7) == b"payload"
    finally:
        left.close()
        right.close()


async def test_sock_sendall_splits_large_payloads() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    payload = b"z" * (1 << 20)
    try:
        sending = loop.create_task(loop.sock_sendall(left, payload))
        received = bytearray()
        while len(received) < len(payload):
            received += await loop.sock_recv(right, 65536)
        await sending
        assert bytes(received) == payload
    finally:
        left.close()
        right.close()


async def test_sock_recv_waits_for_data() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    try:
        pending = loop.create_task(loop.sock_recv(right, 16))
        await asyncio.sleep(0.02)
        assert not pending.done()
        await loop.sock_sendall(left, b"late")
        assert await pending == b"late"
    finally:
        left.close()
        right.close()


async def test_sock_recv_into() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    try:
        await loop.sock_sendall(left, b"buffered")
        buffer = bytearray(16)
        count = await loop.sock_recv_into(right, buffer)
        assert buffer[:count] == b"buffered"
    finally:
        left.close()
        right.close()


@pytest.mark.skipif(sys.platform == "win32", reason="Windows loopback buffering absorbs the payload before the reset")
async def test_a_retried_operation_reports_errors() -> None:
    """The peer disappears while the send is parked waiting for writability."""
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    sending = loop.create_task(loop.sock_sendall(left, b"x" * (8 << 20)))
    await asyncio.sleep(0.02)
    right.close()
    with pytest.raises(OSError):
        await sending
    left.close()


async def test_sock_accept_and_connect() -> None:
    loop = running_loop()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.setblocking(False)
    port = listener.getsockname()[1]

    client = socket.socket()
    client.setblocking(False)
    try:
        connecting = loop.create_task(loop.sock_connect(client, ("127.0.0.1", port)))
        conn, address = await loop.sock_accept(listener)
        await connecting
        assert isinstance(address, tuple)
        assert address[0] == "127.0.0.1"
        await loop.sock_sendall(client, b"handshake")
        assert await loop.sock_recv(conn, 9) == b"handshake"
        conn.close()
    finally:
        client.close()
        listener.close()


@pytest.mark.parametrize(
    "address",
    [
        ("fe80::1", 1234, 42, 7),
        ("fe80::1", "service", 42, 7),
        ("fe80::1%zone", 1234, 42),
        ("fe80::1%zone", 1234, 42, 0),
    ],
)
async def test_sock_connect_preserves_ipv6_flowinfo_and_scope(
    monkeypatch: pytest.MonkeyPatch, address: tuple[str, int | str, int, int] | tuple[str, int, int]
) -> None:
    try:
        sock = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
    except OSError:  # pragma: no cover - host without IPv6 sockets
        pytest.skip("IPv6 unavailable")
    loop = running_loop()

    async def resolve(
        host: str, port: int | str, **kwargs: int
    ) -> list[tuple[int, int, int, str, tuple[str, int, int, int]]]:
        assert port == "service" or host == "fe80::1%zone"
        scope = 7 if host == "fe80::1%zone" else 0
        return [(socket.AF_INET6, socket.SOCK_DGRAM, socket.IPPROTO_UDP, "", ("fe80::1", 1234, 0, scope))]

    def connect(_sock: socket.socket, target: tuple[str, int, int, int]) -> Never:
        assert target == ("fe80::1", 1234, 42, 7)
        raise ConnectionRefusedError

    with sock:
        sock.setblocking(False)
        monkeypatch.setattr(loop, "getaddrinfo", resolve)
        monkeypatch.setattr(socket.socket, "connect", connect)
        with pytest.raises(ConnectionRefusedError):
            await loop.sock_connect(sock, address)


async def test_sock_connect_passes_encoded_hostnames_to_the_resolver(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = running_loop()

    async def resolve(host: bytes, port: int, **kwargs: int) -> list[tuple[int, int, int, str, tuple[str, int]]]:
        assert host == b"xn--fa-hia.de"
        return [(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP, "", ("127.0.0.1", port))]

    monkeypatch.setattr(loop, "getaddrinfo", resolve)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setblocking(False)
        await loop.sock_connect(sock, (b"xn--fa-hia.de", 1234))
        assert sock.getpeername() == ("127.0.0.1", 1234)


async def test_sock_connect_resolves_a_hostname() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setblocking(False)
        await running_loop().sock_connect(sock, ("localhost", 1234))
        assert sock.getpeername() == ("127.0.0.1", 1234)


async def test_sock_connect_reports_refusal(closed_port: int) -> None:
    loop = running_loop()
    sock = socket.socket()
    sock.setblocking(False)
    try:
        with pytest.raises(OSError):
            await loop.sock_connect(sock, ("127.0.0.1", closed_port))
    finally:
        sock.close()


async def test_a_refused_sock_connect_leaves_no_reference_cycle(closed_port: int) -> None:
    loop = running_loop()
    sock = socket.socket()
    sock.setblocking(False)
    try:
        with pytest.raises(ConnectionRefusedError) as caught:
            await loop.sock_connect(sock, ("127.0.0.1", closed_port))
    finally:
        sock.close()
    # The handle that resumed this task holds the future until the turn ends, as it does in the stdlib.
    await asyncio.sleep(0)
    assert not [ref for ref in gc.get_referrers(caught.value) if isinstance(ref, asyncio.Future)]


@pytest.mark.parametrize("operation", ["connect", "fileno", "getsockopt"])
@pytest.mark.parametrize("error_type", [OSError, ValueError])
async def test_sock_connect_propagates_socket_errors(
    operation: Literal["connect", "fileno", "getsockopt"],
    error_type: type[Exception],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = running_loop()
    previous = loop.get_exception_handler()
    reported = collect_contexts(loop)
    called = asyncio.Event()
    error = error_type("socket operation failed")
    client, peer = socket.socketpair()
    client.setblocking(False)
    fd = client.fileno()

    def fail(*_args: socket.socket | int) -> Never:
        called.set()
        raise error

    def connect(sock: socket.socket, _address: tuple[str, int]) -> None:
        if operation == "connect":
            fail(sock)
        raise BlockingIOError

    with client, peer, monkeypatch.context() as patch:
        patch.setattr(socket.socket, "connect", connect)
        if operation != "connect":
            patch.setattr(socket.socket, operation, fail)
        connecting = loop.create_task(loop.sock_connect(client, ("127.0.0.1", 1)))
        try:
            await asyncio.wait_for(called.wait(), 2)
            await asyncio.sleep(0)
            assert connecting.done()
            with pytest.raises(error_type) as caught:
                await connecting
            assert caught.value is error
            assert reported == []
            assert loop.remove_writer(fd) is False
        finally:
            connecting.cancel()
            await asyncio.gather(connecting, return_exceptions=True)
            loop.set_exception_handler(previous)


@pytest.mark.parametrize("error_type", [BlockingIOError, InterruptedError])
async def test_sock_connect_retries_transient_inspection_errors(
    error_type: type[OSError], monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = running_loop()
    attempts = 0
    client, peer = socket.socketpair()
    client.setblocking(False)
    fd = client.fileno()

    def connect(_sock: socket.socket, _address: tuple[str, int]) -> Never:
        raise BlockingIOError

    def getsockopt(_sock: socket.socket, _level: int, _option: int) -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise error_type
        return 0

    with client, peer, monkeypatch.context() as patch:
        patch.setattr(socket.socket, "connect", connect)
        patch.setattr(socket.socket, "getsockopt", getsockopt)
        await asyncio.wait_for(loop.sock_connect(client, ("127.0.0.1", 1)), 2)
        assert attempts == 2
        assert loop.remove_writer(fd) is False


@pytest.mark.parametrize("error_type", [SystemExit, KeyboardInterrupt])
def test_sock_connect_does_not_swallow_process_control_exceptions(
    error_type: type[BaseException], monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = new_event_loop()
    client, peer = socket.socketpair()
    client.setblocking(False)

    def connect(_sock: socket.socket, _address: tuple[str, int]) -> Never:
        raise BlockingIOError

    def getsockopt(_sock: socket.socket, _level: int, _option: int) -> Never:
        raise error_type

    with client, peer, monkeypatch.context() as patch:
        patch.setattr(socket.socket, "connect", connect)
        patch.setattr(socket.socket, "getsockopt", getsockopt)
        connecting = loop.create_task(loop.sock_connect(client, ("127.0.0.1", 1)))
        try:
            with pytest.raises(error_type):
                loop.run_until_complete(connecting)
            assert not connecting.done()
        finally:
            connecting.cancel()
            loop.run_until_complete(asyncio.gather(connecting, return_exceptions=True))
            loop.close()


@pytest.mark.parametrize("address", ["not-a-tuple", (123, 80)])
async def test_internet_socket_addresses_are_validated(address: str | tuple[int, int]) -> None:
    sock = socket.socket()
    sock.setblocking(False)
    try:
        with pytest.raises(TypeError, match="internet socket address"):
            await running_loop().sock_connect(sock, address)
    finally:
        sock.close()


@requires_unix_sockets
async def test_sock_connect_to_a_unix_path_needs_no_resolution() -> None:
    import tempfile
    from pathlib import Path

    loop = running_loop()
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / "direct.sock")
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(path)
        listener.listen(1)
        listener.setblocking(False)
        client = socket.socket(socket.AF_UNIX)
        client.setblocking(False)
        try:
            await loop.sock_connect(client, path)
            conn, _address = await loop.sock_accept(listener)
            conn.close()
        finally:
            client.close()
            listener.close()


async def test_sock_operations_reject_blocking_sockets() -> None:
    loop = running_loop()
    with socket.socket() as sock:
        with pytest.raises(ValueError, match="must be non-blocking"):
            await loop.sock_recv(sock, 1)
        with pytest.raises(ValueError, match="must be non-blocking"):
            await loop.sock_connect(sock, ("127.0.0.1", 1))


async def test_sock_sendto_and_recvfrom() -> None:
    loop = running_loop()
    left = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    right = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    left.bind(("127.0.0.1", 0))
    right.bind(("127.0.0.1", 0))
    left.setblocking(False)
    right.setblocking(False)
    try:
        await loop.sock_sendto(left, b"datagram", right.getsockname())
        data, address = await loop.sock_recvfrom(right, 32)
        assert data == b"datagram"
        assert address == left.getsockname()

        await loop.sock_sendto(left, b"into", right.getsockname())
        buffer = bytearray(32)
        count, _address = await loop.sock_recvfrom_into(right, buffer)
        assert buffer[:count] == b"into"
    finally:
        left.close()
        right.close()


async def test_readers_and_writers_can_be_replaced() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    seen: list[str] = []
    try:
        loop.add_reader(right.fileno(), seen.append, "first")
        loop.add_reader(right.fileno(), seen.append, "second")
        left.send(b"!")
        await asyncio.sleep(0.05)
        # Watching is level-triggered, so the surviving callback fires until the
        # data is read; only the replacement should ever have run.
        assert seen and set(seen) == {"second"}
        assert loop.remove_reader(right.fileno()) is True
        assert loop.remove_reader(right.fileno()) is False
    finally:
        left.close()
        right.close()


async def test_writers_fire_when_writable() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    done = loop.create_future()
    try:
        loop.add_writer(left.fileno(), done.set_result, "writable")
        assert await done == "writable"
        assert loop.remove_writer(left.fileno()) is True
        assert loop.remove_writer(left.fileno()) is False
    finally:
        left.close()
        right.close()


async def test_readers_and_writers_share_a_descriptor() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    reads: list[str] = []
    writes: list[str] = []
    try:
        loop.add_reader(left.fileno(), reads.append, "readable")
        loop.add_writer(left.fileno(), writes.append, "writable")
        right.send(b"data")
        await asyncio.sleep(0.05)
        assert reads and writes
        assert loop.remove_writer(left.fileno()) is True
        await asyncio.sleep(0.02)
        assert loop.remove_reader(left.fileno()) is True
    finally:
        left.close()
        right.close()


async def test_add_reader_validates_its_arguments() -> None:
    loop = running_loop()
    with pytest.raises(TypeError, match="descriptor and a callback"):
        loop.add_reader(0)  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="descriptor and a callback"):
        loop.add_writer(0)  # type: ignore[call-arg]


async def test_add_reader_rejects_an_invalid_descriptor() -> None:
    loop = running_loop()
    with pytest.raises(ValueError, match="negative"):
        loop.add_reader(-1, print)
    with pytest.raises(OSError):
        loop.add_reader(9999, print)


async def test_remove_reader_finds_a_socket_closed_since_it_was_added() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    try:
        loop.add_reader(left, print)
        left.close()
        assert loop.remove_reader(left) is True
        assert loop.remove_reader(right) is False
    finally:
        right.close()
    await asyncio.sleep(0)


async def test_remove_writer_finds_a_socket_closed_since_it_was_added() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    try:
        loop.add_writer(left, print)
        left.close()
        assert loop.remove_writer(left) is True
    finally:
        right.close()
    await asyncio.sleep(0)


async def test_removing_one_direction_of_a_closed_socket_drops_the_other() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    try:
        loop.add_reader(left, print)
        loop.add_writer(left, print)
        left.close()
        assert loop.remove_reader(left) is True
        with pytest.raises(ValueError, match="negative"):
            loop.remove_writer(left)
    finally:
        right.close()
    await asyncio.sleep(0)


async def test_removing_the_unwatched_direction_of_a_closed_socket_drops_the_watched_one() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    try:
        loop.add_reader(left, print)
        left.close()
        assert loop.remove_writer(left) is False
        with pytest.raises(ValueError, match="negative"):
            loop.remove_reader(left)
    finally:
        right.close()
    await asyncio.sleep(0)


async def test_remove_reader_finds_a_closed_socket_after_its_writer_was_removed_by_number() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    try:
        loop.add_reader(left, print)
        loop.add_writer(left.fileno(), print)
        assert loop.remove_writer(left.fileno()) is True
        left.close()
        assert loop.remove_reader(left) is True
    finally:
        right.close()
    await asyncio.sleep(0)


async def test_removing_one_direction_of_a_detached_socket_keeps_the_other() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    written = loop.create_future()
    loop.add_reader(left, print)
    loop.add_writer(left, written.set_result, "writable")
    fd = left.detach()
    try:
        assert loop.remove_reader(left) is True
        assert await written == "writable"
        assert loop.remove_writer(fd) is True
    finally:
        socket.close(fd)
        right.close()


async def test_remove_reader_rejects_a_closed_socket_it_never_watched() -> None:
    loop = running_loop()
    left, right = socket.socketpair()
    left.close()
    right.close()
    with pytest.raises(ValueError, match="negative"):
        loop.remove_reader(left)


def test_add_reader_rechecks_the_loop_after_descriptor_conversion() -> None:
    loop = new_event_loop()
    left, right = socket.socketpair()

    class ClosingFD:
        def fileno(self) -> int:
            loop.close()
            return right.fileno()

    try:
        with pytest.raises(RuntimeError, match="Event loop is closed"):
            loop.add_reader(ClosingFD(), lambda: None)
    finally:
        left.close()
        right.close()


async def test_remove_reader_for_an_unwatched_descriptor() -> None:
    loop = running_loop()
    assert loop.remove_reader(0) is False
    assert loop.remove_writer(0) is False


async def test_a_partially_drained_descriptor_reports_ready_again() -> None:
    """Reading one byte at a time leaves the descriptor readable between wakeups."""
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    try:
        pending = loop.create_task(loop.sock_recv_into(right, bytearray(1)))
        await asyncio.sleep(0.02)
        await loop.sock_sendall(left, b"many bytes waiting")
        assert await pending == 1
        assert await loop.sock_recv(right, 32) == b"any bytes waiting"
    finally:
        left.close()
        right.close()


async def test_a_cancelled_read_leaves_the_next_one_watching() -> None:
    """Cleanup runs a turn late, by which point the descriptor has a new owner.

    Only one watcher exists per direction, so unregistering blindly would strand
    the operation that replaced it - CPython's `test_sock_client_racing` covers
    the same ground.
    """
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    try:
        first = asyncio.ensure_future(loop.sock_recv(left, 16))
        await asyncio.sleep(0)
        # Supersedes the first registration: the descriptor holds one reader.
        second = asyncio.ensure_future(loop.sock_recv(left, 16))
        await asyncio.sleep(0)

        right.sendall(b"delivered")
        assert await asyncio.wait_for(second, 2) == b"delivered"

        # The first now unwinds onto a descriptor it no longer owns.
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first

        right.sendall(b"and again")
        assert await asyncio.wait_for(loop.sock_recv(left, 16), 2) == b"and again"
    finally:
        left.close()
        right.close()


async def test_replacing_a_watcher_survives_a_reentrant_finaliser() -> None:
    """The slot has to name the new watcher before the old one is released.

    Releasing a watcher runs its arguments' finalisers, and a finaliser is free to
    call `remove_reader` for the same descriptor. If it finds the slot still
    naming the handle being destroyed, it releases it a second time and closes a
    poll handle the replacement is about to be armed on.
    """
    loop = running_loop()
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    fd = right.fileno()
    reentered: list[bool] = []

    class Reentrant:
        def __del__(self) -> None:
            reentered.append(True)
            loop.remove_reader(fd)

    try:
        loop.add_reader(fd, lambda _held: None, Reentrant())
        loop.add_reader(fd, lambda: None)
        assert reentered == [True]

        # The descriptor has to remain watchable: an orphaned poll handle makes
        # the next registration fail with EEXIST.
        seen: list[str] = []
        loop.remove_reader(fd)
        loop.add_reader(fd, seen.append, "after")
        left.send(b"!")
        await asyncio.sleep(0.05)
        # That it fires at all is the point: an orphaned poll handle would have
        # made the registration above fail. Level-triggered, so it fires until
        # the data is read.
        assert seen and set(seen) == {"after"}
        assert loop.remove_reader(fd) is True
    finally:
        # An assertion above leaves the watcher armed, and closing a descriptor
        # libuv is still polling is its own kind of trouble.
        loop.remove_reader(fd)
        left.close()
        right.close()
