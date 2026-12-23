from __future__ import annotations

import asyncio
import errno
import os
import signal
import socket
import ssl as ssl_module
import stat
import subprocess
import sys
from asyncio import base_subprocess, sslproto, staggered, trsock
from asyncio.base_events import (  # type: ignore[attr-defined]  # private CPython helpers
    _interleave_addrinfos,
    _ipaddr_info,
)
from asyncio.streams import StreamReaderProtocol
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Protocol

from . import _zuvloop
from ._process import _SIGKILL, Popen, Stdio, descriptor
from ._sendfile import SendfileOperations
from ._server import Server

# What `getaddrinfo` hands back: family, kind, protocol, canonical name, address.
type _AddrInfo = tuple[int, int, int, str, tuple[str, int] | tuple[str, int, int, int]]
type _DatagramAddress = tuple[str, int] | str | bytes
_ResolvedDatagramAddress = tuple[str, int] | tuple[str, int, int, int] | str | bytes
_SSLArg = ssl_module.SSLContext | bool | None

if sys.platform == "win32":
    # No `AF_UNIX` in the socket module there; a value no family equals keeps
    # the comparisons meaningful.
    _AF_UNIX = -1
else:
    _AF_UNIX = socket.AF_UNIX


class _Pipe(Protocol):
    """What a pipe transport needs of the object it is given."""

    def fileno(self) -> int: ...
    def close(self) -> object: ...


class _BufferedStreamReader(Protocol):
    _buffer: bytearray
    _paused: bool


class ConnectionOperations(SendfileOperations):
    """Connection and server setup.

    Sockets are created and bound here; once connected the descriptor is handed
    to libuv, which owns every subsequent read and write.
    """

    async def getaddrinfo(  # type: ignore[override]  # returns the same tuples, typed loosely
        self,
        host: str | bytes | None,
        port: str | bytes | int | None,
        *,
        family: int = 0,
        type: int = 0,
        proto: int = 0,
        flags: int = 0,
    ) -> Sequence[tuple[int, int, int, str, tuple[Any, ...]]]:
        if isinstance(host, str) and not host.isascii():
            host = host.encode("idna")
        return await self._getaddrinfo(host, port, family, type, proto, flags)

    async def getnameinfo(self, sockaddr: tuple[Any, ...], flags: int = 0) -> tuple[str, str]:
        return await self._getnameinfo(sockaddr, flags)

    # -- clients -----------------------------------------------------------

    async def create_connection(
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        host: str | None = None,
        port: int | str | None = None,
        *,
        ssl: _SSLArg = None,
        family: int = 0,
        proto: int = 0,
        flags: int = 0,
        sock: socket.socket | None = None,
        local_addr: tuple[str, int] | tuple[str, int, int] | tuple[str, int, int, int] | None = None,
        server_hostname: str | None = None,
        ssl_handshake_timeout: float | None = None,
        ssl_shutdown_timeout: float | None = None,
        happy_eyeballs_delay: float | None = None,
        interleave: int | None = None,
        all_errors: bool = False,
    ) -> tuple[asyncio.Transport, Any]:
        server_hostname = _check_ssl_args(ssl, server_hostname, host)
        _check_ssl_timeouts(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        if happy_eyeballs_delay is not None and interleave is None:
            # Racing addresses that are all one family races nothing.
            interleave = 1
        if host is not None or port is not None:
            if sock is not None:
                raise ValueError("host/port and sock can not be specified at the same time")
            sock = await self._connect_tcp(
                host, port, family, proto, flags, local_addr, happy_eyeballs_delay, interleave, all_errors
            )
        elif sock is None:
            raise ValueError("host and port was not specified and no sock specified")
        else:
            _check_socket(sock, socket.SOCK_STREAM)
            sock.setblocking(False)
        return await self._wrap_socket(
            sock, protocol_factory, ssl, server_hostname, False, ssl_handshake_timeout, ssl_shutdown_timeout, None
        )

    async def create_unix_connection(
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        path: str | os.PathLike[str] | None = None,
        *,
        ssl: _SSLArg = None,
        sock: socket.socket | None = None,
        server_hostname: str | None = None,
        ssl_handshake_timeout: float | None = None,
        ssl_shutdown_timeout: float | None = None,
    ) -> tuple[asyncio.Transport, Any]:
        if sys.platform == "win32":
            # As asyncio: `uv_pipe_t` is a named pipe there, whose semantics a
            # filesystem path does not carry.
            raise NotImplementedError("create_unix_connection() is not supported on Windows")
        if ssl is None and server_hostname is not None:
            raise ValueError("server_hostname is only meaningful with ssl")
        _check_ssl_timeouts(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        if path is not None:
            if sock is not None:
                raise ValueError("path and sock can not be specified at the same time")
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.setblocking(False)
            try:
                await self.sock_connect(sock, os.fspath(path))
            except BaseException:
                sock.close()
                raise
        elif sock is None:
            raise ValueError("no path and sock were specified")
        else:
            _check_socket(sock, socket.SOCK_STREAM, family=socket.AF_UNIX)
            sock.setblocking(False)
        return await self._wrap_socket(
            sock, protocol_factory, ssl, server_hostname, False, ssl_handshake_timeout, ssl_shutdown_timeout, None
        )

    async def connect_accepted_socket(
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        sock: socket.socket,
        *,
        ssl: _SSLArg = None,
        ssl_handshake_timeout: float | None = None,
        ssl_shutdown_timeout: float | None = None,
    ) -> tuple[asyncio.Transport, Any]:
        _check_ssl_timeouts(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        _check_socket(sock, socket.SOCK_STREAM)
        sock.setblocking(False)
        return await self._wrap_socket(
            sock, protocol_factory, ssl, None, True, ssl_handshake_timeout, ssl_shutdown_timeout, None
        )

    async def _connect_tcp(
        self,
        host: str | None,
        port: int | str | None,
        family: int,
        proto: int,
        flags: int,
        local_addr: tuple[str, int] | tuple[str, int, int] | tuple[str, int, int, int] | None,
        happy_eyeballs_delay: float | None = None,
        interleave: int | None = None,
        all_errors: bool = False,
    ) -> socket.socket:
        infos = await self.getaddrinfo(host, port, family=family, type=socket.SOCK_STREAM, proto=proto, flags=flags)
        if not infos:  # pragma: no cover - libuv reports an error rather than an empty list
            raise OSError(f"getaddrinfo({host!r}, {port!r}) returned no addresses")
        local_infos: Sequence[_AddrInfo] | None = None
        if local_addr is not None:
            local_info: _AddrInfo | None = _ipaddr_info(
                local_addr[0], local_addr[1], family, socket.SOCK_STREAM, proto, *local_addr[2:]
            )
            if local_info is not None:
                local_infos = [local_info]
            else:
                local_infos = await self.getaddrinfo(
                    local_addr[0], local_addr[1], family=family, type=socket.SOCK_STREAM, proto=proto, flags=flags
                )
            if not local_infos:
                raise OSError("getaddrinfo() returned empty list")
        if interleave:
            infos = _interleave_addrinfos(infos, interleave)

        # One slot per address, filled in the order they were tried.
        errors: list[list[OSError]] = []
        flattened: list[OSError] = []
        try:
            winner: socket.socket | None = None
            if happy_eyeballs_delay is None:
                for info in infos:
                    try:
                        winner = await self._connect_one(errors, info, local_infos)
                        break
                    except OSError:
                        continue
            else:
                # Each attempt starts `happy_eyeballs_delay` after the last, and the
                # first to connect wins - so an address on a broken route costs that
                # delay rather than a full connect timeout. RFC 8305.
                winner = (
                    await staggered.staggered_race(
                        (self._attempt(errors, info, local_infos) for info in infos),
                        happy_eyeballs_delay,
                        loop=self,
                    )
                )[0]

            if winner is not None:
                return winner
            flattened.extend(exc for slot in errors for exc in slot)
            if all_errors:
                raise ExceptionGroup("create_connection failed", flattened)
            if len(flattened) == 1:
                raise flattened[0]
            if not flattened:  # pragma: no cover - every attempt records its failure
                raise OSError("Multiple exceptions: (no error was recorded)")
            # All the same complaint reads better as one of them than as a list.
            model = str(flattened[0])
            if all(str(exc) == model for exc in flattened):
                raise flattened[0]
            raise OSError(f"Multiple exceptions: {', '.join(str(exc) for exc in flattened)}")
        finally:
            # The raised exception's traceback holds these frames, so lists left
            # holding the exception would keep it in a reference cycle.
            for slot in errors:
                slot.clear()
            flattened.clear()

    def _attempt(
        self,
        errors: list[list[OSError]],
        info: _AddrInfo,
        local_infos: Sequence[_AddrInfo] | None,
    ) -> Callable[[], Awaitable[socket.socket]]:
        """One attempt, bound to its address, for the race to start when it likes."""

        async def run() -> socket.socket:
            return await self._connect_one(errors, info, local_infos)

        return run

    async def _connect_one(
        self,
        errors: list[list[OSError]],
        info: _AddrInfo,
        local_infos: Sequence[_AddrInfo] | None,
    ) -> socket.socket:
        # The slot is taken before anything is awaited, so the failures come back
        # in the order the addresses were tried rather than the order they lost -
        # which under a race is whatever the network decided that time.
        mine: list[OSError] = []
        errors.append(mine)
        af, kind, proto, _canon, address = info
        try:
            # This raises for real - EMFILE, an address family the kernel will
            # not give - and an attempt that failed without recording anything
            # leaves nothing to report at the end.
            sock = socket.socket(af, kind, proto)
        except OSError as exc:
            mine.append(exc)
            raise

        try:
            sock.setblocking(False)
            if local_infos is not None:
                for local_family, _kind, _proto, _canon, local_address in local_infos:
                    if local_family != af:
                        continue
                    try:
                        sock.bind(local_address)
                    except OSError as exc:
                        message = f"error while attempting to bind on address {local_address!r}: {str(exc).lower()}"
                        mine.append(OSError(exc.errno, message))
                    else:
                        break
                else:
                    if mine:
                        raise mine.pop()
                    raise OSError(f"no matching local address with family={af} found")
            await self.sock_connect(sock, address)
        except OSError as exc:
            sock.close()
            mine.append(exc)
            raise
        except BaseException:
            sock.close()
            raise
        return sock

    # -- servers -----------------------------------------------------------

    async def create_server(  # type: ignore[override]  # typeshed overloads host/port/sock
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        host: str | Sequence[str] | None = None,
        port: int | None = None,
        *,
        family: int = socket.AF_UNSPEC,
        flags: int = socket.AI_PASSIVE,
        sock: socket.socket | None = None,
        backlog: int = 100,
        ssl: _SSLArg = None,
        reuse_address: bool | None = None,
        reuse_port: bool | None = None,
        keep_alive: bool | None = None,
        ssl_handshake_timeout: float | None = None,
        ssl_shutdown_timeout: float | None = None,
        start_serving: bool = True,
    ) -> Server:
        _check_server_ssl(ssl)
        _check_ssl_timeouts(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        if host is not None or port is not None:
            if sock is not None:
                raise ValueError("host/port and sock can not be specified at the same time")
            sockets = await self._bind_tcp(host, port, family, flags, reuse_address, reuse_port, keep_alive)
        elif sock is None:
            raise ValueError("Neither host/port nor sock were specified")
        else:
            _check_socket(sock, socket.SOCK_STREAM)
            sock.setblocking(False)
            sockets = [sock]
        server = Server(self, sockets, protocol_factory, ssl, backlog, ssl_handshake_timeout, ssl_shutdown_timeout)
        if start_serving:
            try:
                await server.start_serving()
            except BaseException:
                server.close()
                raise
        return server

    async def create_unix_server(  # type: ignore[override]  # cleanup_socket is missing from typeshed
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        path: str | os.PathLike[str] | None = None,
        *,
        sock: socket.socket | None = None,
        backlog: int = 100,
        ssl: _SSLArg = None,
        ssl_handshake_timeout: float | None = None,
        ssl_shutdown_timeout: float | None = None,
        start_serving: bool = True,
        cleanup_socket: bool = True,
    ) -> Server:
        if sys.platform == "win32":
            raise NotImplementedError("create_unix_server() is not supported on Windows")
        _check_server_ssl(ssl)
        _check_ssl_timeouts(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        if path is not None:
            if sock is not None:
                raise ValueError("path and sock can not be specified at the same time")
            path = os.fspath(path)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.bind(path)
            except OSError as exc:
                sock.close()
                # 98 is Linux's EADDRINUSE and 48 is this platform's, so the
                # number has to come from the platform rather than the source.
                if exc.errno == errno.EADDRINUSE or isinstance(exc, FileExistsError):
                    raise OSError(exc.errno, f"Address {path!r} is already in use") from None
                raise
            sock.setblocking(False)
        elif sock is None:
            raise ValueError("path was not specified, and no sock specified")
        else:
            _check_socket(sock, socket.SOCK_STREAM, family=socket.AF_UNIX)
            sock.setblocking(False)
        server = Server(self, [sock], protocol_factory, ssl, backlog, ssl_handshake_timeout, ssl_shutdown_timeout)
        # From here the server owns a bound socket that only it can close, so
        # nothing may escape without closing it - not even `os.stat` failing.
        try:
            if cleanup_socket and path is not None and not path.startswith("\0"):
                try:
                    bound = os.stat(path)
                except FileNotFoundError:
                    pass
                else:
                    server._cleanup_path = path
                    server._cleanup_identity = (bound.st_dev, bound.st_ino)
            if start_serving:
                await server.start_serving()
        except BaseException:
            server.close()
            raise
        return server

    async def _bind_tcp(
        self,
        host: str | Sequence[str] | None,
        port: int | None,
        family: int,
        flags: int,
        reuse_address: bool | None,
        reuse_port: bool | None,
        keep_alive: bool | None,
    ) -> list[socket.socket]:
        hosts: Sequence[str | None]
        if host is None or isinstance(host, str):
            # An empty host means every interface, which is what a null host
            # resolves to; passing it through would ask for the host named "".
            hosts = [host or None]
        else:
            hosts = [entry or None for entry in host]
        if reuse_address is None:
            reuse_address = os.name == "posix"

        resolved: list[tuple[int, int, int, str, Any]] = []
        for entry in hosts:
            resolved += await self.getaddrinfo(entry, port, family=family, type=socket.SOCK_STREAM, flags=flags)

        sockets: list[socket.socket] = []
        try:
            # Hosts that resolve to the same address collapse to one socket -
            # repeating a host in the list is not a request to bind it twice.
            for af, kind, proto, _canon, address in dict.fromkeys(resolved):
                sock = socket.socket(af, kind, proto)
                sockets.append(sock)
                if reuse_address:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                if reuse_port:
                    _set_reuse_port(sock)
                if keep_alive:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                if af == socket.AF_INET6 and hasattr(socket, "IPPROTO_IPV6"):
                    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, True)
                sock.setblocking(False)
                sock.bind(address)
        except BaseException:
            for sock in sockets:
                sock.close()
            raise
        return sockets

    def _accept_connection(
        self, conn: socket.socket, protocol_factory: Callable[[], asyncio.BaseProtocol], server: Server
    ) -> None:
        if server._ssl is None:
            protocol = protocol_factory()
            self._attach_transport(conn, protocol, None, server)
            return
        self.create_task(self._accept_tls(conn, protocol_factory, server))

    async def _accept_tls(
        self, conn: socket.socket, protocol_factory: Callable[[], asyncio.BaseProtocol], server: Server
    ) -> None:
        try:
            await self._wrap_socket(
                conn,
                protocol_factory,
                server._ssl,
                None,
                True,
                server._ssl_handshake_timeout,
                server._ssl_shutdown_timeout,
                server,
            )
        except BaseException as exc:
            # Before descriptor adoption, the socket and server count are
            # still ours to release. After adoption, _wrap_socket closes the
            # transport and its close callback detaches from the server.
            if conn.fileno() != -1:
                conn.close()
                server._detach()
            elif isinstance(exc, (ConnectionError, TimeoutError)):
                return
            if isinstance(exc, Exception):
                self.call_exception_handler({"message": "Error completing a TLS handshake", "exception": exc})
                return
            raise

    # -- transport construction -------------------------------------------

    def _attach_transport(
        self,
        sock: socket.socket,
        protocol: asyncio.BaseProtocol,
        waiter: asyncio.Future[None] | None,
        server: Server | None,
    ) -> _zuvloop.Transport:
        extra = {
            "sockname": _safe_addr(sock.getsockname),
            "peername": _safe_addr(sock.getpeername),
            "family": sock.family,
            "type": sock.type,
            "proto": sock.proto,
        }
        kind = _zuvloop.KIND_PIPE if sock.family == _AF_UNIX else _zuvloop.KIND_TCP
        fd = sock.fileno()

        # anyio - and so httpx, Starlette and FastAPI - reaches for the raw socket
        # through get_extra_info("socket"). asyncio exposes the caller's own object
        # here and leaves it armed for the life of the transport, which callers that
        # passed `sock=` read back afterwards; a separate view detached from `sock`
        # would hand them a closed socket instead.
        extra["socket"] = trsock.TransportSocket(sock)
        transport = self._make_transport(fd, kind, protocol, waiter, extra, server)

        # libuv owns the descriptor from here. Disarm the socket on any later
        # failure and close the native transport, so ownership cannot be split.
        try:
            transport._adopt_socket_view(sock)
            if server is not None:
                server._attach(transport)
        except BaseException:
            sock.detach()
            transport.abort()
            raise
        return transport

    async def _wrap_socket(
        self,
        sock: socket.socket,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        ssl: _SSLArg,
        server_hostname: str | None,
        server_side: bool,
        ssl_handshake_timeout: float | None,
        ssl_shutdown_timeout: float | None,
        server: Server | None,
    ) -> tuple[asyncio.Transport, Any]:
        try:
            protocol = protocol_factory()
            waiter = self.create_future()
            if ssl:
                context = _resolve_context(ssl, server_side)
                driver: asyncio.BaseProtocol = sslproto.SSLProtocol(
                    self,
                    protocol,
                    context,
                    waiter,
                    server_side,
                    server_hostname,
                    ssl_handshake_timeout=ssl_handshake_timeout,  # type: ignore[arg-type]  # typeshed says int
                    ssl_shutdown_timeout=ssl_shutdown_timeout,
                )
                transport = self._attach_transport(sock, driver, None, server)
            else:
                driver = protocol
                transport = self._attach_transport(sock, driver, waiter, server)
        except BaseException:
            # Before native adoption, accepting the socket makes every setup
            # failure ours to close. After adoption the socket view is detached.
            # TLS server accepts have an outer owner that must also detach the
            # server count; leaving its live descriptor intact tells it to do both.
            if server is None and sock.fileno() != -1:
                sock.close()
            raise
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        if ssl:
            if not isinstance(driver, sslproto.SSLProtocol):  # pragma: no cover - internal TLS invariant
                raise RuntimeError("TLS setup did not create an SSL protocol")
            app_transport = driver._app_transport
            if not isinstance(app_transport, asyncio.Transport):  # pragma: no cover - CPython TLS invariant
                raise RuntimeError("TLS setup did not create an application transport")
            return app_transport, protocol
        return transport, protocol

    async def start_tls(
        self,
        transport: asyncio.WriteTransport,
        protocol: asyncio.BaseProtocol,
        sslcontext: ssl_module.SSLContext,
        *,
        server_side: bool = False,
        server_hostname: str | None = None,
        ssl_handshake_timeout: float | None = None,
        ssl_shutdown_timeout: float | None = None,
    ) -> asyncio.Transport:
        if not isinstance(sslcontext, ssl_module.SSLContext):
            raise TypeError(f"sslcontext is expected to be an instance of ssl.SSLContext, got {sslcontext!r}")
        if not isinstance(transport, asyncio.Transport):
            raise TypeError("transport must support both reading and writing")
        waiter = self.create_future()
        ssl_protocol = sslproto.SSLProtocol(
            self,
            protocol,
            sslcontext,
            waiter,
            server_side,
            server_hostname,
            call_connection_made=False,
            ssl_handshake_timeout=ssl_handshake_timeout,  # type: ignore[arg-type]  # typeshed says int
            ssl_shutdown_timeout=ssl_shutdown_timeout,
        )
        stream = transport
        stream.pause_reading()
        if server_side and isinstance(protocol, StreamReaderProtocol):
            stream_reader: _BufferedStreamReader | None = getattr(protocol, "_stream_reader", None)
            if stream_reader is not None and stream_reader._buffer:  # pragma: no branch - only data needs transfer
                ssl_protocol._incoming.write(stream_reader._buffer)  # type: ignore[attr-defined]
                stream_reader._buffer.clear()
                stream_reader._paused = False
        stream.set_protocol(ssl_protocol)
        connection_made_handle = self.call_soon(ssl_protocol.connection_made, stream)
        resume_reading_handle = self.call_soon(stream.resume_reading)
        try:
            await waiter
        except BaseException:
            connection_made_handle.cancel()
            resume_reading_handle.cancel()
            stream.close()
            raise
        app_transport = ssl_protocol._app_transport
        if not isinstance(app_transport, asyncio.Transport):  # pragma: no cover - CPython TLS invariant
            raise RuntimeError("TLS setup did not create an application transport")
        return app_transport

    # -- datagrams ---------------------------------------------------------

    async def create_datagram_endpoint(  # type: ignore[override]  # typeshed omits reuse_port
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        local_addr: _DatagramAddress | None = None,
        remote_addr: _DatagramAddress | None = None,
        *,
        family: int = 0,
        proto: int = 0,
        flags: int = 0,
        reuse_port: bool | None = None,
        allow_broadcast: bool | None = None,
        sock: socket.socket | None = None,
    ) -> tuple[asyncio.DatagramTransport, Any]:
        if sock is not None:
            if (
                local_addr is not None
                or remote_addr is not None
                or family
                or proto
                or flags
                or reuse_port
                or allow_broadcast
            ):
                raise ValueError("socket modifier keyword arguments can not be used when sock is specified")
            _check_socket(sock, socket.SOCK_DGRAM)
            if sys.platform == "win32":
                if sock.family == socket.AF_INET6:
                    try:
                        sock.getsockname()
                    except OSError as exc:
                        # Winsock reports WSAEINVAL on an unbound socket.
                        if exc.winerror != errno.WSAEINVAL:
                            raise
                        sock.bind(("::", 0))
            sock.setblocking(False)
            broadcast_addr = None
        else:
            sock, broadcast_addr = await self._bind_datagram(
                local_addr, remote_addr, family, proto, flags, reuse_port, allow_broadcast
            )

        try:
            protocol = protocol_factory()
            waiter = self.create_future()
            transport = self._attach_datagram(sock, protocol, broadcast_addr)
        except BaseException:
            # Until libuv adopts the descriptor, the socket is still ours.
            sock.close()
            raise

        def start_receiving() -> None:
            if waiter.done():
                return
            try:
                transport._start_receiving()
            except (OSError, MemoryError) as exc:
                waiter.set_exception(exc)
            else:
                waiter.set_result(None)

        self.call_soon(protocol.connection_made, transport)
        self.call_soon(start_receiving)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    async def _bind_datagram(
        self,
        local_addr: _DatagramAddress | None,
        remote_addr: _DatagramAddress | None,
        family: int,
        proto: int,
        flags: int,
        reuse_port: bool | None,
        allow_broadcast: bool | None,
    ) -> tuple[socket.socket, _ResolvedDatagramAddress | None]:
        if local_addr is None and remote_addr is None and not family:
            raise ValueError("unexpected address family")
        local = await self._resolve_datagram(local_addr, family, proto, flags | socket.AI_PASSIVE)
        remote = await self._resolve_datagram(remote_addr, family, proto, flags)
        first_error: OSError | None = None
        try:
            for key in local or remote or [(family, proto)]:
                if remote and key not in remote:
                    continue
                af, protocol = key
                sock = None
                try:
                    sock = socket.socket(af, socket.SOCK_DGRAM, protocol)
                    if reuse_port:
                        _set_reuse_port(sock)
                    if allow_broadcast:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                    sock.setblocking(False)
                    if local:
                        sock.bind(local[key])
                    # Connecting would filter out replies from individual broadcast recipients.
                    if remote and not allow_broadcast:
                        await self.sock_connect(sock, remote[key])
                    elif sys.platform == "win32":
                        # Windows libuv tries an IPv4 wildcard when receiving on an unbound socket.
                        if not local and af == socket.AF_INET6:
                            sock.bind(("::", 0))
                    return sock, remote.get(key) if allow_broadcast else None
                except BaseException as exc:
                    if sock is not None:
                        sock.close()
                    if not isinstance(exc, OSError):
                        raise
                    if first_error is None:
                        first_error = exc
            if first_error is not None:
                raise first_error
            raise ValueError("can not get address information")
        finally:
            # A failed attempt's traceback retains this frame even if a later attempt succeeds.
            del first_error

    async def _resolve_datagram(
        self, address: _DatagramAddress | None, family: int, proto: int, flags: int
    ) -> dict[tuple[int, int], _ResolvedDatagramAddress]:
        if address is None:
            return {}
        if family == _AF_UNIX:
            return {(family, proto): address}
        if not isinstance(address, tuple) or len(address) != 2:
            raise TypeError("string or tuple of (host, port) expected")
        infos: Sequence[_AddrInfo] = await self.getaddrinfo(
            address[0], address[1], family=family, type=socket.SOCK_DGRAM, proto=proto, flags=flags
        )
        if not infos:
            raise OSError("getaddrinfo() returned empty list")
        resolved: dict[tuple[int, int], _ResolvedDatagramAddress] = {}
        for af, _, protocol, _, addr in infos:
            resolved.setdefault((af, protocol), addr)
        return resolved

    def _attach_datagram(
        self, sock: socket.socket, protocol: asyncio.BaseProtocol, broadcast_addr: _ResolvedDatagramAddress | None
    ) -> _zuvloop.DatagramTransport:
        extra: dict[str, Any] = {
            "sockname": _safe_addr(sock.getsockname),
            "peername": _safe_addr(sock.getpeername),
            "family": sock.family,
            "type": sock.type,
            "proto": sock.proto,
        }
        fd = sock.fileno()

        # As on the stream path: the caller's own socket is what asyncio exposes,
        # and `create_datagram_endpoint(sock=...)` callers go on using it.
        extra["socket"] = trsock.TransportSocket(sock)
        transport = self._make_datagram_transport(
            fd, sock.family, extra["peername"] is not None, protocol, extra, broadcast_addr
        )
        try:
            transport._adopt_socket_view(sock)
        except BaseException:
            sock.detach()
            transport.abort()
            raise
        return transport

    async def subprocess_shell[ProtocolT: asyncio.BaseProtocol](
        self,
        protocol_factory: Callable[[], ProtocolT],
        cmd: str | bytes,
        *,
        stdin: Stdio = subprocess.PIPE,
        stdout: Stdio = subprocess.PIPE,
        stderr: Stdio = subprocess.PIPE,
        universal_newlines: bool = False,
        shell: bool = True,
        bufsize: int = 0,
        encoding: str | None = None,
        errors: str | None = None,
        text: bool | None = None,
        **kwargs: Any,
    ) -> tuple[asyncio.SubprocessTransport, ProtocolT]:
        if not isinstance(cmd, (bytes, str)):
            raise ValueError("cmd must be a string")
        _check_subprocess_text(universal_newlines, shell, bufsize, encoding, errors, text, expect_shell=True)
        protocol = protocol_factory()
        transport = await self._make_subprocess_transport(protocol, cmd, True, stdin, stdout, stderr, bufsize, **kwargs)
        return transport, protocol

    async def subprocess_exec[ProtocolT: asyncio.BaseProtocol](
        self,
        protocol_factory: Callable[[], ProtocolT],
        program: str | bytes,
        *args: str | bytes,
        stdin: Stdio = subprocess.PIPE,
        stdout: Stdio = subprocess.PIPE,
        stderr: Stdio = subprocess.PIPE,
        universal_newlines: bool = False,
        shell: bool = False,
        bufsize: int = 0,
        encoding: str | None = None,
        errors: str | None = None,
        text: bool | None = None,
        **kwargs: Any,
    ) -> tuple[asyncio.SubprocessTransport, ProtocolT]:
        _check_subprocess_text(universal_newlines, shell, bufsize, encoding, errors, text, expect_shell=False)
        popen_args = (program, *args)
        for arg in popen_args:
            if not isinstance(arg, (str, bytes)):
                raise TypeError(f"program arguments must be a bytes or text string, not {type(arg).__name__}")
        protocol = protocol_factory()
        transport = await self._make_subprocess_transport(
            protocol, popen_args, False, stdin, stdout, stderr, bufsize, **kwargs
        )
        return transport, protocol

    async def _make_subprocess_transport(
        self,
        protocol: asyncio.BaseProtocol,
        args: str | bytes | Sequence[str | bytes],
        shell: bool,
        stdin: Stdio,
        stdout: Stdio,
        stderr: Stdio,
        bufsize: int,
        **kwargs: Any,
    ) -> asyncio.SubprocessTransport:
        # asyncio's own transport drives the process; it needs `connect_read_pipe`
        # and `connect_write_pipe` from the loop, and those are native here. A
        # process is spawned once, so the readable implementation is worth more
        # than owning the fork.
        if not isinstance(protocol, asyncio.SubprocessProtocol):
            raise TypeError("protocol_factory must return a subprocess protocol")
        waiter = self.create_future()
        transport = _SubprocessTransport(
            self,
            protocol,
            args,
            shell,
            descriptor(stdin),
            descriptor(stdout),
            descriptor(stderr),
            bufsize,
            waiter=waiter,
            **kwargs,
        )
        try:
            await waiter
        except (SystemExit, KeyboardInterrupt):  # pragma: no cover - not raised by a spawn
            raise
        except BaseException:
            transport.close()
            await transport._wait()
            raise
        if not isinstance(transport, asyncio.SubprocessTransport):  # pragma: no cover - concrete base class
            raise RuntimeError("subprocess setup did not create a subprocess transport")
        return transport

    async def connect_read_pipe[ProtocolT: asyncio.BaseProtocol](
        self, protocol_factory: Callable[[], ProtocolT], pipe: _Pipe
    ) -> tuple[asyncio.ReadTransport, ProtocolT]:
        return await self._connect_pipe(protocol_factory, pipe, _zuvloop.KIND_PIPE)

    async def connect_write_pipe[ProtocolT: asyncio.BaseProtocol](
        self, protocol_factory: Callable[[], ProtocolT], pipe: _Pipe
    ) -> tuple[asyncio.WriteTransport, ProtocolT]:
        return await self._connect_pipe(protocol_factory, pipe, _zuvloop.KIND_PIPE_WRITE)

    async def _connect_pipe[ProtocolT: asyncio.BaseProtocol](
        self, protocol_factory: Callable[[], ProtocolT], pipe: _Pipe, kind: int
    ) -> tuple[_zuvloop.Transport, ProtocolT]:
        fd = pipe.fileno()
        pipe_stat = os.fstat(fd)
        mode = pipe_stat.st_mode
        if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode) or stat.S_ISCHR(mode)):
            raise ValueError("Pipe transport is only for pipes, sockets and character devices")
        os.set_blocking(fd, False)

        protocol = protocol_factory()
        waiter = self.create_future()
        extra = {"pipe": pipe}
        # The transport owns the descriptor from here; `pipe` keeps a duplicate
        # so that closing the transport closes exactly one of them.
        duplicate = os.dup(fd)
        try:
            transport = self._make_transport(duplicate, kind, protocol, waiter, extra, None)
        except BaseException:
            os.close(duplicate)
            raise
        transport._adopt_pipe(pipe)
        try:
            # A socket write pipe learns of the hangup by reading; `uv_pipe_open`
            # clears the readable flag on an `O_WRONLY` FIFO, so that one needs a
            # poll of its own. XNU and Solaris named FIFOs cannot provide this
            # notification: they either reject the read poll or report unread
            # data as a false hangup (CPython gh-145030). Character devices also
            # report no hangup at all. Windows polls sockets only, and its pipes
            # report the hangup through the write itself.
            named_fifo_without_close_event = (
                sys.platform in {"darwin", "ios", "tvos", "watchos", "sunos5"} and pipe_stat.st_nlink > 0
            )
            if (
                kind == _zuvloop.KIND_PIPE_WRITE
                and stat.S_ISFIFO(mode)
                and sys.platform != "win32"
                and not sys.platform.startswith("aix")
                and not named_fifo_without_close_event
            ):
                watch = _HangupWatch(self, pipe, fd, transport)
                transport._adopt_pipe(watch)
                watch.arm()
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol


class _HangupWatch:
    """Reports the peer closing the read end of a write pipe.

    The poll goes on the descriptor the transport kept rather than the duplicate
    libuv adopted, so the two never contend for one watcher. The transport adopts
    this object in place of the pipe, which puts `close()` on every teardown path
    the transport already has - dropping the poll before the pipe it watches.
    """

    __slots__ = ("_fd", "_loop", "_pipe", "_transport")

    def __init__(self, loop: ConnectionOperations, pipe: _Pipe, fd: int, transport: _zuvloop.Transport) -> None:
        self._loop = loop
        self._pipe = pipe
        self._fd = fd
        self._transport = transport

    def arm(self) -> None:
        self._loop.add_reader(self._fd, self._hangup)

    def close(self) -> None:
        self._loop.remove_reader(self._fd)
        self._pipe.close()

    def _hangup(self) -> None:
        # Dropping the watch here, rather than leaving it to close(), also marks
        # this callback cancelled should the loop already have it queued.
        self._loop.remove_reader(self._fd)
        buffered = self._transport.get_write_buffer_size()
        self._transport._force_close(BrokenPipeError() if buffered else None)


def _check_ssl_timeouts(ssl: _SSLArg, handshake: float | None, shutdown: float | None) -> None:
    if handshake is not None and not ssl:
        raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
    if shutdown is not None and not ssl:
        raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")


def _check_ssl_args(ssl: _SSLArg, server_hostname: str | None, host: str | None) -> str | None:
    if server_hostname is not None and not ssl:
        raise ValueError("server_hostname is only meaningful with ssl")
    if ssl and server_hostname is None:
        if not host:
            raise ValueError("You must set server_hostname when using ssl without a host")
        return host
    return server_hostname


def _resolve_context(ssl: _SSLArg, server_side: bool) -> ssl_module.SSLContext:
    if isinstance(ssl, ssl_module.SSLContext):
        return ssl
    return ssl_module.create_default_context()


def _check_server_ssl(ssl: _SSLArg) -> None:
    if ssl and not isinstance(ssl, ssl_module.SSLContext):
        raise ValueError("Server side ssl needs an SSLContext, not a bool")


def _check_socket(sock: socket.socket, kind: int, family: int | None = None) -> None:
    if sock.type != kind:
        raise ValueError(f"A {kind!r} socket was expected, got {sock!r}")
    if family is not None and sock.family != family:
        raise ValueError(f"A {family!r} socket was expected, got {sock!r}")


def _safe_addr(getter: Callable[[], Any]) -> Any:
    try:
        return getter()
    except OSError:
        return None


def _set_reuse_port(sock: socket.socket) -> None:
    if not hasattr(socket, "SO_REUSEPORT"):
        raise ValueError("reuse_port not supported by socket module")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)


def _check_subprocess_text(
    universal_newlines: bool,
    shell: bool,
    bufsize: int,
    encoding: str | None,
    errors: str | None,
    text: bool | None,
    *,
    expect_shell: bool,
) -> None:
    """Rejects the text-mode arguments a subprocess transport cannot honour."""
    if universal_newlines:
        raise ValueError("universal_newlines must be False")
    if shell is not expect_shell:
        raise ValueError(f"shell must be {expect_shell}")
    if bufsize != 0:
        raise ValueError("bufsize must be 0")
    if text:
        raise ValueError("text must be False")
    if encoding is not None:
        raise ValueError("encoding must be None")
    if errors is not None:
        raise ValueError("errors must be None")


class _SubprocessTransport(base_subprocess.BaseSubprocessTransport):
    """asyncio's subprocess transport, spawning through libuv.

    Everything it does with the child - the pipes, the protocol callbacks, the
    exit bookkeeping - is asyncio's. Only the spawn is replaced, and `Popen`
    reports the exit itself, so no child watcher is needed.
    """

    def send_signal(self, signal_number: int) -> None:
        # asyncio signals the pid directly, which can race a reaped pid onto a
        # new process. libuv holds the handle, so it signals the child it spawned
        # or nothing at all. An exited child is a no-op, as asyncio has it.
        if self.get_returncode() is not None:
            return
        self._check_proc()
        assert self._proc is not None
        try:
            self._proc.send_signal(signal_number)
        except ProcessLookupError:  # pragma: no cover - pid exit race
            pass

    def terminate(self) -> None:
        self.send_signal(signal.SIGTERM)

    def kill(self) -> None:
        self.send_signal(_SIGKILL)

    def _start(
        self,
        args: str | bytes | Sequence[str | bytes],
        shell: bool,
        stdin: Stdio,
        stdout: Stdio,
        stderr: Stdio,
        bufsize: int,
        **kwargs: Any,
    ) -> None:
        windows_verbatim = False
        # A shell spawn is the one handed a single command rather than a list.
        if isinstance(args, (str, bytes)):
            argv = ["/bin/sh", "-c", os.fsdecode(args)]
            if sys.platform == "win32":
                # CPython's choice of shell, made per spawn as it makes it.
                # `CreateProcess` does not search for a program it is given by
                # name, and a relative fallback would resolve against the working
                # directory.
                comspec = os.environ.get("ComSpec")
                if not comspec:
                    comspec = os.path.join(os.environ.get("SystemRoot", ""), "System32", "cmd.exe")
                    if not os.path.isabs(comspec):
                        raise FileNotFoundError("shell not found: neither %ComSpec% nor %SystemRoot% is set.")
                # cmd.exe has quoting rules of its own: hand it the command
                # exactly as CPython's subprocess would have written it, with
                # libuv's MSVCRT-style argv escaping switched off.
                argv = [comspec, "/c", f'"{os.fsdecode(args)}"']
                windows_verbatim = True
        else:
            argv = [os.fsdecode(arg) for arg in args]
        if not isinstance(self._loop, ConnectionOperations):  # pragma: no cover - constructed by this loop only
            raise RuntimeError("subprocess transport requires a zuvloop event loop")
        self._proc = Popen(  # type: ignore[assignment]  # a Popen-shaped object, not a Popen
            self._loop,
            argv,
            # Descriptors already; the base class's signature is what says otherwise.
            stdin=descriptor(stdin),
            stdout=descriptor(stdout),
            stderr=descriptor(stderr),
            windows_verbatim=windows_verbatim,
            on_exit=self._process_exited,
            **kwargs,
        )
