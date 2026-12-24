"""Listen addresses as Go writes them, and HTTP servers that listen on them,
shared by the coordinator and worker commands."""

import contextlib
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# How long a client may take to send its request, in seconds, as the Go
# server's ReadHeaderTimeout: a stalled one would hold a thread forever.
READ_TIMEOUT = 5.0


def grpc_address(addr: str) -> str:
    """Turns a Go listen address such as ":7070", every interface, into
    gRPC's "[::]:7070"; other addresses are unchanged."""
    return "[::]" + addr if addr.startswith(":") else addr


def http_address(addr: str) -> tuple[str, int]:
    """Splits a Go listen address such as ":8080" or "127.0.0.1:0" into a
    host and a port; an empty host means every interface. Removes brackets
    around an IPv6 host. Raises ValueError if the port is missing or cannot
    be parsed as an integer; port ranges are not checked here."""
    host, _, port = addr.rpartition(":")
    return host.strip("[]"), int(port)


class _Server(ThreadingHTTPServer):
    daemon_threads = True


class _Server6(_Server):
    """Listens on IPv6 and, for "::", on IPv4 too, as Go's net.Listen."""

    address_family = socket.AF_INET6

    def server_bind(self):
        """Binds IPv6, attempting to accept IPv4 on the same socket.
        Ignores OSError when enabling IPv4; bind errors propagate."""
        with contextlib.suppress(OSError):
            self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def serve_http(
    address: tuple[str, int], handler: type[BaseHTTPRequestHandler]
) -> ThreadingHTTPServer:
    """Serves handler at address, such as ("", 8080), on a daemon thread, and
    returns the server; port 0 picks a free one. An empty host means every
    interface, over IPv6 and IPv4, or IPv4 alone where the host has no IPv6; a
    host such as "::1" is IPv6. Stop it with shutdown and server_close. Raises
    OSError if it cannot listen."""
    host, port = address
    if ":" in host:
        srv = _Server6(address, handler)
    elif host:
        srv = _Server(address, handler)
    else:
        try:
            srv = _Server6(("::", port), handler)
        except OSError:
            srv = _Server(address, handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
