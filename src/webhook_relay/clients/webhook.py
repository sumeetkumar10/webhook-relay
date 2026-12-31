"""The one HTTP client for requests to customers' URLs. See PLAN.md section 7.8.

The address is fixed in the network backend of httpcore. The backend is asked for a connection to
the hostname and connects to an address that was checked. The URL never changes, so the Host header,
SNI and the certificate check all keep using the hostname, and nothing resolves it a second time.
"""

import asyncio
import ssl
import time
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from ipaddress import ip_address
from pathlib import Path

import httpcore
import httpx

from webhook_relay.addresses import IpAddress, is_public
from webhook_relay.clients.resolver import ResolutionError, Resolver
from webhook_relay.models import ErrorType
from webhook_relay.url_policy import ParsedUrl, Refusal, UrlPolicy, parse_url

# After the status has arrived, the outcome is known. The rest is only politeness to the receiver.
MAX_BODY_SECONDS = 1.0

_REFUSALS = {Refusal.SCHEME: ErrorType.BLOCKED_SCHEME, Refusal.PORT: ErrorType.BLOCKED_PORT}


@dataclass(frozen=True)
class SendResult:
    """The outcome of one attempt. It succeeded exactly when there is no error type."""

    status_code: int | None
    error_type: ErrorType | None
    duration_ms: int
    # The raw values of every Retry-After header. Untrusted, so they are never logged or stored.
    retry_after: tuple[bytes, ...] = field(default=(), repr=False)


class _NotSentError(Exception):
    """The attempt ended before a connection was opened."""

    def __init__(self, error_type: ErrorType) -> None:
        super().__init__(error_type)
        self.error_type = error_type


class WebhookClient:
    def __init__(
        self,
        url_policy: UrlPolicy,
        resolver: Resolver,
        *,
        request_timeout_seconds: float,
        connect_timeout_seconds: float,
        max_response_bytes: int,
        receiver_ca_file: Path | None = None,
    ) -> None:
        self._url_policy = url_policy
        self._resolver = resolver
        self._request_timeout_seconds = request_timeout_seconds
        self._connect_timeout_seconds = connect_timeout_seconds
        self._max_response_bytes = max_response_bytes
        # trust_env=False, or SSL_CERT_FILE could replace the public authorities.
        self._public_tls = httpx.create_ssl_context(trust_env=False)
        # Only for receivers on the allowlist. The test authority is trusted for no other host.
        self._receiver_tls = httpx.create_ssl_context(trust_env=False)
        if receiver_ca_file is not None:
            self._receiver_tls.load_verify_locations(receiver_ca_file)

    async def post(self, url: str, headers: Mapping[str, str], body: bytes) -> SendResult:
        """Make one attempt. One deadline covers it from the DNS lookup to the end of the response.

        The status decides as soon as it has arrived. Whatever happens after that changes nothing.
        """
        started = time.perf_counter()
        exchange = _Exchange()
        error_type: ErrorType | None = None
        try:
            async with asyncio.timeout(self._request_timeout_seconds) as deadline:
                await self._send(exchange, deadline, url, headers, body)
        except _NotSentError as error:
            error_type = error.error_type
        except Exception as error:
            if exchange.status_code is None:
                error_type = _classify(error, exchange)
        if exchange.status_code is not None and not 200 <= exchange.status_code <= 299:
            error_type = ErrorType.HTTP_STATUS
        duration_ms = round((time.perf_counter() - started) * 1000)
        return SendResult(exchange.status_code, error_type, duration_ms, exchange.retry_after)

    async def _send(
        self,
        exchange: "_Exchange",
        deadline: asyncio.Timeout,
        url: str,
        headers: Mapping[str, str],
        body: bytes,
    ) -> None:
        parsed = parse_url(url)
        refusal = self._url_policy.refusal(parsed)
        if refusal is not None:
            raise _NotSentError(_REFUSALS[refusal])
        is_test_receiver = self._url_policy.is_test_receiver(parsed)
        addresses = await self._resolve(parsed)
        if not is_test_receiver and not all(is_public(address) for address in addresses):
            raise _NotSentError(ErrorType.BLOCKED_ADDRESS)
        backend = _PinnedBackend(exchange, parsed, addresses, self._connect_timeout_seconds)
        tls = self._receiver_tls if is_test_receiver else self._public_tls
        async with (
            # Neither proxies nor .netrc from the environment, no redirects, and no timeouts per
            # phase, because the deadline covers everything.
            httpx.AsyncClient(
                transport=_PinnedTransport(exchange, backend, tls),
                trust_env=False,
                follow_redirects=False,
                timeout=None,
            ) as client,
            client.stream(
                "POST",
                parsed.url,
                content=body,
                headers={
                    **headers,
                    "accept": "*/*",
                    "accept-encoding": "identity",
                    "connection": "close",
                    "content-type": "application/json",
                    "user-agent": "webhook-relay",
                },
            ) as response,
        ):
            await self._discard_body(response, deadline)

    async def _discard_body(self, response: httpx.Response, deadline: asyncio.Timeout) -> None:
        end = asyncio.get_running_loop().time() + MAX_BODY_SECONDS
        total_end = deadline.when()
        deadline.reschedule(end if total_end is None else min(end, total_end))
        received = 0
        # Raw, so that a small compressed body cannot turn into a huge one.
        async for chunk in response.aiter_raw():
            received += len(chunk)
            if received >= self._max_response_bytes:
                return

    async def _resolve(self, parsed: ParsedUrl) -> list[IpAddress]:
        host = parsed.host.strip("[]")
        try:
            return [ip_address(host)]
        except ValueError:
            pass
        try:
            return await self._resolver.resolve(host, parsed.port)
        except ResolutionError:
            raise _NotSentError(ErrorType.DNS_ERROR) from None


class _Exchange:
    """How far an attempt got."""

    connected = False
    status_code: int | None = None
    retry_after: tuple[bytes, ...] = ()


class _PinnedBackend(httpcore.AsyncNetworkBackend):
    """Opens connections only to addresses that were checked, whatever name it is asked for."""

    def __init__(
        self,
        exchange: _Exchange,
        parsed: ParsedUrl,
        addresses: Sequence[IpAddress],
        connect_timeout_seconds: float,
    ) -> None:
        self._exchange = exchange
        self._expected = (parsed.host.strip("[]"), parsed.port)
        self._addresses = addresses
        self._connect_timeout_seconds = connect_timeout_seconds
        self._network = httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - the signature is httpcore's
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        if (host, port) != self._expected:
            raise RuntimeError("httpcore asked for a connection to another host")
        failure: Exception = RuntimeError("There is no address to connect to")
        for address in self._addresses:
            try:
                stream = await self._network.connect_tcp(
                    str(address), port, self._connect_timeout_seconds, local_address, socket_options
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as error:
                failure = error
            else:
                self._exchange.connected = True
                return stream
        raise failure

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109 - the signature is httpcore's
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise RuntimeError("Unix sockets are not allowed")

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class _PinnedTransport(httpx.AsyncBaseTransport):
    """Hands requests to an httpcore pool with our backend.

    httpx's own transport has no public way to set the backend. The pool lives for one attempt, so a
    connection is never used for a second one.
    """

    def __init__(
        self, exchange: _Exchange, backend: httpcore.AsyncNetworkBackend, tls: ssl.SSLContext
    ) -> None:
        self._exchange = exchange
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=tls,
            max_connections=1,
            max_keepalive_connections=0,
            http1=True,
            http2=False,
            retries=0,
            network_backend=backend,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self._pool.handle_async_request(
            httpcore.Request(
                method=request.method,
                url=httpcore.URL(
                    scheme=request.url.raw_scheme,
                    host=request.url.raw_host,
                    port=request.url.port,
                    target=request.url.raw_path,
                ),
                headers=request.headers.raw,
                content=request.stream,
                extensions=request.extensions,
            )
        )
        # Noted here, because httpx still looks at the headers and may refuse them.
        self._exchange.status_code = response.status
        # From httpcore, because httpx joins repeated headers into one string.
        self._exchange.retry_after = tuple(
            value for name, value in response.headers if name.lower() == b"retry-after"
        )
        return httpx.Response(
            response.status, headers=response.headers, stream=_ResponseStream(response)
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


class _ResponseStream(httpx.AsyncByteStream):
    def __init__(self, response: httpcore.Response) -> None:
        self._response = response

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._response.aiter_stream():
            yield chunk

    async def aclose(self) -> None:
        await self._response.aclose()


def _classify(error: Exception, exchange: _Exchange) -> ErrorType:
    """Name a failure without a status. Raises everything that is not the receiver's doing."""
    match error:
        case TimeoutError():
            return ErrorType.TIMEOUT
        case httpcore.ConnectError() | httpcore.ConnectTimeout() if exchange.connected:
            return ErrorType.TLS_ERROR
        case httpcore.ConnectTimeout():
            return ErrorType.TIMEOUT
        case httpcore.ConnectError():
            return ErrorType.CONNECT_ERROR
        case httpcore.ReadError() | httpcore.WriteError():
            return ErrorType.CONNECTION_LOST
        case httpcore.RemoteProtocolError():
            # Without an underlying parser error, the receiver closed the connection.
            malformed = error.__context__ is not None
            return ErrorType.INVALID_RESPONSE if malformed else ErrorType.CONNECTION_LOST
    raise error
