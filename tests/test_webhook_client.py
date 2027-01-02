import asyncio
import gzip
import time
from collections.abc import Callable
from ipaddress import ip_address
from pathlib import Path

import httpcore
import httpx
import pytest
from receivers import FakeDns, Request, answer, running_receiver

from loadtest.certificates import TestAuthority
from webhook_relay.clients import webhook
from webhook_relay.clients.resolver import ResolutionError, Resolver
from webhook_relay.clients.webhook import WebhookClient
from webhook_relay.models import ErrorType
from webhook_relay.url_policy import Receiver, UrlPolicy, parse_url

HOST = "receiver.test"
# Belongs to nobody we contact: the network fixture sends every connection to this machine.
PUBLIC = "93.184.215.14"


@pytest.fixture
def dns(monkeypatch: pytest.MonkeyPatch) -> FakeDns:
    return FakeDns(monkeypatch)


@pytest.fixture(scope="module")
def authority(tmp_path_factory: pytest.TempPathFactory) -> TestAuthority:
    return TestAuthority(tmp_path_factory.mktemp("certificates"))


@pytest.fixture
def network(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Lists the addresses that are connected to, and sends all connections to 127.0.0.1."""
    connected: list[str] = []
    real = httpcore.AnyIOBackend.connect_tcp

    async def connect_tcp(
        self: httpcore.AnyIOBackend, host: str, *args: object
    ) -> httpcore.AsyncNetworkStream:
        connected.append(host)
        # The arguments are only passed on.
        return await real(self, "127.0.0.1", *args)  # type: ignore[arg-type]

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", connect_tcp)
    return connected


def make_client(
    *receivers: Receiver,
    ports: tuple[int, ...] = (443,),
    ca_file: Path | None = None,
    request_timeout: float = 5.0,
    connect_timeout: float = 2.0,
    max_response_bytes: int = 65536,
) -> WebhookClient:
    return WebhookClient(
        UrlPolicy(frozenset(ports), frozenset(receivers)),
        Resolver(4),
        request_timeout_seconds=request_timeout,
        connect_timeout_seconds=connect_timeout,
        max_response_bytes=max_response_bytes,
        receiver_ca_file=ca_file,
    )


async def test_the_address_is_fixed_and_the_hostname_is_kept(
    dns: FakeDns, authority: TestAuthority
) -> None:
    """The contract with httpcore. If its backend is no longer asked, DNS would be used again."""
    dns.set(HOST, ["127.0.0.1"], [])
    async with running_receiver(answer(200), tls=authority.server_tls(HOST)) as receiver:
        client = make_client(Receiver(HOST, receiver.port), ca_file=authority.ca_file)
        url = f"https://{HOST}:{receiver.port}/hook?a=1"
        result = await client.post(url, {"webhook-id": "evt_1"}, b'{ "a": 1 }')
    assert (result.status_code, result.error_type) == (200, None)
    assert receiver.server_names == [HOST]
    (request,) = receiver.requests
    assert request.line == "POST /hook?a=1 HTTP/1.1"
    assert request.headers == {
        "host": f"{HOST}:{receiver.port}",
        "webhook-id": "evt_1",
        "accept": "*/*",
        "accept-encoding": "identity",
        "connection": "close",
        "content-type": "application/json",
        "user-agent": "webhook-relay",
        "content-length": "10",
    }
    assert request.body == b'{ "a": 1 }'
    assert dns.lookups == [HOST]


async def test_dns_that_changes_between_lookups(dns: FakeDns) -> None:
    """The second answer leads to an internal service, which must never see the request."""
    dns.set(HOST, ["127.0.0.1"], ["127.0.0.2"])
    async with (
        running_receiver(answer(200)) as receiver,
        running_receiver(answer(200), host="127.0.0.2", port=receiver.port) as internal,
    ):
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert internal.connections == 0
    assert (result.status_code, receiver.connections) == (200, 1)
    assert dns.lookups == [HOST]


async def test_retry_after_is_handed_on_as_it_came() -> None:
    headers = ["Retry-After: 5", "retry-after: -7", "RETRY-AFTER: " + "9" * 5000]
    async with running_receiver(answer(503, headers)) as receiver:
        client = make_client(Receiver("127.0.0.1", receiver.port))
        result = await client.post(f"http://127.0.0.1:{receiver.port}/", {}, b"{}")
    assert (result.status_code, result.error_type) == (503, ErrorType.HTTP_STATUS)
    assert result.retry_after == (b"5", b"-7", b"9" * 5000)
    assert "999" not in repr(result)


@pytest.mark.parametrize(
    "answers",
    [["127.0.0.1"], [PUBLIC, "10.0.0.1"], ["10.0.0.1", PUBLIC], [PUBLIC, "::1"], ["fd00::1"]],
)
async def test_any_private_answer_blocks_the_attempt(
    dns: FakeDns, network: list[str], answers: list[str]
) -> None:
    dns.set("customer.example", answers)
    result = await make_client().post("https://customer.example/", {}, b"{}")
    assert (result.status_code, result.error_type) == (None, ErrorType.BLOCKED_ADDRESS)
    assert network == []


@pytest.mark.parametrize("host", ["127.0.0.1", "169.254.169.254", "[::1]", "[::ffff:10.0.0.1]"])
async def test_private_address_in_the_url(dns: FakeDns, network: list[str], host: str) -> None:
    result = await make_client().post(f"https://{host}/", {}, b"{}")
    assert result.error_type is ErrorType.BLOCKED_ADDRESS
    assert (network, dns.lookups) == ([], [])


async def test_a_public_host_needs_a_public_authority(
    dns: FakeDns, network: list[str], authority: TestAuthority
) -> None:
    """The test authority is configured, but trusted only for receivers on the allowlist."""
    dns.set("customer.example", [PUBLIC])
    tls = authority.server_tls("customer.example")
    async with running_receiver(answer(200), tls=tls) as receiver:
        url = f"https://customer.example:{receiver.port}/"
        other = make_client(
            Receiver(HOST, receiver.port), ports=(receiver.port,), ca_file=authority.ca_file
        )
        refused = await other.post(url, {}, b"{}")
        assert (refused.status_code, refused.error_type) == (None, ErrorType.TLS_ERROR)
        assert receiver.requests == []
        allowlisted = make_client(
            Receiver("customer.example", receiver.port), ca_file=authority.ca_file
        )
        assert (await allowlisted.post(url, {}, b"{}")).status_code == 200
    # Both really tried the checked address.
    assert network == [PUBLIC, PUBLIC]


async def test_certificate_for_another_hostname(dns: FakeDns, authority: TestAuthority) -> None:
    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(answer(200), tls=authority.server_tls("other.test")) as receiver:
        client = make_client(Receiver(HOST, receiver.port), ca_file=authority.ca_file)
        result = await client.post(f"https://{HOST}:{receiver.port}/", {}, b"{}")
    assert result.error_type is ErrorType.TLS_ERROR
    assert receiver.requests == []


async def test_environment_cannot_replace_the_authorities(
    dns: FakeDns, authority: TestAuthority, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SSL_CERT_FILE", str(authority.ca_file))
    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(answer(200), tls=authority.server_tls(HOST)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"https://{HOST}:{receiver.port}/", {}, b"{}")
    assert result.error_type is ErrorType.TLS_ERROR


async def test_the_next_address_is_tried(dns: FakeDns) -> None:
    dns.set(HOST, ["127.0.0.3", "127.0.0.1"])
    async with running_receiver(answer(200)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (result.status_code, receiver.connections) == (200, 1)


async def test_redirects_are_not_followed(dns: FakeDns) -> None:
    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(answer(200)) as target:
        for location in (f"http://{HOST}:{target.port}/", "http://[broken", "\x01"):
            respond = answer(302, [f"Location: {location}"])
            async with running_receiver(respond) as receiver:
                client = make_client(Receiver(HOST, receiver.port), Receiver(HOST, target.port))
                result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
            if location != "\x01":  # not a valid header at all
                assert (result.status_code, result.error_type) == (302, ErrorType.HTTP_STATUS)
            assert result.error_type is not None
    assert target.connections == 0


async def test_environment_adds_neither_proxy_nor_credentials(
    dns: FakeDns, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dns.set(HOST, ["127.0.0.1"])
    netrc = tmp_path / "netrc"
    netrc.write_text(f"machine {HOST} login someone password something\n")
    monkeypatch.setenv("NETRC", str(netrc))
    async with running_receiver(answer(200)) as proxy, running_receiver(answer(200)) as receiver:
        for name in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "ALL_PROXY", "all_proxy"):
            monkeypatch.setenv(name, f"http://127.0.0.1:{proxy.port}")
        client = make_client(Receiver(HOST, receiver.port))
        await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (proxy.connections, receiver.connections) == (0, 1)
    assert "authorization" not in receiver.requests[0].headers


async def test_port_and_scheme_are_checked_again(dns: FakeDns) -> None:
    """The settings became stricter after the endpoint was registered."""
    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(answer(200)) as receiver:
        port = receiver.port
        client = make_client(Receiver(HOST, port + 1 if port < 65535 else port - 1))
        by_port = await client.post(f"https://{HOST}:{port}/", {}, b"{}")
        by_scheme = await client.post(f"http://{HOST}:{port}/", {}, b"{}")
    assert by_port.error_type is ErrorType.BLOCKED_PORT
    assert by_scheme.error_type is ErrorType.BLOCKED_SCHEME
    assert (receiver.connections, dns.lookups) == (0, [])


@pytest.mark.parametrize(
    ("status", "error_type"),
    [
        (200, None),
        (299, None),
        (300, ErrorType.HTTP_STATUS),
        (404, ErrorType.HTTP_STATUS),
        (410, ErrorType.HTTP_STATUS),
        (500, ErrorType.HTTP_STATUS),
    ],
)
async def test_the_status_decides(dns: FakeDns, status: int, error_type: ErrorType | None) -> None:
    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(answer(status)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (result.status_code, result.error_type) == (status, error_type)
    assert 0 <= result.duration_ms < 5000


async def send_slowly(writer: asyncio.StreamWriter, data: bytes) -> None:
    for byte in data:
        writer.write(bytes([byte]))
        await writer.drain()
        await asyncio.sleep(0.05)


async def test_total_deadline_with_one_byte_at_a_time(dns: FakeDns) -> None:
    async def respond(_: Request, writer: asyncio.StreamWriter) -> None:
        await send_slowly(writer, b"HTTP/1.1 200 OK\r\nX-Slow: " + b"x" * 1000)

    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(respond) as receiver:
        client = make_client(Receiver(HOST, receiver.port), request_timeout=0.5)
        started = time.perf_counter()
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
        elapsed = time.perf_counter() - started
    assert (result.status_code, result.error_type) == (None, ErrorType.TIMEOUT)
    assert 0.4 < elapsed < 1.5


@pytest.mark.parametrize(
    ("request_timeout", "shortest", "longest"),
    [
        # One more second after the status, although 10 seconds are allowed in total.
        (10.0, 0.9, 2.0),
        # Never past the total deadline.
        (0.4, 0.3, 0.9),
    ],
)
@pytest.mark.parametrize("status", [200, 500])
async def test_slow_body_does_not_change_the_outcome(
    dns: FakeDns, request_timeout: float, shortest: float, longest: float, status: int
) -> None:
    async def respond(_: Request, writer: asyncio.StreamWriter) -> None:
        writer.write(f"HTTP/1.1 {status} Test\r\nContent-Length: 1000\r\n\r\n".encode())
        await send_slowly(writer, b"x" * 1000)

    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(respond) as receiver:
        client = make_client(Receiver(HOST, receiver.port), request_timeout=request_timeout)
        started = time.perf_counter()
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
        elapsed = time.perf_counter() - started
    assert result.status_code == status
    assert result.error_type is (None if status == 200 else ErrorType.HTTP_STATUS)
    assert shortest < elapsed < longest


async def test_reading_stops_at_the_limit(dns: FakeDns) -> None:
    sent = 0

    async def respond(_: Request, writer: asyncio.StreamWriter) -> None:
        nonlocal sent
        writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
        while True:
            writer.write(b"x" * 65536)
            await writer.drain()
            sent += 65536

    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(respond) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        started = time.perf_counter()
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
        elapsed = time.perf_counter() - started
    assert (result.status_code, result.error_type) == (200, None)
    # The limit ended it, not the time. The rest is what fits into the socket buffers.
    assert elapsed < webhook.MAX_BODY_SECONDS / 2
    assert sent < 20 * 1024 * 1024


async def test_compressed_body_is_not_unpacked(
    dns: FakeDns, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise AssertionError("The body was unpacked")

    monkeypatch.setattr(httpx.Response, "aiter_bytes", fail)
    monkeypatch.setattr(httpx.Response, "_get_content_decoder", fail)
    dns.set(HOST, ["127.0.0.1"])
    body = gzip.compress(b"0" * 1_000_000)
    async with running_receiver(answer(200, ["Content-Encoding: gzip"], body)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (result.status_code, result.error_type) == (200, None)


def raw(data: bytes) -> Callable[[Request, asyncio.StreamWriter], "asyncio.Future[None]"]:
    async def respond(_: Request, writer: asyncio.StreamWriter) -> None:
        writer.write(data)
        await writer.drain()

    return lambda request, writer: asyncio.ensure_future(respond(request, writer))


@pytest.mark.parametrize(
    ("data", "error_type"),
    [
        (b"", ErrorType.CONNECTION_LOST),
        (b"this is not HTTP\r\n\r\n", ErrorType.INVALID_RESPONSE),
        (b"HTTP/1.1 200 OK\r\nX-Big: " + b"x" * 200_000, ErrorType.INVALID_RESPONSE),
    ],
)
async def test_broken_responses(dns: FakeDns, data: bytes, error_type: ErrorType) -> None:
    dns.set(HOST, ["127.0.0.1"])
    async with running_receiver(raw(data)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (result.status_code, result.error_type) == (None, error_type)


async def test_body_cut_off_after_the_status_is_a_success(dns: FakeDns) -> None:
    dns.set(HOST, ["127.0.0.1"])
    data = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort"
    async with running_receiver(raw(data)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (result.status_code, result.error_type) == (200, None)


async def test_name_without_an_address(dns: FakeDns, network: list[str]) -> None:
    result = await make_client().post("https://unknown.example/", {}, b"{}")
    assert result.error_type is ErrorType.DNS_ERROR
    assert network == []


async def test_connection_refused(dns: FakeDns) -> None:
    dns.set(HOST, ["127.0.0.3"])
    async with running_receiver(answer(200)) as receiver:
        client = make_client(Receiver(HOST, receiver.port))
        result = await client.post(f"http://{HOST}:{receiver.port}/", {}, b"{}")
    assert (result.status_code, result.error_type) == (None, ErrorType.CONNECT_ERROR)


async def test_connecting_takes_too_long(dns: FakeDns, monkeypatch: pytest.MonkeyPatch) -> None:
    async def hang(*_: object) -> None:
        raise httpcore.ConnectTimeout

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", hang)
    dns.set("customer.example", [PUBLIC, "8.8.8.8"])
    result = await make_client().post("https://customer.example/", {}, b"{}")
    assert result.error_type is ErrorType.TIMEOUT


async def test_unexpected_errors_are_not_hidden(
    dns: FakeDns, monkeypatch: pytest.MonkeyPatch
) -> None:
    """They are our mistakes, not a result of the receiver."""

    async def fail(*_: object) -> None:
        raise ZeroDivisionError

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", fail)
    dns.set("customer.example", [PUBLIC])
    with pytest.raises(ZeroDivisionError):
        await make_client().post("https://customer.example/", {}, b"{}")


async def test_hanging_lookups_are_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    running = 0
    highest = 0

    def look_up(*_: object) -> list[object]:
        nonlocal running, highest
        running += 1
        highest = max(highest, running)
        time.sleep(0.2)
        running -= 1
        return []

    monkeypatch.setattr("webhook_relay.clients.resolver._look_up", look_up)
    resolver = Resolver(2)
    # The first two callers give up at once, but their threads go on and keep their places.
    for _ in range(2):
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await resolver.resolve("slow.example", 443)
    results = await asyncio.gather(
        *(resolver.resolve("slow.example", 443) for _ in range(4)), return_exceptions=True
    )
    assert [type(result) for result in results] == [ResolutionError] * 4
    assert highest == 2


@pytest.mark.parametrize(
    "url",
    [
        "https://r1---sn-a.example.com/",
        "https://bücher.example/a//b/../c?Q=%7e&q=A",
        "https://192.0.2.10/",
        "https://[2001:DB8:0:0::1]:8443/",
        "https://example.com?a={b}|c",
    ],
)
def test_httpx_reads_urls_like_our_policy(url: str) -> None:
    parsed = parse_url(url)
    seen = httpx.URL(parsed.url)
    assert seen.raw_host.decode() == parsed.host.strip("[]")
    assert (seen.port or 443) == parsed.port


async def test_unexpected_lookup_errors_give_their_place_back(dns: FakeDns) -> None:
    """Every caller gets an answer, and three errors do not use up two places."""
    dns.set("broken.example", ["not an address"])
    dns.set("good.example", ["8.8.8.8"])
    resolver = Resolver(2)
    for _ in range(3):
        # The error itself, and neither a ResolutionError nor a wait until the deadline.
        with pytest.raises(ValueError, match="not an address"):
            async with asyncio.timeout(2):
                await resolver.resolve("broken.example", 443)
    async with asyncio.timeout(2):
        assert await resolver.resolve("good.example", 443) == [ip_address("8.8.8.8")]


async def test_unexpected_lookup_error_is_not_a_dns_error(dns: FakeDns, network: list[str]) -> None:
    dns.set("broken.example", ["not an address"])
    with pytest.raises(ValueError, match="not an address"):
        await make_client(request_timeout=2).post("https://broken.example/", {}, b"{}")
    assert network == []
