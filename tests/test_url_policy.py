import pytest

from webhook_relay.errors import InvalidUrlError
from webhook_relay.url_policy import Receiver, UrlPolicy, parse_receiver

DEFAULT = UrlPolicy(frozenset({443}), frozenset())
EXTRA_PORT = UrlPolicy(frozenset({443, 8443}), frozenset())
WITH_RECEIVER = UrlPolicy(frozenset({443}), frozenset({Receiver("receiver.test", 8080)}))


def url_of_length(length: int) -> str:
    start = "https://example.com/"
    return start + "p" * (length - len(start))


@pytest.mark.parametrize(
    ("url", "stored"),
    [
        ("https://example.com", "https://example.com"),
        ("https://example.com:443/hook", "https://example.com:443/hook"),
        ("https://example.com?a=1", "https://example.com?a=1"),
        # Scheme and host are normalised. Path and query are not.
        ("HTTPS://Example.COM/Path?Q=%7e&q=A", "https://example.com/Path?Q=%7e&q=A"),
        ("https://example.com/a//b/../c?@:x", "https://example.com/a//b/../c?@:x"),
        ("https://example.com./hook", "https://example.com/hook"),
        ("https://r1---sn-a.example.com/", "https://r1---sn-a.example.com/"),
        ("https://bücher.example/", "https://xn--bcher-kva.example/"),
        ("https://BÜCHER.example/", "https://xn--bcher-kva.example/"),
        ("https://xn--bcher-kva.example/", "https://xn--bcher-kva.example/"),
        ("https://例え。jp/", "https://xn--r8jz45g.jp/"),
        # Only the last label decides whether a host is meant as an IPv4 address.
        ("https://127.example/", "https://127.example/"),
        # Private addresses are syntactically fine. Addresses are checked at delivery.
        ("https://192.0.2.10/", "https://192.0.2.10/"),
        ("https://127.0.0.1/", "https://127.0.0.1/"),
        ("https://１９２.0.2.10/", "https://192.0.2.10/"),
        ("https://[2001:DB8:0:0::1]/", "https://[2001:db8::1]/"),
        ("https://[::1]:443/", "https://[::1]:443/"),
        (url_of_length(2048), url_of_length(2048)),
    ],
)
def test_accepted(url: str, stored: str) -> None:
    assert DEFAULT.normalise(url) == stored
    assert DEFAULT.normalise(stored) == stored


@pytest.mark.parametrize(
    "url",
    [
        # Scheme
        "http://example.com/",
        "http://example.com:443/",
        "ftp://example.com/",
        "file:///etc/passwd",
        "javascript:alert(1)",
        "//example.com/",
        "example.com",
        "https:example.com",
        "https:/example.com",
        "",
        # Host
        "https://",
        "https:///path",
        "https://:443/",
        "https://?query",
        "https://.",
        "https://a..b/",
        "https://.example.com/",
        "https://example.com../",
        "https://-example.com/",
        "https://under_score.example.com/",
        "https://exa%6dple.com/",
        f"https://{'a' * 64}.com/",
        f"https://{'a.' * 127}com/",
        "https://xn--a.example/",
        "https://exam＠ple.com/",
        # Credentials and fragment
        "https://user@example.com/",
        "https://user:password@example.com/",
        "https://@example.com/",
        "https://example.com/#fragment",
        "https://example.com/#",
        "https://example.com#@other.example/",
        # Port
        "https://example.com:8443/",
        "https://example.com:80/",
        "https://example.com:22/",
        "https://example.com:/",
        "https://example.com:0/",
        "https://example.com:0443/",
        "https://example.com:65536/",
        "https://example.com:99999999/",
        "https://example.com:+443/",
        "https://example.com:４４３/",
        "https://example.com:443:443/",
        # Unusual spellings of IPv4 addresses
        "https://2130706433/",
        "https://0x7f000001/",
        "https://0x7F.1/",
        "https://0x7f.0.0.0x1/",
        "https://127.1/",
        "https://127.0.1/",
        "https://0177.0.0.1/",
        "https://127.0.0.01/",
        "https://127.0.0.1.1/",
        "https://256.0.0.1/",
        "https://example.0x/",
        "https://１２７.1/",
        "https://127。1/",
        # IPv6
        "https://[fe80::1%eth0]/",
        "https://[fe80::1%25eth0]/",
        "https://[::1/",
        "https://::1/",
        "https://[]/",
        "https://[v1.x]/",
        "https://[127.0.0.1]/",
        "https://[::1]x/",
        # Characters that parsers treat differently
        " https://example.com/",
        "https://example.com/ ",
        "https://example.com/a b",
        "https://exa\tmple.com/",
        "https://example.com/\n",
        "https://example.com/\r\nHost: other",
        "https://example.com/\x00",
        "https://example.com/\x7f",
        "https://example.com/\u00a0",
        "https://example.com\u2028/",
        "https://exam\u200bple.com/",
        "https://example.com\\@other.example/",
        "https:\\\\example.com/",
        "https://example.com/é",
        "https://example.com/?q=é",
        url_of_length(2049),
    ],
)
def test_rejected(url: str) -> None:
    with pytest.raises(InvalidUrlError) as caught:
        DEFAULT.normalise(url)
    # The message is a fixed text that does not repeat the host, credentials or path.
    for part in ("example", "user", "password", "passwd", "127", "fe80"):
        assert part not in str(caught.value)


def test_length_is_checked_again_after_normalisation() -> None:
    url = "https://bücher.example/"
    url += "p" * (2048 - len(url))
    assert len(url) == 2048
    with pytest.raises(InvalidUrlError, match="2048"):
        DEFAULT.normalise(url)


def test_configured_extra_port() -> None:
    assert EXTRA_PORT.normalise("https://example.com:8443/") == "https://example.com:8443/"
    assert EXTRA_PORT.normalise("https://example.com/") == "https://example.com/"
    for url in ("https://example.com:8444/", "http://example.com:8443/"):
        with pytest.raises(InvalidUrlError):
            EXTRA_PORT.normalise(url)


def test_443_can_be_removed_from_the_allowed_ports() -> None:
    policy = UrlPolicy(frozenset({8443}), frozenset())
    with pytest.raises(InvalidUrlError, match="port"):
        policy.normalise("https://example.com/")


@pytest.mark.parametrize(
    "url",
    [
        "http://receiver.test:8080/hook",
        "https://receiver.test:8080/hook",
        "http://RECEIVER.test.:8080/hook",
        "https://receiver.test/hook",
    ],
)
def test_allowlisted_receiver_is_accepted(url: str) -> None:
    WITH_RECEIVER.normalise(url)


@pytest.mark.parametrize(
    "url",
    [
        "http://receiver.test:8081/",
        "https://receiver.test:8081/",
        "http://receiver.test/",
        "http://receiver.test:443/",
        "http://other.test:8080/",
        "http://sub.receiver.test:8080/",
        "ftp://receiver.test:8080/",
        "http://user:password@receiver.test:8080/",
        "http://receiver.test:8080/#fragment",
    ],
)
def test_allowlist_matches_only_the_exact_host_and_port(url: str) -> None:
    with pytest.raises(InvalidUrlError):
        WITH_RECEIVER.normalise(url)


def test_allowlist_is_needed_for_http() -> None:
    with pytest.raises(InvalidUrlError):
        DEFAULT.normalise("http://receiver.test:8080/hook")


def test_allowlisted_port_80_matches_http_without_a_port() -> None:
    policy = UrlPolicy(frozenset({443}), frozenset({Receiver("receiver.test", 80)}))
    assert policy.normalise("http://receiver.test/") == "http://receiver.test/"


def test_parse_receiver() -> None:
    assert parse_receiver("Receiver.TEST.:8080") == Receiver("receiver.test", 8080)
    assert parse_receiver("[0:0::1]:8080") == Receiver("[::1]", 8080)
    for text in (
        "receiver.test",
        "receiver.test:",
        ":8080",
        "http://receiver.test:8080",
        "0x7f.1:1",
    ):
        with pytest.raises(ValueError, match="host:port"):
            parse_receiver(text)
