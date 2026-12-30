"""Decides which endpoint URLs are acceptable, and brings them into one normal form.

This checks only the text of a URL. Addresses are checked at delivery time, see PLAN.md section 7.8.
"""

import re
import unicodedata
from dataclasses import dataclass, field
from enum import StrEnum
from ipaddress import AddressValueError, IPv4Address, IPv6Address

import idna

from webhook_relay.errors import InvalidUrlError
from webhook_relay.models import MAX_URL_LENGTH

DEFAULT_PORTS = {"https": 443, "http": 80}
MAX_HOST_LENGTH = 253

# Our own split. The standard library's urlsplit silently drops some characters.
_URL = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*)://([^/?]*)(.*)", re.DOTALL)
_AUTHORITY = re.compile(r"(\[[^\]]*\]|[^:\[\]]*)(?::([1-9][0-9]{0,4}))?", re.DOTALL)
_LABEL = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")
_NUMBER = re.compile(r"[0-9]+|0x[0-9a-f]*")


@dataclass(frozen=True)
class Receiver:
    """A test receiver, by its normalised host and exact port."""

    host: str
    port: int


class Refusal(StrEnum):
    """Why the policy does not allow a well-formed URL."""

    SCHEME = "scheme"
    PORT = "port"


@dataclass(frozen=True)
class ParsedUrl:
    """A well-formed http or https URL in its normal form. Nothing here says it is allowed."""

    url: str = field(repr=False)
    scheme: str
    host: str
    # The port in the URL, or the default of its scheme.
    port: int


@dataclass(frozen=True)
class UrlPolicy:
    allowed_ports: frozenset[int]
    receiver_allowlist: frozenset[Receiver]

    def normalise(self, url: str) -> str:
        """Return the URL in the form to store, or raise InvalidUrlError."""
        parsed = parse_url(url)
        match self.refusal(parsed):
            case Refusal.SCHEME:
                raise InvalidUrlError("The URL must use https")
            case Refusal.PORT:
                raise InvalidUrlError("The port of the URL is not allowed")
        return parsed.url

    def is_test_receiver(self, parsed: ParsedUrl) -> bool:
        return Receiver(parsed.host, parsed.port) in self.receiver_allowlist

    def refusal(self, parsed: ParsedUrl) -> Refusal | None:
        """Checked at registration and again at every attempt, because settings can change."""
        if self.is_test_receiver(parsed):
            return None
        if parsed.scheme != "https":
            return Refusal.SCHEME
        return None if parsed.port in self.allowed_ports else Refusal.PORT


def parse_url(url: str) -> ParsedUrl:
    """Bring a URL into its normal form, or raise InvalidUrlError.

    Scheme and host change to their normal form. Port, path and query stay as they were sent.
    """
    _check_length(url)
    if any(_is_forbidden(character) for character in url):
        raise InvalidUrlError("The URL contains whitespace, control characters or backslashes")
    if "#" in url:
        raise InvalidUrlError("The URL must not have a fragment")
    parts = _URL.fullmatch(url)
    if parts is None:
        raise InvalidUrlError("The URL must start with https:// and a host")
    scheme, authority, path_and_query = parts[1].lower(), parts[2], parts[3]
    if scheme not in DEFAULT_PORTS:
        raise InvalidUrlError("The URL must use https")
    if "@" in authority:
        raise InvalidUrlError("The URL must not contain credentials")
    if not path_and_query.isascii():
        raise InvalidUrlError("Characters outside ASCII must be percent-encoded")
    host, port = _split_authority(authority)
    normalised = f"{scheme}://{host}{f':{port}' if port else ''}{path_and_query}"
    # Checked again, because an international host name can get longer.
    _check_length(normalised)
    return ParsedUrl(normalised, scheme, host, port or DEFAULT_PORTS[scheme])


def parse_receiver(text: str) -> Receiver:
    """Parse one host:port entry of the allowlist."""
    try:
        host, port = _split_authority(text)
    except InvalidUrlError:
        port = None
    if port is None:
        raise ValueError("every receiver must be written as host:port")
    return Receiver(host, port)


def _check_length(url: str) -> None:
    if len(url) > MAX_URL_LENGTH:
        raise InvalidUrlError(f"The URL must have at most {MAX_URL_LENGTH} characters")


def _is_forbidden(character: str) -> bool:
    return (
        character == "\\"
        or character.isspace()
        or unicodedata.category(character) in {"Cc", "Cf", "Cs"}
    )


def _split_authority(authority: str) -> tuple[str, int | None]:
    parts = _AUTHORITY.fullmatch(authority)
    if parts is None or (parts[2] is not None and int(parts[2]) > 65535):
        raise InvalidUrlError("The host or port of the URL is not valid")
    port = int(parts[2]) if parts[2] else None
    if not parts[1]:
        raise InvalidUrlError("The URL must have a host")
    return _normalise_host(parts[1]), port


def _normalise_host(host: str) -> str:
    if host.startswith("["):
        return _normalise_ipv6(host[1:-1])
    host = host.lower()
    if not host.isascii() or any(label.startswith("xn--") for label in host.split(".")):
        try:
            host = idna.encode(host, uts46=True, std3_rules=True).decode("ascii")
        except UnicodeError:  # the base class of all idna errors
            raise InvalidUrlError("The host of the URL is not valid") from None
    host = host.removesuffix(".")
    labels = host.split(".")
    if len(host) > MAX_HOST_LENGTH or not all(_LABEL.fullmatch(label) for label in labels):
        raise InvalidUrlError("The host of the URL is not valid")
    if _NUMBER.fullmatch(labels[-1]):
        # Many programs read such a host as an IPv4 address, for example 0x7f.1 or 2130706433.
        # Accept only the usual spelling, so that everyone reads the same address.
        try:
            return str(IPv4Address(host))
        except AddressValueError:
            raise InvalidUrlError("IPv4 addresses must have four decimal parts") from None
    return host


def _normalise_ipv6(address: str) -> str:
    if "%" in address:
        raise InvalidUrlError("IPv6 addresses must not have a zone")
    try:
        return f"[{IPv6Address(address).compressed}]"
    except AddressValueError:
        raise InvalidUrlError("The IPv6 address of the URL is not valid") from None
