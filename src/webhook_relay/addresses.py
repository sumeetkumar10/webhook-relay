"""Decides which IP addresses the service may connect to. See PLAN.md section 7.8."""

from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network

type IpAddress = IPv4Address | IPv6Address

# From the IANA registries of special-purpose addresses, plus multicast. Our own list, because
# ipaddress.is_global accepts some of these, and which ones depends on the Python version.
_SPECIAL_IPV4 = tuple(
    IPv4Network(network)
    for network in (
        "0.0.0.0/8",  # this network
        "10.0.0.0/8",  # private
        "100.64.0.0/10",  # carrier-grade NAT
        "127.0.0.0/8",  # loopback
        "168.63.129.16/32",  # Azure platform services, reachable only from inside Azure
        "169.254.0.0/16",  # link-local, including cloud metadata
        "172.16.0.0/12",  # private
        "192.0.0.0/24",  # protocol assignments
        "192.0.2.0/24",  # documentation
        "192.88.99.0/24",  # 6to4 relays
        "192.168.0.0/16",  # private
        "198.18.0.0/15",  # benchmarks
        "198.51.100.0/24",  # documentation
        "203.0.113.0/24",  # documentation
        "224.0.0.0/4",  # multicast
        "240.0.0.0/4",  # reserved, including broadcast
    )
)
# All global unicast addresses are in here. Everything outside is refused, for example loopback,
# private, link-local, site-local, multicast, IPv4-compatible and segment routing (5f00::/16).
_GLOBAL_UNICAST_IPV6 = IPv6Network("2000::/3")
_SPECIAL_IPV6 = tuple(
    IPv6Network(network)
    for network in (
        "2001::/23",  # protocol assignments, including Teredo
        "2001:db8::/32",  # documentation
        "2002::/16",  # 6to4
        "3fff::/20",  # documentation
    )
)
_NAT64 = IPv6Network("64:ff9b::/96")


def is_public(address: IpAddress) -> bool:
    """Whether this is a globally routable unicast address.

    Python must agree as well, so a newer Python can only make this stricter.
    """
    if isinstance(address, IPv6Address):
        embedded = _embedded_ipv4(address)
        if embedded is None:
            return (
                address.is_global
                and address in _GLOBAL_UNICAST_IPV6
                and not any(address in network for network in _SPECIAL_IPV6)
            )
        address = embedded
    return address.is_global and not any(address in network for network in _SPECIAL_IPV4)


def _embedded_ipv4(address: IPv6Address) -> IPv4Address | None:
    """The IPv4 address that an IPv4-mapped or NAT64 address leads to."""
    if address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return IPv4Address(int(address) & 0xFFFFFFFF) if address in _NAT64 else None
