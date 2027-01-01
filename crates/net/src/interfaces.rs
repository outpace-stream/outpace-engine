//! Addresses of this machine's network adapters, for clients that build links to it.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Where a TCP listener accepts connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bound {
    pub address: SocketAddr,
    /// `IPV6_V6ONLY`, which the system sets by default on Windows, the BSDs and some Linux
    /// configurations: a `[::]` listener then takes no IPv4 connections.
    pub ipv6_only: bool,
}

impl Bound {
    pub fn of(listener: &tokio::net::TcpListener) -> std::io::Result<Self> {
        let address = listener.local_addr()?;
        Ok(Self {
            address,
            ipv6_only: address.is_ipv6() && socket2::SockRef::from(listener).only_v6()?,
        })
    }
}

/// One address of an adapter that is up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterfaceAddress {
    pub interface: String,
    pub address: IpAddr,
    pub prefix_length: u8,
}

/// Most addresses reported; a host with many container bridges stays bounded.
const MAX_ADDRESSES: usize = 64;

/// The adapter addresses `bound` accepts connections on, other than
/// loopback and link-local ones. An IPv4 wildcard covers IPv4 addresses. An IPv6 wildcard covers
/// both families unless it is IPv6 only. Empty when the system can't list its adapters.
pub fn reachable_addresses(bound: Bound) -> Vec<InterfaceAddress> {
    let interfaces = if_addrs::get_if_addrs().unwrap_or_default();
    let all = interfaces
        .into_iter()
        .filter(|interface| interface.is_oper_up())
        .map(|interface| InterfaceAddress {
            address: interface.ip(),
            prefix_length: match &interface.addr {
                if_addrs::IfAddr::V4(v4) => v4.prefixlen,
                if_addrs::IfAddr::V6(v6) => v6.prefixlen,
            },
            interface: interface.name,
        });
    select(bound, all)
}

fn select(bound: Bound, all: impl Iterator<Item = InterfaceAddress>) -> Vec<InterfaceAddress> {
    // `::ffff:0.0.0.0` is the IPv4 wildcard.
    let listens = |address: IpAddr| match bound.address.ip().to_canonical() {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED) => address.is_ipv4(),
        IpAddr::V6(Ipv6Addr::UNSPECIFIED) => !bound.ipv6_only || address.is_ipv6(),
        bind => bind == address,
    };
    all.filter(|entry| listens(entry.address) && linkable(entry.address))
        .take(MAX_ADDRESSES)
        .collect()
}

/// Whether another machine can use `address` in a URL. Link-local IPv6 needs a zone, which
/// URLs can't carry portably.
fn linkable(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => !v4.is_loopback() && !v4.is_link_local() && !v4.is_unspecified(),
        IpAddr::V6(v6) => !v6.is_loopback() && !v6.is_unicast_link_local() && !v6.is_unspecified(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wildcard() -> Bound {
        Bound {
            address: (Ipv4Addr::UNSPECIFIED, 6878).into(),
            ipv6_only: false,
        }
    }

    fn entry(address: &str, prefix_length: u8) -> InterfaceAddress {
        InterfaceAddress {
            interface: "eth0".into(),
            address: address.parse().unwrap(),
            prefix_length,
        }
    }

    fn selected(bind: &str) -> Vec<String> {
        selected_with(bind, false)
    }

    fn selected_with(bind: &str, ipv6_only: bool) -> Vec<String> {
        let bound = Bound {
            address: SocketAddr::new(bind.parse().unwrap(), 6878),
            ipv6_only,
        };
        let all = [
            entry("127.0.0.1", 8),
            entry("192.168.1.19", 24),
            entry("169.254.3.4", 16),
            entry("192.168.100.25", 24),
            entry("::1", 128),
            entry("fe80::1", 64),
            entry("fd00::19", 64),
        ];
        select(bound, all.into_iter())
            .into_iter()
            .map(|entry| entry.address.to_string())
            .collect()
    }

    #[test]
    fn reports_only_addresses_the_listener_accepts() {
        assert_eq!(selected("0.0.0.0"), ["192.168.1.19", "192.168.100.25"]);
        assert_eq!(
            selected("::"),
            ["192.168.1.19", "192.168.100.25", "fd00::19"]
        );
        assert_eq!(selected_with("::", true), ["fd00::19"]);
        assert_eq!(selected("::ffff:0.0.0.0"), selected("0.0.0.0"));
        assert_eq!(selected("192.168.100.25"), ["192.168.100.25"]);
        assert_eq!(selected("::ffff:192.168.1.19"), ["192.168.1.19"]);
        assert!(selected("127.0.0.1").is_empty());
        assert!(selected("10.0.0.1").is_empty());
    }

    #[tokio::test]
    async fn the_listener_itself_says_whether_it_is_ipv6_only() {
        let v4 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = Bound::of(&v4).unwrap();
        assert_eq!(bound.address, v4.local_addr().unwrap());
        assert!(!bound.ipv6_only);
        // Not every build machine has IPv6.
        for only in [true, false] {
            let Ok(socket) = tokio::net::TcpSocket::new_v6() else {
                return;
            };
            socket2::SockRef::from(&socket).set_only_v6(only).unwrap();
            if socket.bind("[::]:0".parse().unwrap()).is_err() {
                return;
            }
            let v6 = socket.listen(1).unwrap();
            assert_eq!(Bound::of(&v6).unwrap().ipv6_only, only);
        }
    }

    #[test]
    fn the_report_is_bounded() {
        let many = (0..200u8).map(|host| entry(&format!("10.0.0.{host}"), 24));
        assert_eq!(select(wildcard(), many).len(), MAX_ADDRESSES);
    }

    #[test]
    fn listing_the_real_adapters_reports_no_loopback() {
        assert!(reachable_addresses(wildcard())
            .iter()
            .all(|entry| !entry.address.is_loopback() && entry.prefix_length <= 32));
    }
}
