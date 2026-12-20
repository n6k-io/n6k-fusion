//! Networks a provider may not connect to, checked on the addresses a host resolves to.

use std::net::{IpAddr, SocketAddr};

use ipnet::IpNet;

/// Loopback, private, link-local, CGNAT and `0.0.0.0/8`, and their IPv6 equivalents.
pub const SANDBOX_NETWORKS: &[&str] = &[
    "0.0.0.0/8",
    "10.0.0.0/8",
    "100.64.0.0/10",
    "127.0.0.0/8",
    "169.254.0.0/16",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "::/128",
    "::1/128",
    "fc00::/7",
    "fe80::/10",
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockNetworks(Vec<IpNet>);

impl BlockNetworks {
    pub fn parse<S: AsRef<str>>(cidrs: &[S]) -> Result<Self, String> {
        let parsed = cidrs.iter().map(|cidr| {
            let cidr = cidr.as_ref();
            cidr.parse::<IpNet>().map_err(|_| format!("{cidr:?} is not a network, such as 10.0.0.0/8"))
        });
        Ok(Self(parsed.collect::<Result<_, _>>()?))
    }

    pub fn sandbox() -> Self {
        Self::parse(SANDBOX_NETWORKS).expect("valid networks")
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// An IPv4-mapped IPv6 address is checked as its IPv4 address.
    pub fn allows(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        !self.0.iter().any(|net| net.contains(&ip))
    }

    pub fn check(&self, ip: IpAddr) -> Result<(), String> {
        if self.allows(ip) { Ok(()) } else { Err(format!("{ip} is in a blocked network")) }
    }

    /// Every address `host` resolves to, refused if any one is blocked. Connect to these, not to `host`.
    pub async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
        let bare = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host);
        let found: Vec<SocketAddr> = match bare.parse::<IpAddr>() {
            Ok(ip) => vec![SocketAddr::new(ip, port)],
            Err(_) => tokio::net::lookup_host((bare, port)).await.map_err(|e| format!("{host}: {e}"))?.collect(),
        };
        if found.is_empty() {
            return Err(format!("{host} resolves to no address"));
        }
        for addr in &found {
            self.check(addr.ip()).map_err(|why| format!("{host}: {why}"))?;
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocked(host: &str) -> bool {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(BlockNetworks::sandbox().resolve(host, 80)).is_err()
    }

    #[test]
    fn blocks_internal_addresses() {
        for host in [
            "localhost",
            "127.0.0.1",
            "127.1",
            "0x7f000001",
            "[::1]",
            "::ffff:127.0.0.1",
            "169.254.169.254",
            "10.1.2.3",
            "172.20.0.1",
            "192.168.1.1",
            "100.64.0.1",
            "0.0.0.0",
            "fe80::1",
            "fd00::1",
        ] {
            assert!(blocked(host), "{host}");
        }
    }

    #[test]
    fn allows_public_addresses() {
        for host in ["8.8.8.8", "2001:4860:4860::8888"] {
            assert!(!blocked(host), "{host}");
        }
    }

    #[test]
    fn empty_blocks_nothing() {
        assert!(BlockNetworks::default().allows("127.0.0.1".parse().unwrap()));
    }

    #[test]
    fn refuses_bad_networks() {
        assert!(BlockNetworks::parse(&["10.0.0.0"]).is_err());
    }
}
