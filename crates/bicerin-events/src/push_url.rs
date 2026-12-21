use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;
use url::Url;

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    !ip.is_loopback()
        && !ip.is_private()
        && !ip.is_link_local()
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && !ip.is_broadcast()
        && octets[0] != 0
        // Carrier-grade NAT 100.64.0.0/10
        && !(octets[0] == 100 && (octets[1] & 0xc0) == 64)
        // IETF protocol assignments 192.0.0.0/24
        && !(octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        // Benchmarking 198.18.0.0/15
        && !(octets[0] == 198 && (octets[1] & 0xfe) == 18)
        // Reserved 240.0.0.0/4
        && octets[0] < 240
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    let segments = ip.segments();
    let is_ipv4_mapped = segments[0..5] == [0, 0, 0, 0, 0] && segments[5] == 0xffff;
    if is_ipv4_mapped {
        return is_public_ipv4(Ipv4Addr::new(
            (segments[6] >> 8) as u8,
            segments[6] as u8,
            (segments[7] >> 8) as u8,
            segments[7] as u8,
        ));
    }
    !ip.is_loopback()
        && !ip.is_unspecified()
        && !ip.is_multicast()
        // Link-local fe80::/10
        && (segments[0] & 0xffc0) != 0xfe80
        // Unique local fc00::/7
        && (segments[0] & 0xfe00) != 0xfc00
}

pub fn ip_is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => is_public_ipv6(ip),
    }
}

fn is_always_blocked(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast(),
        IpAddr::V6(ip) => ip.is_unspecified() || ip.is_multicast(),
    }
}

/// Validates an outbound push gateway URL. When `allow_private` is false, the
/// host must resolve only to public unicast addresses. DNS resolution is
/// capped at two seconds. Callers should also disable HTTP redirects and
/// re-check the URL at delivery time.
pub async fn validate_push_url(raw: &str, allow_private: bool) -> Result<Url, String> {
    if raw.trim().is_empty() || raw.len() > 2048 {
        return Err("push URL is empty or too long".into());
    }
    let url = Url::parse(raw).map_err(|error| format!("invalid push URL: {error}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("push URL must use http or https".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("push URL must not contain credentials".into());
    }
    if url.fragment().is_some() {
        return Err("push URL must not contain a fragment".into());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "push URL has no host".to_string())?
        .trim_matches(|c| c == '[' || c == ']')
        .to_string();
    let port = url
        .port_or_known_default()
        .ok_or_else(|| "push URL has no port".to_string())?;

    let addresses: Vec<IpAddr> = if let Ok(ip) = host.parse::<IpAddr>() {
        vec![ip]
    } else {
        let lookup = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::net::lookup_host((host.as_str(), port)),
        )
        .await
        .map_err(|_| "push URL DNS lookup timed out".to_string())?
        .map_err(|error| format!("push URL DNS lookup failed: {error}"))?;
        lookup.map(|address| address.ip()).collect()
    };
    if addresses.is_empty() {
        return Err("push URL host did not resolve".into());
    }
    for ip in addresses {
        if is_always_blocked(ip) {
            return Err("push URL resolves to a blocked address".into());
        }
        if !allow_private && !ip_is_public(ip) {
            return Err("push URL resolves to a private or loopback address".into());
        }
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::{ip_is_public, is_public_ipv4};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    #[test]
    fn private_loopback_and_metadata_addresses_are_not_public() {
        for ip in [
            Ipv4Addr::new(127, 0, 0, 1),
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(172, 16, 0, 1),
            Ipv4Addr::new(192, 168, 0, 1),
            Ipv4Addr::new(169, 254, 169, 254),
            Ipv4Addr::new(100, 64, 0, 1),
        ] {
            assert!(!is_public_ipv4(ip), "{ip} must not be public");
        }
        assert!(is_public_ipv4(Ipv4Addr::new(93, 184, 216, 34)));
        assert!(!ip_is_public(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(!ip_is_public(IpAddr::V6("fc00::1".parse().unwrap())));
        assert!(ip_is_public(IpAddr::V6(
            "2606:4700:4700::1111".parse().unwrap()
        )));
    }
}
