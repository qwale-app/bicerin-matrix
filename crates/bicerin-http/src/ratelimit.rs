//! In-memory sliding-window rate limiting.
//!
//! Keys are client IPs (optionally resolved from `X-Forwarded-For` when the
//! immediate peer is a configured trusted proxy) and a coarse route class:
//! sensitive endpoints such as login, registration, password changes and E2EE
//! key-signing uploads get a much smaller budget than normal endpoints.
//!
//! This limiter is per-process. Multi-instance deployments should also apply
//! limits at the reverse proxy or use a shared datastore.

use std::{
    collections::{HashMap, VecDeque},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Mutex,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);
const MAX_TRACKED_KEYS: usize = 50_000;

#[derive(Debug, Clone, Copy)]
struct TrustedProxy {
    network: IpAddr,
    prefix: u8,
}

impl TrustedProxy {
    fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        let (ip, prefix) = match value.split_once('/') {
            Some((ip, prefix)) => {
                let ip: IpAddr = ip.trim().parse().ok()?;
                let prefix: u8 = prefix.trim().parse().ok()?;
                (ip, Some(prefix))
            }
            None => (value.parse().ok()?, None),
        };
        let max = match ip {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        let prefix = prefix.unwrap_or(max);
        if prefix > max {
            return None;
        }
        Some(Self {
            network: ip,
            prefix,
        })
    }

    fn contains(&self, ip: IpAddr) -> bool {
        match (self.network, ip) {
            (IpAddr::V4(network), IpAddr::V4(ip)) => {
                mask_v4(network, self.prefix) == mask_v4(ip, self.prefix)
            }
            (IpAddr::V6(network), IpAddr::V6(ip)) => {
                mask_v6(network, self.prefix) == mask_v6(ip, self.prefix)
            }
            _ => false,
        }
    }
}

fn mask_v4(ip: Ipv4Addr, prefix: u8) -> u32 {
    let bits = u32::from(ip);
    if prefix == 0 {
        0
    } else {
        bits & (u32::MAX << (32 - prefix))
    }
}

fn mask_v6(ip: Ipv6Addr, prefix: u8) -> u128 {
    let bits = u128::from(ip);
    if prefix == 0 {
        0
    } else {
        bits & (u128::MAX << (128 - prefix))
    }
}

struct Window {
    hits: VecDeque<Instant>,
    last_seen: Instant,
}

pub struct RateLimiter {
    enabled: bool,
    general_per_minute: u32,
    sensitive_per_minute: u32,
    trusted_proxies: Vec<TrustedProxy>,
    buckets: Mutex<HashMap<(IpAddr, bool), Window>>,
}

impl RateLimiter {
    pub fn new(config: &bicerin_config::RateLimitConfig) -> Self {
        let trusted_proxies = config
            .trusted_proxies
            .iter()
            .filter_map(|proxy| TrustedProxy::parse(proxy))
            .collect();
        Self {
            enabled: config.enabled,
            general_per_minute: config.general_per_minute,
            sensitive_per_minute: config.sensitive_per_minute,
            trusted_proxies,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    fn is_trusted_proxy(&self, ip: IpAddr) -> bool {
        self.trusted_proxies.iter().any(|proxy| proxy.contains(ip))
    }

    /// Resolves the real client IP. Forwarded headers are only honored when
    /// the direct peer is in `trusted_proxies`; the right-most untrusted
    /// address in the chain is used.
    fn client_ip(&self, peer: IpAddr, forwarded_for: Option<&str>) -> IpAddr {
        if !self.is_trusted_proxy(peer) {
            return peer;
        }
        let Some(header) = forwarded_for else {
            return peer;
        };
        let chain: Vec<IpAddr> = header.split(',').filter_map(parse_forwarded_ip).collect();
        for ip in chain.iter().rev() {
            if !self.is_trusted_proxy(*ip) {
                return *ip;
            }
        }
        peer
    }

    /// Returns `Ok(())` when allowed, or `Err(retry_after_ms)` when limited.
    pub fn check(&self, ip: IpAddr, sensitive: bool) -> Result<(), u64> {
        if !self.enabled {
            return Ok(());
        }
        let limit = if sensitive {
            self.sensitive_per_minute
        } else {
            self.general_per_minute
        };
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("rate limiter lock poisoned");

        if buckets.len() >= MAX_TRACKED_KEYS {
            buckets.retain(|_, window| {
                now.duration_since(window.last_seen) < WINDOW && !window.hits.is_empty()
            });
            if buckets.len() >= MAX_TRACKED_KEYS {
                if let Some(oldest_key) = buckets
                    .iter()
                    .min_by_key(|(_, window)| window.last_seen)
                    .map(|(key, _)| *key)
                {
                    buckets.remove(&oldest_key);
                }
            }
        }

        let window = buckets.entry((ip, sensitive)).or_insert_with(|| Window {
            hits: VecDeque::new(),
            last_seen: now,
        });
        window.last_seen = now;
        while let Some(front) = window.hits.front() {
            if now.duration_since(*front) >= WINDOW {
                window.hits.pop_front();
            } else {
                break;
            }
        }
        if limit == 0 {
            return Err(WINDOW.as_millis() as u64);
        }
        if window.hits.len() >= limit as usize {
            let retry_ms = window
                .hits
                .front()
                .map(|front| WINDOW.saturating_sub(now.duration_since(*front)))
                .unwrap_or(WINDOW)
                .as_millis()
                .max(1) as u64;
            return Err(retry_ms);
        }
        window.hits.push_back(now);
        Ok(())
    }
}

fn parse_forwarded_ip(raw: &str) -> Option<IpAddr> {
    let value = raw.trim().trim_matches('"');
    if value.is_empty() {
        return None;
    }
    if let Ok(ip) = value.parse::<IpAddr>() {
        return Some(ip);
    }
    // `ip:port` or `[ipv6]:port`
    if let Some(rest) = value.strip_prefix('[') {
        let (ip, _) = rest.split_once(']')?;
        return ip.parse::<IpAddr>().ok();
    }
    let (ip, port) = value.rsplit_once(':')?;
    port.parse::<u16>().ok()?;
    ip.parse::<IpAddr>().ok()
}

fn is_sensitive_path(method: &str, path: &str) -> bool {
    let path = path.trim_end_matches('/');
    if path == "/_matrix/client/v3/login"
        || path == "/_matrix/client/v3/register"
        || path == "/_matrix/client/v3/register/available"
        || path == "/_matrix/client/v3/refresh"
        || path == "/_matrix/client/v3/account/password"
        || path == "/_matrix/client/v3/account/deactivate"
        || path == "/_matrix/client/v3/delete_devices"
        || path == "/_matrix/client/v3/keys/device_signing/upload"
        || path == "/_matrix/client/v3/keys/signatures/upload"
        || path == "/_bicerin/admin/register"
        || path == "/_bicerin/admin/register/nonce"
    {
        return true;
    }
    method == "DELETE" && path.starts_with("/_matrix/client/v3/devices/")
}

fn limited_response(retry_after_ms: u64) -> axum::response::Response {
    use axum::{
        http::{header, HeaderValue, StatusCode},
        response::IntoResponse,
        Json,
    };
    use serde_json::json;

    let retry_after_secs = retry_after_ms.div_ceil(1000).max(1);
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({
            "errcode": "M_LIMIT_EXCEEDED",
            "error": "Too many requests",
            "retry_after_ms": retry_after_ms,
        })),
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&retry_after_secs.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

pub async fn rate_limit_middleware(
    axum::extract::State(state): axum::extract::State<crate::AppState>,
    axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<SocketAddr>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let peer = addr.ip();
    let forwarded_for = request
        .headers()
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok());
    let client_ip = state.rate_limiter.client_ip(peer, forwarded_for);
    let sensitive = is_sensitive_path(request.method().as_str(), request.uri().path());
    let access_token = extract_access_token(&request);
    match state.rate_limiter.check(client_ip, sensitive) {
        Ok(()) => next.run(request).await,
        Err(retry_after_ms) => {
            let exempt = match access_token {
                Some(token) => appservice_is_unlimited(&state, &token).await,
                None => false,
            };
            if exempt {
                next.run(request).await
            } else {
                limited_response(retry_after_ms)
            }
        }
    }
}

fn extract_access_token(request: &axum::extract::Request) -> Option<String> {
    let header_token = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    header_token.or_else(|| {
        request.uri().query().and_then(|query| {
            query.split('&').find_map(|pair| {
                let (key, value) = pair.split_once('=')?;
                (key == "access_token" && !value.is_empty()).then(|| value.to_string())
            })
        })
    })
}

/// Application services whose registration sets `rate_limited: false` are
/// exempt from the HTTP limiter (matching the Matrix registration field).
async fn appservice_is_unlimited(state: &crate::AppState, token: &str) -> bool {
    match bicerin_storage::appservice::get_appservice_by_as_token(&state.pool, token).await {
        Ok(appservice) => !appservice.rate_limited,
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{is_sensitive_path, parse_forwarded_ip, RateLimiter, TrustedProxy};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    fn limiter(trusted: Vec<&str>, general: u32, sensitive: u32) -> RateLimiter {
        RateLimiter::new(&bicerin_config::RateLimitConfig {
            enabled: true,
            general_per_minute: general,
            sensitive_per_minute: sensitive,
            trusted_proxies: trusted.into_iter().map(str::to_string).collect(),
        })
    }

    #[test]
    fn sliding_window_rejects_and_reports_retry_after() {
        let limiter = limiter(vec![], 2, 1);
        let ip = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1));
        assert!(limiter.check(ip, false).is_ok());
        assert!(limiter.check(ip, false).is_ok());
        assert!(limiter.check(ip, false).is_err());
        assert!(limiter.check(ip, true).is_ok());
        let retry = limiter.check(ip, true).unwrap_err();
        assert!(retry > 0 && retry <= 60_000);
    }

    #[test]
    fn forwarded_headers_are_only_trusted_from_configured_proxies() {
        let limiter = limiter(vec!["10.0.0.0/8"], 10, 10);
        let proxy = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
        let client = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9));
        assert_eq!(limiter.client_ip(proxy, Some("198.51.100.9")), client);
        assert_eq!(
            limiter.client_ip(proxy, Some("198.51.100.9, 10.0.0.7")),
            client
        );
        assert_eq!(limiter.client_ip(client, Some("10.0.0.1")), client);
    }

    #[test]
    fn proxy_and_cidr_parsing_handles_ipv6_and_ports() {
        assert!(TrustedProxy::parse("127.0.0.1")
            .unwrap()
            .contains(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(TrustedProxy::parse("::1/128")
            .unwrap()
            .contains(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(parse_forwarded_ip("203.0.113.7:443").is_some());
        assert!(parse_forwarded_ip("[2001:db8::1]:443").is_some());
        assert!(parse_forwarded_ip("not-an-ip").is_none());
    }

    #[test]
    fn sensitive_route_classification() {
        assert!(is_sensitive_path("POST", "/_matrix/client/v3/login"));
        assert!(is_sensitive_path(
            "POST",
            "/_matrix/client/v3/keys/device_signing/upload"
        ));
        assert!(is_sensitive_path(
            "DELETE",
            "/_matrix/client/v3/devices/ABC"
        ));
        assert!(!is_sensitive_path("GET", "/_matrix/client/v3/sync"));
    }
}
