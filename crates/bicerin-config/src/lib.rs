use config::{Config, Environment, File};
use std::net::SocketAddr;
use std::path::Path;

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct BicerinConfig {
    pub server: ServerConfig,
    pub database: DatabaseConfig,
    pub redis: RedisConfig,
    pub media: MediaConfig,
    pub matrix: MatrixConfig,
    #[serde(default)]
    pub appservices: AppserviceConfig,
    #[serde(default)]
    pub rate_limiting: RateLimitConfig,
    #[serde(default)]
    pub admin: AdminConfig,
    #[serde(default)]
    pub retention: RetentionConfig,
    #[serde(default)]
    pub push: PushConfig,
}

/// Outbound push-gateway policy.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PushConfig {
    /// Allow push gateway URLs that resolve to loopback, private, or
    /// link-local addresses. Keep this false unless the gateway is on a
    /// trusted internal network.
    #[serde(default)]
    pub allow_private_gateways: bool,
    /// Maximum delivery attempts before a queued push is dropped.
    #[serde(default = "default_push_max_attempts")]
    pub max_attempts: u32,
}

fn default_push_max_attempts() -> u32 {
    10
}

impl Default for PushConfig {
    fn default() -> Self {
        Self {
            allow_private_gateways: false,
            max_attempts: default_push_max_attempts(),
        }
    }
}

/// Optional limit on how old stored events may be. Everything is kept by
/// default; set `max_event_age_days` to drop older non-state events (messages,
/// reactions, ...) as they arrive and to purge them periodically. Room state
/// is never removed. Useful for bridge-focused deployments that only care
/// about recent history, and harmless to leave unset elsewhere.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    /// Maximum age of a stored non-state event in days; `None` disables retention.
    #[serde(default)]
    pub max_event_age_days: Option<u32>,
    /// How often the retention job runs, in minutes.
    #[serde(default = "default_purge_interval_minutes")]
    pub purge_interval_minutes: u64,
    /// Delete rooms nobody is in, and rooms that have no messages and no regular (non-application-service) user.
    #[serde(default)]
    pub prune_empty_rooms: bool,
    /// Rooms younger than this many hours are never pruned as empty (a bridge may still be setting them up).
    #[serde(default = "default_empty_room_grace_hours")]
    pub empty_room_grace_hours: u64,
    /// Delete rooms whose last activity (newest message, or creation if none) is older than this many days.
    #[serde(default)]
    pub prune_inactive_rooms_days: Option<u32>,
}

fn default_purge_interval_minutes() -> u64 {
    60
}

fn default_empty_room_grace_hours() -> u64 {
    24
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            max_event_age_days: None,
            purge_interval_minutes: default_purge_interval_minutes(),
            prune_empty_rooms: false,
            empty_room_grace_hours: default_empty_room_grace_hours(),
            prune_inactive_rooms_days: None,
        }
    }
}

impl RetentionConfig {
    /// The retention window in milliseconds, when retention is enabled.
    pub fn max_event_age_ms(&self) -> Option<i64> {
        self.max_event_age_days
            .filter(|days| *days > 0)
            .map(|days| i64::from(days) * 24 * 60 * 60 * 1000)
    }

    /// True when the background job has anything to do.
    pub fn is_enabled(&self) -> bool {
        self.max_event_age_ms().is_some()
            || self.prune_empty_rooms
            || self.prune_inactive_rooms_days.is_some_and(|days| days > 0)
    }
}

/// Admin API (`/_bicerin/admin/*`) configuration. The whole admin API is
/// disabled unless `api_token` is set to a non-empty value.
#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdminConfig {
    pub api_token: Option<String>,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitConfig {
    pub enabled: bool,
    /// Requests per minute per client IP for most endpoints.
    pub general_per_minute: u32,
    /// Requests per minute per client IP for `/login` and `/register`.
    pub sensitive_per_minute: u32,
    /// IP addresses or CIDR ranges of reverse proxies whose
    /// `X-Forwarded-For` header is trusted. Empty means use the peer IP only.
    #[serde(default)]
    pub trusted_proxies: Vec<String>,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            general_per_minute: 300,
            sensitive_per_minute: 10,
            trusted_proxies: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub bind: String,        // e.g. "127.0.0.1:8448"
    pub server_name: String, // e.g. "example.com"
    pub public_url: String,  // base URL
    pub request_id_header: Option<String>,
    #[serde(default = "default_signing_key_path")]
    pub signing_key_path: String,
}

fn default_signing_key_path() -> String {
    "./signing.key".to_string()
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// Which datastore backend to use: `"postgres"` (default) or `"mongodb"`.
    pub backend: String,
    /// PostgreSQL connection string. Only used when `backend = "postgres"`.
    pub url: String,
    pub max_connections: u32,
    pub min_connections: u32,
    /// MongoDB connection string. Only used when `backend = "mongodb"`. Accepts
    /// both `mongodb://` and `mongodb+srv://` (e.g. MongoDB Atlas) URIs; no
    /// assumption is made about the server being local. Credentials, TLS, and
    /// replica set/SRV discovery are all expressed in the URI itself.
    pub mongo_uri: Option<String>,
    /// Database name to use within the MongoDB cluster.
    pub mongo_database: String,
}

impl DatabaseConfig {
    pub fn is_mongo(&self) -> bool {
        self.backend.eq_ignore_ascii_case("mongodb") || self.backend.eq_ignore_ascii_case("mongo")
    }
}

/// Reserved for future multi-instance sync wakeups. It is parsed for backward
/// compatibility, but this release does not use Redis.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RedisConfig {
    pub url: String,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaConfig {
    /// Only `"local"` is implemented. `"s3"` is rejected at startup.
    pub storage_backend: String,
    pub local_path: Option<String>,
    /// Reserved for a future S3 backend; must be unset while `storage_backend = "local"`.
    pub s3_bucket: Option<String>,
    pub s3_endpoint: Option<String>,
    pub max_upload_size_bytes: u64,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixConfig {
    /// Deprecated duplicate of `server.server_name`. Kept so existing configs
    /// still load; when set it must equal `server.server_name`.
    pub server_name: String,
    pub default_room_version: String,
    pub registration_enabled: bool,
    pub registration_shared_secret: Option<String>,
    #[serde(default)]
    pub guest_access_enabled: bool,
}

/// Application-service (bridge) registration. Paths to `registration.yaml`
/// files (the standard mautrix/matrix-appservice-bridge format) to load and
/// upsert into the datastore on every startup.
#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AppserviceConfig {
    #[serde(default)]
    pub registrations: Vec<String>,
}

impl Default for BicerinConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig {
                bind: "127.0.0.1:8448".to_string(),
                server_name: "localhost".to_string(),
                public_url: "http://localhost:8448".to_string(),
                request_id_header: None,
                signing_key_path: default_signing_key_path(),
            },
            database: DatabaseConfig {
                backend: "postgres".to_string(),
                url: "postgres://postgres:postgres@localhost:5432/bicerin".to_string(),
                max_connections: 10,
                min_connections: 1,
                mongo_uri: None,
                mongo_database: "bicerin".to_string(),
            },
            redis: RedisConfig {
                url: "redis://localhost:6379/0".to_string(),
            },
            media: MediaConfig {
                storage_backend: "local".to_string(),
                local_path: Some("./media".to_string()),
                s3_bucket: None,
                s3_endpoint: None,
                max_upload_size_bytes: 50 * 1024 * 1024,
            },
            matrix: MatrixConfig {
                server_name: "localhost".to_string(),
                default_room_version: "10".to_string(),
                registration_enabled: false,
                registration_shared_secret: None,
                guest_access_enabled: false,
            },
            appservices: AppserviceConfig::default(),
            rate_limiting: RateLimitConfig::default(),
            admin: AdminConfig::default(),
            retention: RetentionConfig::default(),
            push: PushConfig::default(),
        }
    }
}

fn parse_ip_or_cidr(value: &str) -> Option<()> {
    let value = value.trim();
    let Some((ip, prefix)) = value.split_once('/') else {
        return value.parse::<std::net::IpAddr>().ok().map(|_| ());
    };
    let ip: std::net::IpAddr = ip.parse().ok()?;
    let max = match ip {
        std::net::IpAddr::V4(_) => 32,
        std::net::IpAddr::V6(_) => 128,
    };
    let prefix: u8 = prefix.parse().ok()?;
    (prefix <= max).then_some(())
}

fn trim_optional_secret(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

impl BicerinConfig {
    pub fn load(config_path: Option<&str>) -> anyhow::Result<Self> {
        let mut builder = Config::builder();

        let default_config = serde_json::to_string(&BicerinConfig::default())?;
        builder = builder.add_source(config::File::from_str(
            &default_config,
            config::FileFormat::Json,
        ));

        if let Some(path) = config_path {
            if !Path::new(path).exists() {
                anyhow::bail!("config file {} was not found", path);
            }
            builder = builder.add_source(File::with_name(path));
        }

        builder = builder.add_source(Environment::with_prefix("BICERIN").separator("__"));

        let config = builder.build()?;
        let mut bicerin_config: BicerinConfig = config.try_deserialize()?;
        bicerin_config.validate()?;

        Ok(bicerin_config)
    }

    /// Normalizes optional secrets and rejects unsafe or unsupported settings.
    pub fn validate(&mut self) -> anyhow::Result<()> {
        self.admin.api_token = trim_optional_secret(self.admin.api_token.take());
        self.matrix.registration_shared_secret =
            trim_optional_secret(self.matrix.registration_shared_secret.take());

        self.server.bind.parse::<SocketAddr>().map_err(|error| {
            anyhow::anyhow!("server.bind is not a valid socket address: {error}")
        })?;
        if self.server.server_name.trim().is_empty()
            || self
                .server
                .server_name
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
        {
            anyhow::bail!("server.server_name must be a non-empty hostname");
        }
        if self.matrix.server_name.trim() != self.server.server_name.trim() {
            anyhow::bail!(
                "matrix.server_name ({}) must equal server.server_name ({})",
                self.matrix.server_name,
                self.server.server_name
            );
        }
        let public_url = url::Url::parse(&self.server.public_url)
            .map_err(|error| anyhow::anyhow!("server.public_url is invalid: {error}"))?;
        if !matches!(public_url.scheme(), "http" | "https") || public_url.host_str().is_none() {
            anyhow::bail!("server.public_url must be an http or https URL with a host");
        }
        self.server.bind = self.server.bind.trim().to_string();
        self.server.server_name = self.server.server_name.trim().to_string();
        self.matrix.server_name = self.server.server_name.clone();
        if self.server.signing_key_path.trim().is_empty() {
            anyhow::bail!("server.signing_key_path must not be empty");
        }
        if self
            .server
            .request_id_header
            .as_deref()
            .is_some_and(|value| value.trim().is_empty())
        {
            anyhow::bail!("server.request_id_header must not be empty when set");
        }

        let backend = self.database.backend.trim().to_ascii_lowercase();
        if backend == "postgres" || backend == "postgresql" {
            if self.database.url.trim().is_empty() {
                anyhow::bail!("database.url is required for the postgres backend");
            }
        } else if backend == "mongodb" || backend == "mongo" {
            if self
                .database
                .mongo_uri
                .as_deref()
                .is_none_or(|uri| uri.trim().is_empty())
            {
                anyhow::bail!("database.mongo_uri is required for the mongodb backend");
            }
            if self.database.mongo_database.trim().is_empty() {
                anyhow::bail!("database.mongo_database must not be empty");
            }
        } else {
            anyhow::bail!(
                "database.backend must be \"postgres\" or \"mongodb\", got {:?}",
                self.database.backend
            );
        }
        if self.database.max_connections == 0 {
            anyhow::bail!("database.max_connections must be at least 1");
        }
        if self.database.min_connections > self.database.max_connections {
            anyhow::bail!("database.min_connections must not exceed max_connections");
        }

        if !self.media.storage_backend.eq_ignore_ascii_case("local") {
            anyhow::bail!(
                "media.storage_backend {:?} is not implemented; only \"local\" is supported",
                self.media.storage_backend
            );
        }
        if self
            .media
            .local_path
            .as_deref()
            .is_none_or(|path| path.trim().is_empty())
        {
            anyhow::bail!("media.local_path is required for the local media backend");
        }
        if self.media.s3_bucket.is_some() || self.media.s3_endpoint.is_some() {
            anyhow::bail!("media.s3_bucket and media.s3_endpoint require an S3 backend, which is not implemented");
        }
        if self.media.max_upload_size_bytes == 0 {
            anyhow::bail!("media.max_upload_size_bytes must be greater than zero");
        }
        if self.media.max_upload_size_bytes > 1024 * 1024 * 1024 {
            anyhow::bail!("media.max_upload_size_bytes must not exceed 1 GiB");
        }

        if !matches!(
            self.matrix.default_room_version.as_str(),
            "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "10" | "11"
        ) {
            anyhow::bail!(
                "matrix.default_room_version {:?} is not supported",
                self.matrix.default_room_version
            );
        }

        if self.rate_limiting.enabled {
            if self.rate_limiting.general_per_minute == 0 {
                anyhow::bail!(
                    "rate_limiting.general_per_minute must be greater than zero when enabled"
                );
            }
            if self.rate_limiting.sensitive_per_minute == 0 {
                anyhow::bail!(
                    "rate_limiting.sensitive_per_minute must be greater than zero when enabled"
                );
            }
        }
        for proxy in &self.rate_limiting.trusted_proxies {
            if parse_ip_or_cidr(proxy).is_none() {
                anyhow::bail!(
                    "rate_limiting.trusted_proxies contains an invalid IP or CIDR: {proxy:?}"
                );
            }
        }

        if self.retention.is_enabled() && self.retention.purge_interval_minutes == 0 {
            anyhow::bail!("retention.purge_interval_minutes must be greater than zero when retention is enabled");
        }
        if self.push.max_attempts == 0 {
            anyhow::bail!("push.max_attempts must be greater than zero");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{BicerinConfig, DatabaseConfig};

    #[test]
    fn defaults_select_local_postgres_and_matrix_server_settings() {
        let config = BicerinConfig::default();

        assert_eq!(config.database.backend, "postgres");
        assert_eq!(config.database.mongo_database, "bicerin");
        assert!(!config.database.is_mongo());
        assert_eq!(config.matrix.default_room_version, "10");
        assert!(!config.matrix.registration_enabled);
        assert_eq!(config.server.bind, "127.0.0.1:8448");
    }

    #[test]
    fn default_config_is_valid() {
        let mut config = BicerinConfig::default();
        config.validate().expect("default config must validate");
    }

    #[test]
    fn empty_secrets_are_normalized_to_disabled() {
        let mut config = BicerinConfig::default();
        config.admin.api_token = Some("   ".into());
        config.matrix.registration_shared_secret = Some("\t".into());
        config.validate().expect("valid config");
        assert_eq!(config.admin.api_token, None);
        assert_eq!(config.matrix.registration_shared_secret, None);
    }

    #[test]
    fn unknown_database_backend_is_rejected() {
        let mut config = BicerinConfig::default();
        config.database.backend = "sqlite".into();
        assert!(config.validate().is_err());
    }

    #[test]
    fn duplicate_server_names_must_agree() {
        let mut config = BicerinConfig::default();
        config.matrix.server_name = "other.example".into();
        assert!(config.validate().is_err());
    }

    #[test]
    fn retention_is_off_by_default_and_converts_days_to_milliseconds() {
        use super::RetentionConfig;
        assert_eq!(BicerinConfig::default().retention.max_event_age_ms(), None);
        let on = RetentionConfig {
            max_event_age_days: Some(2),
            ..RetentionConfig::default()
        };
        assert_eq!(on.max_event_age_ms(), Some(2 * 24 * 60 * 60 * 1000));
        assert!(on.is_enabled());
        assert!(!RetentionConfig::default().is_enabled());
        let rooms_only = RetentionConfig {
            prune_empty_rooms: true,
            ..RetentionConfig::default()
        };
        assert!(rooms_only.is_enabled());
        let zero = RetentionConfig {
            max_event_age_days: Some(0),
            ..RetentionConfig::default()
        };
        assert_eq!(zero.max_event_age_ms(), None);
    }

    #[test]
    fn mongo_backend_recognizes_supported_names_case_insensitively() {
        for backend in ["mongo", "MONGO", "mongodb", "MongoDB"] {
            let config = DatabaseConfig {
                backend: backend.to_string(),
                url: String::new(),
                max_connections: 1,
                min_connections: 0,
                mongo_uri: Some("mongodb://localhost".to_string()),
                mongo_database: "bicerin_test".to_string(),
            };
            assert!(config.is_mongo(), "backend {backend} should select MongoDB");
        }
    }
}
