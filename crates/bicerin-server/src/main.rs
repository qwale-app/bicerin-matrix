use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use bicerin_http::AppState;
use clap::Parser;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Maximum attempts for an appservice transaction before it is dropped.
const APPSERVICE_MAX_ATTEMPTS: i32 = 20;
/// How long delivered transaction/push rows are kept before pruning (24 hours).
const DELIVERED_RETENTION_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug, Parser)]
#[command(name = "bicerin-server", about = "Bicerin Matrix homeserver")]
struct Args {
    /// Path to a config file (TOML/JSON/YAML). Falls back to defaults + BICERIN__* env vars.
    #[arg(short, long)]
    config: Option<String>,
}

/// The subset of a standard mautrix/matrix-appservice-bridge `registration.yaml`
/// that Bicerin needs. See https://spec.matrix.org/v1.19/application-service-api/#registration
#[derive(Debug, serde::Deserialize)]
struct RegistrationFile {
    id: String,
    url: String,
    as_token: String,
    hs_token: String,
    sender_localpart: String,
    #[serde(default)]
    namespaces: serde_yaml::Value,
    #[serde(default)]
    rate_limited: bool,
    #[serde(default)]
    protocols: Option<serde_yaml::Value>,
}

fn validate_registration(reg: &RegistrationFile) -> anyhow::Result<()> {
    if reg.id.trim().is_empty()
        || reg.id.len() > 255
        || reg.id.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        anyhow::bail!("appservice registration has an invalid id");
    }
    if reg.as_token.trim().is_empty() || reg.as_token.chars().any(char::is_control) {
        anyhow::bail!("appservice {} has an empty or invalid as_token", reg.id);
    }
    if reg.hs_token.trim().is_empty() || reg.hs_token.chars().any(char::is_control) {
        anyhow::bail!("appservice {} has an empty or invalid hs_token", reg.id);
    }
    if reg.sender_localpart.trim().is_empty()
        || reg.sender_localpart.len() > 255
        || reg
            .sender_localpart
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == ':' || c == '@' || c == '#')
    {
        anyhow::bail!("appservice {} has an invalid sender_localpart", reg.id);
    }
    let url = url::Url::parse(reg.url.trim())
        .map_err(|error| anyhow::anyhow!("appservice {} has an invalid url: {error}", reg.id))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        anyhow::bail!(
            "appservice {} url must be an http(s) URL without credentials",
            reg.id
        );
    }

    let namespaces_value = match &reg.namespaces {
        serde_yaml::Value::Null => serde_json::json!({}),
        value => serde_json::to_value(value)?,
    };
    let Some(namespaces) = namespaces_value.as_object() else {
        anyhow::bail!("appservice {} namespaces must be an object", reg.id);
    };
    for (kind, entries) in namespaces {
        if !matches!(kind.as_str(), "users" | "aliases" | "rooms") {
            continue;
        }
        let Some(entries) = entries.as_array() else {
            anyhow::bail!("appservice {} namespaces.{kind} must be a list", reg.id);
        };
        for entry in entries {
            let Some(pattern) = entry.get("regex").and_then(|value| value.as_str()) else {
                anyhow::bail!("appservice {} namespace entry is missing regex", reg.id);
            };
            if pattern.is_empty() {
                anyhow::bail!("appservice {} namespace regex is empty", reg.id);
            }
            regex::RegexBuilder::new(pattern)
                .size_limit(1 << 20)
                .dfa_size_limit(1 << 20)
                .build()
                .map_err(|error| {
                    anyhow::anyhow!(
                        "appservice {} has an invalid namespace regex {:?}: {}",
                        reg.id,
                        pattern,
                        error
                    )
                })?;
            if entry
                .get("exclusive")
                .is_some_and(|exclusive| !exclusive.is_boolean() && !exclusive.is_null())
            {
                anyhow::bail!(
                    "appservice {} namespace exclusive field must be a boolean",
                    reg.id
                );
            }
        }
    }
    Ok(())
}

/// Loads and upserts every `registration.yaml` referenced by
/// `appservices.registrations` in the config, plus a convenience
/// comma-separated `BICERIN_APPSERVICE_REGISTRATIONS` env var (the generic
/// `config` crate doesn't cleanly support `Vec<String>` via env vars).
/// Returns the set of appservice IDs that are still configured.
async fn load_appservice_registrations(
    store: &bicerin_storage::Store,
    config: &bicerin_config::BicerinConfig,
) -> anyhow::Result<HashSet<String>> {
    let mut paths = config.appservices.registrations.clone();
    if let Ok(extra) = std::env::var("BICERIN_APPSERVICE_REGISTRATIONS") {
        paths.extend(
            extra
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
        );
    }

    let mut loaded_ids = HashSet::new();
    for path in paths {
        let contents = tokio::fs::read_to_string(&path).await.map_err(|e| {
            anyhow::anyhow!("failed to read appservice registration {}: {}", path, e)
        })?;
        let mut reg: RegistrationFile = serde_yaml::from_str(&contents).map_err(|e| {
            anyhow::anyhow!("failed to parse appservice registration {}: {}", path, e)
        })?;
        reg.id = reg.id.trim().to_string();
        reg.url = reg.url.trim().trim_end_matches('/').to_string();
        validate_registration(&reg)
            .map_err(|e| anyhow::anyhow!("invalid appservice registration {}: {}", path, e))?;
        if !loaded_ids.insert(reg.id.clone()) {
            anyhow::bail!("duplicate appservice id {:?} in registrations", reg.id);
        }

        let namespaces = match &reg.namespaces {
            serde_yaml::Value::Null => serde_json::json!({}),
            value => serde_json::to_value(value)?,
        };
        let record = bicerin_storage::appservice::AppserviceRecord {
            id: reg.id,
            url: reg.url,
            as_token: reg.as_token,
            hs_token: reg.hs_token,
            sender_localpart: reg.sender_localpart,
            namespaces,
            rate_limited: reg.rate_limited,
            protocols: reg
                .protocols
                .map(|p| serde_json::to_value(&p).unwrap_or(serde_json::Value::Null)),
            created_at: chrono::Utc::now(),
        };

        tracing::info!(appservice_id = %record.id, url = %record.url, registration = %path, "registered appservice");
        bicerin_storage::appservice::upsert_appservice(store, &record).await?;
    }

    // Reconcile the datastore with the current registration list: an
    // appservice that was removed from config must stop being trusted.
    let existing = bicerin_storage::appservice::list_appservices(store).await?;
    for existing in existing {
        if !loaded_ids.contains(&existing.id) {
            tracing::info!(appservice_id = %existing.id, "removing appservice that is no longer registered");
            if let Err(error) =
                bicerin_storage::appservice::delete_appservice(store, &existing.id).await
            {
                tracing::warn!(error = %error, appservice_id = %existing.id, "failed to remove stale appservice");
            }
        }
    }

    Ok(loaded_ids)
}

/// Ensures the special `admin` service account exists with no password hash,
/// so it cannot be claimed by registration or logged into with a password.
async fn ensure_admin_service_account(
    store: &bicerin_storage::Store,
    server_name: &str,
) -> anyhow::Result<()> {
    let localpart = "admin";
    let user_id = format!("@{localpart}:{server_name}");
    match bicerin_storage::users::create_user(
        store,
        &bicerin_storage::users::UserRecord {
            user_id: user_id.clone(),
            localpart: localpart.to_string(),
            password_hash: None,
            display_name: Some("Admin".to_string()),
            avatar_url: None,
            is_guest: false,
            is_deactivated: false,
            created_at: chrono::Utc::now(),
        },
    )
    .await
    {
        Ok(()) => {
            tracing::info!(user_id = %user_id, "created reserved admin service account");
        }
        Err(bicerin_storage::db::StorageError::Conflict(_)) => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

/// Outbound client for the delivery workers. Redirects are disabled so a
/// validated push/appservice URL cannot bounce to an internal address.
fn delivery_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .connect_timeout(Duration::from_secs(10))
        .user_agent(concat!("bicerin-server/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("failed to build delivery HTTP client")
}

/// Background loop that delivers queued application-service transactions
/// (persisted by `bicerin_events::appservice_dispatch`) to each bridge's
/// `/_matrix/app/v1/transactions/{txnId}` endpoint, retrying with capped
/// exponential backoff on failure. Per-appservice ordering is preserved by
/// stopping at the first failing transaction in the queue.
async fn run_appservice_delivery_worker(store: bicerin_storage::Store, cancel: CancellationToken) {
    let client = delivery_client();
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let mut prune_interval = tokio::time::interval(Duration::from_secs(3600));
    prune_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    prune_interval.tick().await;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = interval.tick() => {}
            _ = prune_interval.tick() => {
                let before = chrono::Utc::now().timestamp_millis() - DELIVERED_RETENTION_MS;
                match bicerin_storage::appservice::prune_delivered_transactions(&store, before).await {
                    Ok(removed) if removed > 0 => tracing::info!(removed, "pruned delivered appservice transactions"),
                    Ok(_) => {}
                    Err(error) => tracing::warn!(error = %error, "failed to prune delivered appservice transactions"),
                }
                continue;
            }
            _ = bicerin_events::APPSERVICE_DELIVERY.notified() => {}
        }

        let appservices = match bicerin_storage::appservice::list_appservices(&store).await {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(error = %e, "appservice delivery worker: failed to list appservices");
                continue;
            }
        };

        for appservice in appservices {
            let transactions = match bicerin_storage::appservice::get_pending_transactions(
                &store,
                &appservice.id,
                50,
            )
            .await
            {
                Ok(txns) => txns,
                Err(e) => {
                    tracing::warn!(error = %e, appservice_id = %appservice.id, "appservice delivery worker: failed to list pending transactions");
                    continue;
                }
            };

            // Coalesce consecutive pending transactions into one HTTP PUT (capped at 100 events)
            // while keeping the first transaction's ID so retries stay idempotent and ordered.
            let mut offset = 0;
            while offset < transactions.len() {
                if cancel.is_cancelled() {
                    return;
                }
                let first = &transactions[offset];
                let mut merged_events: Vec<serde_json::Value> = Vec::new();
                let mut batch_ids: Vec<String> = Vec::new();
                while offset < transactions.len() {
                    let candidate = &transactions[offset];
                    let events = candidate
                        .payload
                        .get("events")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    if !batch_ids.is_empty() && merged_events.len() + events.len() > 100 {
                        break;
                    }
                    merged_events.extend(events);
                    batch_ids.push(candidate.transaction_id.clone());
                    offset += 1;
                    if merged_events.len() >= 100 {
                        break;
                    }
                }
                let txn_id = &first.transaction_id;
                let payload = if batch_ids.len() == 1 {
                    first.payload.clone()
                } else {
                    serde_json::json!({ "events": merged_events })
                };
                let url = format!(
                    "{}/_matrix/app/v1/transactions/{}",
                    appservice.url.trim_end_matches('/'),
                    txn_id
                );

                let result = client
                    .put(&url)
                    .bearer_auth(&appservice.hs_token)
                    .json(&payload)
                    .send()
                    .await;

                match &result {
                    Ok(resp) if resp.status().is_success() => {
                        if let Err(e) = bicerin_storage::appservice::mark_transactions_delivered(
                            &store,
                            &appservice.id,
                            &batch_ids,
                        )
                        .await
                        {
                            tracing::warn!(error = %e, appservice_id = %appservice.id, transaction_id = %txn_id, "failed to mark appservice transaction(s) delivered");
                        }
                        continue;
                    }
                    Ok(resp)
                        if resp.status().is_client_error()
                            && resp.status() != reqwest::StatusCode::TOO_MANY_REQUESTS =>
                    {
                        tracing::warn!(status = %resp.status(), appservice_id = %appservice.id, transaction_id = %txn_id, count = batch_ids.len(), "appservice permanently rejected transaction; dropping it");
                        if let Err(e) = bicerin_storage::appservice::mark_transactions_delivered(
                            &store,
                            &appservice.id,
                            &batch_ids,
                        )
                        .await
                        {
                            tracing::warn!(error = %e, appservice_id = %appservice.id, transaction_id = %txn_id, "failed to drop rejected appservice transaction(s)");
                        }
                        continue;
                    }
                    Ok(resp) => {
                        tracing::warn!(status = %resp.status(), appservice_id = %appservice.id, transaction_id = %txn_id, count = batch_ids.len(), "appservice transaction delivery rejected");
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, appservice_id = %appservice.id, transaction_id = %txn_id, count = batch_ids.len(), "appservice transaction delivery failed");
                    }
                }

                let next_attempts = first.attempts.saturating_add(1);
                if next_attempts >= APPSERVICE_MAX_ATTEMPTS {
                    tracing::warn!(appservice_id = %appservice.id, transaction_id = %txn_id, attempts = next_attempts, "appservice transaction exceeded max attempts; dropping it");
                    if let Err(e) = bicerin_storage::appservice::mark_transaction_delivered(
                        &store,
                        &appservice.id,
                        txn_id,
                    )
                    .await
                    {
                        tracing::warn!(error = %e, appservice_id = %appservice.id, transaction_id = %txn_id, "failed to drop exhausted appservice transaction");
                    }
                } else {
                    // Capped exponential backoff: 2s, 4s, 8s, ... up to 5 minutes.
                    let backoff_secs = appservice_retry_backoff_secs(first.attempts);
                    let next_retry_at =
                        chrono::Utc::now() + chrono::Duration::seconds(backoff_secs as i64);
                    if let Err(e) = bicerin_storage::appservice::increment_transaction_attempts(
                        &store,
                        &appservice.id,
                        txn_id,
                        next_retry_at,
                    )
                    .await
                    {
                        tracing::warn!(error = %e, appservice_id = %appservice.id, transaction_id = %txn_id, "failed to record appservice transaction retry");
                    }
                }
                // Do not deliver later transactions out of order for this appservice.
                break;
            }
        }
    }
}

fn appservice_retry_backoff_secs(attempts: i32) -> u64 {
    let exponent = attempts.max(0).saturating_add(1) as u32;
    2u64.saturating_pow(exponent).min(300)
}

/// Delivers queued push notifications (persisted by
/// `bicerin_events::push_dispatch`) to each pusher's Push Gateway URL,
/// re-validating the URL (SSRF protection), refusing redirects, and retrying
/// with capped exponential backoff up to `max_attempts`.
async fn run_push_delivery_worker(
    store: bicerin_storage::Store,
    allow_private_gateways: bool,
    max_attempts: u32,
    cancel: CancellationToken,
) {
    let client = delivery_client();
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    let mut prune_interval = tokio::time::interval(Duration::from_secs(3600));
    prune_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    prune_interval.tick().await;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = interval.tick() => {}
            _ = prune_interval.tick() => {
                let before = chrono::Utc::now().timestamp_millis() - DELIVERED_RETENTION_MS;
                match bicerin_storage::push::prune_delivered_pushes(&store, before).await {
                    Ok(removed) if removed > 0 => tracing::info!(removed, "pruned delivered pushes"),
                    Ok(_) => {}
                    Err(error) => tracing::warn!(error = %error, "failed to prune delivered pushes"),
                }
                continue;
            }
            _ = bicerin_events::PUSH_DELIVERY.notified() => {}
        }

        let pending = match bicerin_storage::push::get_pending_pushes(&store, 20).await {
            Ok(pending) => pending,
            Err(e) => {
                tracing::warn!(error = %e, "push delivery worker: failed to list pending pushes");
                continue;
            }
        };

        for push in pending {
            if cancel.is_cancelled() {
                return;
            }
            if let Err(error) =
                bicerin_events::push_url::validate_push_url(&push.url, allow_private_gateways).await
            {
                tracing::warn!(push_id = %push.id, url = %push.url, error = %error, "dropping queued push whose URL is no longer allowed");
                if let Err(e) = bicerin_storage::push::mark_push_delivered(&store, &push.id).await {
                    tracing::warn!(error = %e, push_id = %push.id, "failed to drop disallowed push");
                }
                continue;
            }

            let result = client.post(&push.url).json(&push.payload).send().await;
            match &result {
                Ok(resp) if resp.status().is_success() => {
                    if let Err(e) =
                        bicerin_storage::push::mark_push_delivered(&store, &push.id).await
                    {
                        tracing::warn!(error = %e, push_id = %push.id, "failed to mark push delivered");
                    }
                    continue;
                }
                Ok(resp)
                    if resp.status().is_client_error()
                        && resp.status() != reqwest::StatusCode::TOO_MANY_REQUESTS =>
                {
                    tracing::warn!(status = %resp.status(), push_id = %push.id, url = %push.url, "push gateway permanently rejected push; dropping it");
                    if let Err(e) =
                        bicerin_storage::push::mark_push_delivered(&store, &push.id).await
                    {
                        tracing::warn!(error = %e, push_id = %push.id, "failed to drop rejected push");
                    }
                    continue;
                }
                Ok(resp) => {
                    tracing::warn!(status = %resp.status(), push_id = %push.id, url = %push.url, "push delivery rejected");
                }
                Err(e) => {
                    tracing::warn!(error = %e, push_id = %push.id, url = %push.url, "push delivery failed");
                }
            }

            let next_attempts = push.attempts.saturating_add(1);
            if max_attempts > 0 && next_attempts as u32 >= max_attempts {
                tracing::warn!(push_id = %push.id, attempts = next_attempts, max_attempts, "push exceeded max attempts; dropping it");
                if let Err(e) = bicerin_storage::push::mark_push_delivered(&store, &push.id).await {
                    tracing::warn!(error = %e, push_id = %push.id, "failed to drop exhausted push");
                }
                continue;
            }

            let backoff_secs = appservice_retry_backoff_secs(push.attempts);
            let next_retry_at = chrono::Utc::now() + chrono::Duration::seconds(backoff_secs as i64);
            if let Err(e) =
                bicerin_storage::push::increment_push_attempts(&store, &push.id, next_retry_at)
                    .await
            {
                tracing::warn!(error = %e, push_id = %push.id, "failed to record push retry");
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %error, "failed to install Ctrl+C handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(error = %error, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    tracing::info!("shutdown signal received; draining connections");
}

async fn stop_worker(handle: JoinHandle<()>, name: &str) {
    if tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .is_err()
    {
        tracing::warn!(worker = name, "worker did not stop in time");
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::{appservice_retry_backoff_secs, validate_registration, RegistrationFile};

    fn registration_yaml(extra: &str) -> RegistrationFile {
        serde_yaml::from_str(&format!(
            r#"
id: example-bridge
url: http://127.0.0.1:29318
as_token: appservice-secret
hs_token: homeserver-secret
sender_localpart: bridgebot
namespaces:
  users:
    - regex: "^@bridge_.*:example.org$"
      exclusive: true
rate_limited: false
protocols: [example]
{extra}
"#
        ))
        .expect("valid appservice registration")
    }

    #[test]
    fn standard_appservice_registration_yaml_deserializes() {
        let registration = registration_yaml("");
        assert_eq!(registration.id, "example-bridge");
        assert_eq!(registration.url, "http://127.0.0.1:29318");
        assert_eq!(registration.sender_localpart, "bridgebot");
        assert!(!registration.rate_limited);
        assert!(registration.namespaces["users"].as_sequence().is_some());
        assert!(registration.protocols.is_some());
        validate_registration(&registration).expect("valid registration");
    }

    #[test]
    fn registration_validation_rejects_bad_urls_tokens_and_regex() {
        let mut reg = registration_yaml("");
        reg.url = "file:///etc/passwd".into();
        assert!(validate_registration(&reg).is_err());

        let mut reg = registration_yaml("");
        reg.as_token = "   ".into();
        assert!(validate_registration(&reg).is_err());

        let mut reg = registration_yaml("");
        reg.namespaces = serde_yaml::from_str("users:\n  - regex: \"[unclosed\"\n").unwrap();
        assert!(validate_registration(&reg).is_err());

        let mut reg = registration_yaml("");
        reg.url = "http://user:pass@example.org".into();
        assert!(validate_registration(&reg).is_err());
    }

    #[test]
    fn appservice_retry_backoff_doubles_then_caps_at_five_minutes() {
        assert_eq!(appservice_retry_backoff_secs(0), 2);
        assert_eq!(appservice_retry_backoff_secs(1), 4);
        assert_eq!(appservice_retry_backoff_secs(7), 256);
        assert_eq!(appservice_retry_backoff_secs(8), 300);
        assert_eq!(appservice_retry_backoff_secs(100), 300);
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let metrics_handle = Arc::new(
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .install_recorder()
            .map_err(|e| anyhow::anyhow!("failed to install Prometheus recorder: {}", e))?,
    );

    let args = Args::parse();
    let config = bicerin_config::BicerinConfig::load(args.config.as_deref())?;

    tracing::info!(server_name = %config.server.server_name, bind = %config.server.bind, backend = %config.database.backend, "starting bicerin-server");

    let store = if config.database.is_mongo() {
        let uri = config.database.mongo_uri.as_deref().ok_or_else(|| {
            anyhow::anyhow!("database.backend is \"mongodb\" but database.mongo_uri is not set")
        })?;
        bicerin_storage::Store::connect_mongo(uri, &config.database.mongo_database).await?
    } else {
        bicerin_storage::Store::connect_postgres(
            &config.database.url,
            config.database.max_connections,
            config.database.min_connections,
        )
        .await?
    };

    store.init_schema().await?;
    ensure_admin_service_account(&store, &config.server.server_name).await?;
    load_appservice_registrations(&store, &config).await?;

    let auth = Arc::new(bicerin_auth::AuthService::new(
        store.clone(),
        config.server.server_name.clone(),
    ));
    let rooms = Arc::new(bicerin_rooms::RoomService::new(store.clone()));
    let max_event_age_ms = config.retention.max_event_age_ms();
    let events = Arc::new(
        bicerin_events::EventService::new(store.clone(), config.server.server_name.clone())
            .with_max_event_age_ms(max_event_age_ms),
    );
    let sync_bus = Arc::new(bicerin_sync::subscriptions::SyncBus::new(4096));
    let sync = Arc::new(bicerin_sync::SyncService::new(
        store.clone(),
        sync_bus.clone(),
        config.server.server_name.clone(),
    ));

    let media_root = config
        .media
        .local_path
        .clone()
        .unwrap_or_else(|| "./media".to_string());
    tokio::fs::create_dir_all(&media_root)
        .await
        .map_err(|e| anyhow::anyhow!("failed to create media directory {}: {}", media_root, e))?;
    let media = Arc::new(bicerin_media::MediaService::new(
        store.clone(),
        media_root,
        config.server.server_name.clone(),
        config.media.max_upload_size_bytes,
    ));

    let rate_limiter = Arc::new(bicerin_http::ratelimit::RateLimiter::new(
        &config.rate_limiting,
    ));
    let signing_key = Arc::new(
        bicerin_http::server_keys::ServerSigningKey::load_or_generate(
            &config.server.signing_key_path,
        )
        .map_err(|e| anyhow::anyhow!("failed to load/generate server signing key: {}", e))?,
    );

    let state = AppState {
        pool: store.clone(),
        auth,
        rooms,
        events,
        sync,
        sync_bus,
        media,
        server_name: config.server.server_name.clone(),
        public_url: config.server.public_url.clone(),
        registration_enabled: config.matrix.registration_enabled,
        guest_access_enabled: config.matrix.guest_access_enabled,
        registration_shared_secret: config.matrix.registration_shared_secret.clone(),
        default_room_version: config.matrix.default_room_version.clone(),
        max_upload_size: config.media.max_upload_size_bytes,
        rate_limiter,
        signing_key,
        metrics_handle,
        admin_api_token: config.admin.api_token.clone(),
        request_id_header: config.server.request_id_header.clone(),
        push_allow_private_gateways: config.push.allow_private_gateways,
        push_max_attempts: config.push.max_attempts,
        registration_nonces: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
    };

    let app = bicerin_http::router(state);
    // Bind before spawning background workers so a bind failure exits cleanly.
    let listener = tokio::net::TcpListener::bind(&config.server.bind).await?;
    tracing::info!(addr = %config.server.bind, "listening");

    let cancel = CancellationToken::new();
    let mut workers: Vec<(&'static str, JoinHandle<()>)> = vec![
        (
            "appservice-delivery",
            tokio::spawn(run_appservice_delivery_worker(
                store.clone(),
                cancel.clone(),
            )),
        ),
        (
            "push-delivery",
            tokio::spawn(run_push_delivery_worker(
                store.clone(),
                config.push.allow_private_gateways,
                config.push.max_attempts,
                cancel.clone(),
            )),
        ),
    ];
    if config.retention.is_enabled() {
        tracing::info!(retention = ?config.retention, "retention enabled");
        workers.push((
            "retention",
            tokio::spawn(bicerin_events::retention::run_loop(
                store.clone(),
                config.server.server_name.clone(),
                config.retention.clone(),
            )),
        ));
    }

    let serve_result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await;

    cancel.cancel();
    for (name, handle) in workers {
        stop_worker(handle, name).await;
    }
    serve_result?;

    Ok(())
}
