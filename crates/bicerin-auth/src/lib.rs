pub mod middleware;
pub mod password;
pub mod token;

use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::Store;
use chrono::{DateTime, Utc};
use moka::future::Cache;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The authenticated caller. `is_appservice` is explicit so handlers never
/// infer appservice status from a client-chosen device ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthIdentity {
    pub user_id: String,
    pub device_id: String,
    pub is_appservice: bool,
}

#[derive(Debug, Clone)]
struct CachedAuth {
    identity: AuthIdentity,
    expires_at: Option<DateTime<Utc>>,
    cached_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct AuthService {
    pub store: Store,
    pub server_name: String,
    token_cache: Cache<String, CachedAuth>,
    appservice_cache: Cache<String, Option<bicerin_storage::appservice::AppserviceRecord>>,
    appservice_user_cache: Cache<String, ()>,
    /// Local revocation clocks. Cache entries older than the clock are ignored
    /// immediately, even while Moka's asynchronous invalidation is pending.
    user_revocations: Arc<Mutex<HashMap<String, DateTime<Utc>>>>,
    device_revocations: Arc<Mutex<HashMap<String, DateTime<Utc>>>>,
}

impl AuthService {
    pub fn new(store: Store, server_name: String) -> Self {
        let token_cache = Cache::builder()
            .max_capacity(100_000)
            .time_to_live(Duration::from_secs(5 * 60))
            .support_invalidation_closures()
            .build();
        let appservice_cache = Cache::builder()
            .max_capacity(1_024)
            .time_to_live(Duration::from_secs(30))
            .build();
        let appservice_user_cache = Cache::builder()
            .max_capacity(100_000)
            .time_to_live(Duration::from_secs(60))
            .build();

        Self {
            store,
            server_name,
            token_cache,
            appservice_cache,
            appservice_user_cache,
            user_revocations: Arc::new(Mutex::new(HashMap::new())),
            device_revocations: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Cached appservice lookup by `as_token` (shared by auth and rate limiting).
    /// Negative lookups are cached briefly too so repeated user-token requests
    /// avoid hitting the datastore for the appservice table on every call.
    pub async fn get_appservice_by_token(
        &self,
        token: &str,
    ) -> BicerinResult<Option<bicerin_storage::appservice::AppserviceRecord>> {
        if let Some(cached) = self.appservice_cache.get(token).await {
            return Ok(cached);
        }
        let found =
            match bicerin_storage::appservice::get_appservice_by_as_token(&self.store, token).await
            {
                Ok(appservice) => Some(appservice),
                Err(bicerin_storage::db::StorageError::NotFound) => None,
                Err(error) => return Err(BicerinError::Internal(error.to_string())),
            };
        self.appservice_cache
            .insert(token.to_string(), found.clone())
            .await;
        Ok(found)
    }

    /// Authenticates a request's bearer/query-param token.
    ///
    /// `requested_user_id` is the optional `?user_id=` query parameter used by
    /// application services for identity assertion.
    pub async fn authenticate(
        &self,
        token: &str,
        requested_user_id: Option<&str>,
    ) -> BicerinResult<AuthIdentity> {
        if token.trim().is_empty() {
            return Err(BicerinError::Unauthorized);
        }
        if let Some(cached) = self.token_cache.get(token).await {
            if self.cached_entry_is_valid(token, &cached).await {
                return Ok(cached.identity);
            }
        }

        if let Some(appservice) = self.get_appservice_by_token(token).await? {
            return self
                .authenticate_as_appservice(&appservice, requested_user_id)
                .await;
        }

        let hashed_token = bicerin_types::auth::hash_access_token(token);
        let record =
            match bicerin_storage::users::get_access_token(&self.store, &hashed_token.to_string())
                .await
            {
                Ok(record) => record,
                Err(bicerin_storage::db::StorageError::NotFound) => {
                    return Err(BicerinError::Unauthorized)
                }
                Err(error) => return Err(BicerinError::Internal(error.to_string())),
            };

        let expires_at = record.expires_at;
        if expires_at.is_some_and(|expires_at| expires_at < Utc::now()) {
            self.token_cache.invalidate(token).await;
            return Err(BicerinError::Unauthorized);
        }

        let user = bicerin_storage::users::get_user(&self.store, &record.user_id)
            .await
            .map_err(|error| match error {
                bicerin_storage::db::StorageError::NotFound => BicerinError::Unauthorized,
                other => BicerinError::Internal(other.to_string()),
            })?;
        if user.is_deactivated {
            self.token_cache.invalidate(token).await;
            return Err(BicerinError::MatrixError {
                errcode: "M_USER_DEACTIVATED".into(),
                error: "This account has been deactivated".into(),
            });
        }

        let cached = CachedAuth {
            identity: AuthIdentity {
                user_id: record.user_id,
                device_id: record.device_id,
                is_appservice: false,
            },
            expires_at,
            cached_at: Utc::now(),
        };
        self.token_cache
            .insert(token.to_string(), cached.clone())
            .await;
        Ok(cached.identity)
    }

    async fn cached_entry_is_valid(&self, token: &str, cached: &CachedAuth) -> bool {
        if cached
            .expires_at
            .is_some_and(|expires_at| expires_at < Utc::now())
        {
            self.token_cache.invalidate(token).await;
            return false;
        }
        if let Ok(users) = self.user_revocations.lock() {
            if let Some(revoked_at) = users.get(&cached.identity.user_id) {
                if cached.cached_at <= *revoked_at {
                    return false;
                }
            }
        }
        if let Ok(devices) = self.device_revocations.lock() {
            let key = format!("{}:{}", cached.identity.user_id, cached.identity.device_id);
            if let Some(revoked_at) = devices.get(&key) {
                if cached.cached_at <= *revoked_at {
                    return false;
                }
            }
        }
        true
    }

    async fn authenticate_as_appservice(
        &self,
        appservice: &bicerin_storage::appservice::AppserviceRecord,
        requested_user_id: Option<&str>,
    ) -> BicerinResult<AuthIdentity> {
        let bot_user_id = bicerin_storage::appservice::bot_user_id(appservice, &self.server_name);
        let user_id = requested_user_id.unwrap_or(&bot_user_id).to_string();

        if !bicerin_storage::appservice::owns_user(appservice, &self.server_name, &user_id) {
            return Err(BicerinError::MatrixError {
                errcode: "M_EXCLUSIVE".to_string(),
                error: format!("Appservice {} does not own user {}", appservice.id, user_id),
            });
        }
        // Appservices may only act as users on this homeserver. Split after
        // the sigil so server names containing a port still compare exactly.
        let target_server = user_id
            .strip_prefix('@')
            .and_then(|rest| rest.split_once(':'))
            .map(|(_, server)| server);
        if target_server != Some(self.server_name.as_str()) {
            return Err(BicerinError::MatrixError {
                errcode: "M_EXCLUSIVE".to_string(),
                error: "Appservice user IDs must belong to this homeserver".to_string(),
            });
        }

        self.ensure_appservice_user(&user_id).await?;

        Ok(AuthIdentity {
            user_id,
            device_id: "APPSERVICE".to_string(),
            is_appservice: true,
        })
    }

    async fn ensure_appservice_user(&self, user_id: &str) -> BicerinResult<()> {
        if self.appservice_user_cache.get(user_id).await.is_some() {
            return Ok(());
        }
        match bicerin_storage::users::get_user(&self.store, user_id).await {
            Ok(user) => {
                if user.is_deactivated {
                    return Err(BicerinError::MatrixError {
                        errcode: "M_USER_DEACTIVATED".to_string(),
                        error: "This account has been deactivated".to_string(),
                    });
                }
                self.appservice_user_cache
                    .insert(user_id.to_string(), ())
                    .await;
                return Ok(());
            }
            Err(bicerin_storage::db::StorageError::NotFound) => {}
            Err(error) => return Err(BicerinError::Internal(error.to_string())),
        }

        let localpart = user_id
            .strip_prefix('@')
            .and_then(|rest| rest.split(':').next())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| BicerinError::MatrixError {
                errcode: "M_EXCLUSIVE".to_string(),
                error: "Invalid appservice user ID".to_string(),
            })?
            .to_string();

        bicerin_storage::users::create_user(
            &self.store,
            &bicerin_storage::users::UserRecord {
                user_id: user_id.to_string(),
                localpart,
                password_hash: None,
                display_name: None,
                avatar_url: None,
                is_guest: false,
                is_deactivated: false,
                created_at: Utc::now(),
            },
        )
        .await
        .or_else(|error| match error {
            bicerin_storage::db::StorageError::Conflict(_) => Ok(()),
            other => Err(BicerinError::Internal(other.to_string())),
        })?;

        self.appservice_user_cache
            .insert(user_id.to_string(), ())
            .await;
        Ok(())
    }

    pub async fn invalidate_token(&self, token: &str) {
        self.token_cache.invalidate(token).await;
        self.token_cache.run_pending_tasks().await;
    }

    /// Drops every cached token for a user (logout-all, deactivation).
    pub fn invalidate_user_tokens(&self, user_id: &str) {
        if let Ok(mut revocations) = self.user_revocations.lock() {
            revocations.insert(user_id.to_string(), Utc::now());
        }
        let user_id_owned = user_id.to_string();
        let _ = self
            .token_cache
            .invalidate_entries_if(move |_, cached| cached.identity.user_id == user_id_owned);
        let cache = self.appservice_user_cache.clone();
        let user_id_owned = user_id.to_string();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                cache.invalidate(&user_id_owned).await;
            });
        }
    }

    /// Drops every cached token for one device (device deletion).
    pub fn invalidate_device_tokens(&self, user_id: &str, device_id: &str) {
        if let Ok(mut revocations) = self.device_revocations.lock() {
            revocations.insert(format!("{user_id}:{device_id}"), Utc::now());
        }
        let user_id = user_id.to_string();
        let device_id = device_id.to_string();
        let _ = self.token_cache.invalidate_entries_if(move |_, cached| {
            cached.identity.user_id == user_id && cached.identity.device_id == device_id
        });
    }
}
