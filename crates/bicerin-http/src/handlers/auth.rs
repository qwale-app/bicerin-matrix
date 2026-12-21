use crate::{extract::AuthUser, state::AppState, uia, util::*};
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use serde::Deserialize;
use serde_json::{json, Value};

const MAX_DELETE_DEVICES: usize = 100;

pub async fn get_versions() -> Json<Value> {
    Json(json!({
        "versions": [
            "r0.6.1", "v1.1", "v1.2", "v1.3", "v1.4", "v1.5",
            "v1.6", "v1.7", "v1.8", "v1.9", "v1.10", "v1.11"
        ],
        "unstable_features": {
            "com.bicerin.unfederated": true,
            "com.bicerin.e2ee": true,
            "com.beeper.batch_sending": true
        }
    }))
}

pub async fn well_known_client(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "m.homeserver": { "base_url": state.public_url }
    }))
}

pub async fn get_capabilities(State(state): State<AppState>) -> Json<Value> {
    let mut available = serde_json::Map::new();
    for version in ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"] {
        available.insert(version.to_string(), json!("stable"));
    }
    Json(json!({
        "capabilities": {
            "m.change_password": { "enabled": true },
            "m.room_versions": {
                "default": state.default_room_version,
                "available": available
            },
            "m.set_displayname": { "enabled": true },
            "m.set_avatar_url": { "enabled": true }
        }
    }))
}

pub async fn get_login_flows() -> Json<Value> {
    Json(
        json!({ "flows": [ { "type": "m.login.password" }, { "type": "m.login.application_service" } ] }),
    )
}

#[derive(Debug, Deserialize)]
pub struct Identifier {
    #[serde(rename = "type")]
    #[allow(dead_code)]
    pub id_type: Option<String>,
    pub user: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    #[serde(rename = "type")]
    pub login_type: String,
    pub identifier: Option<Identifier>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub device_id: Option<String>,
    pub initial_device_display_name: Option<String>,
}

pub async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<LoginRequest>,
) -> BicerinResult<Json<Value>> {
    if body.login_type == "m.login.application_service" {
        return login_as_appservice(state, headers, body).await;
    }

    if body.login_type != "m.login.password" {
        return Err(BicerinError::MatrixError {
            errcode: "M_UNKNOWN".to_string(),
            error: "Bad login type.".to_string(),
        });
    }

    let username = body
        .identifier
        .and_then(|i| i.user)
        .or(body.user)
        .ok_or_else(|| BicerinError::BadRequest("missing user identifier".to_string()))?;
    let password = body
        .password
        .ok_or_else(|| BicerinError::BadRequest("missing password".to_string()))?;

    let user_id = normalize_user_id(&username, &state.server_name);
    let login_localpart = user_id
        .strip_prefix('@')
        .and_then(|rest| rest.split(':').next())
        .unwrap_or(&username);
    if is_reserved_localpart(login_localpart) {
        return Err(BicerinError::Forbidden);
    }
    let user = match bicerin_storage::users::get_user(&state.pool, &user_id).await {
        Ok(user) => user,
        Err(bicerin_storage::db::StorageError::NotFound) => return Err(BicerinError::Forbidden),
        Err(error) => return Err(BicerinError::Internal(error.to_string())),
    };
    if user.is_deactivated {
        return Err(BicerinError::MatrixError {
            errcode: "M_USER_DEACTIVATED".to_string(),
            error: "This account has been deactivated".to_string(),
        });
    }
    let hash = user
        .password_hash
        .as_deref()
        .ok_or(BicerinError::Forbidden)?;
    if !bicerin_auth::password::verify_password_async(password, hash.to_string()).await {
        return Err(BicerinError::Forbidden);
    }

    let (access_token, device_id, refresh_token) = issue_session(
        &state,
        &user_id,
        body.device_id,
        body.initial_device_display_name,
    )
    .await?;

    Ok(Json(json!({
        "access_token": access_token,
        "refresh_token": refresh_token,
        "device_id": device_id,
        "user_id": user_id,
    })))
}

async fn ensure_appservice_target(state: &AppState, user_id: &str) -> BicerinResult<()> {
    match bicerin_storage::users::get_user(&state.pool, user_id).await {
        Ok(user) => {
            if user.is_deactivated {
                return Err(BicerinError::MatrixError {
                    errcode: "M_USER_DEACTIVATED".to_string(),
                    error: "This account has been deactivated".to_string(),
                });
            }
            Ok(())
        }
        Err(bicerin_storage::db::StorageError::NotFound) => {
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
                &state.pool,
                &bicerin_storage::users::UserRecord {
                    user_id: user_id.to_string(),
                    localpart,
                    password_hash: None,
                    display_name: None,
                    avatar_url: None,
                    is_guest: false,
                    is_deactivated: false,
                    created_at: chrono::Utc::now(),
                },
            )
            .await
            .or_else(ignore_user_exists)
        }
        Err(error) => Err(BicerinError::Internal(error.to_string())),
    }
}

/// `m.login.application_service`: the request must be authenticated with the
/// appservice's own `as_token` (not a normal user access token). The target
/// user (bot user by default, or `identifier.user`/`user` within the
/// appservice's namespace) is auto-created if it doesn't exist yet.
async fn login_as_appservice(
    state: AppState,
    headers: HeaderMap,
    body: LoginRequest,
) -> BicerinResult<Json<Value>> {
    let as_token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| BicerinError::MatrixError {
            errcode: "M_MISSING_TOKEN".to_string(),
            error: "Missing appservice access token".to_string(),
        })?;

    let appservice = bicerin_storage::appservice::get_appservice_by_as_token(&state.pool, as_token)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::Forbidden,
            other => BicerinError::Internal(other.to_string()),
        })?;

    let bot_user_id = bicerin_storage::appservice::bot_user_id(&appservice, &state.server_name);
    let user_id = match body.identifier.and_then(|i| i.user).or(body.user) {
        Some(username) => normalize_user_id(&username, &state.server_name),
        None => bot_user_id.clone(),
    };
    let target_server = user_id
        .strip_prefix('@')
        .and_then(|rest| rest.split_once(':'))
        .map(|(_, server)| server);
    if target_server != Some(state.server_name.as_str()) {
        return Err(BicerinError::MatrixError {
            errcode: "M_EXCLUSIVE".to_string(),
            error: "Appservice user IDs must belong to this homeserver".to_string(),
        });
    }

    if !bicerin_storage::appservice::owns_user(&appservice, &state.server_name, &user_id) {
        return Err(BicerinError::MatrixError {
            errcode: "M_EXCLUSIVE".to_string(),
            error: format!("Appservice {} does not own user {}", appservice.id, user_id),
        });
    }

    ensure_appservice_target(&state, &user_id).await?;

    let (access_token, device_id, refresh_token) = issue_session(
        &state,
        &user_id,
        body.device_id,
        body.initial_device_display_name,
    )
    .await?;

    Ok(Json(json!({
        "access_token": access_token,
        "refresh_token": refresh_token,
        "device_id": device_id,
        "user_id": user_id,
    })))
}

#[derive(Debug, Deserialize)]
pub struct RefreshTokenBody {
    pub refresh_token: String,
}

fn invalid_refresh_token() -> BicerinError {
    BicerinError::MatrixError {
        errcode: "M_UNKNOWN_TOKEN".to_string(),
        error: "Invalid or expired refresh token".to_string(),
    }
}

/// `POST /refresh`: exchanges a rotating refresh token for a new access token
/// and a new refresh token. The presented token is consumed atomically.
pub async fn refresh_token(
    State(state): State<AppState>,
    Json(body): Json<RefreshTokenBody>,
) -> BicerinResult<Json<Value>> {
    let refresh_token = body.refresh_token.trim();
    if refresh_token.is_empty() || refresh_token.len() > 512 {
        return Err(invalid_refresh_token());
    }
    let token_hash = bicerin_types::auth::hash_access_token(refresh_token).to_string();
    let Some(record) = bicerin_storage::users::consume_refresh_token(&state.pool, &token_hash)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?
    else {
        return Err(invalid_refresh_token());
    };
    if record
        .expires_at
        .is_some_and(|expires_at| expires_at < chrono::Utc::now())
    {
        return Err(invalid_refresh_token());
    }
    let user = match bicerin_storage::users::get_user(&state.pool, &record.user_id).await {
        Ok(user) if !user.is_deactivated => user,
        Ok(_) => {
            return Err(BicerinError::MatrixError {
                errcode: "M_USER_DEACTIVATED".to_string(),
                error: "This account has been deactivated".to_string(),
            });
        }
        Err(bicerin_storage::db::StorageError::NotFound) => return Err(invalid_refresh_token()),
        Err(error) => return Err(BicerinError::Internal(error.to_string())),
    };
    if bicerin_storage::users::get_device(&state.pool, &user.user_id, &record.device_id)
        .await
        .is_err()
    {
        return Err(invalid_refresh_token());
    }

    let access_token = bicerin_auth::token::generate_access_token();
    let access_hash = bicerin_types::auth::hash_access_token(&access_token).to_string();
    let now = chrono::Utc::now();
    bicerin_storage::users::create_access_token(
        &state.pool,
        &bicerin_storage::users::AccessTokenRecord {
            token_hash: access_hash,
            user_id: user.user_id.clone(),
            device_id: record.device_id.clone(),
            created_at: now,
            expires_at: None,
            last_used_at: None,
        },
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;

    let new_refresh_token = bicerin_auth::token::generate_access_token();
    let new_refresh_hash = bicerin_types::auth::hash_access_token(&new_refresh_token).to_string();
    bicerin_storage::users::create_refresh_token(
        &state.pool,
        &bicerin_storage::users::RefreshTokenRecord {
            token_hash: new_refresh_hash,
            user_id: user.user_id,
            device_id: record.device_id,
            created_at: now,
            expires_at: Some(now + chrono::Duration::days(30)),
        },
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;

    Ok(Json(json!({
        "access_token": access_token,
        "refresh_token": new_refresh_token,
        "token_type": "Bearer",
    })))
}

pub async fn logout(user: AuthUser, State(state): State<AppState>) -> BicerinResult<Json<Value>> {
    if user.is_appservice {
        return Ok(Json(json!({})));
    }
    let hash = bicerin_types::auth::hash_access_token(&user.access_token).to_string();
    bicerin_storage::users::delete_access_token(&state.pool, &hash)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    cleanup_device(&state, &user.user_id, &user.device_id).await?;
    state.auth.invalidate_token(&user.access_token).await;
    state
        .auth
        .invalidate_device_tokens(&user.user_id, &user.device_id);
    Ok(Json(json!({})))
}

pub async fn logout_all(
    user: AuthUser,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    bicerin_storage::users::delete_access_tokens_for_user(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_refresh_tokens_for_user(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_all_devices(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::crypto::delete_all_user_crypto(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::client_data::delete_to_device_messages_for_user(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    state.auth.invalidate_user_tokens(&user.user_id);
    super::websocket::revoke_user(&user.user_id);
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize, Default)]
pub struct RegisterRequest {
    #[serde(rename = "type")]
    pub login_type: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub device_id: Option<String>,
    pub initial_device_display_name: Option<String>,
    #[serde(default)]
    pub inhibit_login: bool,
    /// UIA auth object (`type`, `session`, ...). Kept as a raw JSON value so
    /// unknown Matrix auth fields are preserved for the UIA stage.
    pub auth: Option<Value>,
}

#[derive(Debug, Deserialize, Default)]
pub struct RegisterQuery {
    pub kind: Option<String>,
}

/// Registration implements a single-stage `m.login.dummy` User-Interactive
/// Authentication flow. Bicerin does not implement recaptcha/email/msisdn/terms
/// stages; see BICERIN_MATRIX_API.md for the full compatibility matrix.
pub async fn register(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<RegisterQuery>,
    Json(body): Json<RegisterRequest>,
) -> BicerinResult<Json<Value>> {
    if body.login_type.as_deref() == Some("m.login.application_service") {
        return register_as_appservice(state, headers, body).await;
    }

    if query.kind.as_deref() == Some("guest") {
        if !state.guest_access_enabled {
            return Err(BicerinError::MatrixError {
                errcode: "M_FORBIDDEN".to_string(),
                error: "Guest access is disabled".to_string(),
            });
        }
        let localpart = generate_localpart();
        let user_id = format!("@{}:{}", localpart, state.server_name);
        bicerin_storage::users::create_user(
            &state.pool,
            &bicerin_storage::users::UserRecord {
                user_id: user_id.clone(),
                localpart,
                password_hash: None,
                display_name: None,
                avatar_url: None,
                is_guest: true,
                is_deactivated: false,
                created_at: chrono::Utc::now(),
            },
        )
        .await
        .map_err(user_creation_error)?;

        if body.inhibit_login {
            return Ok(Json(json!({ "user_id": user_id })));
        }
        let (access_token, device_id, refresh_token) = issue_session(
            &state,
            &user_id,
            body.device_id,
            body.initial_device_display_name,
        )
        .await?;
        return Ok(Json(json!({
            "access_token": access_token,
            "refresh_token": refresh_token,
            "device_id": device_id,
            "user_id": user_id,
        })));
    }

    if !state.registration_enabled {
        return Err(BicerinError::MatrixError {
            errcode: "M_FORBIDDEN".to_string(),
            error: "Registration is disabled".to_string(),
        });
    }

    if let Some(username) = body.username.as_deref() {
        validate_localpart(username)?;
        if is_reserved_localpart(username) {
            return Err(BicerinError::MatrixError {
                errcode: "M_INVALID_USERNAME".to_string(),
                error: "This username is reserved.".to_string(),
            });
        }
    }
    let scope = format!("register:{}", body.username.as_deref().unwrap_or(""));
    let session = body
        .auth
        .as_ref()
        .and_then(|auth| auth.get("session"))
        .and_then(Value::as_str);
    let auth_type = body
        .auth
        .as_ref()
        .and_then(|auth| auth.get("type"))
        .and_then(Value::as_str);
    if auth_type != Some("m.login.dummy") || !uia::check_dummy(&scope, session) {
        return Err(uia::dummy_challenge(&scope));
    }

    let localpart = match body.username {
        Some(u) => u,
        None => generate_localpart(),
    };
    validate_localpart(&localpart)?;
    if is_reserved_localpart(&localpart) {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_USERNAME".to_string(),
            error: "This username is reserved.".to_string(),
        });
    }

    let password = body
        .password
        .ok_or_else(|| BicerinError::BadRequest("missing password".to_string()))?;
    bicerin_auth::password::validate_password(&password)?;

    let user_id = format!("@{}:{}", localpart, state.server_name);
    match bicerin_storage::users::get_user(&state.pool, &user_id).await {
        Ok(_) => {
            return Err(BicerinError::MatrixError {
                errcode: "M_USER_IN_USE".to_string(),
                error: "Desired user ID is already taken.".to_string(),
            });
        }
        Err(bicerin_storage::db::StorageError::NotFound) => {}
        Err(error) => return Err(BicerinError::Internal(error.to_string())),
    }

    let password_hash = bicerin_auth::password::hash_password_async(password)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;

    bicerin_storage::users::create_user(
        &state.pool,
        &bicerin_storage::users::UserRecord {
            user_id: user_id.clone(),
            localpart,
            password_hash: Some(password_hash),
            display_name: None,
            avatar_url: None,
            is_guest: false,
            is_deactivated: false,
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(user_creation_error)?;

    if body.inhibit_login {
        return Ok(Json(json!({ "user_id": user_id })));
    }

    let (access_token, device_id, refresh_token) = issue_session(
        &state,
        &user_id,
        body.device_id,
        body.initial_device_display_name,
    )
    .await?;

    Ok(Json(json!({
        "access_token": access_token,
        "refresh_token": refresh_token,
        "device_id": device_id,
        "user_id": user_id,
    })))
}

/// `m.login.application_service`-authenticated registration: the standard
/// mechanism mautrix/matrix-appservice-bridge use to provision ghost users.
async fn register_as_appservice(
    state: AppState,
    headers: HeaderMap,
    body: RegisterRequest,
) -> BicerinResult<Json<Value>> {
    let as_token = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| BicerinError::MatrixError {
            errcode: "M_MISSING_TOKEN".to_string(),
            error: "Missing appservice access token".to_string(),
        })?;

    let appservice = bicerin_storage::appservice::get_appservice_by_as_token(&state.pool, as_token)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::Forbidden,
            other => BicerinError::Internal(other.to_string()),
        })?;

    let localpart = body
        .username
        .ok_or_else(|| BicerinError::BadRequest("missing username".to_string()))?;
    validate_localpart(&localpart)?;
    let user_id = format!("@{}:{}", localpart, state.server_name);

    if !bicerin_storage::appservice::owns_user(&appservice, &state.server_name, &user_id) {
        return Err(BicerinError::MatrixError {
            errcode: "M_EXCLUSIVE".to_string(),
            error: format!("Appservice {} does not own user {}", appservice.id, user_id),
        });
    }

    ensure_appservice_target(&state, &user_id).await?;

    if body.inhibit_login {
        return Ok(Json(json!({ "user_id": user_id })));
    }

    let (access_token, device_id, refresh_token) = issue_session(
        &state,
        &user_id,
        body.device_id,
        body.initial_device_display_name,
    )
    .await?;

    Ok(Json(json!({
        "access_token": access_token,
        "refresh_token": refresh_token,
        "device_id": device_id,
        "user_id": user_id,
    })))
}

#[derive(Debug, Deserialize)]
pub struct AvailableQuery {
    pub username: String,
}

pub async fn register_available(
    State(state): State<AppState>,
    Query(query): Query<AvailableQuery>,
) -> BicerinResult<Json<Value>> {
    validate_localpart(&query.username)?;
    if is_reserved_localpart(&query.username) {
        return Err(BicerinError::MatrixError {
            errcode: "M_USER_IN_USE".to_string(),
            error: "Desired user ID is reserved.".to_string(),
        });
    }
    let user_id = format!("@{}:{}", query.username, state.server_name);
    match bicerin_storage::users::get_user(&state.pool, &user_id).await {
        Ok(_) => Err(BicerinError::MatrixError {
            errcode: "M_USER_IN_USE".to_string(),
            error: "Desired user ID is already taken.".to_string(),
        }),
        Err(bicerin_storage::db::StorageError::NotFound) => Ok(Json(json!({ "available": true }))),
        Err(error) => Err(BicerinError::Internal(error.to_string())),
    }
}

#[derive(Debug, Deserialize)]
pub struct ChangePasswordBody {
    pub new_password: String,
    /// Raw Matrix UIA auth object.
    pub auth: Option<Value>,
    /// Matrix default is true: revoke all sessions on password change.
    pub logout_devices: Option<bool>,
}

/// `POST /account/password`. Requires a password UIA stage, then updates the
/// hash and (by default) revokes every access token for the user.
pub async fn change_password(
    user: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<ChangePasswordBody>,
) -> BicerinResult<Json<Value>> {
    bicerin_auth::password::validate_password(&body.new_password)?;
    uia::require_password_for_user(&state, &user, body.auth.as_ref()).await?;

    let new_hash = bicerin_auth::password::hash_password_async(body.new_password)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::update_password_hash(&state.pool, &user.user_id, &new_hash)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;

    if body.logout_devices.unwrap_or(true) {
        bicerin_storage::users::delete_access_tokens_for_user(&state.pool, &user.user_id)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        bicerin_storage::users::delete_refresh_tokens_for_user(&state.pool, &user.user_id)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        state.auth.invalidate_user_tokens(&user.user_id);
        super::websocket::revoke_user(&user.user_id);
    }
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize, Default)]
pub struct DeactivateBody {
    /// Raw Matrix UIA auth object.
    pub auth: Option<Value>,
}

/// Removes credentials, crypto material, pushers, to-device messages, and room
/// memberships for a deactivated account. Shared by user and admin deactivation.
pub async fn deactivate_user_and_cleanup(state: &AppState, user_id: &str) -> BicerinResult<()> {
    if let Ok(rooms) = bicerin_storage::rooms::get_joined_rooms(&state.pool, user_id).await {
        for room_id in rooms {
            let reservation = match bicerin_storage::events::reserve_stream_id(&state.pool).await {
                Ok(reservation) => reservation,
                Err(error) => {
                    tracing::warn!(error = %error, room_id, user_id, "deactivation: failed to reserve stream position");
                    continue;
                }
            };
            let stream_id = reservation.id();
            let result = state
                .rooms
                .leave_room(&room_id, user_id, &state.server_name, stream_id)
                .await;
            drop(reservation);
            match result {
                Ok(_) => state.sync_bus.notify(room_id, stream_id),
                Err(error) => {
                    tracing::warn!(error = ?error, room_id, user_id, "deactivation: failed to leave room")
                }
            }
        }
    }

    bicerin_storage::users::set_user_deactivated(&state.pool, user_id, true)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_access_tokens_for_user(&state.pool, user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_refresh_tokens_for_user(&state.pool, user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_all_devices(&state.pool, user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::crypto::delete_all_user_crypto(&state.pool, user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::client_data::delete_to_device_messages_for_user(&state.pool, user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::push::delete_pushers_for_user(&state.pool, user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    state.auth.invalidate_user_tokens(user_id);
    super::websocket::revoke_user(user_id);
    Ok(())
}

/// `POST /account/deactivate`. Requires password UIA and performs full cleanup.
pub async fn deactivate_account(
    user: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<DeactivateBody>,
) -> BicerinResult<Json<Value>> {
    uia::require_password_for_user(&state, &user, body.auth.as_ref()).await?;
    deactivate_user_and_cleanup(&state, &user.user_id).await?;
    Ok(Json(json!({ "id_server_unbind_result": "no-support" })))
}

pub async fn whoami(user: AuthUser, State(state): State<AppState>) -> BicerinResult<Json<Value>> {
    let record = bicerin_storage::users::get_user(&state.pool, &user.user_id)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::Unauthorized,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({
        "user_id": user.user_id,
        "device_id": user.device_id,
        "is_guest": record.is_guest,
    })))
}

async fn issue_session(
    state: &AppState,
    user_id: &str,
    device_id: Option<String>,
    display_name: Option<String>,
) -> BicerinResult<(String, String, String)> {
    let device_id = match device_id {
        Some(device_id) => {
            let device_id = device_id.trim().to_string();
            if device_id.is_empty() || device_id.eq_ignore_ascii_case("APPSERVICE") {
                return Err(BicerinError::MatrixError {
                    errcode: "M_INVALID_PARAM".to_string(),
                    error: "Reserved or empty device_id".to_string(),
                });
            }
            if device_id.len() > 255 || device_id.chars().any(|c| c.is_control()) {
                return Err(BicerinError::MatrixError {
                    errcode: "M_INVALID_PARAM".to_string(),
                    error: "Invalid device_id".to_string(),
                });
            }
            device_id
        }
        None => bicerin_auth::token::generate_device_id(),
    };

    bicerin_storage::users::create_device(
        &state.pool,
        &bicerin_storage::users::DeviceRecord {
            device_id: device_id.clone(),
            user_id: user_id.to_string(),
            display_name,
            last_seen_ip: None,
            last_seen_ts: Some(chrono::Utc::now()),
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;

    let access_token = bicerin_auth::token::generate_access_token();
    let token_hash = bicerin_types::auth::hash_access_token(&access_token).to_string();

    bicerin_storage::users::create_access_token(
        &state.pool,
        &bicerin_storage::users::AccessTokenRecord {
            token_hash,
            user_id: user_id.to_string(),
            device_id: device_id.clone(),
            created_at: chrono::Utc::now(),
            expires_at: None,
            last_used_at: None,
        },
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;

    let refresh_token = bicerin_auth::token::generate_access_token();
    let refresh_hash = bicerin_types::auth::hash_access_token(&refresh_token).to_string();
    let now = chrono::Utc::now();
    bicerin_storage::users::create_refresh_token(
        &state.pool,
        &bicerin_storage::users::RefreshTokenRecord {
            token_hash: refresh_hash,
            user_id: user_id.to_string(),
            device_id: device_id.clone(),
            created_at: now,
            expires_at: Some(now + chrono::Duration::days(30)),
        },
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;

    Ok((access_token, device_id, refresh_token))
}

// --- Profile -----------------------------------------------------------

pub async fn get_profile(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let record = bicerin_storage::users::get_user(&state.pool, &user_id)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(
        json!({ "displayname": record.display_name, "avatar_url": record.avatar_url }),
    ))
}

pub async fn get_display_name(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let record = bicerin_storage::users::get_user(&state.pool, &user_id)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({ "displayname": record.display_name })))
}

#[derive(Debug, Deserialize, Default)]
pub struct DisplayNameBody {
    pub displayname: Option<String>,
}

pub async fn set_display_name(
    user: AuthUser,
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    Json(body): Json<DisplayNameBody>,
) -> BicerinResult<Json<Value>> {
    if user.user_id != user_id {
        return Err(BicerinError::Forbidden);
    }
    bicerin_storage::users::update_display_name(&state.pool, &user_id, body.displayname.as_deref())
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let record = bicerin_storage::users::get_user(&state.pool, &user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let changed = state
        .rooms
        .update_member_profile(
            &user_id,
            record.display_name.as_deref(),
            record.avatar_url.as_deref(),
            &state.server_name,
        )
        .await?;
    for (room_id, stream_id) in changed {
        state.sync_bus.notify(room_id, stream_id);
    }
    Ok(Json(json!({})))
}

pub async fn get_avatar_url(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let record = bicerin_storage::users::get_user(&state.pool, &user_id)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({ "avatar_url": record.avatar_url })))
}

#[derive(Debug, Deserialize, Default)]
pub struct AvatarUrlBody {
    pub avatar_url: Option<String>,
}

pub async fn set_avatar_url(
    user: AuthUser,
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    Json(body): Json<AvatarUrlBody>,
) -> BicerinResult<Json<Value>> {
    if user.user_id != user_id {
        return Err(BicerinError::Forbidden);
    }
    bicerin_storage::users::update_avatar_url(&state.pool, &user_id, body.avatar_url.as_deref())
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let record = bicerin_storage::users::get_user(&state.pool, &user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let changed = state
        .rooms
        .update_member_profile(
            &user_id,
            record.display_name.as_deref(),
            record.avatar_url.as_deref(),
            &state.server_name,
        )
        .await?;
    for (room_id, stream_id) in changed {
        state.sync_bus.notify(room_id, stream_id);
    }
    Ok(Json(json!({})))
}

// --- Devices -------------------------------------------------------------

pub async fn list_devices(
    user: AuthUser,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    let devices = bicerin_storage::users::list_devices(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let devices: Vec<Value> = devices.into_iter().map(device_to_json).collect();
    Ok(Json(json!({ "devices": devices })))
}

pub async fn get_device(
    user: AuthUser,
    State(state): State<AppState>,
    Path(device_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let device = bicerin_storage::users::get_device(&state.pool, &user.user_id, &device_id)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(device_to_json(device)))
}

#[derive(Debug, Deserialize, Default)]
pub struct UpdateDeviceBody {
    pub display_name: Option<String>,
}

pub async fn update_device(
    user: AuthUser,
    State(state): State<AppState>,
    Path(device_id): Path<String>,
    Json(body): Json<UpdateDeviceBody>,
) -> BicerinResult<Json<Value>> {
    if let Some(name) = body.display_name {
        bicerin_storage::users::update_device_display_name(
            &state.pool,
            &user.user_id,
            &device_id,
            &name,
        )
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    }
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize, Default)]
pub struct DeleteDeviceBody {
    pub auth: Option<Value>,
}

async fn cleanup_device(state: &AppState, user_id: &str, device_id: &str) -> BicerinResult<()> {
    let had_identity_keys =
        match bicerin_storage::crypto::get_device_keys(&state.pool, user_id, device_id).await {
            Ok(_) => true,
            Err(bicerin_storage::db::StorageError::NotFound) => false,
            Err(error) => return Err(BicerinError::Internal(error.to_string())),
        };
    bicerin_storage::crypto::delete_device_crypto_material(&state.pool, user_id, device_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    if had_identity_keys {
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let stream_id = reservation.id();
        bicerin_storage::cross_signing::record_device_change(
            &state.pool,
            user_id,
            stream_id,
            "changed",
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        drop(reservation);
        state.sync_bus.notify_all(stream_id);
    }
    bicerin_storage::client_data::delete_to_device_messages_for_device(
        &state.pool,
        user_id,
        device_id,
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_access_tokens_for_device(&state.pool, user_id, device_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_refresh_tokens_for_device(&state.pool, user_id, device_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::delete_device(&state.pool, user_id, device_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    state.auth.invalidate_device_tokens(user_id, device_id);
    super::websocket::revoke_device(user_id, device_id);
    Ok(())
}

pub async fn delete_device(
    user: AuthUser,
    State(state): State<AppState>,
    Path(device_id): Path<String>,
    body: Bytes,
) -> BicerinResult<Json<Value>> {
    let body: DeleteDeviceBody = if body.is_empty() {
        DeleteDeviceBody::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|error| BicerinError::BadRequest(format!("invalid JSON body: {error}")))?
    };
    uia::require_password_for_user(&state, &user, body.auth.as_ref()).await?;
    bicerin_storage::users::get_device(&state.pool, &user.user_id, &device_id)
        .await
        .map_err(|error| match error {
            bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    cleanup_device(&state, &user.user_id, &device_id).await?;
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
pub struct DeleteDevicesBody {
    pub auth: Option<Value>,
    #[serde(default)]
    pub devices: Vec<String>,
}

pub async fn delete_devices(
    user: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<DeleteDevicesBody>,
) -> BicerinResult<Json<Value>> {
    uia::require_password_for_user(&state, &user, body.auth.as_ref()).await?;
    let mut devices = body.devices;
    devices.sort();
    devices.dedup();
    if devices.len() > MAX_DELETE_DEVICES {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: format!("At most {MAX_DELETE_DEVICES} devices can be deleted per request"),
        });
    }
    for device_id in &devices {
        bicerin_storage::users::get_device(&state.pool, &user.user_id, device_id)
            .await
            .map_err(|error| match error {
                bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
                other => BicerinError::Internal(other.to_string()),
            })?;
    }
    for device_id in &devices {
        cleanup_device(&state, &user.user_id, device_id).await?;
    }
    Ok(Json(json!({})))
}

fn device_to_json(device: bicerin_storage::users::DeviceRecord) -> Value {
    json!({
        "device_id": device.device_id,
        "display_name": device.display_name,
        "last_seen_ip": device.last_seen_ip,
        "last_seen_ts": device.last_seen_ts.map(|t| t.timestamp_millis()),
    })
}
