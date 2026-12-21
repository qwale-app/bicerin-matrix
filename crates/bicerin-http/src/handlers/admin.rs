use crate::{extract::AdminAuth, state::AppState};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use serde::Deserialize;
use serde_json::{json, Value};

/// The server version: the release tag when built by the deploy workflow (`BICERIN_VERSION`), else the crate version.
pub const VERSION: &str = match option_env!("BICERIN_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

/// Unauthenticated liveness/version check (`/_bicerin/health`): 200 with the version when the datastore answers,
/// 503 when it doesn't.
pub async fn health(State(state): State<AppState>) -> Response {
    match state.pool.ping().await {
        Ok(_) => Json(json!({ "status": "ok", "version": VERSION })).into_response(),
        Err(error) => {
            tracing::warn!(error = %error, "health check: datastore unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "status": "unhealthy", "version": VERSION })),
            )
                .into_response()
        }
    }
}

pub async fn get_stats(
    _admin: AdminAuth,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    let users = bicerin_storage::users::count_users(&state.pool)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let rooms = bicerin_storage::rooms::count_rooms(&state.pool)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    Ok(Json(json!({ "users": users, "rooms": rooms })))
}

#[derive(Debug, Deserialize, Default)]
pub struct ListUsersQuery {
    pub limit: Option<u32>,
    pub from: Option<String>,
}

pub async fn list_users(
    _admin: AdminAuth,
    State(state): State<AppState>,
    Query(query): Query<ListUsersQuery>,
) -> BicerinResult<Json<Value>> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200) as i64;
    let offset = match query.from.as_deref() {
        Some(token) => token
            .parse::<i64>()
            .ok()
            .filter(|offset| *offset >= 0)
            .ok_or_else(|| BicerinError::BadRequest("invalid from token".into()))?,
        None => 0,
    };
    let mut users = bicerin_storage::users::list_users_page(&state.pool, limit + 1, offset)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let has_more = users.len() as i64 > limit;
    if has_more {
        users.truncate(limit as usize);
    }
    let chunk: Vec<Value> = users
        .into_iter()
        .map(|user| {
            json!({
                "user_id": user.user_id,
                "is_guest": user.is_guest,
                "is_deactivated": user.is_deactivated,
                "created_at": user.created_at,
            })
        })
        .collect();
    let next_token = has_more.then(|| (offset + limit).to_string());
    Ok(Json(json!({ "users": chunk, "next_token": next_token })))
}

pub async fn deactivate_user(
    _admin: AdminAuth,
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let localpart = user_id
        .strip_prefix('@')
        .and_then(|rest| rest.split(':').next())
        .unwrap_or(&user_id);
    if crate::util::is_reserved_localpart(localpart) {
        return Err(BicerinError::MatrixError {
            errcode: "M_FORBIDDEN".to_string(),
            error: "The reserved admin service account cannot be deactivated.".to_string(),
        });
    }
    match bicerin_storage::users::get_user(&state.pool, &user_id).await {
        Ok(_) => {}
        Err(bicerin_storage::db::StorageError::NotFound) => return Err(BicerinError::NotFound),
        Err(error) => return Err(BicerinError::Internal(error.to_string())),
    }
    super::auth::deactivate_user_and_cleanup(&state, &user_id).await?;
    Ok(Json(json!({})))
}

/// Hard-deletes a user record and all user-keyed data (idempotent). Returns
/// `{ deleted, rooms }` so callers can also delete any rooms the user belonged to.
pub async fn delete_user(
    _admin: AdminAuth,
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let localpart = user_id
        .strip_prefix('@')
        .and_then(|rest| rest.split(':').next())
        .unwrap_or(&user_id);
    if crate::util::is_reserved_localpart(localpart) {
        return Err(BicerinError::MatrixError {
            errcode: "M_FORBIDDEN".to_string(),
            error: "The reserved admin service account cannot be deleted.".to_string(),
        });
    }
    let rooms = bicerin_storage::rooms::get_joined_rooms(&state.pool, &user_id)
        .await
        .unwrap_or_default();
    if bicerin_storage::users::get_user(&state.pool, &user_id)
        .await
        .is_ok()
    {
        super::auth::deactivate_user_and_cleanup(&state, &user_id).await?;
    }
    let deleted = bicerin_storage::users::delete_user_completely(&state.pool, &user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    state.auth.invalidate_user_tokens(&user_id);
    super::websocket::revoke_user(&user_id);
    Ok(Json(json!({ "deleted": deleted, "rooms": rooms })))
}

const NONCE_TTL: std::time::Duration = std::time::Duration::from_secs(5 * 60);
const MAX_NONCES: usize = 10_000;

/// Deletes a room completely (state, members, messages). Idempotent: an unknown room is not an error.
pub async fn delete_room(
    _admin: AdminAuth,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let members = bicerin_storage::rooms::get_room_members(&state.pool, &room_id)
        .await
        .unwrap_or_default();
    let member_users: Vec<String> = members.into_iter().map(|member| member.user_id).collect();
    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let stream_id = reservation.id();
    let removed = bicerin_storage::prune::delete_rooms(&state.pool, std::slice::from_ref(&room_id))
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    drop(reservation);
    if removed > 0 {
        for user_id in member_users {
            state.sync_bus.notify_user(user_id, stream_id);
        }
    }
    Ok(Json(json!({ "deleted": removed })))
}

/// Issues a single-use nonce for shared-secret registration.
pub async fn registration_nonce(State(state): State<AppState>) -> BicerinResult<Json<Value>> {
    if state.registration_shared_secret.is_none() {
        return Err(BicerinError::NotFound);
    }
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let now = std::time::Instant::now();
    let mut nonces = state
        .registration_nonces
        .lock()
        .expect("registration nonce lock poisoned");
    nonces.retain(|_, issued_at| now.duration_since(*issued_at) < NONCE_TTL);
    if nonces.len() >= MAX_NONCES {
        return Err(BicerinError::RateLimited);
    }
    nonces.insert(nonce.clone(), now);
    Ok(Json(json!({ "nonce": nonce })))
}

#[derive(Debug, Deserialize)]
pub struct SharedSecretRegisterBody {
    pub nonce: String,
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub admin: bool,
    pub mac: String,
}

/// Shared-secret registration (`/_bicerin/admin/register`): a Synapse-style
/// out-of-band registration mechanism for provisioning accounts using
/// `matrix.registration_shared_secret` instead of UIA.
pub async fn shared_secret_register(
    State(state): State<AppState>,
    Json(body): Json<SharedSecretRegisterBody>,
) -> BicerinResult<Json<Value>> {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    let Some(secret) = state.registration_shared_secret.as_deref() else {
        return Err(BicerinError::NotFound);
    };
    if body.admin {
        return Err(BicerinError::MatrixError {
            errcode: "M_FORBIDDEN".into(),
            error: "Admin accounts are not supported by this server".into(),
        });
    }
    crate::util::validate_localpart(&body.username)?;
    bicerin_auth::password::validate_password(&body.password)?;

    let admin_flag = "notadmin";
    let message = format!(
        "{}\0{}\0{}\0{}",
        body.nonce, body.username, body.password, admin_flag
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    mac.update(message.as_bytes());
    let expected = hex::encode(mac.finalize().into_bytes());
    use subtle::ConstantTimeEq;
    if !bool::from(
        expected
            .as_bytes()
            .ct_eq(body.mac.to_lowercase().as_bytes()),
    ) {
        return Err(BicerinError::Forbidden);
    }

    {
        let now = std::time::Instant::now();
        let mut nonces = state
            .registration_nonces
            .lock()
            .expect("registration nonce lock poisoned");
        nonces.retain(|_, issued_at| now.duration_since(*issued_at) < NONCE_TTL);
        match nonces.get(&body.nonce) {
            Some(issued_at) if now.duration_since(*issued_at) < NONCE_TTL => {
                nonces.remove(&body.nonce);
            }
            _ => {
                return Err(BicerinError::BadRequest(
                    "unknown or expired nonce".to_string(),
                ))
            }
        }
    }

    let user_id = format!("@{}:{}", body.username, state.server_name);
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
    let password_hash = bicerin_auth::password::hash_password_async(body.password)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    bicerin_storage::users::create_user(
        &state.pool,
        &bicerin_storage::users::UserRecord {
            user_id: user_id.clone(),
            localpart: body.username,
            password_hash: Some(password_hash),
            display_name: None,
            avatar_url: None,
            is_guest: false,
            is_deactivated: false,
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(crate::util::user_creation_error)?;

    Ok(Json(json!({ "user_id": user_id })))
}

#[cfg(test)]
mod tests {
    use super::ListUsersQuery;

    #[test]
    fn list_users_query_defaults_are_stable() {
        let query = ListUsersQuery::default();
        assert_eq!(query.limit, None);
        assert_eq!(query.from, None);
    }
}
