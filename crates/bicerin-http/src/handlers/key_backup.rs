use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::room_keys::{BackupSessionRecord, BackupVersionRecord};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;

const BACKUP_ALGORITHM: &str = "m.megolm_backup.v1.curve25519-aes-sha2";
const MAX_BACKUP_ROOMS_PER_REQUEST: usize = 1000;
const MAX_BACKUP_SESSIONS_PER_ROOM: usize = 1000;
const MAX_BACKUP_SESSIONS_PER_REQUEST: usize = 5000;
const MAX_SESSION_DATA_BYTES: usize = 256 * 1024;
const MAX_AUTH_DATA_BYTES: usize = 64 * 1024;
const MAX_BACKUP_ID_LEN: usize = 255;
const MAX_SAFE_INDEX: i64 = 9_007_199_254_740_991;

/// Serializes backup-version mutations within this process so the
/// "current version" check and the write that follows cannot interleave with
/// version creation/deletion. Multi-instance deployments still need a shared
/// lock or user sharding.
fn backup_write_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn too_large(message: impl Into<String>) -> BicerinError {
    BicerinError::MatrixError {
        errcode: "M_TOO_LARGE".into(),
        error: message.into(),
    }
}

fn invalid_param(message: impl Into<String>) -> BicerinError {
    BicerinError::MatrixError {
        errcode: "M_INVALID_PARAM".into(),
        error: message.into(),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateBackupBody {
    pub algorithm: String,
    pub auth_data: Value,
}

pub async fn get_current_version(
    user: AuthUser,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    let version = bicerin_storage::room_keys::get_current_version(&state.pool, &user.user_id)
        .await
        .map_err(internal)?
        .ok_or(BicerinError::NotFound)?;
    Ok(Json(version_info(&state, &version).await?))
}

pub async fn create_version(
    user: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<CreateBackupBody>,
) -> BicerinResult<Json<Value>> {
    if body.algorithm != BACKUP_ALGORITHM {
        return Err(invalid_param("unsupported backup algorithm"));
    }
    validate_auth_data(&body.auth_data)?;
    let _guard = backup_write_lock().lock().await;
    let now = Utc::now();
    let created_at =
        match bicerin_storage::room_keys::get_current_version(&state.pool, &user.user_id)
            .await
            .map_err(internal)?
        {
            Some(current) if current.created_at >= now => {
                current.created_at + chrono::Duration::milliseconds(1)
            }
            _ => now,
        };
    let version = uuid::Uuid::new_v4().to_string();
    bicerin_storage::room_keys::create_version(
        &state.pool,
        &BackupVersionRecord {
            user_id: user.user_id,
            version: version.clone(),
            algorithm: body.algorithm,
            auth_data: body.auth_data,
            created_at,
        },
    )
    .await
    .map_err(internal)?;
    Ok(Json(json!({"version": version})))
}

pub async fn get_version(
    user: AuthUser,
    State(state): State<AppState>,
    Path(version): Path<String>,
) -> BicerinResult<Json<Value>> {
    let version = bicerin_storage::room_keys::get_version(&state.pool, &user.user_id, &version)
        .await
        .map_err(internal)?
        .ok_or(BicerinError::NotFound)?;
    Ok(Json(version_info(&state, &version).await?))
}

#[derive(Debug, Deserialize)]
pub struct UpdateBackupVersionBody {
    pub algorithm: String,
    pub auth_data: Value,
    pub version: Option<String>,
}

pub async fn update_version(
    user: AuthUser,
    State(state): State<AppState>,
    Path(version): Path<String>,
    Json(body): Json<UpdateBackupVersionBody>,
) -> BicerinResult<Json<Value>> {
    validate_auth_data(&body.auth_data)?;
    let _guard = backup_write_lock().lock().await;
    let existing = bicerin_storage::room_keys::get_version(&state.pool, &user.user_id, &version)
        .await
        .map_err(internal)?
        .ok_or(BicerinError::NotFound)?;
    validate_backup_version_update(
        &version,
        &existing.algorithm,
        body.version.as_deref(),
        &body.algorithm,
    )?;
    if !bicerin_storage::room_keys::update_version(
        &state.pool,
        &user.user_id,
        &version,
        body.auth_data,
    )
    .await
    .map_err(internal)?
    {
        return Err(BicerinError::NotFound);
    }
    Ok(Json(json!({})))
}

fn validate_auth_data(auth_data: &Value) -> BicerinResult<()> {
    if !auth_data.is_object() {
        return Err(BicerinError::BadRequest(
            "auth_data must be an object".into(),
        ));
    }
    if serde_json::to_vec(auth_data)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX)
        > MAX_AUTH_DATA_BYTES
    {
        return Err(too_large(format!(
            "auth_data must not exceed {MAX_AUTH_DATA_BYTES} bytes"
        )));
    }
    Ok(())
}

fn validate_backup_version_update(
    path_version: &str,
    existing_algorithm: &str,
    requested_version: Option<&str>,
    requested_algorithm: &str,
) -> BicerinResult<()> {
    if requested_version.is_some_and(|requested| requested != path_version) {
        return Err(invalid_param(
            "Version in the body must match the path version",
        ));
    }
    if requested_algorithm != existing_algorithm {
        return Err(invalid_param("Algorithm does not match the backup"));
    }
    Ok(())
}

pub async fn delete_version(
    user: AuthUser,
    State(state): State<AppState>,
    Path(version): Path<String>,
) -> BicerinResult<Json<Value>> {
    let _guard = backup_write_lock().lock().await;
    if !bicerin_storage::room_keys::delete_version(&state.pool, &user.user_id, &version)
        .await
        .map_err(internal)?
    {
        return Err(BicerinError::NotFound);
    }
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
pub struct BackupVersionQuery {
    pub version: Option<String>,
}

async fn required_version(
    state: &AppState,
    user_id: &str,
    version: Option<&str>,
    write: bool,
) -> BicerinResult<String> {
    let Some(version) = version else {
        return Err(BicerinError::BadRequest(
            "version query parameter is required".into(),
        ));
    };
    if version.is_empty()
        || version.len() > MAX_BACKUP_ID_LEN
        || version.chars().any(char::is_control)
    {
        return Err(invalid_param("invalid backup version"));
    }
    let current = bicerin_storage::room_keys::get_current_version(&state.pool, user_id)
        .await
        .map_err(internal)?
        .ok_or(BicerinError::NotFound)?;
    let exists = bicerin_storage::room_keys::get_version(&state.pool, user_id, version)
        .await
        .map_err(internal)?
        .is_some();
    if !exists {
        return Err(BicerinError::NotFound);
    }
    if write && current.version != version {
        return Err(BicerinError::WrongRoomKeysVersion {
            current_version: current.version,
        });
    }
    Ok(version.to_string())
}

#[derive(Debug, Deserialize)]
pub struct BackupRoomBody {
    pub sessions: HashMap<String, Value>,
}

#[derive(Debug, Deserialize)]
pub struct BackupRoomsBody {
    pub rooms: HashMap<String, BackupRoomBody>,
}

pub async fn put_keys(
    user: AuthUser,
    State(state): State<AppState>,
    Query(query): Query<BackupVersionQuery>,
    Json(body): Json<BackupRoomsBody>,
) -> BicerinResult<Json<Value>> {
    // Validate every room/session before acquiring the lock or writing rows.
    if body.rooms.len() > MAX_BACKUP_ROOMS_PER_REQUEST {
        return Err(too_large(format!(
            "at most {MAX_BACKUP_ROOMS_PER_REQUEST} rooms may be uploaded at once"
        )));
    }
    let mut total_sessions = 0usize;
    for (room_id, room) in &body.rooms {
        bicerin_events::validation::validate_room_id(room_id)?;
        if room.sessions.len() > MAX_BACKUP_SESSIONS_PER_ROOM {
            return Err(too_large(format!(
                "at most {MAX_BACKUP_SESSIONS_PER_ROOM} sessions may be uploaded per room"
            )));
        }
        total_sessions = total_sessions.saturating_add(room.sessions.len());
        if total_sessions > MAX_BACKUP_SESSIONS_PER_REQUEST {
            return Err(too_large(format!(
                "at most {MAX_BACKUP_SESSIONS_PER_REQUEST} sessions may be uploaded at once"
            )));
        }
        for (session_id, data) in &room.sessions {
            validate_session_id(session_id)?;
            validate_session_data(data)?;
        }
    }

    let _guard = backup_write_lock().lock().await;
    let version = required_version(&state, &user.user_id, query.version.as_deref(), true).await?;
    for (room_id, room) in body.rooms {
        for (session_id, data) in room.sessions {
            write_session(&state, &user.user_id, &version, &room_id, &session_id, data).await?;
        }
    }
    backup_update_response(&state, &user.user_id, &version).await
}

pub async fn put_room_keys(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Query(query): Query<BackupVersionQuery>,
    Json(body): Json<BackupRoomBody>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&room_id)?;
    if body.sessions.len() > MAX_BACKUP_SESSIONS_PER_ROOM {
        return Err(too_large(format!(
            "at most {MAX_BACKUP_SESSIONS_PER_ROOM} sessions may be uploaded per room"
        )));
    }
    for (session_id, data) in &body.sessions {
        validate_session_id(session_id)?;
        validate_session_data(data)?;
    }

    let _guard = backup_write_lock().lock().await;
    let version = required_version(&state, &user.user_id, query.version.as_deref(), true).await?;
    for (session_id, data) in body.sessions {
        write_session(&state, &user.user_id, &version, &room_id, &session_id, data).await?;
    }
    backup_update_response(&state, &user.user_id, &version).await
}

pub async fn put_room_session(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, session_id)): Path<(String, String)>,
    Query(query): Query<BackupVersionQuery>,
    Json(data): Json<Value>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&room_id)?;
    validate_session_id(&session_id)?;
    validate_session_data(&data)?;

    let _guard = backup_write_lock().lock().await;
    let version = required_version(&state, &user.user_id, query.version.as_deref(), true).await?;
    write_session(&state, &user.user_id, &version, &room_id, &session_id, data).await?;
    backup_update_response(&state, &user.user_id, &version).await
}

fn validate_session_id(session_id: &str) -> BicerinResult<()> {
    if session_id.is_empty()
        || session_id.len() > MAX_BACKUP_ID_LEN
        || session_id
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(BicerinError::BadRequest("invalid backup session ID".into()));
    }
    Ok(())
}

fn validate_session_data(data: &Value) -> BicerinResult<()> {
    let valid_index = |field: &str| {
        data.get(field)
            .and_then(Value::as_i64)
            .is_some_and(|value| (0..=MAX_SAFE_INDEX).contains(&value))
    };
    if !data.is_object()
        || !valid_index("first_message_index")
        || !valid_index("forwarded_count")
        || !data.get("is_verified").is_some_and(Value::is_boolean)
        || !data.get("session_data").is_some_and(Value::is_object)
    {
        return Err(BicerinError::BadRequest("backup session requires first_message_index, forwarded_count, is_verified, and session_data".into()));
    }
    let size = serde_json::to_vec(data)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX);
    if size > MAX_SESSION_DATA_BYTES {
        return Err(too_large(format!(
            "backup session data must not exceed {MAX_SESSION_DATA_BYTES} bytes"
        )));
    }
    Ok(())
}

async fn write_session(
    state: &AppState,
    user_id: &str,
    version: &str,
    room_id: &str,
    session_id: &str,
    data: Value,
) -> BicerinResult<bool> {
    bicerin_storage::room_keys::upsert_session(
        &state.pool,
        &BackupSessionRecord {
            user_id: user_id.to_string(),
            version: version.to_string(),
            room_id: room_id.to_string(),
            session_id: session_id.to_string(),
            data,
            updated_at: Utc::now(),
        },
    )
    .await
    .map_err(internal)
}

pub async fn get_keys(
    user: AuthUser,
    State(state): State<AppState>,
    Query(query): Query<BackupVersionQuery>,
) -> BicerinResult<Json<Value>> {
    let version = required_version(&state, &user.user_id, query.version.as_deref(), false).await?;
    let sessions =
        bicerin_storage::room_keys::get_sessions(&state.pool, &user.user_id, &version, None, None)
            .await
            .map_err(internal)?;
    let mut rooms: HashMap<String, Map<String, Value>> = HashMap::new();
    for session in sessions {
        rooms
            .entry(session.room_id)
            .or_default()
            .entry(session.session_id)
            .or_insert(session.data);
    }
    let rooms: HashMap<String, Value> = rooms
        .into_iter()
        .map(|(room_id, sessions)| (room_id, json!({"sessions": sessions})))
        .collect();
    let etag = etag_for_rooms(&rooms);
    Ok(Json(json!({"rooms": rooms, "etag": etag})))
}

pub async fn get_room_keys(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Query(query): Query<BackupVersionQuery>,
) -> BicerinResult<Json<Value>> {
    let version = required_version(&state, &user.user_id, query.version.as_deref(), false).await?;
    let sessions = bicerin_storage::room_keys::get_sessions(
        &state.pool,
        &user.user_id,
        &version,
        Some(&room_id),
        None,
    )
    .await
    .map_err(internal)?;
    let sessions: Map<String, Value> = sessions
        .into_iter()
        .map(|session| (session.session_id, session.data))
        .collect();
    Ok(Json(json!({"sessions": sessions})))
}

pub async fn get_room_session(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, session_id)): Path<(String, String)>,
    Query(query): Query<BackupVersionQuery>,
) -> BicerinResult<Json<Value>> {
    let version = required_version(&state, &user.user_id, query.version.as_deref(), false).await?;
    let session = bicerin_storage::room_keys::get_sessions(
        &state.pool,
        &user.user_id,
        &version,
        Some(&room_id),
        Some(&session_id),
    )
    .await
    .map_err(internal)?
    .into_iter()
    .next()
    .ok_or(BicerinError::NotFound)?;
    Ok(Json(session.data))
}

pub async fn delete_keys(
    user: AuthUser,
    State(state): State<AppState>,
    Query(query): Query<BackupVersionQuery>,
) -> BicerinResult<Json<Value>> {
    let _guard = backup_write_lock().lock().await;
    let version = required_version(&state, &user.user_id, query.version.as_deref(), false).await?;
    bicerin_storage::room_keys::delete_sessions(&state.pool, &user.user_id, &version, None, None)
        .await
        .map_err(internal)?;
    backup_update_response(&state, &user.user_id, &version).await
}

pub async fn delete_room_keys(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Query(query): Query<BackupVersionQuery>,
) -> BicerinResult<Json<Value>> {
    let _guard = backup_write_lock().lock().await;
    let version = required_version(&state, &user.user_id, query.version.as_deref(), false).await?;
    bicerin_storage::room_keys::delete_sessions(
        &state.pool,
        &user.user_id,
        &version,
        Some(&room_id),
        None,
    )
    .await
    .map_err(internal)?;
    backup_update_response(&state, &user.user_id, &version).await
}

pub async fn delete_room_session(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, session_id)): Path<(String, String)>,
    Query(query): Query<BackupVersionQuery>,
) -> BicerinResult<Json<Value>> {
    let _guard = backup_write_lock().lock().await;
    let version = required_version(&state, &user.user_id, query.version.as_deref(), false).await?;
    bicerin_storage::room_keys::delete_sessions(
        &state.pool,
        &user.user_id,
        &version,
        Some(&room_id),
        Some(&session_id),
    )
    .await
    .map_err(internal)?;
    backup_update_response(&state, &user.user_id, &version).await
}

async fn backup_update_response(
    state: &AppState,
    user_id: &str,
    version: &str,
) -> BicerinResult<Json<Value>> {
    let sessions =
        bicerin_storage::room_keys::get_sessions(&state.pool, user_id, version, None, None)
            .await
            .map_err(internal)?;
    let rooms = sessions
        .into_iter()
        .fold(
            HashMap::<String, Map<String, Value>>::new(),
            |mut rooms, session| {
                rooms
                    .entry(session.room_id)
                    .or_default()
                    .insert(session.session_id, session.data);
                rooms
            },
        )
        .into_iter()
        .map(|(room_id, sessions)| (room_id, json!({"sessions": sessions})))
        .collect::<HashMap<_, _>>();
    let total_count = bicerin_storage::room_keys::count_sessions(&state.pool, user_id, version)
        .await
        .map_err(internal)?;
    Ok(Json(
        json!({"count": total_count, "etag": etag_for_rooms(&rooms)}),
    ))
}

async fn version_info(state: &AppState, version: &BackupVersionRecord) -> BicerinResult<Value> {
    let sessions = bicerin_storage::room_keys::get_sessions(
        &state.pool,
        &version.user_id,
        &version.version,
        None,
        None,
    )
    .await
    .map_err(internal)?;
    let rooms = sessions
        .into_iter()
        .fold(
            HashMap::<String, Map<String, Value>>::new(),
            |mut rooms, session| {
                rooms
                    .entry(session.room_id)
                    .or_default()
                    .insert(session.session_id, session.data);
                rooms
            },
        )
        .into_iter()
        .map(|(room_id, sessions)| (room_id, json!({"sessions": sessions})))
        .collect::<HashMap<_, _>>();
    let count =
        bicerin_storage::room_keys::count_sessions(&state.pool, &version.user_id, &version.version)
            .await
            .map_err(internal)?;
    Ok(
        json!({"algorithm": version.algorithm, "auth_data": version.auth_data, "version": version.version, "count": count, "etag": etag_for_rooms(&rooms)}),
    )
}

fn canonical_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut sorted = Map::new();
            for key in keys {
                sorted.insert(key.clone(), canonical_json(&map[key]));
            }
            Value::Object(sorted)
        }
        Value::Array(values) => Value::Array(values.iter().map(canonical_json).collect()),
        other => other.clone(),
    }
}

fn etag_for_rooms(rooms: &HashMap<String, Value>) -> String {
    let canonical = rooms.iter().collect::<BTreeMap<_, _>>();
    let value = canonical_json(&json!(canonical));
    let serialized = serde_json::to_string(&value).unwrap_or_default();
    bicerin_types::auth::hash_access_token(&serialized).to_string()
}

fn internal(error: impl std::fmt::Display) -> BicerinError {
    BicerinError::Internal(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::{
        etag_for_rooms, validate_backup_version_update, validate_session_data, validate_session_id,
    };
    use serde_json::json;
    use std::collections::HashMap;

    #[test]
    fn room_key_backup_accepts_opaque_encrypted_session_payloads() {
        let data = json!({"first_message_index":0,"forwarded_count":0,"is_verified":true,"session_data":{"ciphertext":"encrypted"}});
        assert!(validate_session_data(&data).is_ok());
    }

    #[test]
    fn room_key_backup_rejects_incomplete_session_metadata() {
        assert!(validate_session_data(&json!({"session_data":{}})).is_err());
    }

    #[test]
    fn room_key_backup_rejects_negative_or_fractional_indices() {
        assert!(validate_session_data(&json!({"first_message_index":-1,"forwarded_count":0,"is_verified":true,"session_data":{}})).is_err());
        assert!(validate_session_data(&json!({"first_message_index":1.5,"forwarded_count":0,"is_verified":true,"session_data":{}})).is_err());
        assert!(validate_session_data(&json!({"first_message_index":0,"forwarded_count":-1,"is_verified":true,"session_data":{}})).is_err());
        assert!(validate_session_data(&json!({"first_message_index":0,"forwarded_count":0,"is_verified":true,"session_data":"not-an-object"})).is_err());
    }

    #[test]
    fn room_key_backup_rejects_oversized_session_data() {
        let data = json!({
            "first_message_index": 0,
            "forwarded_count": 0,
            "is_verified": true,
            "session_data": {"ciphertext": "a".repeat(300 * 1024)}
        });
        assert!(validate_session_data(&data).is_err());
    }

    #[test]
    fn room_key_backup_validates_session_ids() {
        assert!(validate_session_id("session_1").is_ok());
        assert!(validate_session_id("").is_err());
        assert!(validate_session_id("bad session").is_err());
        assert!(validate_session_id(&"a".repeat(256)).is_err());
    }

    #[test]
    fn room_key_backup_version_updates_must_preserve_version_and_algorithm() {
        let algorithm = "m.megolm_backup.v1.curve25519-aes-sha2";
        assert!(validate_backup_version_update("v1", algorithm, Some("v1"), algorithm).is_ok());
        assert!(validate_backup_version_update("v1", algorithm, None, algorithm).is_ok());
        assert!(validate_backup_version_update("v1", algorithm, Some("v2"), algorithm).is_err());
        assert!(validate_backup_version_update("v1", algorithm, None, "unsupported").is_err());
    }

    #[test]
    fn backup_etags_are_stable_for_identical_room_data_and_change_with_content() {
        let first = HashMap::from([(
            "!room:example.org".to_string(),
            json!({"sessions":{"S":"a", "T": {"z": 1, "a": 2}}}),
        )]);
        let same = first.clone();
        let changed = HashMap::from([(
            "!room:example.org".to_string(),
            json!({"sessions":{"S":"b"}}),
        )]);
        assert_eq!(etag_for_rooms(&first), etag_for_rooms(&same));
        assert_ne!(etag_for_rooms(&first), etag_for_rooms(&changed));
    }
}
