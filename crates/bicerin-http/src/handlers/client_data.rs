use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{Path, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::client_data::{AccountDataRecord, ToDeviceMessageRecord};
use bicerin_storage::transactions::{
    claim_transaction, finish_transaction, get_transaction, is_pending_result, pending_result,
    release_transaction, TransactionClaim, TransactionRecord,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

const MAX_TO_DEVICE_USERS: usize = 100;
const MAX_TO_DEVICE_DEVICES_PER_USER: usize = 100;
const MAX_TO_DEVICE_MESSAGES: usize = 1000;
const MAX_IDENTIFIER_LEN: usize = 255;

fn internal(error: impl std::fmt::Display) -> BicerinError {
    BicerinError::Internal(error.to_string())
}

fn too_large(message: impl Into<String>) -> BicerinError {
    BicerinError::MatrixError {
        errcode: "M_TOO_LARGE".into(),
        error: message.into(),
    }
}

fn ensure_own_user(authenticated_user: &str, requested_user: &str) -> BicerinResult<()> {
    if authenticated_user == requested_user {
        Ok(())
    } else {
        Err(BicerinError::Forbidden)
    }
}

fn validate_identifier(label: &str, value: &str) -> BicerinResult<()> {
    if value.is_empty() || value.len() > MAX_IDENTIFIER_LEN || value.chars().any(char::is_control) {
        return Err(BicerinError::BadRequest(format!("invalid {label}")));
    }
    Ok(())
}

pub async fn get_account_data(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, event_type)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_event_type(&event_type)?;
    let records = bicerin_storage::client_data::get_account_data(&state.pool, &requested_user, "")
        .await
        .map_err(internal)?;
    let record = records
        .into_iter()
        .find(|record| record.event_type == event_type)
        .ok_or(BicerinError::NotFound)?;
    Ok(Json(record.content))
}

pub async fn put_account_data(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, event_type)): Path<(String, String)>,
    Json(content): Json<Value>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_event_type(&event_type)?;
    bicerin_events::validation::validate_event_content(&content)?;
    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    bicerin_storage::client_data::upsert_account_data(
        &state.pool,
        &AccountDataRecord {
            user_id: user.user_id.clone(),
            room_id: String::new(),
            event_type,
            content,
            stream_id,
            updated_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(internal)?;
    drop(reservation);
    state.sync_bus.notify_user(user.user_id, stream_id);
    Ok(Json(json!({})))
}

pub async fn get_room_account_data(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, room_id, event_type)): Path<(String, String, String)>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_event_type(&event_type)?;
    ensure_joined(&state, &user.user_id, &room_id).await?;
    let records =
        bicerin_storage::client_data::get_account_data(&state.pool, &requested_user, &room_id)
            .await
            .map_err(internal)?;
    let record = records
        .into_iter()
        .find(|record| record.event_type == event_type)
        .ok_or(BicerinError::NotFound)?;
    Ok(Json(record.content))
}

pub async fn put_room_account_data(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, room_id, event_type)): Path<(String, String, String)>,
    Json(content): Json<Value>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_room_id(&room_id)?;
    bicerin_events::validation::validate_event_type(&event_type)?;
    bicerin_events::validation::validate_event_content(&content)?;
    ensure_joined(&state, &user.user_id, &room_id).await?;
    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    bicerin_storage::client_data::upsert_account_data(
        &state.pool,
        &AccountDataRecord {
            user_id: user.user_id.clone(),
            room_id: room_id.clone(),
            event_type,
            content,
            stream_id,
            updated_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(internal)?;
    drop(reservation);
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(json!({})))
}

async fn ensure_joined(state: &AppState, user_id: &str, room_id: &str) -> BicerinResult<()> {
    match bicerin_storage::rooms::get_room_member(&state.pool, room_id, user_id).await {
        Ok(member) if member.membership == "join" => Ok(()),
        Ok(_) => Err(BicerinError::Forbidden),
        Err(bicerin_storage::db::StorageError::NotFound) => Err(BicerinError::NotFound),
        Err(error) => Err(internal(error)),
    }
}

#[derive(Debug, Deserialize)]
pub struct SendToDeviceBody {
    pub messages: HashMap<String, HashMap<String, Value>>,
}

async fn resolve_existing_transaction(
    state: &AppState,
    existing: TransactionRecord,
    user: &AuthUser,
    txn_id: &str,
    endpoint: &str,
) -> BicerinResult<Json<Value>> {
    if !is_pending_result(&existing.result) {
        return Ok(Json(existing.result));
    }
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let current = get_transaction(
            &state.pool,
            &user.user_id,
            &user.device_id,
            txn_id,
            endpoint,
        )
        .await
        .map_err(internal)?;
        match current {
            Some(record) if !is_pending_result(&record.result) => {
                return Ok(Json(record.result));
            }
            Some(_) => {}
            None => {
                return Err(BicerinError::MatrixError {
                    errcode: "M_UNKNOWN".into(),
                    error: "The transaction was not completed; retry the request".into(),
                });
            }
        }
    }
    Err(BicerinError::MatrixError {
        errcode: "M_UNKNOWN".into(),
        error: "The transaction is still being processed".into(),
    })
}

async fn deliver_to_device(
    state: &AppState,
    user: &AuthUser,
    event_type: &str,
    txn_id: &str,
    endpoint: &str,
    planned: &[(String, String, Value)],
) -> BicerinResult<()> {
    let result = json!({});
    if planned.is_empty() {
        finish_transaction(
            &state.pool,
            &user.user_id,
            &user.device_id,
            txn_id,
            endpoint,
            &result,
        )
        .await
        .map_err(internal)?;
        return Ok(());
    }

    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    let mut notified = HashSet::new();
    for (target_user, device_id, content) in planned {
        let identity = json!([
            user.user_id,
            user.device_id,
            event_type,
            txn_id,
            target_user,
            device_id
        ]);
        let message_id = bicerin_types::auth::hash_access_token(&identity.to_string()).to_string();
        bicerin_storage::client_data::insert_to_device_message(
            &state.pool,
            &ToDeviceMessageRecord {
                message_id,
                user_id: target_user.clone(),
                device_id: device_id.clone(),
                sender: user.user_id.clone(),
                event_type: event_type.to_string(),
                content: content.clone(),
                stream_id,
                delivered_sync_token: None,
                created_at: chrono::Utc::now(),
            },
        )
        .await
        .map_err(internal)?;
        notified.insert(target_user.clone());
    }
    finish_transaction(
        &state.pool,
        &user.user_id,
        &user.device_id,
        txn_id,
        endpoint,
        &result,
    )
    .await
    .map_err(internal)?;
    drop(reservation);
    for target_user in notified {
        state.sync_bus.notify_user(target_user, stream_id);
    }
    Ok(())
}

pub async fn send_to_device(
    user: AuthUser,
    State(state): State<AppState>,
    Path((event_type, txn_id)): Path<(String, String)>,
    Json(body): Json<SendToDeviceBody>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_event_type(&event_type)?;
    validate_identifier("transaction ID", &txn_id)?;
    if body.messages.len() > MAX_TO_DEVICE_USERS {
        return Err(too_large(format!(
            "a transaction may target at most {MAX_TO_DEVICE_USERS} users"
        )));
    }
    let endpoint = format!("sendToDevice:{event_type}");

    // Validate and plan the entire request before any transaction state or
    // message rows are written.
    let mut planned = Vec::new();
    for (target_user, target_devices) in body.messages {
        bicerin_events::validation::validate_user_id(&target_user)?;
        if target_devices.len() > MAX_TO_DEVICE_DEVICES_PER_USER {
            return Err(too_large(format!(
                "a transaction may target at most {MAX_TO_DEVICE_DEVICES_PER_USER} devices per user"
            )));
        }
        if target_devices.is_empty() {
            continue;
        }
        let Some((_, target_server)) = target_user.rsplit_once(':') else {
            unreachable!("validated Matrix user ID")
        };
        if target_server != state.server_name {
            continue; // Federation is not enabled by this single-homeserver deployment.
        }
        match bicerin_storage::users::get_user(&state.pool, &target_user).await {
            Ok(_) => {}
            Err(bicerin_storage::db::StorageError::NotFound) => continue,
            Err(error) => return Err(internal(error)),
        }
        if target_user != user.user_id
            && !user.is_appservice
            && !bicerin_storage::rooms::users_share_room(&state.pool, &user.user_id, &target_user)
                .await
                .map_err(internal)?
        {
            return Err(BicerinError::MatrixError {
                errcode: "M_FORBIDDEN".into(),
                error: "You do not share a room with the target user".into(),
            });
        }
        let known_devices = bicerin_storage::users::list_devices(&state.pool, &target_user)
            .await
            .map_err(internal)?;
        let mut addressed_devices = HashSet::new();
        for (requested_device, content) in target_devices {
            if requested_device.is_empty() || !content.is_object() {
                return Err(BicerinError::BadRequest(
                    "each send-to-device entry needs a device ID and object content".into(),
                ));
            }
            if requested_device != "*" {
                validate_identifier("device ID", &requested_device)?;
            }
            bicerin_events::validation::validate_event_content(&content)?;
            let devices: Vec<String> = if requested_device == "*" {
                known_devices
                    .iter()
                    .map(|device| device.device_id.clone())
                    .collect()
            } else if known_devices
                .iter()
                .any(|device| device.device_id == requested_device)
            {
                vec![requested_device]
            } else {
                Vec::new()
            };
            for device_id in devices {
                if !addressed_devices.insert(device_id.clone()) {
                    return Err(BicerinError::BadRequest(
                        "a device may receive only one message per transaction".into(),
                    ));
                }
                if planned.len() >= MAX_TO_DEVICE_MESSAGES {
                    return Err(too_large(format!(
                        "a transaction may send at most {MAX_TO_DEVICE_MESSAGES} messages"
                    )));
                }
                planned.push((target_user.clone(), device_id, content.clone()));
            }
        }
    }

    let claim = claim_transaction(
        &state.pool,
        &TransactionRecord {
            user_id: user.user_id.clone(),
            device_id: user.device_id.clone(),
            txn_id: txn_id.clone(),
            endpoint: endpoint.clone(),
            result: pending_result(),
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(internal)?;

    match claim {
        TransactionClaim::Existing(existing) => {
            resolve_existing_transaction(&state, existing, &user, &txn_id, &endpoint).await
        }
        TransactionClaim::Acquired => {
            let delivery =
                deliver_to_device(&state, &user, &event_type, &txn_id, &endpoint, &planned).await;
            match delivery {
                Ok(()) => Ok(Json(json!({}))),
                Err(error) => {
                    if let Err(release_error) = release_transaction(
                        &state.pool,
                        &user.user_id,
                        &user.device_id,
                        &txn_id,
                        &endpoint,
                    )
                    .await
                    {
                        tracing::warn!(
                            error = %release_error,
                            "failed to release send-to-device transaction claim"
                        );
                    }
                    Err(error)
                }
            }
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct RoomTagBody {
    pub order: Option<f64>,
}

fn validate_tag(tag: &str) -> BicerinResult<()> {
    if tag.is_empty()
        || tag.len() > 255
        || tag
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(BicerinError::BadRequest("invalid room tag".into()));
    }
    Ok(())
}

async fn load_room_tags(state: &AppState, user_id: &str, room_id: &str) -> BicerinResult<Value> {
    let records = bicerin_storage::client_data::get_account_data(&state.pool, user_id, room_id)
        .await
        .map_err(internal)?;
    let tags = records
        .into_iter()
        .find(|record| record.event_type == "m.tag")
        .and_then(|record| record.content.get("tags").cloned())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    Ok(tags)
}

async fn save_room_tags(
    state: &AppState,
    user_id: &str,
    room_id: &str,
    tags: Value,
) -> BicerinResult<()> {
    let content = json!({ "tags": tags });
    bicerin_events::validation::validate_event_content(&content)?;
    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    bicerin_storage::client_data::upsert_account_data(
        &state.pool,
        &AccountDataRecord {
            user_id: user_id.to_string(),
            room_id: room_id.to_string(),
            event_type: "m.tag".to_string(),
            content,
            stream_id,
            updated_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(internal)?;
    drop(reservation);
    state.sync_bus.notify(room_id.to_string(), stream_id);
    state.sync_bus.notify_user(user_id.to_string(), stream_id);
    Ok(())
}

pub async fn get_room_tags(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, room_id)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_room_id(&room_id)?;
    ensure_joined(&state, &user.user_id, &room_id).await?;
    let tags = load_room_tags(&state, &user.user_id, &room_id).await?;
    Ok(Json(json!({ "tags": tags })))
}

pub async fn put_room_tag(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, room_id, tag)): Path<(String, String, String)>,
    Json(body): Json<RoomTagBody>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_room_id(&room_id)?;
    validate_tag(&tag)?;
    ensure_joined(&state, &user.user_id, &room_id).await?;
    if let Some(order) = body.order {
        if !order.is_finite() {
            return Err(BicerinError::BadRequest(
                "tag order must be a finite number".into(),
            ));
        }
    }
    let mut tags = load_room_tags(&state, &user.user_id, &room_id).await?;
    let tags_object = tags.as_object_mut().expect("load_room_tags returns object");
    let mut entry = serde_json::Map::new();
    if let Some(order) = body.order {
        entry.insert("order".to_string(), json!(order));
    }
    tags_object.insert(tag, Value::Object(entry));
    save_room_tags(&state, &user.user_id, &room_id, tags).await?;
    Ok(Json(json!({})))
}

pub async fn delete_room_tag(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, room_id, tag)): Path<(String, String, String)>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    bicerin_events::validation::validate_room_id(&room_id)?;
    validate_tag(&tag)?;
    ensure_joined(&state, &user.user_id, &room_id).await?;
    let mut tags = load_room_tags(&state, &user.user_id, &room_id).await?;
    if let Some(tags_object) = tags.as_object_mut() {
        tags_object.remove(&tag);
    }
    save_room_tags(&state, &user.user_id, &room_id, tags).await?;
    Ok(Json(json!({})))
}

#[cfg(test)]
mod tests {
    use super::ensure_own_user;
    use bicerin_error::BicerinError;

    #[test]
    fn account_data_paths_are_limited_to_the_authenticated_user() {
        assert!(ensure_own_user("@alice:example.org", "@alice:example.org").is_ok());
        assert!(matches!(
            ensure_own_user("@alice:example.org", "@bob:example.org"),
            Err(BicerinError::Forbidden)
        ));
    }
}
