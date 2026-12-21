use crate::{extract::AuthUser, state::AppState};
use axum::{
    body::Bytes,
    extract::{Path, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::db::StorageError;
use bicerin_storage::filters::RoomReceiptRecord;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Debug, Deserialize, Default)]
pub struct ReceiptBody {
    pub thread_id: Option<String>,
}

pub async fn send_receipt(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, receipt_type, event_id)): Path<(String, String, String)>,
    body: Bytes,
) -> BicerinResult<Json<Value>> {
    // The receipt body is optional in the Matrix specification.
    let body: ReceiptBody = if body.is_empty() {
        ReceiptBody::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|error| BicerinError::BadRequest(format!("invalid receipt body: {error}")))?
    };
    let thread_id = body.thread_id.as_deref().unwrap_or("");
    validate_thread_id(thread_id)?;
    store_receipt(
        &state,
        &user.user_id,
        &room_id,
        &receipt_type,
        thread_id,
        &event_id,
    )
    .await?;
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize, Default)]
pub struct ReadMarkersBody {
    #[serde(rename = "m.fully_read")]
    pub fully_read: Option<String>,
    #[serde(rename = "m.read")]
    pub read: Option<String>,
    #[serde(rename = "m.read.private")]
    pub read_private: Option<String>,
}

pub async fn set_read_markers(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<ReadMarkersBody>,
) -> BicerinResult<Json<Value>> {
    if body.fully_read.is_none() && body.read.is_none() && body.read_private.is_none() {
        return Err(BicerinError::BadRequest(
            "at least one read marker is required".into(),
        ));
    }

    // Validate every referenced event and membership before taking the stream
    // lock or writing any partial marker.
    let fully_read_event = match body.fully_read.as_deref() {
        Some(event_id) => Some(ensure_room_event(&state, &user.user_id, &room_id, event_id).await?),
        None => None,
    };
    let read_event = match body.read.as_deref() {
        Some(event_id) => Some(ensure_room_event(&state, &user.user_id, &room_id, event_id).await?),
        None => None,
    };
    let read_private_event = match body.read_private.as_deref() {
        Some(event_id) => Some(ensure_room_event(&state, &user.user_id, &room_id, event_id).await?),
        None => None,
    };

    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    let now = chrono::Utc::now();
    if let (Some(fully_read), Some(_)) = (body.fully_read.as_deref(), fully_read_event.as_ref()) {
        bicerin_storage::client_data::upsert_account_data(
            &state.pool,
            &bicerin_storage::client_data::AccountDataRecord {
                user_id: user.user_id.clone(),
                room_id: room_id.clone(),
                event_type: "m.fully_read".into(),
                content: json!({ "event_id": fully_read }),
                stream_id,
                updated_at: now,
            },
        )
        .await
        .map_err(internal)?;
    }
    if let (Some(read), Some(event)) = (body.read.as_deref(), read_event.as_ref()) {
        write_receipt_with_stream(
            &state,
            &user.user_id,
            &room_id,
            "m.read",
            "",
            read,
            event.stream_id,
            stream_id,
        )
        .await?;
    }
    if let (Some(read), Some(event)) = (body.read_private.as_deref(), read_private_event.as_ref()) {
        write_receipt_with_stream(
            &state,
            &user.user_id,
            &room_id,
            "m.read.private",
            "",
            read,
            event.stream_id,
            stream_id,
        )
        .await?;
    }
    drop(reservation);
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(json!({})))
}

async fn store_receipt(
    state: &AppState,
    user_id: &str,
    room_id: &str,
    receipt_type: &str,
    thread_id: &str,
    event_id: &str,
) -> BicerinResult<()> {
    if !matches!(receipt_type, "m.read" | "m.read.private" | "m.fully_read") {
        return Err(BicerinError::BadRequest("unsupported receipt type".into()));
    }
    if receipt_type == "m.fully_read" {
        if !thread_id.is_empty() {
            return Err(BicerinError::BadRequest(
                "m.fully_read receipts do not support thread_id".into(),
            ));
        }
        ensure_room_event(state, user_id, room_id, event_id).await?;
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(internal)?;
        let stream_id = reservation.id();
        bicerin_storage::client_data::upsert_account_data(
            &state.pool,
            &bicerin_storage::client_data::AccountDataRecord {
                user_id: user_id.to_string(),
                room_id: room_id.to_string(),
                event_type: "m.fully_read".into(),
                content: json!({ "event_id": event_id }),
                stream_id,
                updated_at: chrono::Utc::now(),
            },
        )
        .await
        .map_err(internal)?;
        drop(reservation);
        state.sync_bus.notify(room_id.to_string(), stream_id);
        return Ok(());
    }

    if !thread_id.is_empty() {
        validate_thread_id(thread_id)?;
        ensure_room_event(state, user_id, room_id, thread_id).await?;
    }
    let event = ensure_room_event(state, user_id, room_id, event_id).await?;
    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    write_receipt_with_stream(
        state,
        user_id,
        room_id,
        receipt_type,
        thread_id,
        event_id,
        event.stream_id,
        stream_id,
    )
    .await?;
    drop(reservation);
    state.sync_bus.notify(room_id.to_string(), stream_id);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write_receipt_with_stream(
    state: &AppState,
    user_id: &str,
    room_id: &str,
    receipt_type: &str,
    thread_id: &str,
    event_id: &str,
    event_stream_id: i64,
    stream_id: i64,
) -> BicerinResult<()> {
    bicerin_storage::filters::upsert_receipt(
        &state.pool,
        &RoomReceiptRecord {
            room_id: room_id.into(),
            user_id: user_id.into(),
            receipt_type: receipt_type.into(),
            thread_id: thread_id.into(),
            event_id: event_id.into(),
            event_stream_id,
            stream_id,
            timestamp: Some(chrono::Utc::now().timestamp_millis()),
            updated_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(internal)
}

fn validate_thread_id(thread_id: &str) -> BicerinResult<()> {
    if thread_id.is_empty() {
        return Ok(());
    }
    if thread_id.len() > 255
        || !thread_id.starts_with('$')
        || thread_id
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "invalid thread_id".into(),
        });
    }
    Ok(())
}

async fn ensure_room_event(
    state: &AppState,
    user_id: &str,
    room_id: &str,
    event_id: &str,
) -> BicerinResult<bicerin_storage::events::EventRecord> {
    match bicerin_storage::rooms::get_room_member(&state.pool, room_id, user_id).await {
        Ok(member) if member.membership == "join" => {}
        Ok(_) => return Err(BicerinError::Forbidden),
        Err(StorageError::NotFound) => return Err(BicerinError::NotFound),
        Err(error) => return Err(internal(error)),
    }
    let event = match bicerin_storage::events::get_event(&state.pool, event_id).await {
        Ok(event) => event,
        Err(StorageError::NotFound) => return Err(BicerinError::NotFound),
        Err(error) => return Err(internal(error)),
    };
    if event.room_id != room_id {
        return Err(BicerinError::NotFound);
    }
    Ok(event)
}

#[derive(Debug, Deserialize)]
pub struct TypingBody {
    pub typing: bool,
    pub timeout: Option<u64>,
}

pub async fn set_typing(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, requested_user)): Path<(String, String)>,
    Json(body): Json<TypingBody>,
) -> BicerinResult<Json<Value>> {
    if requested_user != user.user_id {
        return Err(BicerinError::Forbidden);
    }
    match bicerin_storage::rooms::get_room_member(&state.pool, &room_id, &user.user_id).await {
        Ok(member) if member.membership == "join" => {}
        Ok(_) => return Err(BicerinError::Forbidden),
        Err(StorageError::NotFound) => return Err(BicerinError::NotFound),
        Err(error) => return Err(internal(error)),
    }

    let timeout_ms = body.timeout.unwrap_or(30_000).clamp(1_000, 120_000);
    let timeout = Duration::from_millis(timeout_ms);
    let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
        .await
        .map_err(internal)?;
    let stream_id = reservation.id();
    state
        .sync_bus
        .set_typing(&room_id, &user.user_id, stream_id, body.typing, timeout);
    drop(reservation);
    state.sync_bus.notify(room_id.clone(), stream_id);

    if body.typing {
        let bus = state.sync_bus.clone();
        let store = state.pool.clone();
        let typing_room = room_id.clone();
        let typing_user = user.user_id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            let reservation = match bicerin_storage::events::reserve_stream_id(&store).await {
                Ok(reservation) => reservation,
                Err(error) => {
                    tracing::warn!(error = %error, "failed to expire typing notification");
                    return;
                }
            };
            let expiry_stream_id = reservation.id();
            let stopped =
                bus.stop_typing_if_version(&typing_room, &typing_user, stream_id, expiry_stream_id);
            drop(reservation);
            if stopped {
                bus.notify(typing_room, expiry_stream_id);
            }
        });
    }

    Ok(Json(json!({})))
}

fn internal(error: impl std::fmt::Display) -> BicerinError {
    BicerinError::Internal(error.to_string())
}
