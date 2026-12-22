use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use bicerin_rooms::creation::{CreateRoomParams, InitialStateEvent};
use bicerin_storage::transactions::{TransactionClaim, TransactionRecord};
use bicerin_storage::{db::StorageError, events::EventRecord, rooms::RoomStateRecord};
use bicerin_sync::filter::{EventFilter, SyncFilter};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::time::Duration;

const PENDING_TXN: &str = "__bicerin_pending";

#[derive(Debug, Deserialize, Default)]
pub struct CreateRoomBody {
    pub name: Option<String>,
    pub topic: Option<String>,
    #[serde(default)]
    pub is_direct: bool,
    pub preset: Option<String>,
    pub room_alias_name: Option<String>,
    #[serde(default)]
    pub invite: Vec<String>,
    pub room_version: Option<String>,
    #[serde(default)]
    pub initial_state: Vec<InitialStateEvent>,
    pub power_level_content_override: Option<Value>,
    pub visibility: Option<String>,
}

pub async fn create_room(
    user: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<CreateRoomBody>,
) -> BicerinResult<Json<Value>> {
    let room_version = body
        .room_version
        .unwrap_or_else(|| state.default_room_version.clone());

    let params = CreateRoomParams {
        creator: user.user_id.clone(),
        room_version,
        name: body.name,
        topic: body.topic,
        is_direct: body.is_direct,
        initial_state: body.initial_state,
        invite: body.invite.clone(),
        preset: body.preset,
        room_alias_name: body.room_alias_name,
        power_level_content_override: body.power_level_content_override,
        visibility: body.visibility,
    };

    let (room_id, created) = state.rooms.create_room(params, &state.server_name).await?;

    for (event_id, stream_id) in created {
        dispatch_persisted_appservice_event(&state, &event_id).await;
        state.sync_bus.notify(room_id.clone(), stream_id);
    }

    for invitee in &body.invite {
        let (event_id, stream_id) = {
            let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
            let stream_id = reservation.id();
            let event_id = state
                .rooms
                .invite_user_with_options(
                    &room_id,
                    &user.user_id,
                    invitee,
                    &state.server_name,
                    stream_id,
                    body.is_direct,
                )
                .await?;
            (event_id, stream_id)
        };
        dispatch_persisted_appservice_event(&state, &event_id).await;
        state.sync_bus.notify(room_id.clone(), stream_id);
    }

    Ok(Json(json!({ "room_id": room_id })))
}

pub async fn join_room(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let room_id = if room_id.starts_with('#') {
        bicerin_storage::rooms::get_room_id_for_alias(&state.pool, &room_id)
            .await
            .map_err(|_| BicerinError::NotFound)?
    } else {
        room_id
    };
    let (event_id, stream_id) = {
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let stream_id = reservation.id();
        let event_id = state
            .rooms
            .join_room(&room_id, &user.user_id, &state.server_name, stream_id)
            .await?;
        (event_id, stream_id)
    };
    dispatch_persisted_appservice_event(&state, &event_id).await;
    state.sync_bus.notify(room_id.clone(), stream_id);
    Ok(Json(json!({ "room_id": room_id })))
}

pub async fn leave_room(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let (event_id, stream_id) = {
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let stream_id = reservation.id();
        let event_id = state
            .rooms
            .leave_room(&room_id, &user.user_id, &state.server_name, stream_id)
            .await?;
        (event_id, stream_id)
    };
    dispatch_persisted_appservice_event(&state, &event_id).await;
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
pub struct InviteBody {
    pub user_id: String,
}

pub async fn invite_user(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<InviteBody>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_user_id(&body.user_id)?;
    let (event_id, stream_id) = {
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let stream_id = reservation.id();
        let event_id = state
            .rooms
            .invite_user(
                &room_id,
                &user.user_id,
                &body.user_id,
                &state.server_name,
                stream_id,
            )
            .await?;
        (event_id, stream_id)
    };
    dispatch_persisted_appservice_event(&state, &event_id).await;
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
pub struct ModerateMemberBody {
    pub user_id: String,
    pub reason: Option<String>,
}

pub async fn kick_user(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<ModerateMemberBody>,
) -> BicerinResult<Json<Value>> {
    moderate_member(state, user, room_id, body, MemberModeration::Kick).await
}

pub async fn ban_user(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<ModerateMemberBody>,
) -> BicerinResult<Json<Value>> {
    moderate_member(state, user, room_id, body, MemberModeration::Ban).await
}

pub async fn unban_user(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<ModerateMemberBody>,
) -> BicerinResult<Json<Value>> {
    moderate_member(state, user, room_id, body, MemberModeration::Unban).await
}

#[derive(Clone, Copy)]
enum MemberModeration {
    Kick,
    Ban,
    Unban,
}

async fn moderate_member(
    state: AppState,
    user: AuthUser,
    room_id: String,
    body: ModerateMemberBody,
    moderation: MemberModeration,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&room_id)?;
    bicerin_events::validation::validate_user_id(&body.user_id)?;
    let (event_id, stream_id) = {
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(|error| BicerinError::Internal(error.to_string()))?;
        let stream_id = reservation.id();
        let event_id = match moderation {
            MemberModeration::Kick => {
                state
                    .rooms
                    .kick_user(
                        &room_id,
                        &user.user_id,
                        &body.user_id,
                        body.reason.as_deref(),
                        &state.server_name,
                        stream_id,
                    )
                    .await?
            }
            MemberModeration::Ban => {
                state
                    .rooms
                    .ban_user(
                        &room_id,
                        &user.user_id,
                        &body.user_id,
                        body.reason.as_deref(),
                        &state.server_name,
                        stream_id,
                    )
                    .await?
            }
            MemberModeration::Unban => {
                state
                    .rooms
                    .unban_user(
                        &room_id,
                        &user.user_id,
                        &body.user_id,
                        body.reason.as_deref(),
                        &state.server_name,
                        stream_id,
                    )
                    .await?
            }
        };
        (event_id, stream_id)
    };
    dispatch_persisted_appservice_event(&state, &event_id).await;
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(json!({})))
}

/// Allows reading a room's content only to joined members, or to anyone if
/// the room's history visibility is `world_readable`.
async fn require_room_read_access(
    state: &AppState,
    room_id: &str,
    user_id: &str,
) -> BicerinResult<()> {
    bicerin_storage::rooms::get_room(&state.pool, room_id)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    if let Ok(member) = bicerin_storage::rooms::get_room_member(&state.pool, room_id, user_id).await
    {
        if member.membership == "join" {
            return Ok(());
        }
    }
    let world_readable = bicerin_storage::rooms::get_room_state(
        &state.pool,
        room_id,
        "m.room.history_visibility",
        "",
    )
    .await
    .ok()
    .and_then(|record| {
        record
            .content
            .get("history_visibility")
            .and_then(Value::as_str)
            .map(|v| v == "world_readable")
    })
    .unwrap_or(false);
    if world_readable {
        Ok(())
    } else {
        Err(BicerinError::Forbidden)
    }
}

async fn require_joined_member_with_power(
    state: &AppState,
    room_id: &str,
    user_id: &str,
) -> BicerinResult<()> {
    bicerin_storage::rooms::get_room(&state.pool, room_id)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    let member = bicerin_storage::rooms::get_room_member(&state.pool, room_id, user_id)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => BicerinError::Forbidden,
            other => BicerinError::Internal(other.to_string()),
        })?;
    if member.membership != "join" {
        return Err(BicerinError::Forbidden);
    }
    let power_levels = bicerin_rooms::powerlevels::load_power_levels(&state.pool, room_id).await?;
    let state_default = power_levels
        .get("state_default")
        .and_then(Value::as_i64)
        .unwrap_or(50);
    if !bicerin_rooms::powerlevels::check_power_level(&power_levels, user_id, state_default) {
        return Err(BicerinError::Forbidden);
    }
    Ok(())
}

async fn dispatch_persisted_appservice_event(state: &AppState, event_id: &str) {
    match bicerin_storage::events::get_event(&state.pool, event_id).await {
        Ok(event) => {
            bicerin_events::appservice_dispatch::dispatch(&state.pool, &state.server_name, &event)
                .await;
            bicerin_events::push_dispatch::dispatch(&state.pool, &event).await;
        }
        Err(error) => {
            tracing::warn!(error = %error, event_id = %event_id, "failed to load event for appservice dispatch")
        }
    }
}

async fn claim_transaction(
    state: &AppState,
    user: &AuthUser,
    txn_id: &str,
    endpoint: &str,
) -> BicerinResult<Option<Value>> {
    let pending = json!({ PENDING_TXN: true });
    let record = TransactionRecord {
        user_id: user.user_id.clone(),
        device_id: user.device_id.clone(),
        txn_id: txn_id.to_string(),
        endpoint: endpoint.to_string(),
        result: pending,
        created_at: chrono::Utc::now(),
    };
    match bicerin_storage::transactions::claim_transaction(&state.pool, &record)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?
    {
        TransactionClaim::Acquired => Ok(None),
        TransactionClaim::Existing(existing) => {
            if existing.result.get(PENDING_TXN).and_then(Value::as_bool) == Some(true) {
                for _ in 0..50 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    if let Some(updated) = bicerin_storage::transactions::get_transaction(
                        &state.pool,
                        &user.user_id,
                        &user.device_id,
                        txn_id,
                        endpoint,
                    )
                    .await
                    .map_err(|error| BicerinError::Internal(error.to_string()))?
                    {
                        if updated.result.get(PENDING_TXN).and_then(Value::as_bool) != Some(true) {
                            return Ok(Some(updated.result));
                        }
                    }
                }
                return Err(BicerinError::MatrixError {
                    errcode: "M_UNKNOWN".into(),
                    error: "transaction is still in progress".into(),
                });
            }
            Ok(Some(existing.result))
        }
    }
}

async fn release_transaction(state: &AppState, user: &AuthUser, txn_id: &str, endpoint: &str) {
    if let Err(error) = bicerin_storage::transactions::release_transaction(
        &state.pool,
        &user.user_id,
        &user.device_id,
        txn_id,
        endpoint,
    )
    .await
    {
        tracing::warn!(error = %error, "failed to release transaction claim");
    }
}

pub async fn send_event(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_type, txn_id)): Path<(String, String, String)>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
    Json(content): Json<Value>,
) -> BicerinResult<Json<Value>> {
    let endpoint = format!("send:{}:{}", room_id, event_type);
    if let Some(result) = claim_transaction(&state, &user, &txn_id, &endpoint).await? {
        return Ok(Json(result));
    }
    // Timestamp massaging is an application-service feature (`?ts=<ms>`).
    let timestamp_ms = if user.is_appservice {
        query.get("ts").and_then(|ts| ts.parse::<i64>().ok())
    } else {
        None
    };

    let sent = state
        .events
        .send_event(
            &room_id,
            &user.user_id,
            &event_type,
            content,
            Some(&txn_id),
            timestamp_ms,
        )
        .await;
    let (event_id, stream_id) = match sent {
        Ok(value) => value,
        Err(error) => {
            release_transaction(&state, &user, &txn_id, &endpoint).await;
            return Err(error);
        }
    };
    let result = json!({ "event_id": event_id });
    if let Err(error) = bicerin_storage::transactions::finish_transaction(
        &state.pool,
        &user.user_id,
        &user.device_id,
        &txn_id,
        &endpoint,
        &result,
    )
    .await
    {
        tracing::warn!(error = %error, "failed to finish transaction idempotency record");
    }

    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(result))
}

#[derive(Debug, Deserialize)]
pub struct BatchSendEventBody {
    #[serde(rename = "type")]
    pub event_type: String,
    pub content: Value,
    pub sender: Option<String>,
    pub origin_server_ts: Option<i64>,
    pub event_id: Option<String>,
    pub state_key: Option<String>,
    pub redacts: Option<String>,
    pub unsigned: Option<Value>,
}

#[derive(Debug, Deserialize, Default)]
pub struct BatchSendBody {
    #[serde(default)]
    pub forward_if_no_messages: bool,
    #[serde(default)]
    pub forward: bool,
    #[serde(default)]
    pub send_notification: bool,
    pub mark_read_by: Option<String>,
    #[serde(default)]
    pub events: Vec<BatchSendEventBody>,
}

/// `POST /_matrix/client/unstable/com.beeper.backfill/rooms/{roomId}/batch_send`
/// (`com.beeper.batch_sending`): lets application-service bridges backfill a
/// batch of historical events in a single HTTP request and bulk DB write.
pub async fn batch_send_events(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<BatchSendBody>,
) -> BicerinResult<Json<Value>> {
    if !user.is_appservice {
        return Err(BicerinError::Forbidden);
    }
    let _ = (body.forward_if_no_messages, body.forward);
    if let Some(reader) = body.mark_read_by.as_deref() {
        bicerin_events::validation::validate_user_id(reader)?;
    }

    let events = body
        .events
        .into_iter()
        .map(|ev| bicerin_events::service::BatchEventInput {
            event_type: ev.event_type,
            content: ev.content,
            sender: ev.sender,
            origin_server_ts: ev.origin_server_ts,
            event_id: ev.event_id,
            state_key: ev.state_key,
            redacts: ev.redacts,
            unsigned: ev.unsigned,
        })
        .collect();

    let started = std::time::Instant::now();
    let (event_ids, max_stream_id) = state
        .events
        .send_events_batch(bicerin_events::service::BatchSendParams {
            room_id: room_id.clone(),
            requester: user.user_id,
            send_notification: body.send_notification,
            mark_read_by: body.mark_read_by,
            events,
        })
        .await?;
    metrics::counter!("bicerin_batch_send_requests_total").increment(1);
    metrics::counter!("bicerin_batch_send_events_total").increment(event_ids.len() as u64);
    metrics::histogram!("bicerin_batch_send_duration_seconds")
        .record(started.elapsed().as_secs_f64());

    if let Some(stream_id) = max_stream_id {
        state.sync_bus.notify(room_id, stream_id);
    }
    Ok(Json(json!({ "event_ids": event_ids })))
}

#[derive(Debug, Deserialize, Default)]
pub struct RedactBody {
    pub reason: Option<String>,
}

/// `PUT /rooms/{roomId}/redact/{eventId}/{txnId}`: used for unsending
/// messages and removing reactions.
pub async fn redact_event(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_id, txn_id)): Path<(String, String, String)>,
    body: Option<Json<RedactBody>>,
) -> BicerinResult<Json<Value>> {
    let endpoint = format!("redact:{}:{}", room_id, event_id);
    if let Some(result) = claim_transaction(&state, &user, &txn_id, &endpoint).await? {
        return Ok(Json(result));
    }
    let reason = body.and_then(|Json(body)| body.reason);
    let redacted = state
        .events
        .redact_event(&room_id, &user.user_id, &event_id, reason.as_deref())
        .await;
    let (redaction_id, stream_id) = match redacted {
        Ok(value) => value,
        Err(error) => {
            release_transaction(&state, &user, &txn_id, &endpoint).await;
            return Err(error);
        }
    };
    let result = json!({ "event_id": redaction_id });
    if let Err(error) = bicerin_storage::transactions::finish_transaction(
        &state.pool,
        &user.user_id,
        &user.device_id,
        &txn_id,
        &endpoint,
        &result,
    )
    .await
    {
        tracing::warn!(error = %error, "failed to finish redaction transaction record");
    }
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(result))
}

pub async fn put_state_event(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_type, state_key)): Path<(String, String, String)>,
    Json(content): Json<Value>,
) -> BicerinResult<Json<Value>> {
    let (event_id, stream_id) = state
        .events
        .send_state_event(&room_id, &user.user_id, &event_type, &state_key, content)
        .await?;
    state.sync_bus.notify(room_id, stream_id);
    Ok(Json(json!({ "event_id": event_id })))
}

pub async fn put_state_event_no_key(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_type)): Path<(String, String)>,
    Json(content): Json<Value>,
) -> BicerinResult<Json<Value>> {
    put_state_event(
        user,
        State(state),
        Path((room_id, event_type, String::new())),
        Json(content),
    )
    .await
}

fn event_to_client_event(event: &EventRecord) -> Value {
    bicerin_events::redaction::client_event_json(event)
}

fn state_to_client_event(state: RoomStateRecord) -> Value {
    json!({
        "event_id": state.event_id,
        "room_id": state.room_id,
        "sender": state.sender,
        "type": state.event_type,
        "state_key": state.state_key,
        "origin_server_ts": 0,
        "content": state.content,
    })
}

async fn state_records_to_client_events(
    state: &AppState,
    records: Vec<RoomStateRecord>,
) -> Vec<Value> {
    if records.is_empty() {
        return vec![];
    }
    let event_ids: Vec<String> = records.iter().map(|r| r.event_id.clone()).collect();
    let fetched: std::collections::HashMap<String, EventRecord> =
        bicerin_storage::events::get_events_by_ids(&state.pool, &event_ids)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|event| (event.event_id.clone(), event))
            .collect();
    let mut events = Vec::with_capacity(records.len());
    for record in records {
        match fetched.get(&record.event_id) {
            Some(event) => events.push(event_to_client_event(event)),
            None => events.push(state_to_client_event(record)),
        }
    }
    events
}

pub async fn get_room_state(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    let records = state.rooms.get_state(&room_id).await?;
    let events = state_records_to_client_events(&state, records).await;
    Ok(Json(json!(events)))
}

pub async fn get_state_event(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_type, state_key)): Path<(String, String, String)>,
) -> BicerinResult<Json<Value>> {
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    let record = state
        .rooms
        .get_state_event(&room_id, &event_type, &state_key)
        .await?;
    Ok(Json(record.content))
}

pub async fn get_state_event_no_key(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_type)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    get_state_event(
        user,
        State(state),
        Path((room_id, event_type, String::new())),
    )
    .await
}

pub async fn get_joined_members(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    let members =
        bicerin_storage::rooms::get_room_members_by_membership(&state.pool, &room_id, "join")
            .await
            .map_err(|_| BicerinError::NotFound)?;
    let joined: serde_json::Map<String, Value> = members
        .into_iter()
        .map(|member| {
            (
                member.user_id,
                json!({ "display_name": member.display_name, "avatar_url": member.avatar_url }),
            )
        })
        .collect();
    Ok(Json(json!({ "joined": joined })))
}

#[derive(Debug, Deserialize, Default)]
pub struct MembersQuery {
    pub at: Option<String>,
    pub membership: Option<String>,
    pub not_membership: Option<String>,
    pub limit: Option<i64>,
}

fn member_event_json(member: &bicerin_storage::rooms::RoomMemberRecord) -> Value {
    json!({
        "type": "m.room.member",
        "state_key": member.user_id,
        "room_id": member.room_id,
        "sender": member.sender,
        "event_id": member.event_id,
        "origin_server_ts": 0,
        "content": {
            "membership": member.membership,
            "displayname": member.display_name,
            "avatar_url": member.avatar_url,
        },
    })
}

pub async fn get_members(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Query(query): Query<MembersQuery>,
) -> BicerinResult<Json<Value>> {
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    let limit = query.limit.unwrap_or(200).clamp(1, 1000) as usize;
    let mut chunk: Vec<Value> = Vec::new();

    if let Some(at) = query.at.as_deref() {
        let at_position = bicerin_sync::token::SyncToken::parse(at)
            .ok_or_else(|| BicerinError::BadRequest("invalid at token".into()))?
            .position();
        let events = bicerin_storage::events::get_events_in_room(
            &state.pool,
            &room_id,
            at_position.saturating_add(1),
            1000,
            "b",
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        let mut seen: HashSet<(String, String)> = HashSet::new();
        for event in events {
            if event.state_key.is_some() && event.event_type == "m.room.member" {
                let Some(state_key) = event.state_key.clone() else {
                    continue;
                };
                let key = (event.event_type.clone(), state_key);
                if !seen.insert(key) {
                    continue;
                }
                let membership = event
                    .content
                    .get("membership")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if query
                    .membership
                    .as_deref()
                    .is_some_and(|wanted| wanted != membership)
                    || query
                        .not_membership
                        .as_deref()
                        .is_some_and(|excluded| excluded == membership)
                {
                    continue;
                }
                chunk.push(event_to_client_event(&event));
                if chunk.len() >= limit {
                    break;
                }
            }
        }
    } else {
        let members = bicerin_storage::rooms::get_room_members(&state.pool, &room_id)
            .await
            .map_err(|_| BicerinError::NotFound)?;
        for member in members {
            if query
                .membership
                .as_deref()
                .is_some_and(|wanted| wanted != member.membership)
                || query
                    .not_membership
                    .as_deref()
                    .is_some_and(|excluded| excluded == member.membership)
            {
                continue;
            }
            let value =
                match bicerin_storage::events::get_event(&state.pool, &member.event_id).await {
                    Ok(event) => event_to_client_event(&event),
                    Err(_) => member_event_json(&member),
                };
            chunk.push(value);
            if chunk.len() >= limit {
                break;
            }
        }
    }
    Ok(Json(json!({ "chunk": chunk })))
}

#[derive(Debug, Deserialize)]
pub struct MessagesQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    #[serde(default = "default_dir")]
    pub dir: String,
    pub limit: Option<i64>,
    pub filter: Option<String>,
}

fn default_dir() -> String {
    "b".to_string()
}

async fn load_timeline_filter(
    state: &AppState,
    user_id: &str,
    filter: Option<&str>,
) -> BicerinResult<Option<EventFilter>> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    let sync_filter: SyncFilter = if filter.trim_start().starts_with('{') {
        serde_json::from_str(filter)
            .map_err(|error| BicerinError::BadRequest(format!("invalid filter JSON: {error}")))?
    } else {
        let record = bicerin_storage::filters::get_filter(&state.pool, user_id, filter)
            .await
            .map_err(|error| match error {
                StorageError::NotFound => BicerinError::NotFound,
                other => BicerinError::Internal(other.to_string()),
            })?;
        match record {
            Some(record) => serde_json::from_value(record.filter_json)
                .map_err(|_| BicerinError::BadRequest("stored filter is invalid".into()))?,
            None => return Err(BicerinError::NotFound),
        }
    };
    Ok(sync_filter.room.and_then(|room| room.timeline))
}

fn wildcard_list_matches(patterns: &[String], value: &str) -> bool {
    patterns
        .iter()
        .any(|pattern| bicerin_events::push_rules::wildcard_matches(pattern, value))
}

fn matches_event_filter(event: &EventRecord, filter: &EventFilter) -> bool {
    if let Some(types) = &filter.types {
        if !types.is_empty() && !wildcard_list_matches(types, &event.event_type) {
            return false;
        }
    }
    if let Some(types) = &filter.not_types {
        if wildcard_list_matches(types, &event.event_type) {
            return false;
        }
    }
    if let Some(senders) = &filter.senders {
        if !senders.is_empty() && !senders.iter().any(|sender| sender == &event.sender) {
            return false;
        }
    }
    if let Some(senders) = &filter.not_senders {
        if senders.iter().any(|sender| sender == &event.sender) {
            return false;
        }
    }
    if let Some(contains_url) = filter.contains_url {
        let has_url = event.content.get("url").and_then(Value::as_str).is_some();
        if contains_url != has_url {
            return false;
        }
    }
    true
}

pub async fn get_messages(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Query(query): Query<MessagesQuery>,
) -> BicerinResult<Json<Value>> {
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    if query.dir != "b" && query.dir != "f" {
        return Err(BicerinError::BadRequest(
            "dir must be \"b\" or \"f\"".to_string(),
        ));
    }
    let from = match query.from.as_deref() {
        Some(token) => Some(
            bicerin_sync::token::SyncToken::parse(token)
                .ok_or_else(|| BicerinError::BadRequest("invalid from token".to_string()))?
                .position(),
        ),
        None if query.dir == "f" => Some(0),
        None => None,
    };
    let to = match query.to.as_deref() {
        Some(token) => Some(
            bicerin_sync::token::SyncToken::parse(token)
                .ok_or_else(|| BicerinError::BadRequest("invalid to token".to_string()))?
                .position(),
        ),
        None => None,
    };
    if let (Some(from), Some(to)) = (from, to) {
        let invalid = match query.dir.as_str() {
            "b" => to > from,
            "f" => to < from,
            _ => false,
        };
        if invalid {
            return Err(BicerinError::BadRequest(
                "to token is on the wrong side of from token".into(),
            ));
        }
    }
    let limit = query.limit.unwrap_or(10).clamp(1, 100);
    let filter = load_timeline_filter(&state, &user.user_id, query.filter.as_deref()).await?;

    let fetch_limit = if filter.is_some() {
        (limit.saturating_mul(5)).clamp(1, 500)
    } else {
        limit
    };
    let (events, end) = state
        .events
        .get_room_messages(&room_id, from, to, &query.dir, fetch_limit)
        .await?;
    let events: Vec<EventRecord> = events
        .into_iter()
        .filter(|event| {
            filter
                .as_ref()
                .is_none_or(|f| matches_event_filter(event, f))
        })
        .take(limit as usize)
        .collect();

    let chunk: Vec<Value> = events.iter().map(event_to_client_event).collect();
    let start_token = query.from.clone().unwrap_or_else(|| {
        bicerin_sync::token::SyncToken::new(if query.dir == "f" { 0 } else { i64::MAX }).to_string()
    });
    let end_token = events
        .last()
        .map(|event| event.stream_id)
        .or(end)
        .map(|position| bicerin_sync::token::SyncToken::new(position).to_string())
        .unwrap_or_else(|| start_token.clone());

    Ok(Json(json!({
        "chunk": chunk,
        "start": start_token,
        "end": end_token,
    })))
}

pub async fn get_joined_rooms(
    user: AuthUser,
    State(state): State<AppState>,
) -> BicerinResult<Json<Value>> {
    let rooms = bicerin_storage::rooms::get_joined_rooms(&state.pool, &user.user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    Ok(Json(json!({ "joined_rooms": rooms })))
}

pub async fn get_room_event(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_id)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&room_id)?;
    bicerin_events::validation::validate_event_id(&event_id)?;
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    let event = bicerin_storage::events::get_event(&state.pool, &event_id)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    if event.room_id != room_id {
        return Err(BicerinError::NotFound);
    }
    Ok(Json(event_to_client_event(&event)))
}

pub async fn forget_room(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&room_id)?;
    let member = bicerin_storage::rooms::get_room_member(&state.pool, &room_id, &user.user_id)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    if matches!(member.membership.as_str(), "join" | "invite") {
        return Err(BicerinError::Forbidden);
    }
    bicerin_storage::rooms::delete_room_member(&state.pool, &room_id, &user.user_id)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({})))
}

fn validate_alias(alias: &str, server_name: &str) -> BicerinResult<()> {
    if !alias.starts_with('#')
        || alias.len() > 255
        || alias[1..]
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '#' || c == '!' || c == '@')
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_BAD_ALIAS".into(),
            error: "invalid room alias".into(),
        });
    }
    let Some((localpart, server)) = alias[1..].split_once(':') else {
        return Err(BicerinError::MatrixError {
            errcode: "M_BAD_ALIAS".into(),
            error: "room alias must have the form #localpart:server".into(),
        });
    };
    if localpart.is_empty() || localpart.contains(':') || server != server_name {
        return Err(BicerinError::MatrixError {
            errcode: "M_BAD_ALIAS".into(),
            error: "room alias must be on this server".into(),
        });
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
pub struct PutAliasBody {
    pub room_id: String,
}

pub async fn get_room_id_for_alias(
    State(state): State<AppState>,
    Path(room_alias): Path<String>,
) -> BicerinResult<Json<Value>> {
    validate_alias(&room_alias, &state.server_name)?;
    let room_id = bicerin_storage::rooms::get_room_id_for_alias(&state.pool, &room_alias)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    Ok(Json(
        json!({ "room_id": room_id, "servers": [state.server_name.clone()] }),
    ))
}

pub async fn put_room_alias(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_alias): Path<String>,
    Json(body): Json<PutAliasBody>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&body.room_id)?;
    validate_alias(&room_alias, &state.server_name)?;
    require_joined_member_with_power(&state, &body.room_id, &user.user_id).await?;
    bicerin_storage::rooms::create_alias(&state.pool, &room_alias, &body.room_id, &user.user_id)
        .await
        .map_err(|error| match error {
            StorageError::Conflict(msg) => BicerinError::MatrixError {
                errcode: "M_ROOM_IN_USE".to_string(),
                error: msg,
            },
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({})))
}

pub async fn delete_room_alias(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_alias): Path<String>,
) -> BicerinResult<Json<Value>> {
    validate_alias(&room_alias, &state.server_name)?;
    let room_id = bicerin_storage::rooms::get_room_id_for_alias(&state.pool, &room_alias)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    require_joined_member_with_power(&state, &room_id, &user.user_id).await?;
    bicerin_storage::rooms::delete_alias(&state.pool, &room_alias)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({})))
}

pub async fn get_room_visibility(
    State(state): State<AppState>,
    Path(room_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    let room = bicerin_storage::rooms::get_room(&state.pool, &room_id)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    Ok(Json(json!({ "visibility": room.visibility })))
}

#[derive(Debug, Deserialize)]
pub struct SetVisibilityBody {
    pub visibility: String,
}

pub async fn put_room_visibility(
    user: AuthUser,
    State(state): State<AppState>,
    Path(room_id): Path<String>,
    Json(body): Json<SetVisibilityBody>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_room_id(&room_id)?;
    if body.visibility != "public" && body.visibility != "private" {
        return Err(BicerinError::BadRequest(
            "visibility must be \"public\" or \"private\"".to_string(),
        ));
    }
    require_joined_member_with_power(&state, &room_id, &user.user_id).await?;
    bicerin_storage::rooms::set_room_visibility(&state.pool, &room_id, &body.visibility)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => BicerinError::NotFound,
            other => BicerinError::Internal(other.to_string()),
        })?;
    Ok(Json(json!({})))
}

#[derive(Debug, Deserialize)]
pub struct PublicRoomsQuery {
    pub limit: Option<i64>,
    pub since: Option<String>,
}

pub async fn get_public_rooms(
    State(state): State<AppState>,
    Query(query): Query<PublicRoomsQuery>,
) -> BicerinResult<Json<Value>> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200) as usize;
    let offset = match query.since.as_deref() {
        Some(token) => token
            .parse::<usize>()
            .map_err(|_| BicerinError::BadRequest("invalid since token".into()))?,
        None => 0,
    };
    // Fetch through the offset window; room directories are small in the
    // current single-process design.
    let fetched = bicerin_storage::rooms::list_public_rooms(
        &state.pool,
        (offset + limit + 1).min(1000) as i64,
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let total_rooms = bicerin_storage::rooms::count_public_rooms(&state.pool)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let has_more = fetched.len() > offset + limit;
    let selected: Vec<_> = fetched.into_iter().skip(offset).take(limit).collect();
    let mut chunk = Vec::with_capacity(selected.len());
    for room in &selected {
        let room_state = bicerin_storage::rooms::get_full_room_state(&state.pool, &room.room_id)
            .await
            .unwrap_or_default();
        let state_content = |event_type: &str| {
            room_state
                .iter()
                .find(|record| record.event_type == event_type && record.state_key.is_empty())
                .map(|record| &record.content)
        };
        let name = state_content("m.room.name")
            .and_then(|content| content.get("name"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| room.name.clone());
        let topic = state_content("m.room.topic")
            .and_then(|content| content.get("topic"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| room.topic.clone());
        let canonical_alias = state_content("m.room.canonical_alias")
            .and_then(|content| content.get("alias"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| room.canonical_alias.clone());
        let avatar_url = state_content("m.room.avatar")
            .and_then(|content| content.get("url"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let world_readable = state_content("m.room.history_visibility")
            .and_then(|content| content.get("history_visibility"))
            .and_then(Value::as_str)
            == Some("world_readable");
        let guest_can_join = state_content("m.room.guest_access")
            .and_then(|content| content.get("guest_access"))
            .and_then(Value::as_str)
            == Some("can_join");
        let members = bicerin_storage::rooms::get_room_members_by_membership(
            &state.pool,
            &room.room_id,
            "join",
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
        chunk.push(json!({
            "room_id": room.room_id,
            "name": name,
            "topic": topic,
            "canonical_alias": canonical_alias,
            "avatar_url": avatar_url,
            "num_joined_members": members.len(),
            "world_readable": world_readable,
            "guest_can_join": guest_can_join,
        }));
    }
    let mut response = json!({
        "chunk": chunk,
        "total_room_count_estimate": total_rooms,
    });
    if has_more {
        response["next_batch"] = json!((offset + chunk.len()).to_string());
    }
    Ok(Json(response))
}

#[derive(Debug, Deserialize)]
pub struct ContextQuery {
    pub limit: Option<i64>,
}

pub async fn get_context(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_id)): Path<(String, String)>,
    Query(query): Query<ContextQuery>,
) -> BicerinResult<Json<Value>> {
    require_room_read_access(&state, &room_id, &user.user_id).await?;
    let event = bicerin_storage::events::get_event(&state.pool, &event_id)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    if event.room_id != room_id {
        return Err(BicerinError::NotFound);
    }
    let limit = query.limit.unwrap_or(10).clamp(1, 100);

    let before = bicerin_storage::events::get_events_in_room(
        &state.pool,
        &room_id,
        event.stream_id,
        limit,
        "b",
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let after = bicerin_storage::events::get_events_in_room(
        &state.pool,
        &room_id,
        event.stream_id,
        limit,
        "f",
    )
    .await
    .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let state_events = bicerin_storage::rooms::get_full_room_state(&state.pool, &room_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let state_json = state_records_to_client_events(&state, state_events).await;

    let start = before
        .last()
        .map(|e| bicerin_sync::token::SyncToken::new(e.stream_id).to_string())
        .unwrap_or_else(|| bicerin_sync::token::SyncToken::new(event.stream_id).to_string());
    let end = after
        .last()
        .map(|e| bicerin_sync::token::SyncToken::new(e.stream_id).to_string())
        .unwrap_or_else(|| bicerin_sync::token::SyncToken::new(event.stream_id).to_string());

    Ok(Json(json!({
        "event": event_to_client_event(&event),
        "events_before": before.iter().map(event_to_client_event).collect::<Vec<_>>(),
        "events_after": after.iter().map(event_to_client_event).collect::<Vec<_>>(),
        "state": state_json,
        "start": start,
        "end": end,
    })))
}

#[derive(Debug, Deserialize, Default)]
pub struct RelationsQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub limit: Option<i64>,
    pub dir: Option<String>,
    pub recurse: Option<bool>,
}

async fn relations_chunk(
    state: &AppState,
    user_id: &str,
    room_id: &str,
    event_id: &str,
    rel_type: Option<&str>,
    event_type: Option<&str>,
    query: &RelationsQuery,
) -> BicerinResult<(Vec<Value>, Option<String>, usize)> {
    require_room_read_access(state, room_id, user_id).await?;
    let parent = bicerin_storage::events::get_event(&state.pool, event_id)
        .await
        .map_err(|_| BicerinError::NotFound)?;
    if parent.room_id != room_id {
        return Err(BicerinError::NotFound);
    }
    let dir = query.dir.as_deref().unwrap_or("b");
    if dir != "b" && dir != "f" {
        return Err(BicerinError::BadRequest(
            "dir must be \"b\" or \"f\"".into(),
        ));
    }
    let from = match query.from.as_deref() {
        Some(token) => Some(
            bicerin_sync::token::SyncToken::parse(token)
                .ok_or_else(|| BicerinError::BadRequest("invalid from token".into()))?
                .position(),
        ),
        None => None,
    };
    let to = match query.to.as_deref() {
        Some(token) => Some(
            bicerin_sync::token::SyncToken::parse(token)
                .ok_or_else(|| BicerinError::BadRequest("invalid to token".into()))?
                .position(),
        ),
        None => None,
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200) as usize;
    let relations = bicerin_storage::events::get_event_relations(&state.pool, event_id, rel_type)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let mut children: Vec<EventRecord> = Vec::with_capacity(relations.len());
    for relation in relations {
        if relation.room_id != room_id {
            continue;
        }
        if let Ok(child) =
            bicerin_storage::events::get_event(&state.pool, &relation.child_event_id).await
        {
            if child.room_id == room_id && event_type.is_none_or(|t| t == child.event_type) {
                if dir == "b" {
                    if from.is_some_and(|token| child.stream_id >= token)
                        || to.is_some_and(|token| child.stream_id <= token)
                    {
                        continue;
                    }
                } else if from.is_some_and(|token| child.stream_id <= token)
                    || to.is_some_and(|token| child.stream_id >= token)
                {
                    continue;
                }
                children.push(child);
            }
        }
    }
    children.sort_by_key(|event| event.origin_server_ts);
    if dir == "b" {
        children.reverse();
    }
    let total = children.len();
    let truncated = total > limit;
    children.truncate(limit);
    let next_batch = if truncated {
        children
            .last()
            .map(|event| bicerin_sync::token::SyncToken::new(event.stream_id).to_string())
    } else {
        None
    };
    let chunk = children
        .iter()
        .map(|event| {
            let mut value = event_to_client_event(event);
            // Bundle the original relation in unsigned so clients can group it.
            if let Some(relation) = relations_bundle(event) {
                value["unsigned"]["m.relations"] = relation;
            }
            value
        })
        .collect();
    Ok((chunk, next_batch, total))
}

fn relations_bundle(event: &EventRecord) -> Option<Value> {
    let relates_to = event.content.get("m.relates_to")?;
    let rel_type = relates_to.get("rel_type")?.as_str()?;
    let mut bundle = serde_json::Map::new();
    bundle.insert(
        rel_type.to_string(),
        json!({"event_id": event.event_id, "rel_type": rel_type, "m.relates_to": relates_to}),
    );
    Some(Value::Object(bundle))
}

pub async fn get_relations(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_id)): Path<(String, String)>,
    Query(query): Query<RelationsQuery>,
) -> BicerinResult<Json<Value>> {
    let (chunk, next_batch, _) = relations_chunk(
        &state,
        &user.user_id,
        &room_id,
        &event_id,
        None,
        None,
        &query,
    )
    .await?;
    let mut body = json!({ "chunk": chunk });
    if let Some(next_batch) = next_batch {
        body["next_batch"] = json!(next_batch);
    }
    Ok(Json(body))
}

pub async fn get_relations_by_type(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_id, rel_type)): Path<(String, String, String)>,
    Query(query): Query<RelationsQuery>,
) -> BicerinResult<Json<Value>> {
    let (chunk, next_batch, _) = relations_chunk(
        &state,
        &user.user_id,
        &room_id,
        &event_id,
        Some(&rel_type),
        None,
        &query,
    )
    .await?;
    let mut body = json!({ "chunk": chunk });
    if let Some(next_batch) = next_batch {
        body["next_batch"] = json!(next_batch);
    }
    Ok(Json(body))
}

pub async fn get_relations_by_type_and_event_type(
    user: AuthUser,
    State(state): State<AppState>,
    Path((room_id, event_id, rel_type, event_type)): Path<(String, String, String, String)>,
    Query(query): Query<RelationsQuery>,
) -> BicerinResult<Json<Value>> {
    let (chunk, next_batch, _) = relations_chunk(
        &state,
        &user.user_id,
        &room_id,
        &event_id,
        Some(&rel_type),
        Some(&event_type),
        &query,
    )
    .await?;
    let mut body = json!({ "chunk": chunk });
    if let Some(next_batch) = next_batch {
        body["next_batch"] = json!(next_batch);
    }
    Ok(Json(body))
}
