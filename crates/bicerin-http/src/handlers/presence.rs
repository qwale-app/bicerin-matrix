use crate::{extract::AuthUser, state::AppState};
use axum::extract::{Path, State};
use axum::Json;
use bicerin_error::{BicerinError, BicerinResult};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, Deserialize)]
pub struct SetPresenceBody {
    pub presence: String,
    pub status_msg: Option<String>,
}

pub async fn set_presence(
    user: AuthUser,
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    Json(body): Json<SetPresenceBody>,
) -> BicerinResult<Json<Value>> {
    if user_id != user.user_id {
        return Err(BicerinError::Forbidden);
    }
    if !matches!(body.presence.as_str(), "online" | "unavailable" | "offline") {
        return Err(BicerinError::BadRequest(
            "presence must be \"online\", \"unavailable\", or \"offline\"".to_string(),
        ));
    }
    let now = chrono::Utc::now();
    let stream_id;
    {
        let reservation = bicerin_storage::events::reserve_stream_id(&state.pool)
            .await
            .map_err(|e| BicerinError::Internal(e.to_string()))?;
        stream_id = reservation.id();
        bicerin_storage::presence::set_presence(
            &state.pool,
            &bicerin_storage::presence::PresenceRecord {
                user_id: user.user_id.clone(),
                presence: body.presence.clone(),
                status_msg: body.status_msg,
                last_active_ts: now.timestamp_millis(),
                currently_active: body.presence == "online",
                stream_id,
                updated_at: now,
            },
        )
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    }
    state.sync_bus.notify_all(stream_id);
    Ok(Json(json!({})))
}

pub async fn get_presence(
    user: AuthUser,
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> BicerinResult<Json<Value>> {
    bicerin_events::validation::validate_user_id(&user_id)?;
    if user_id != user.user_id {
        let shares_room =
            bicerin_storage::rooms::users_share_room(&state.pool, &user.user_id, &user_id)
                .await
                .map_err(|e| BicerinError::Internal(e.to_string()))?;
        if !shares_room {
            return Err(BicerinError::Forbidden);
        }
    }
    let record = bicerin_storage::presence::get_presence(&state.pool, &user_id)
        .await
        .map_err(|e| BicerinError::Internal(e.to_string()))?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let (presence, status_msg, currently_active, last_active_ago) = match record {
        Some(record) => (
            record.presence,
            record.status_msg,
            record.currently_active,
            Some((now_ms - record.last_active_ts).max(0)),
        ),
        None => ("offline".to_string(), None, false, None),
    };
    let mut response = json!({
        "presence": presence,
        "status_msg": status_msg,
        "currently_active": currently_active,
    });
    if let Some(last_active_ago) = last_active_ago {
        response["last_active_ago"] = json!(last_active_ago);
    }
    Ok(Json(response))
}
