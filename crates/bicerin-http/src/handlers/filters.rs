use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{Path, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::filters::UserFilterRecord;
use bicerin_sync::filter::{EventFilter, RoomFilter, StateFilter, SyncFilter};
use serde_json::Value;

const MAX_FILTER_BYTES: usize = 64 * 1024;
const MAX_FILTER_ARRAY_ITEMS: usize = 1000;
const MAX_FILTER_STRING_LEN: usize = 255;
const MAX_FILTER_LIMIT: i64 = 1000;

fn ensure_own_user(authenticated_user: &str, requested_user: &str) -> BicerinResult<()> {
    if authenticated_user == requested_user {
        Ok(())
    } else {
        Err(BicerinError::Forbidden)
    }
}

fn invalid_param(message: impl Into<String>) -> BicerinError {
    BicerinError::MatrixError {
        errcode: "M_INVALID_PARAM".into(),
        error: message.into(),
    }
}

fn validate_string_list(label: &str, values: Option<&Vec<String>>) -> BicerinResult<()> {
    let Some(values) = values else {
        return Ok(());
    };
    if values.len() > MAX_FILTER_ARRAY_ITEMS {
        return Err(invalid_param(format!(
            "{label} may contain at most {MAX_FILTER_ARRAY_ITEMS} entries"
        )));
    }
    for value in values {
        if value.is_empty()
            || value.len() > MAX_FILTER_STRING_LEN
            || value.chars().any(char::is_control)
        {
            return Err(invalid_param(format!("{label} contains an invalid entry")));
        }
    }
    Ok(())
}

fn validate_limit(label: &str, limit: Option<i64>) -> BicerinResult<()> {
    let Some(limit) = limit else {
        return Ok(());
    };
    if !(0..=MAX_FILTER_LIMIT).contains(&limit) {
        return Err(invalid_param(format!(
            "{label}.limit must be between 0 and {MAX_FILTER_LIMIT}"
        )));
    }
    Ok(())
}

fn validate_event_filter(label: &str, filter: Option<&EventFilter>) -> BicerinResult<()> {
    let Some(filter) = filter else {
        return Ok(());
    };
    validate_limit(label, filter.limit)?;
    validate_string_list(&format!("{label}.types"), filter.types.as_ref())?;
    validate_string_list(&format!("{label}.not_types"), filter.not_types.as_ref())?;
    validate_string_list(&format!("{label}.senders"), filter.senders.as_ref())?;
    validate_string_list(&format!("{label}.not_senders"), filter.not_senders.as_ref())?;
    Ok(())
}

fn validate_state_filter(label: &str, filter: Option<&StateFilter>) -> BicerinResult<()> {
    let Some(filter) = filter else {
        return Ok(());
    };
    validate_limit(label, filter.limit)?;
    validate_string_list(&format!("{label}.types"), filter.types.as_ref())?;
    validate_string_list(&format!("{label}.not_types"), filter.not_types.as_ref())?;
    validate_string_list(&format!("{label}.senders"), filter.senders.as_ref())?;
    validate_string_list(&format!("{label}.not_senders"), filter.not_senders.as_ref())?;
    Ok(())
}

fn validate_room_filter(filter: Option<&RoomFilter>) -> BicerinResult<()> {
    let Some(filter) = filter else {
        return Ok(());
    };
    validate_event_filter("room.timeline", filter.timeline.as_ref())?;
    validate_state_filter("room.state", filter.state.as_ref())?;
    validate_event_filter("room.ephemeral", filter.ephemeral.as_ref())?;
    validate_event_filter("room.account_data", filter.account_data.as_ref())?;
    validate_string_list("room.rooms", filter.rooms.as_ref())?;
    validate_string_list("room.not_rooms", filter.not_rooms.as_ref())?;
    Ok(())
}

fn validate_filter(filter_json: &Value) -> BicerinResult<SyncFilter> {
    if !filter_json.is_object() {
        return Err(BicerinError::BadRequest(
            "filter must be a JSON object".into(),
        ));
    }
    let serialized_size = serde_json::to_vec(filter_json)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX);
    if serialized_size > MAX_FILTER_BYTES {
        return Err(BicerinError::MatrixError {
            errcode: "M_TOO_LARGE".into(),
            error: format!("filter must not exceed {MAX_FILTER_BYTES} bytes"),
        });
    }
    let filter: SyncFilter =
        serde_json::from_value(filter_json.clone()).map_err(|error| BicerinError::MatrixError {
            errcode: "M_BAD_JSON".into(),
            error: format!("invalid filter: {error}"),
        })?;
    if let Some(event_format) = filter.event_format.as_deref() {
        if event_format != "client" {
            return Err(invalid_param("event_format must be \"client\""));
        }
    }
    if let Some(fields) = filter.event_fields.as_ref() {
        if fields.len() > MAX_FILTER_ARRAY_ITEMS {
            return Err(invalid_param("event_fields contains too many entries"));
        }
        for field in fields {
            if field.is_empty()
                || field.len() > MAX_FILTER_STRING_LEN
                || field.chars().any(char::is_control)
            {
                return Err(invalid_param("event_fields contains an invalid entry"));
            }
        }
    }
    validate_event_filter("account_data", filter.account_data.as_ref())?;
    validate_event_filter("presence", filter.presence.as_ref())?;
    validate_event_filter("to_device", filter.to_device.as_ref())?;
    validate_room_filter(filter.room.as_ref())?;
    Ok(filter)
}

fn validate_filter_id(filter_id: &str) -> BicerinResult<()> {
    if filter_id.is_empty()
        || filter_id.len() > MAX_FILTER_STRING_LEN
        || filter_id.chars().any(char::is_control)
    {
        return Err(invalid_param("invalid filter ID"));
    }
    Ok(())
}

pub async fn create_filter(
    user: AuthUser,
    State(state): State<AppState>,
    Path(requested_user): Path<String>,
    Json(filter_json): Json<Value>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    validate_filter(&filter_json)?;

    let filter_id = uuid::Uuid::new_v4().simple().to_string();
    bicerin_storage::filters::upsert_filter(
        &state.pool,
        &UserFilterRecord {
            user_id: requested_user,
            filter_id: filter_id.clone(),
            filter_json,
            created_at: chrono::Utc::now(),
        },
    )
    .await
    .map_err(|error| BicerinError::Internal(error.to_string()))?;
    Ok(Json(serde_json::json!({"filter_id": filter_id})))
}

pub async fn get_filter(
    user: AuthUser,
    State(state): State<AppState>,
    Path((requested_user, filter_id)): Path<(String, String)>,
) -> BicerinResult<Json<Value>> {
    ensure_own_user(&user.user_id, &requested_user)?;
    validate_filter_id(&filter_id)?;
    let filter = bicerin_storage::filters::get_filter(&state.pool, &requested_user, &filter_id)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?
        .ok_or(BicerinError::NotFound)?;
    Ok(Json(filter.filter_json))
}

#[cfg(test)]
mod tests {
    use super::{ensure_own_user, validate_filter};
    use serde_json::json;

    #[test]
    fn filters_are_private_to_the_authenticated_user() {
        assert!(ensure_own_user("@alice:example.org", "@alice:example.org").is_ok());
        assert!(ensure_own_user("@alice:example.org", "@bob:example.org").is_err());
    }

    #[test]
    fn filter_validation_caps_size_shape_and_limits() {
        assert!(validate_filter(&json!({})).is_ok());
        assert!(validate_filter(&json!({"room": {"timeline": {"limit": 50, "types": ["m.room.message"]}}, "event_format": "client"})).is_ok());
        assert!(validate_filter(&json!({"room": {"timeline": {"limit": -1}}})).is_err());
        assert!(validate_filter(&json!({"room": {"timeline": {"limit": 1001}}})).is_err());
        assert!(validate_filter(&json!({"event_format": "federation"})).is_err());
        assert!(
            validate_filter(&json!({"room": {"timeline": {"types": "m.room.message"}}})).is_err()
        );
        assert!(validate_filter(&json!({"event_fields": ["a".repeat(256)]})).is_err());
        assert!(
            validate_filter(&json!({"account_data": {"types": vec!["m.test"; 1001]}})).is_err()
        );
        assert!(validate_filter(&json!({"room": {"rooms": [123]}})).is_err());
        assert!(validate_filter(&json!([])).is_err());
    }
}
