use bicerin_error::{BicerinError, BicerinResult};
use serde_json::Value;

pub const MAX_EVENT_CONTENT_BYTES: usize = 256 * 1024;

pub fn validate_event_type(event_type: &str) -> BicerinResult<()> {
    if event_type.is_empty() {
        return Err(BicerinError::BadRequest(
            "event_type cannot be empty".to_string(),
        ));
    }
    if event_type.len() > 255 {
        return Err(BicerinError::BadRequest("event_type too long".to_string()));
    }
    if !event_type
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(BicerinError::BadRequest(
            "event_type contains invalid characters".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_event_content(content: &Value) -> BicerinResult<()> {
    if !content.is_object() {
        return Err(BicerinError::BadRequest(
            "event content must be a JSON object".to_string(),
        ));
    }
    let size = serde_json::to_vec(content)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX);
    if size > MAX_EVENT_CONTENT_BYTES {
        return Err(BicerinError::MatrixError {
            errcode: "M_TOO_LARGE".to_string(),
            error: "event content is too large".to_string(),
        });
    }
    Ok(())
}

fn has_control_or_space(value: &str) -> bool {
    value.chars().any(|c| c.is_control() || c.is_whitespace())
}

pub fn validate_room_id(room_id: &str) -> BicerinResult<()> {
    if !room_id.starts_with('!')
        || room_id.len() > 255
        || room_id.len() < 4
        || has_control_or_space(room_id)
    {
        return Err(BicerinError::BadRequest(
            "invalid room_id format".to_string(),
        ));
    }
    let Some((localpart, server)) = room_id[1..].split_once(':') else {
        return Err(BicerinError::BadRequest(
            "invalid room_id format".to_string(),
        ));
    };
    if localpart.is_empty() || server.is_empty() || localpart.contains(':') {
        return Err(BicerinError::BadRequest(
            "invalid room_id format".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_user_id(user_id: &str) -> BicerinResult<()> {
    if !user_id.starts_with('@')
        || user_id.len() > 255
        || user_id.len() < 4
        || has_control_or_space(user_id)
    {
        return Err(BicerinError::BadRequest(
            "invalid user_id format".to_string(),
        ));
    }
    let Some((localpart, server)) = user_id[1..].split_once(':') else {
        return Err(BicerinError::BadRequest(
            "invalid user_id format".to_string(),
        ));
    };
    if localpart.is_empty() || server.is_empty() || localpart.contains(':') {
        return Err(BicerinError::BadRequest(
            "invalid user_id format".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_event_id(event_id: &str) -> BicerinResult<()> {
    if !event_id.starts_with('$')
        || event_id.len() > 255
        || event_id.len() < 3
        || has_control_or_space(event_id)
    {
        return Err(BicerinError::BadRequest(
            "invalid event_id format".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_state_key(state_key: &str) -> BicerinResult<()> {
    if state_key.len() > 255 || state_key.chars().any(|c| c.is_control()) {
        return Err(BicerinError::BadRequest(
            "invalid state_key format".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_state_key_sender(sender: &str, state_key: &str) -> BicerinResult<()> {
    validate_state_key(state_key)?;
    if state_key.starts_with('@') && state_key != sender {
        return Err(BicerinError::Forbidden);
    }
    Ok(())
}

/// Core Matrix state event types. These must not be sent through the
/// non-state `/send` endpoint.
pub fn is_state_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        "m.room.create"
            | "m.room.member"
            | "m.room.power_levels"
            | "m.room.join_rules"
            | "m.room.name"
            | "m.room.topic"
            | "m.room.avatar"
            | "m.room.canonical_alias"
            | "m.room.history_visibility"
            | "m.room.guest_access"
            | "m.room.encryption"
            | "m.room.tombstone"
            | "m.room.server_acl"
            | "m.room.third_party_invite"
            | "m.room.pinned_events"
    )
}

/// Core state events whose `state_key` must be the empty string.
pub fn requires_empty_state_key(event_type: &str) -> bool {
    matches!(
        event_type,
        "m.room.create"
            | "m.room.power_levels"
            | "m.room.join_rules"
            | "m.room.name"
            | "m.room.topic"
            | "m.room.avatar"
            | "m.room.canonical_alias"
            | "m.room.history_visibility"
            | "m.room.guest_access"
            | "m.room.encryption"
            | "m.room.tombstone"
            | "m.room.server_acl"
            | "m.room.pinned_events"
    )
}

#[cfg(test)]
mod tests {
    use super::{
        is_state_event_type, requires_empty_state_key, validate_event_content, validate_event_id,
        validate_event_type, validate_room_id, validate_state_key_sender, validate_user_id,
    };
    use bicerin_error::BicerinError;
    use serde_json::json;

    #[test]
    fn event_types_must_be_nonempty_and_use_valid_characters() {
        assert!(validate_event_type("m.room.message").is_ok());
        assert!(matches!(
            validate_event_type(""),
            Err(BicerinError::BadRequest(_))
        ));
        assert!(matches!(
            validate_event_type(&"x".repeat(256)),
            Err(BicerinError::BadRequest(_))
        ));
        assert!(validate_event_type("m.room.message\nevil").is_err());
        assert!(validate_event_type("m.room message").is_err());
    }

    #[test]
    fn event_content_must_be_an_object_within_size_limit() {
        assert!(validate_event_content(&json!({"body": "hello"})).is_ok());
        assert!(matches!(
            validate_event_content(&json!(["not", "an", "object"])),
            Err(BicerinError::BadRequest(_))
        ));
        assert!(validate_event_content(&json!({"body": "x".repeat(300_000)})).is_err());
    }

    #[test]
    fn identifiers_require_matrix_grammar() {
        assert!(validate_room_id("!room:example.org").is_ok());
        assert!(validate_user_id("@alice:example.org").is_ok());
        assert!(validate_event_id("$event:example.org").is_ok());
        assert!(validate_room_id("room:example.org").is_err());
        assert!(validate_user_id("alice:example.org").is_err());
        assert!(validate_room_id("!room").is_err());
        assert!(validate_user_id("@alice").is_err());
        assert!(validate_room_id("!room with space:example.org").is_err());
        assert!(validate_user_id("@alice:example.org\n").is_err());
        assert!(validate_event_id("bad").is_err());
    }

    #[test]
    fn user_addressed_state_keys_can_only_name_the_sender() {
        assert!(validate_state_key_sender("@alice:example.org", "@alice:example.org").is_ok());
        assert!(validate_state_key_sender("@alice:example.org", "group").is_ok());
        assert!(matches!(
            validate_state_key_sender("@alice:example.org", "@bob:example.org"),
            Err(BicerinError::Forbidden)
        ));
    }

    #[test]
    fn core_state_types_are_identified_for_endpoint_and_state_key_checks() {
        assert!(is_state_event_type("m.room.power_levels"));
        assert!(!is_state_event_type("m.room.message"));
        assert!(requires_empty_state_key("m.room.name"));
        assert!(!requires_empty_state_key("m.room.member"));
    }
}
