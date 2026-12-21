use bicerin_storage::events::EventRecord;
use serde_json::{json, Map, Value};

/// Applies the Matrix redaction algorithm to event content for a room version.
/// Only the top-level keys the spec preserves are kept.
pub fn redact_content(event_type: &str, content: &Value, room_version: &str) -> Value {
    let version = room_version.parse::<u32>().unwrap_or(1);
    let allowed: &[&str] = match event_type {
        "m.room.member" => {
            if version >= 9 {
                &["membership", "join_authorised_via_users_server"]
            } else {
                &["membership"]
            }
        }
        "m.room.create" => &[],
        "m.room.join_rules" => {
            if version >= 8 {
                &["join_rule", "allow"]
            } else {
                &["join_rule"]
            }
        }
        "m.room.power_levels" => &[
            "ban",
            "events",
            "events_default",
            "invite",
            "kick",
            "notifications",
            "redact",
            "state_default",
            "users",
            "users_default",
        ],
        "m.room.history_visibility" => &["history_visibility"],
        "m.room.aliases" if version <= 5 => &["aliases"],
        "m.room.redaction" if version >= 11 => &["redacts"],
        _ => &[],
    };
    let Some(object) = content.as_object() else {
        return json!({});
    };
    let mut redacted = Map::new();
    for key in allowed {
        if let Some(value) = object.get(*key) {
            redacted.insert((*key).to_string(), value.clone());
        }
    }
    Value::Object(redacted)
}

/// Converts a stored event to the client event JSON shape, including
/// `state_key`, `redacts`, and `unsigned` when present.
pub fn client_event_json(event: &EventRecord) -> Value {
    let mut value = json!({
        "event_id": event.event_id,
        "room_id": event.room_id,
        "sender": event.sender,
        "type": event.event_type,
        "origin_server_ts": event.origin_server_ts,
        "content": event.content,
    });
    if let Some(state_key) = &event.state_key {
        value["state_key"] = Value::String(state_key.clone());
    }
    if let Some(redacts) = &event.redacts {
        value["redacts"] = Value::String(redacts.clone());
    }
    if let Some(unsigned) = &event.unsigned {
        value["unsigned"] = unsigned.clone();
    }
    value
}

#[cfg(test)]
mod tests {
    use super::redact_content;
    use serde_json::json;

    #[test]
    fn message_redaction_removes_all_content() {
        let content =
            json!({"msgtype": "m.text", "body": "secret", "m.mentions": {"user_ids": ["@a:b"]}});
        assert_eq!(redact_content("m.room.message", &content, "10"), json!({}));
    }

    #[test]
    fn member_redaction_keeps_membership_and_join_authorisation() {
        let content = json!({
            "membership": "join",
            "displayname": "Alice",
            "avatar_url": "mxc://example/a",
            "join_authorised_via_users_server": "@mod:example"
        });
        assert_eq!(
            redact_content("m.room.member", &content, "10"),
            json!({"membership": "join", "join_authorised_via_users_server": "@mod:example"})
        );
        assert_eq!(
            redact_content("m.room.member", &content, "8"),
            json!({"membership": "join"})
        );
    }

    #[test]
    fn power_level_redaction_keeps_threshold_fields() {
        let content = json!({
            "users": {"@a:b": 100},
            "state_default": 50,
            "events": {"m.room.name": 50},
            "extra": "removed"
        });
        assert_eq!(
            redact_content("m.room.power_levels", &content, "10"),
            json!({
                "users": {"@a:b": 100},
                "state_default": 50,
                "events": {"m.room.name": 50}
            })
        );
    }
}
