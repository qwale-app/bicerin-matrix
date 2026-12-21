use bicerin_storage::events::EventRecord;
use bicerin_storage::push::PushRuleRecord;
use bicerin_storage::Store;
use serde_json::{json, Value};

pub const RULE_KINDS: &[&str] = &["override", "content", "room", "sender", "underride"];

#[derive(Debug, Clone)]
pub struct RuleDecision {
    pub notify: bool,
    pub tweaks: Value,
}

#[derive(Debug, Clone)]
pub struct RuleContext {
    pub member_count: u64,
    pub display_name: Option<String>,
    pub localpart: String,
}

pub fn is_default_rule(kind: &str, rule_id: &str) -> bool {
    default_rules(kind)
        .iter()
        .any(|rule| rule.get("rule_id").and_then(Value::as_str) == Some(rule_id))
}

/// Built-in default push rules. The handler layer returns these from
/// `GET /pushrules/` and the dispatch layer evaluates them.
pub fn default_rules(kind: &str) -> Vec<Value> {
    match kind {
        "override" => vec![
            json!({
                "rule_id": ".m.rule.master",
                "default": true,
                "enabled": false,
                "conditions": [],
                "actions": ["dont_notify"]
            }),
            json!({
                "rule_id": ".m.rule.suppress_notices",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.message"},
                    {"kind": "event_match", "key": "content.msgtype", "pattern": "m.notice"}
                ],
                "actions": ["dont_notify"]
            }),
            json!({
                "rule_id": ".m.rule.invite_for_me",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.member"},
                    {"kind": "event_match", "key": "content.membership", "pattern": "invite"}
                ],
                "actions": ["notify"]
            }),
            json!({
                "rule_id": ".m.rule.member_event",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.member"}
                ],
                "actions": ["dont_notify"]
            }),
            json!({
                "rule_id": ".m.rule.reaction",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.reaction"}
                ],
                "actions": ["dont_notify"]
            }),
            json!({
                "rule_id": ".m.rule.tombstone",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.tombstone"}
                ],
                "actions": ["notify", {"set_tweak": "highlight"}]
            }),
        ],
        "content" => vec![
            json!({
                "rule_id": ".m.rule.contains_display_name",
                "default": true,
                "enabled": true,
                "conditions": [{"kind": "contains_display_name"}],
                "actions": [
                    "notify",
                    {"set_tweak": "sound", "value": "default"},
                    {"set_tweak": "highlight"}
                ]
            }),
            json!({
                "rule_id": ".m.rule.roomnotif",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "content.body", "pattern": "@room"},
                    {"kind": "event_match", "key": "content.msgtype", "pattern": "m.text"}
                ],
                "actions": ["notify", {"set_tweak": "highlight"}]
            }),
        ],
        "room" => vec![],
        "sender" => vec![],
        "underride" => vec![
            json!({
                "rule_id": ".m.rule.call",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.call.invite"}
                ],
                "actions": ["notify", {"set_tweak": "sound", "value": "ring"}]
            }),
            json!({
                "rule_id": ".m.rule.encrypted_room_one_to_one",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.encrypted"},
                    {"kind": "room_member_count", "is": "2"}
                ],
                "actions": ["notify", {"set_tweak": "sound", "value": "default"}]
            }),
            json!({
                "rule_id": ".m.rule.room_one_to_one",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.message"},
                    {"kind": "room_member_count", "is": "2"}
                ],
                "actions": ["notify", {"set_tweak": "sound", "value": "default"}]
            }),
            json!({
                "rule_id": ".m.rule.message",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.message"}
                ],
                "actions": ["notify"]
            }),
            json!({
                "rule_id": ".m.rule.encrypted",
                "default": true,
                "enabled": true,
                "conditions": [
                    {"kind": "event_match", "key": "type", "pattern": "m.room.encrypted"}
                ],
                "actions": ["notify"]
            }),
        ],
        _ => vec![],
    }
}

pub fn wildcard_matches(pattern: &str, value: &str) -> bool {
    // Glob matching with any number of `*` wildcards.
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == value;
    }
    let mut remainder = value;
    if let Some(prefix) = parts.first() {
        if !prefix.is_empty() {
            if !remainder.starts_with(prefix) {
                return false;
            }
            remainder = &remainder[prefix.len()..];
        }
    }
    let last = parts.len() - 1;
    for (index, part) in parts.iter().enumerate().skip(1) {
        if index == last {
            if !part.is_empty() {
                return remainder.ends_with(part);
            }
            return true;
        }
        if part.is_empty() {
            continue;
        }
        let Some(position) = remainder.find(part) else {
            return false;
        };
        remainder = &remainder[position + part.len()..];
    }
    true
}

fn event_field<'a>(event: &'a EventRecord, key: &str) -> Option<&'a Value> {
    let key = key.strip_prefix("content.")?;
    key.split('.')
        .try_fold(&event.content, |value, segment| value.get(segment))
}

fn event_field_string(event: &EventRecord, key: &str) -> Option<String> {
    match key {
        "type" => Some(event.event_type.clone()),
        "sender" => Some(event.sender.clone()),
        "room_id" => Some(event.room_id.clone()),
        "state_key" => event.state_key.clone(),
        _ => event_field(event, key).and_then(value_as_string),
    }
}

fn value_as_string(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Bool(value) => Some(value.to_string()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn event_property_value(event: &EventRecord, key: &str) -> Option<Value> {
    match key {
        "type" => Some(Value::String(event.event_type.clone())),
        "sender" => Some(Value::String(event.sender.clone())),
        "room_id" => Some(Value::String(event.room_id.clone())),
        "state_key" => event.state_key.clone().map(Value::String),
        _ => {
            let key = key.strip_prefix("content.")?;
            key.split('.')
                .try_fold(&event.content, |value, segment| value.get(segment))
                .cloned()
        }
    }
}

fn member_count_matches(condition: &Value, count: u64) -> bool {
    let Some(expr) = condition.get("is").and_then(Value::as_str) else {
        return false;
    };
    let expr = expr.trim();
    let (operator, number) = if let Some(rest) = expr.strip_prefix(">=") {
        (">=", rest)
    } else if let Some(rest) = expr.strip_prefix("<=") {
        ("<=", rest)
    } else if let Some(rest) = expr.strip_prefix("==") {
        ("==", rest)
    } else if let Some(rest) = expr.strip_prefix('>') {
        (">", rest)
    } else if let Some(rest) = expr.strip_prefix('<') {
        ("<", rest)
    } else {
        ("==", expr)
    };
    let Ok(expected) = number.trim().parse::<i64>() else {
        return false;
    };
    let actual = count as i64;
    match operator {
        ">=" => actual >= expected,
        "<=" => actual <= expected,
        ">" => actual > expected,
        "<" => actual < expected,
        _ => actual == expected,
    }
}

async fn condition_matches(
    store: &Store,
    event: &EventRecord,
    condition: &Value,
    context: &RuleContext,
) -> bool {
    match condition.get("kind").and_then(Value::as_str) {
        Some("event_match") => {
            let Some(key) = condition.get("key").and_then(Value::as_str) else {
                return false;
            };
            let Some(pattern) = condition.get("pattern").and_then(Value::as_str) else {
                return false;
            };
            event_field_string(event, key).is_some_and(|value| wildcard_matches(pattern, &value))
        }
        Some("event_property_is") => {
            let Some(key) = condition.get("key").and_then(Value::as_str) else {
                return false;
            };
            event_property_value(event, key) == condition.get("value").cloned()
        }
        Some("event_property_contains") => {
            let Some(key) = condition.get("key").and_then(Value::as_str) else {
                return false;
            };
            let Some(value) = condition.get("value") else {
                return false;
            };
            event_property_value(event, key)
                .and_then(|property| property.as_array().cloned())
                .is_some_and(|items| items.contains(value))
        }
        Some("contains_display_name") => {
            let Some(display_name) = context.display_name.as_deref() else {
                return false;
            };
            if display_name.trim().is_empty() {
                return false;
            }
            event
                .content
                .get("body")
                .and_then(Value::as_str)
                .is_some_and(|body| body.to_lowercase().contains(&display_name.to_lowercase()))
        }
        Some("room_member_count") => member_count_matches(condition, context.member_count),
        Some("sender_notification_permission") => {
            let Some(permission) = condition.get("key").and_then(Value::as_str) else {
                return false;
            };
            if permission != "room" {
                return false;
            }
            match bicerin_rooms::powerlevels::load_power_levels(store, &event.room_id).await {
                Ok(power_levels) => {
                    let required = power_levels
                        .get("notifications")
                        .and_then(|value| value.get("room"))
                        .and_then(Value::as_i64)
                        .unwrap_or(50);
                    bicerin_rooms::powerlevels::check_power_level(
                        &power_levels,
                        &event.sender,
                        required,
                    )
                }
                Err(_) => false,
            }
        }
        _ => false,
    }
}

async fn rule_matches(
    store: &Store,
    rule: &PushRuleRecord,
    event: &EventRecord,
    context: &RuleContext,
) -> bool {
    match rule.kind.as_str() {
        "content" if rule.rule_id.starts_with('.') => {}
        "content" => {
            let matched = event
                .content
                .get("body")
                .and_then(Value::as_str)
                .is_some_and(|body| wildcard_matches(&rule.rule_id, body));
            if !matched {
                return false;
            }
        }
        "room" if rule.rule_id != event.room_id => return false,
        "sender" if rule.rule_id != event.sender => return false,
        _ => {}
    }
    match rule.conditions.as_array() {
        Some(conditions) => {
            for condition in conditions {
                if !condition_matches(store, event, condition, context).await {
                    return false;
                }
            }
            true
        }
        None => true,
    }
}

fn rule_decision(actions: &Value) -> Option<RuleDecision> {
    let actions = actions.as_array()?;
    let mut notify = false;
    let mut dont_notify = false;
    let mut tweaks = serde_json::Map::new();
    for action in actions {
        match action {
            Value::String(action) if action == "dont_notify" => dont_notify = true,
            Value::String(action) if action == "notify" || action == "coalesce" => notify = true,
            Value::String(action) if action == "set_tweak" => {}
            Value::Object(object) => {
                if let Some(name) = object.get("set_tweak").and_then(Value::as_str) {
                    let value = object
                        .get("value")
                        .cloned()
                        .unwrap_or_else(|| Value::Bool(true));
                    tweaks.insert(name.to_string(), value);
                }
            }
            _ => {}
        }
    }
    if dont_notify {
        Some(RuleDecision {
            notify: false,
            tweaks: Value::Object(tweaks),
        })
    } else if notify {
        Some(RuleDecision {
            notify: true,
            tweaks: Value::Object(tweaks),
        })
    } else {
        None
    }
}

async fn override_enabled(store: &Store, user_id: &str, rule_id: &str) -> Option<bool> {
    bicerin_storage::push::get_push_rule_enabled(store, user_id, rule_id)
        .await
        .ok()
        .flatten()
}

/// Evaluates push rules for one user and event. Returns `None` only when rules
/// cannot be loaded (delivery defaults to notifying in that case).
pub async fn evaluate_push_rules(
    store: &Store,
    event: &EventRecord,
    user_id: &str,
    context: &RuleContext,
) -> Option<RuleDecision> {
    // Legacy room mute rule IDs from older Bicerin versions.
    let legacy_mute = format!(".m.bicerin.rule.room.{}", event.room_id);
    if override_enabled(store, user_id, &legacy_mute).await == Some(false) {
        return Some(RuleDecision {
            notify: false,
            tweaks: json!({}),
        });
    }
    // Standard room override rule ID is the room ID itself.
    if override_enabled(store, user_id, &event.room_id).await == Some(false) {
        return Some(RuleDecision {
            notify: false,
            tweaks: json!({}),
        });
    }

    let custom = match bicerin_storage::push::list_push_rules(store, user_id).await {
        Ok(rules) => rules,
        Err(error) => {
            tracing::warn!(error = %error, user_id, "failed to load push rules for dispatch");
            return None;
        }
    };

    // Master rule is checked first. Enabling it suppresses every notification.
    let master_custom = custom
        .iter()
        .find(|rule| rule.rule_id == ".m.rule.master")
        .map(|rule| rule.enabled);
    let master_enabled = override_enabled(store, user_id, ".m.rule.master")
        .await
        .or(master_custom)
        .unwrap_or(false);
    if master_enabled {
        return Some(RuleDecision {
            notify: false,
            tweaks: json!({}),
        });
    }

    for kind in RULE_KINDS {
        // Custom rules come first within each kind (except the master gate).
        for rule in custom
            .iter()
            .filter(|rule| rule.kind == *kind && rule.rule_id != ".m.rule.master")
        {
            // The enabled-state override table is authoritative for default
            // rules (and room overrides) that also have a custom row.
            let enabled = override_enabled(store, user_id, &rule.rule_id)
                .await
                .unwrap_or(rule.enabled);
            if !enabled {
                continue;
            }
            if !rule_matches(store, rule, event, context).await {
                continue;
            }
            let actions = if let Some(override_actions) = rule
                .actions
                .as_array()
                .filter(|actions| !actions.is_empty())
            {
                Value::Array(override_actions.clone())
            } else {
                rule.actions.clone()
            };
            if let Some(decision) = rule_decision(&actions) {
                return Some(decision);
            }
        }

        // Then built-in default rules not replaced by a custom row.
        for default in default_rules(kind) {
            let rule_id = default
                .get("rule_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if rule_id == ".m.rule.master"
                || custom
                    .iter()
                    .any(|rule| rule.kind == *kind && rule.rule_id == rule_id)
            {
                continue;
            }
            let enabled = override_enabled(store, user_id, rule_id)
                .await
                .unwrap_or_else(|| {
                    default
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(true)
                });
            if !enabled {
                continue;
            }
            let rule = PushRuleRecord {
                user_id: user_id.to_string(),
                kind: kind.to_string(),
                rule_id: rule_id.to_string(),
                enabled,
                conditions: default
                    .get("conditions")
                    .cloned()
                    .unwrap_or_else(|| json!([])),
                actions: default.get("actions").cloned().unwrap_or_else(|| json!([])),
                updated_at: chrono::Utc::now(),
            };
            if !rule_matches(store, &rule, event, context).await {
                continue;
            }
            if let Some(decision) = rule_decision(&rule.actions) {
                return Some(decision);
            }
        }
    }

    Some(RuleDecision {
        notify: false,
        tweaks: json!({}),
    })
}

#[cfg(test)]
mod tests {
    use super::{member_count_matches, rule_decision, wildcard_matches};
    use serde_json::json;

    #[test]
    fn wildcard_matches_multiple_stars_and_prefix_suffix() {
        assert!(wildcard_matches("m.room.*", "m.room.message"));
        assert!(wildcard_matches("*:example.test", "@alice:example.test"));
        assert!(wildcard_matches("*foo*bar*", "xxfooYYbarzz"));
        assert!(!wildcard_matches("m.room.*", "m.presence"));
        assert!(!wildcard_matches("*foo*bar*", "xxbarYYfoo"));
    }

    #[test]
    fn member_count_conditions_support_operators() {
        let condition = json!({"kind": "room_member_count", "is": "2"});
        assert!(member_count_matches(&condition, 2));
        assert!(!member_count_matches(&condition, 3));
        assert!(member_count_matches(&json!({"is": ">=2"}), 3));
        assert!(member_count_matches(&json!({"is": "<3"}), 2));
    }

    #[test]
    fn action_evaluation_handles_tweaks_and_dont_notify() {
        let notify = rule_decision(&json!([
            "notify",
            {"set_tweak": "sound", "value": "default"},
            {"set_tweak": "highlight"}
        ]))
        .expect("decision");
        assert!(notify.notify);
        assert_eq!(notify.tweaks["sound"], "default");
        assert_eq!(notify.tweaks["highlight"], true);

        let dont = rule_decision(&json!(["dont_notify"])).expect("decision");
        assert!(!dont.notify);
    }
}
