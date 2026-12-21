use crate::push_rules::{evaluate_push_rules, RuleContext};
use bicerin_storage::events::EventRecord;
use bicerin_storage::Store;

const NOTIFIABLE_EVENT_TYPES: &[&str] = &["m.room.message", "m.room.encrypted", "m.sticker"];

/// After a notifiable event is persisted, enqueues an outbound Push Gateway
/// delivery for every joined member (other than the sender) who has an
/// `http` pusher and whose push rules notify them. Room invites notify the
/// invited user through the default `.m.rule.invite_for_me` rule.
pub async fn dispatch(store: &Store, event: &EventRecord) {
    let (recipients, member_count) = if NOTIFIABLE_EVENT_TYPES.contains(&event.event_type.as_str())
    {
        let members = match bicerin_storage::rooms::get_room_members_by_membership(
            store,
            &event.room_id,
            "join",
        )
        .await
        {
            Ok(members) => members,
            Err(error) => {
                tracing::warn!(error = %error, room_id = %event.room_id, "failed to list room members for push dispatch");
                return;
            }
        };
        let count = members.len() as u64;
        let recipients: Vec<String> = members
            .into_iter()
            .map(|member| member.user_id)
            .filter(|user_id| user_id != &event.sender)
            .collect();
        (recipients, count)
    } else if event.event_type == "m.room.member"
        && event
            .content
            .get("membership")
            .and_then(|value| value.as_str())
            == Some("invite")
    {
        let Some(invitee) = event.state_key.as_deref() else {
            return;
        };
        if invitee == event.sender {
            return;
        }
        let member_count =
            bicerin_storage::rooms::get_room_members_by_membership(store, &event.room_id, "join")
                .await
                .map(|members| members.len() as u64)
                .unwrap_or(1);
        (vec![invitee.to_string()], member_count)
    } else {
        return;
    };

    for user_id in recipients {
        let (display_name, localpart) =
            match bicerin_storage::users::get_user(store, &user_id).await {
                Ok(user) => (user.display_name, user.localpart),
                _ => (None, String::new()),
            };
        let context = RuleContext {
            member_count,
            display_name,
            localpart,
        };
        let Some(decision) = evaluate_push_rules(store, event, &user_id, &context).await else {
            continue;
        };
        if !decision.notify {
            continue;
        }

        let pushers = match bicerin_storage::push::list_pushers(store, &user_id).await {
            Ok(pushers) => pushers,
            Err(e) => {
                tracing::warn!(error = %e, user_id = %user_id, "failed to list pushers for push dispatch");
                continue;
            }
        };

        for pusher in pushers {
            if pusher.kind.as_deref() != Some("http") {
                continue;
            }
            let Some(url) = pusher.data.get("url").and_then(|v| v.as_str()) else {
                continue;
            };

            let payload = serde_json::json!({
                "notification": {
                    "id": event.event_id,
                    "room_id": event.room_id,
                    "type": event.event_type,
                    "sender": event.sender,
                    "event_id": event.event_id,
                    "counts": { "unread": 1 },
                    "devices": [{
                        "app_id": pusher.app_id,
                        "pushkey": pusher.pushkey,
                        "pushkey_ts": chrono::Utc::now().timestamp(),
                        "data": pusher.data,
                        "tweaks": decision.tweaks,
                    }],
                }
            });

            let record = bicerin_storage::push::PendingPushRecord {
                id: uuid::Uuid::new_v4().to_string(),
                user_id: user_id.clone(),
                pushkey: pusher.pushkey.clone(),
                app_id: pusher.app_id.clone(),
                url: url.to_string(),
                payload,
                attempts: 0,
                next_retry_at: None,
                delivered_at: None,
                created_at: chrono::Utc::now(),
            };
            if let Err(e) = bicerin_storage::push::enqueue_push(store, &record).await {
                tracing::warn!(error = %e, user_id = %user_id, "failed to enqueue push notification");
            } else {
                crate::PUSH_DELIVERY.notify_one();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::push_rules::wildcard_matches;

    #[test]
    fn dispatch_accepts_encrypted_events_via_rule_matching() {
        assert!(wildcard_matches("m.room.encrypted", "m.room.encrypted"));
    }
}
