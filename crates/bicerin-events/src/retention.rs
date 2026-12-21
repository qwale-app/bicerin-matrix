//! Optional retention (`[retention]` in the server config), all off unless configured:
//!  * `max_event_age_days`: drop non-state events (messages, reactions, ...) older than this.
//!  * `prune_empty_rooms`: delete rooms nobody is in, and rooms with no messages and no regular user.
//!  * `prune_inactive_rooms_days`: delete rooms with no activity for this long.
//!
//! Pruned rooms are removed completely (state, members, events). Bridges that still reference a pruned room need
//! to recreate it.

use bicerin_config::RetentionConfig;
use bicerin_storage::prune::RoomActivity;
use std::time::Duration;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// Deletes every non-state event older than `max_age_ms`. Returns how many were removed.
pub async fn purge_expired(
    store: &bicerin_storage::Store,
    max_age_ms: i64,
) -> Result<u64, bicerin_storage::db::StorageError> {
    let cutoff = chrono::Utc::now().timestamp_millis() - max_age_ms;
    bicerin_storage::events::delete_non_state_events_older_than(store, cutoff).await
}

/// Which rooms the policy removes. `is_regular_user` says whether a member is a normal account (not a bridge
/// ghost or bot).
pub fn rooms_to_prune(
    rooms: &[RoomActivity],
    is_regular_user: impl Fn(&str) -> bool,
    now_ms: i64,
    config: &RetentionConfig,
) -> Vec<String> {
    let grace_ms = i64::try_from(config.empty_room_grace_hours)
        .unwrap_or(i64::MAX / 3_600_000)
        .saturating_mul(3_600_000);
    let inactive_before = config
        .prune_inactive_rooms_days
        .filter(|days| *days > 0)
        .map(|days| now_ms - i64::from(days) * DAY_MS);
    rooms
        .iter()
        .filter(|room| {
            let past_grace = room.created_ts < now_ms.saturating_sub(grace_ms);
            let nobody_inside = room.members.is_empty();
            let no_regular_user = !room.members.iter().any(|member| is_regular_user(member));
            let empty = config.prune_empty_rooms
                && past_grace
                && (nobody_inside || (no_regular_user && room.last_message_ts.is_none()));
            let inactive = inactive_before
                .is_some_and(|before| room.last_message_ts.unwrap_or(room.created_ts) < before);
            empty || inactive
        })
        .map(|room| room.room_id.clone())
        .collect()
}

/// One retention pass; returns (events purged, rooms pruned).
pub async fn run_once(
    store: &bicerin_storage::Store,
    server_name: &str,
    config: &RetentionConfig,
) -> Result<(u64, u64), bicerin_storage::db::StorageError> {
    let events = match config.max_event_age_ms() {
        Some(max_age) => purge_expired(store, max_age).await?,
        None => 0,
    };
    let mut rooms_removed = 0;
    if config.prune_empty_rooms
        || config
            .prune_inactive_rooms_days
            .is_some_and(|days| days > 0)
    {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let appservices = bicerin_storage::appservice::list_appservices(store).await?;
        let is_regular = |user: &str| {
            !appservices
                .iter()
                .any(|a| bicerin_storage::appservice::owns_user(a, server_name, user))
        };
        let activity = bicerin_storage::prune::room_activity(store, now_ms).await?;
        let doomed = rooms_to_prune(&activity, is_regular, now_ms, config);
        rooms_removed = bicerin_storage::prune::delete_rooms(store, &doomed).await?;
        bicerin_storage::prune::delete_orphaned_room_records(store).await?;
    }
    Ok((events, rooms_removed))
}

/// Runs [`run_once`] now and then every `purge_interval_minutes`, logging what it removed. Never returns.
pub async fn run_loop(store: bicerin_storage::Store, server_name: String, config: RetentionConfig) {
    let interval = Duration::from_secs(config.purge_interval_minutes.max(1) * 60);
    loop {
        match run_once(&store, &server_name, &config).await {
            Ok((0, 0)) => tracing::debug!("retention: nothing to remove"),
            Ok((events, rooms)) => tracing::info!(events, rooms, "retention removed old data"),
            Err(error) => tracing::warn!(error = %error, "retention pass failed"),
        }
        tokio::time::sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000_000;
    const HOUR: i64 = 3_600_000;

    fn room(
        id: &str,
        age_ms: i64,
        members: &[&str],
        last_message_age_ms: Option<i64>,
    ) -> RoomActivity {
        RoomActivity {
            room_id: id.to_string(),
            created_ts: NOW - age_ms,
            members: members.iter().map(|m| m.to_string()).collect(),
            last_message_ts: last_message_age_ms.map(|age| NOW - age),
        }
    }

    fn regular(user: &str) -> bool {
        !user.starts_with("@ghost_")
    }

    fn config() -> RetentionConfig {
        RetentionConfig {
            prune_empty_rooms: true,
            empty_room_grace_hours: 24,
            prune_inactive_rooms_days: Some(365),
            ..RetentionConfig::default()
        }
    }

    #[test]
    fn prunes_rooms_nobody_is_in_but_not_brand_new_ones() {
        let rooms = [
            room("!old", 48 * HOUR, &[], None),
            room("!new", HOUR, &[], None),
        ];
        assert_eq!(
            rooms_to_prune(&rooms, regular, NOW, &config()),
            vec!["!old"]
        );
    }

    #[test]
    fn prunes_message_less_rooms_with_only_ghosts_but_keeps_ones_with_a_real_user_or_messages() {
        let rooms = [
            room("!ghosts", 48 * HOUR, &["@ghost_a:x"], None),
            room("!human", 48 * HOUR, &["@alice:x", "@ghost_a:x"], None),
            room("!talked", 48 * HOUR, &["@ghost_a:x"], Some(HOUR)),
        ];
        assert_eq!(
            rooms_to_prune(&rooms, regular, NOW, &config()),
            vec!["!ghosts"]
        );
    }

    #[test]
    fn prunes_rooms_inactive_for_more_than_the_configured_days() {
        let rooms = [
            room(
                "!stale",
                800 * 24 * HOUR,
                &["@alice:x"],
                Some(400 * 24 * HOUR),
            ),
            room(
                "!fresh",
                800 * 24 * HOUR,
                &["@alice:x"],
                Some(10 * 24 * HOUR),
            ),
        ];
        assert_eq!(
            rooms_to_prune(&rooms, regular, NOW, &config()),
            vec!["!stale"]
        );
    }

    #[test]
    fn nothing_is_pruned_with_the_default_config() {
        let rooms = [room("!old", 900 * 24 * HOUR, &[], None)];
        assert!(rooms_to_prune(&rooms, regular, NOW, &RetentionConfig::default()).is_empty());
    }
}
