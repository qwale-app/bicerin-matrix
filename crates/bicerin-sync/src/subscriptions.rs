use std::{
    collections::HashMap,
    sync::RwLock,
    time::{Duration, Instant},
};
use tokio::sync::broadcast;

const MAX_TYPING_ROOMS: usize = 10_000;
const MAX_TYPING_USERS_PER_ROOM: usize = 512;

#[derive(Debug, Clone)]
pub struct RoomUpdate {
    pub room_id: String,
    pub stream_id: i64,
    pub user_id: Option<String>,
}

pub struct SyncBus {
    sender: broadcast::Sender<RoomUpdate>,
    typing: RwLock<HashMap<String, TypingRoom>>,
}

#[derive(Default)]
struct TypingRoom {
    version: i64,
    users: HashMap<String, (Instant, i64)>,
}

impl TypingRoom {
    fn prune_expired(&mut self, now: Instant) {
        self.users.retain(|_, (expires, _)| *expires > now);
    }

    fn is_empty(&self) -> bool {
        self.users.is_empty()
    }
}

impl SyncBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self {
            sender,
            typing: RwLock::new(HashMap::new()),
        }
    }

    pub fn notify(&self, room_id: String, stream_id: i64) {
        let _ = self.sender.send(RoomUpdate {
            room_id,
            stream_id,
            user_id: None,
        });
    }

    pub fn notify_user(&self, user_id: String, stream_id: i64) {
        let _ = self.sender.send(RoomUpdate {
            room_id: String::new(),
            stream_id,
            user_id: Some(user_id),
        });
    }

    pub fn notify_all(&self, stream_id: i64) {
        let _ = self.sender.send(RoomUpdate {
            room_id: String::new(),
            stream_id,
            user_id: None,
        });
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RoomUpdate> {
        self.sender.subscribe()
    }

    pub fn set_typing(
        &self,
        room_id: &str,
        user_id: &str,
        stream_id: i64,
        typing: bool,
        timeout: Duration,
    ) {
        let now = Instant::now();
        let mut rooms = self.typing.write().expect("typing state lock poisoned");
        if typing && !rooms.contains_key(room_id) && rooms.len() >= MAX_TYPING_ROOMS {
            rooms.retain(|_, room| {
                room.prune_expired(now);
                !room.is_empty()
            });
            if rooms.len() >= MAX_TYPING_ROOMS {
                return;
            }
        }
        let room = rooms.entry(room_id.to_string()).or_default();
        room.version = stream_id;
        if typing {
            room.prune_expired(now);
            if !room.users.contains_key(user_id) && room.users.len() >= MAX_TYPING_USERS_PER_ROOM {
                return;
            }
            room.users
                .insert(user_id.to_string(), (now + timeout, stream_id));
        } else {
            room.users.remove(user_id);
        }
    }

    pub fn stop_typing_if_version(
        &self,
        room_id: &str,
        user_id: &str,
        expected_version: i64,
        stream_id: i64,
    ) -> bool {
        let mut rooms = self.typing.write().expect("typing state lock poisoned");
        let now = Instant::now();
        let Some(room) = rooms.get_mut(room_id) else {
            return false;
        };
        // Check the version before pruning: the expiry task fires at the same
        // instant the entry expires, and must still publish the stop update.
        if !room
            .users
            .get(user_id)
            .is_some_and(|(_, version)| *version == expected_version)
        {
            return false;
        }
        room.users.remove(user_id);
        room.prune_expired(now);
        room.version = stream_id;
        true
    }

    pub fn typing_snapshot(
        &self,
        room_id: &str,
        since_stream_id: i64,
        initial_sync: bool,
    ) -> Option<Vec<String>> {
        let now = Instant::now();
        let mut rooms = self.typing.write().expect("typing state lock poisoned");
        let result = {
            let room = rooms.get_mut(room_id)?;
            room.prune_expired(now);
            let mut active = room.users.keys().cloned().collect::<Vec<_>>();
            active.sort();
            if room.version > since_stream_id || (initial_sync && !active.is_empty()) {
                Some(active)
            } else {
                None
            }
        };
        if result.is_none() {
            if let Some(room) = rooms.get(room_id) {
                if room.is_empty() && room.version <= since_stream_id {
                    rooms.remove(room_id);
                }
            }
        }
        result
    }

    pub fn has_typing_updates(&self, room_ids: &[String], since_stream_id: i64) -> bool {
        let mut rooms = self.typing.write().expect("typing state lock poisoned");
        let found = room_ids.iter().any(|room_id| {
            rooms
                .get(room_id)
                .is_some_and(|room| room.version > since_stream_id)
        });
        if !found {
            rooms.retain(|_, room| !(room.is_empty() && room.version <= since_stream_id));
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::SyncBus;
    use std::time::Duration;

    #[test]
    fn typing_entries_expire_and_versions_still_notify() {
        let bus = SyncBus::new(16);
        bus.set_typing(
            "!room:example.org",
            "@alice:example.org",
            5,
            true,
            Duration::from_millis(1),
        );
        std::thread::sleep(Duration::from_millis(5));
        assert!(bus.has_typing_updates(&["!room:example.org".to_string()], 4));
        assert_eq!(
            bus.typing_snapshot("!room:example.org", 4, false),
            Some(Vec::new())
        );
        assert_eq!(bus.typing_snapshot("!room:example.org", 5, true), None);
    }

    #[test]
    fn stop_typing_requires_matching_version() {
        let bus = SyncBus::new(16);
        bus.set_typing(
            "!room:example.org",
            "@alice:example.org",
            5,
            true,
            Duration::from_secs(30),
        );
        assert!(!bus.stop_typing_if_version("!room:example.org", "@alice:example.org", 4, 6));
        assert!(bus.stop_typing_if_version("!room:example.org", "@alice:example.org", 5, 6));
        assert!(bus.has_typing_updates(&["!room:example.org".to_string()], 5));
    }
}
