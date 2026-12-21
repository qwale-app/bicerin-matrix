-- Indexes for retention, pruning, public directory ordering, and lookup paths.

CREATE INDEX IF NOT EXISTS idx_events_state_ts
    ON events (state_key, origin_server_ts);
CREATE INDEX IF NOT EXISTS idx_events_nonstate_origin_ts
    ON events (origin_server_ts) WHERE state_key IS NULL;
CREATE INDEX IF NOT EXISTS idx_event_relations_child
    ON event_relations (child_event_id);
CREATE INDEX IF NOT EXISTS idx_rooms_visibility_creation
    ON rooms (visibility, creation_ts DESC);
CREATE INDEX IF NOT EXISTS idx_account_data_room
    ON account_data (room_id) WHERE room_id <> '';
CREATE INDEX IF NOT EXISTS idx_room_key_backup_sessions_room
    ON room_key_backup_sessions (room_id);
CREATE INDEX IF NOT EXISTS idx_room_members_updated
    ON room_members (updated_at);
