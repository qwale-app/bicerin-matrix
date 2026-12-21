#[derive(Debug, Clone, serde::Deserialize, Default)]
pub struct SyncFilter {
    pub room: Option<RoomFilter>,
    pub account_data: Option<EventFilter>,
    pub presence: Option<EventFilter>,
    pub to_device: Option<EventFilter>,
    pub event_fields: Option<Vec<String>>,
    pub event_format: Option<String>,
}

#[derive(Debug, Clone, serde::Deserialize, Default)]
pub struct RoomFilter {
    pub timeline: Option<EventFilter>,
    pub state: Option<StateFilter>,
    pub ephemeral: Option<EventFilter>,
    pub account_data: Option<EventFilter>,
    pub not_rooms: Option<Vec<String>>,
    pub rooms: Option<Vec<String>>,
    pub include_leave: Option<bool>,
}

#[derive(Debug, Clone, serde::Deserialize, Default)]
pub struct EventFilter {
    pub limit: Option<i64>,
    pub not_types: Option<Vec<String>>,
    pub types: Option<Vec<String>>,
    pub not_senders: Option<Vec<String>>,
    pub senders: Option<Vec<String>>,
    pub contains_url: Option<bool>,
}

#[derive(Debug, Clone, serde::Deserialize, Default)]
pub struct StateFilter {
    pub limit: Option<i64>,
    pub not_types: Option<Vec<String>>,
    pub types: Option<Vec<String>>,
    pub not_senders: Option<Vec<String>>,
    pub senders: Option<Vec<String>>,
    pub lazy_load_members: Option<bool>,
}

impl SyncFilter {
    /// Validates parts of a sync filter that the server cannot silently
    /// ignore, such as unsupported event formats or negative limits.
    pub fn validate(&self) -> Result<(), String> {
        match self.event_format.as_deref() {
            None | Some("client") => {}
            Some(other) => {
                return Err(format!(
                    "unsupported event_format {other:?}; only \"client\" is supported"
                ));
            }
        }
        if let Some(fields) = &self.event_fields {
            if fields.is_empty() {
                return Err("event_fields must not be empty".to_string());
            }
            if fields.len() > 100 {
                return Err("event_fields has too many entries".to_string());
            }
            for field in fields {
                if field.is_empty() || field.len() > 64 || field.chars().any(char::is_control) {
                    return Err("event_fields contains an invalid field name".to_string());
                }
            }
        }
        if let Some(room) = &self.room {
            if let Some(filter) = &room.timeline {
                filter.validate("room.timeline")?;
            }
            if let Some(filter) = &room.ephemeral {
                filter.validate("room.ephemeral")?;
            }
            if let Some(filter) = &room.account_data {
                filter.validate("room.account_data")?;
            }
            if let Some(filter) = &room.state {
                filter.validate("room.state")?;
            }
        }
        if let Some(filter) = &self.account_data {
            filter.validate("account_data")?;
        }
        if let Some(filter) = &self.presence {
            filter.validate("presence")?;
        }
        if let Some(filter) = &self.to_device {
            filter.validate("to_device")?;
        }
        Ok(())
    }
}

impl EventFilter {
    fn validate(&self, name: &str) -> Result<(), String> {
        validate_limit(self.limit, name)?;
        validate_patterns(self.types.as_deref(), name, "types")?;
        validate_patterns(self.not_types.as_deref(), name, "not_types")?;
        validate_patterns(self.senders.as_deref(), name, "senders")?;
        validate_patterns(self.not_senders.as_deref(), name, "not_senders")?;
        Ok(())
    }
}

impl StateFilter {
    fn validate(&self, name: &str) -> Result<(), String> {
        validate_limit(self.limit, name)?;
        validate_patterns(self.types.as_deref(), name, "types")?;
        validate_patterns(self.not_types.as_deref(), name, "not_types")?;
        validate_patterns(self.senders.as_deref(), name, "senders")?;
        validate_patterns(self.not_senders.as_deref(), name, "not_senders")?;
        Ok(())
    }
}

fn validate_limit(limit: Option<i64>, name: &str) -> Result<(), String> {
    if limit.is_some_and(|limit| limit < 0) {
        return Err(format!("{name}.limit must not be negative"));
    }
    Ok(())
}

fn validate_patterns(patterns: Option<&[String]>, name: &str, field: &str) -> Result<(), String> {
    let Some(patterns) = patterns else {
        return Ok(());
    };
    if patterns.len() > 100 {
        return Err(format!("{name}.{field} has too many entries"));
    }
    for pattern in patterns {
        if pattern.is_empty() || pattern.len() > 255 || pattern.chars().any(char::is_control) {
            return Err(format!("{name}.{field} contains an invalid pattern"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::SyncFilter;

    #[test]
    fn filter_validation_rejects_bad_values() {
        let mut filter = SyncFilter {
            event_format: Some("federation".into()),
            ..Default::default()
        };
        assert!(filter.validate().is_err());
        filter.event_format = Some("client".into());
        assert!(filter.validate().is_ok());
        filter.event_format = None;
        filter.event_fields = Some(vec![String::new()]);
        assert!(filter.validate().is_err());
        filter.event_fields = None;
        filter.room = Some(super::RoomFilter {
            timeline: Some(super::EventFilter {
                limit: Some(-1),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(filter.validate().is_err());
    }
}
