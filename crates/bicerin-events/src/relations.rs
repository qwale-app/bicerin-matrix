use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::events::{EventRecord, EventRelationRecord};

/// Extracts and validates the `m.relates_to` relation for an event, if present.
pub fn relation_for_event(event: &EventRecord) -> BicerinResult<Option<EventRelationRecord>> {
    let Some(relates_to) = event.content.get("m.relates_to") else {
        return Ok(None);
    };
    let Some(object) = relates_to.as_object() else {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "m.relates_to must be an object".into(),
        });
    };
    let Some(rel_type) = object.get("rel_type").and_then(|value| value.as_str()) else {
        return Ok(None);
    };
    if rel_type.is_empty()
        || rel_type.len() > 255
        || rel_type
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "invalid relation type".into(),
        });
    }
    let Some(parent_event_id) = object.get("event_id").and_then(|value| value.as_str()) else {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "m.relates_to.event_id is required".into(),
        });
    };
    crate::validation::validate_event_id(parent_event_id)?;
    if parent_event_id == event.event_id {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "an event cannot relate to itself".into(),
        });
    }
    Ok(Some(EventRelationRecord {
        room_id: event.room_id.clone(),
        parent_event_id: parent_event_id.to_string(),
        child_event_id: event.event_id.clone(),
        rel_type: rel_type.to_string(),
    }))
}

/// Validates that the relation's parent exists and is in the same room.
pub async fn validate_relation(
    store: &bicerin_storage::Store,
    relation: &EventRelationRecord,
) -> BicerinResult<()> {
    let parent = bicerin_storage::events::get_event(store, &relation.parent_event_id)
        .await
        .map_err(|_| BicerinError::MatrixError {
            errcode: "M_NOT_FOUND".into(),
            error: "related parent event was not found".into(),
        })?;
    if parent.room_id != relation.room_id {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_PARAM".into(),
            error: "related parent event is in a different room".into(),
        });
    }
    Ok(())
}

/// Indexes an event relation after validating its parent event. Returns an
/// error instead of only logging, so callers can reject bad relations.
pub async fn index_relations(
    store: &bicerin_storage::Store,
    event: &EventRecord,
) -> BicerinResult<Option<EventRelationRecord>> {
    let Some(relation) = relation_for_event(event)? else {
        return Ok(None);
    };
    validate_relation(store, &relation).await?;
    bicerin_storage::events::insert_event_relation(store, &relation)
        .await
        .map_err(|error| BicerinError::Internal(error.to_string()))?;
    Ok(Some(relation))
}
