use crate::{extract::AuthUser, state::AppState};
use axum::{
    extract::{Query, State},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use serde::Deserialize;
use serde_json::Value;

const MAX_INLINE_FILTER_LEN: usize = 64 * 1024;
const MAX_FILTER_ID_LEN: usize = 255;

#[derive(Debug, Deserialize, Default)]
pub struct SyncQuery {
    pub since: Option<String>,
    pub timeout: Option<u64>,
    pub filter: Option<String>,
    #[serde(default)]
    pub full_state: bool,
}

pub async fn sync(
    user: AuthUser,
    State(state): State<AppState>,
    Query(query): Query<SyncQuery>,
) -> BicerinResult<Json<Value>> {
    let timeout_ms = query.timeout.unwrap_or(0).min(30_000);
    let filter = if let Some(filter) = query.filter {
        if filter.len() > MAX_INLINE_FILTER_LEN && filter.trim_start().starts_with('{') {
            return Err(BicerinError::BadRequest("sync filter is too large".into()));
        }
        let parsed = if filter.trim_start().starts_with('{') {
            let value: Value = serde_json::from_str(&filter).map_err(|error| {
                BicerinError::BadRequest(format!("invalid filter JSON: {error}"))
            })?;
            serde_json::from_value(value).map_err(|error| {
                BicerinError::BadRequest(format!("invalid sync filter: {error}"))
            })?
        } else {
            if filter.is_empty()
                || filter.len() > MAX_FILTER_ID_LEN
                || filter.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(BicerinError::BadRequest("invalid filter ID".into()));
            }
            let record = bicerin_storage::filters::get_filter(&state.pool, &user.user_id, &filter)
                .await
                .map_err(|error| match error {
                    bicerin_storage::db::StorageError::NotFound => BicerinError::NotFound,
                    other => BicerinError::Internal(other.to_string()),
                })?
                .ok_or(BicerinError::NotFound)?;
            serde_json::from_value(record.filter_json).map_err(|error| {
                BicerinError::Internal(format!("stored sync filter is invalid: {error}"))
            })?
        };
        let parsed: bicerin_sync::filter::SyncFilter = parsed;
        parsed.validate().map_err(BicerinError::BadRequest)?;
        Some(parsed)
    } else {
        None
    };

    let response = state
        .sync
        .sync_with_options(
            &user.user_id,
            &user.device_id,
            query.since,
            timeout_ms,
            filter,
            query.full_state,
        )
        .await?;

    serde_json::to_value(response)
        .map(Json)
        .map_err(|e| BicerinError::Internal(e.to_string()))
}
