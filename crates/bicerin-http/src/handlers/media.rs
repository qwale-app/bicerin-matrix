use crate::{extract::AuthUser, state::AppState};
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use bicerin_error::{BicerinError, BicerinResult};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio_util::io::ReaderStream;

#[derive(Debug, Deserialize, Default)]
pub struct UploadQuery {
    pub filename: Option<String>,
}

pub async fn upload_media(
    user: AuthUser,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<UploadQuery>,
    body: Body,
) -> BicerinResult<Json<Value>> {
    let max_upload_size = state.max_upload_size.min(state.media.max_upload_size());
    if let Some(content_length) = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
    {
        if content_length > max_upload_size {
            return Err(too_large());
        }
    }

    let mime_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    let (temp_path, mut file) = state.media.create_temp_upload().await?;
    let mut stream = body.into_data_stream();
    let mut hasher = Sha256::new();
    let mut total: u64 = 0;

    loop {
        let chunk = match stream.next().await {
            Some(Ok(chunk)) => chunk,
            Some(Err(error)) => {
                drop(file);
                let _ = tokio::fs::remove_file(&temp_path).await;
                return Err(BicerinError::BadRequest(format!(
                    "failed to read upload body: {error}"
                )));
            }
            None => break,
        };
        total = total.saturating_add(chunk.len() as u64);
        if total > max_upload_size {
            drop(file);
            let _ = tokio::fs::remove_file(&temp_path).await;
            return Err(too_large());
        }
        hasher.update(&chunk);
        if let Err(error) = file.write_all(&chunk).await {
            drop(file);
            let _ = tokio::fs::remove_file(&temp_path).await;
            return Err(BicerinError::Internal(format!(
                "failed to write upload temp file: {error}"
            )));
        }
    }
    if let Err(error) = file.flush().await {
        drop(file);
        let _ = tokio::fs::remove_file(&temp_path).await;
        return Err(BicerinError::Internal(format!(
            "failed to flush upload temp file: {error}"
        )));
    }
    drop(file);

    let sha256 = hex::encode(hasher.finalize());
    let media_id = state
        .media
        .commit_temp_upload(
            &user.user_id,
            &mime_type,
            query.filename,
            &temp_path,
            total,
            sha256,
        )
        .await?;

    Ok(Json(
        json!({ "content_uri": format!("mxc://{}/{}", state.server_name, media_id) }),
    ))
}

fn too_large() -> BicerinError {
    BicerinError::MatrixError {
        errcode: "M_TOO_LARGE".to_string(),
        error: "Upload exceeds maximum allowed size".to_string(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedRange {
    Full,
    Partial { start: u64, end: u64 },
    Unsatisfiable,
}

fn parse_range(header_value: Option<&str>, len: u64) -> ParsedRange {
    let Some(raw) = header_value else {
        return ParsedRange::Full;
    };
    let raw = raw.trim();
    let Some(spec) = raw.strip_prefix("bytes=") else {
        return ParsedRange::Full;
    };
    if spec.contains(',') {
        // Only single byte ranges are supported; multi-range requests get the
        // complete representation, which RFC 9110 permits servers to do.
        return ParsedRange::Full;
    }
    let spec = spec.trim();
    if spec.is_empty() {
        return ParsedRange::Unsatisfiable;
    }
    if len == 0 {
        return ParsedRange::Unsatisfiable;
    }
    let Some((start_raw, end_raw)) = spec.split_once('-') else {
        return ParsedRange::Unsatisfiable;
    };
    let (start, end) = if start_raw.is_empty() {
        // Suffix range: bytes=-N (last N bytes).
        let Ok(suffix) = end_raw.trim().parse::<u64>() else {
            return ParsedRange::Unsatisfiable;
        };
        if suffix == 0 {
            return ParsedRange::Unsatisfiable;
        }
        let start = len.saturating_sub(suffix);
        (start, len - 1)
    } else {
        let Ok(start) = start_raw.trim().parse::<u64>() else {
            return ParsedRange::Unsatisfiable;
        };
        if start >= len {
            return ParsedRange::Unsatisfiable;
        }
        let end = if end_raw.trim().is_empty() {
            len - 1
        } else {
            match end_raw.trim().parse::<u64>() {
                Ok(end) if end >= start => end.min(len - 1),
                _ => return ParsedRange::Unsatisfiable,
            }
        };
        (start, end)
    };
    ParsedRange::Partial { start, end }
}

async fn serve_media(
    state: &AppState,
    server_name: &str,
    media_id: &str,
    headers: &HeaderMap,
    method: &Method,
    force_not_found_or_method: bool,
) -> BicerinResult<Response> {
    if force_not_found_or_method {
        return Err(BicerinError::MatrixError {
            errcode: "M_UNRECOGNIZED".to_string(),
            error: "Thumbnails are not supported".to_string(),
        });
    }
    if method != Method::GET && method != Method::HEAD {
        return Err(BicerinError::NotFound);
    }
    let (record, mut file) = state.media.open(server_name, media_id).await?;
    let len = file
        .metadata()
        .await
        .map_err(|_| BicerinError::NotFound)?
        .len();
    let range_header = headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok());
    let range = parse_range(range_header, len);

    if range == ParsedRange::Unsatisfiable {
        let mut response = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
        if let Ok(value) = HeaderValue::from_str(&format!("bytes */{len}")) {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
        return Ok(response);
    }

    let (status, start, content_len) = match range {
        ParsedRange::Full => (StatusCode::OK, 0, len),
        ParsedRange::Partial { start, end } => {
            (StatusCode::PARTIAL_CONTENT, start, end - start + 1)
        }
        ParsedRange::Unsatisfiable => unreachable!("handled above"),
    };

    let mut response = if method == Method::HEAD {
        let mut response = status.into_response();
        *response.body_mut() = Body::empty();
        response
    } else {
        if start > 0 {
            file.seek(std::io::SeekFrom::Start(start))
                .await
                .map_err(|_| BicerinError::Internal("failed to seek media file".into()))?;
        }
        let reader = file.take(content_len);
        Body::from_stream(ReaderStream::new(reader)).into_response()
    };
    *response.status_mut() = status;
    let response_headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&record.mime_type) {
        response_headers.insert(header::CONTENT_TYPE, value);
    } else {
        response_headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
    }
    // Uploads are untrusted: stop browsers from sniffing or running active content.
    response_headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response_headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("sandbox; default-src 'none'; script-src 'none'"),
    );
    response_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Ok(value) = HeaderValue::from_str(&content_len.to_string()) {
        response_headers.insert(header::CONTENT_LENGTH, value);
    }
    if let ParsedRange::Partial { start, end } = range {
        if let Ok(value) = HeaderValue::from_str(&format!("bytes {start}-{end}/{len}")) {
            response_headers.insert(header::CONTENT_RANGE, value);
        }
    }
    if let Some(name) = &record.upload_name {
        let sanitized = name.replace(['"', '\r', '\n'], "");
        if let Ok(value) = HeaderValue::from_str(&format!("attachment; filename=\"{sanitized}\"")) {
            response_headers.insert(header::CONTENT_DISPOSITION, value);
        }
    }
    Ok(response)
}

/// Legacy `/_matrix/media/v3/download` route. It now requires authentication
/// like the current `/_matrix/client/v1/media/download` route.
pub async fn download_media(
    user: AuthUser,
    State(state): State<AppState>,
    Path((server_name, media_id)): Path<(String, String)>,
    headers: HeaderMap,
    method: Method,
) -> BicerinResult<Response> {
    let _ = user;
    serve_media(&state, &server_name, &media_id, &headers, &method, false).await
}

/// Authenticated media download (`/_matrix/client/v1/media/download`), which current bridges and clients use.
pub async fn download_media_authenticated(
    _user: AuthUser,
    state: State<AppState>,
    Path((server_name, media_id)): Path<(String, String)>,
    headers: HeaderMap,
    method: Method,
) -> BicerinResult<Response> {
    serve_media(&state, &server_name, &media_id, &headers, &method, false).await
}

pub async fn download_media_authenticated_named(
    _user: AuthUser,
    state: State<AppState>,
    Path((server_name, media_id, _file_name)): Path<(String, String, String)>,
    headers: HeaderMap,
    method: Method,
) -> BicerinResult<Response> {
    serve_media(&state, &server_name, &media_id, &headers, &method, false).await
}

/// Thumbnails are not generated. Return an explicit Matrix error instead of
/// silently serving the full-size original as if it were a thumbnail.
pub async fn thumbnail_media_authenticated(
    _user: AuthUser,
    _state: State<AppState>,
    Path((server_name, media_id)): Path<(String, String)>,
) -> BicerinResult<Response> {
    let _ = (server_name, media_id);
    Err(BicerinError::MatrixError {
        errcode: "M_UNRECOGNIZED".to_string(),
        error: "Thumbnails are not supported".to_string(),
    })
}

pub async fn media_config(_user: AuthUser, State(state): State<AppState>) -> Json<Value> {
    Json(json!({ "m.upload.size": state.max_upload_size }))
}

/// `/_matrix/client/v1/media/config`: the authenticated-media location of the same limit.
pub async fn media_config_authenticated(
    _user: AuthUser,
    State(state): State<AppState>,
) -> Json<Value> {
    Json(json!({ "m.upload.size": state.max_upload_size }))
}

#[cfg(test)]
mod tests {
    use super::{parse_range, ParsedRange};

    #[test]
    fn range_parser_handles_full_partial_and_suffix_ranges() {
        assert_eq!(parse_range(None, 10), ParsedRange::Full);
        assert_eq!(
            parse_range(Some("bytes=2-5"), 10),
            ParsedRange::Partial { start: 2, end: 5 }
        );
        assert_eq!(
            parse_range(Some("bytes=7-"), 10),
            ParsedRange::Partial { start: 7, end: 9 }
        );
        assert_eq!(
            parse_range(Some("bytes=-3"), 10),
            ParsedRange::Partial { start: 7, end: 9 }
        );
        assert_eq!(
            parse_range(Some("bytes=50-60"), 10),
            ParsedRange::Unsatisfiable
        );
        assert_eq!(parse_range(Some("bytes=0-1,3-4"), 10), ParsedRange::Full);
    }
}
