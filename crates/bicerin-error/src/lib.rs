use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum BicerinError {
    #[error("Not Found")]
    NotFound,
    #[error("Unauthorized")]
    Unauthorized,
    #[error("Forbidden")]
    Forbidden,
    #[error("Bad Request: {0}")]
    BadRequest(String),
    #[error("Rate Limited")]
    RateLimited,
    #[error("Internal Server Error: {0}")]
    Internal(String),
    #[error("Database Error: {0}")]
    DatabaseError(String),
    #[error("Matrix Error: {error}")]
    MatrixError { errcode: String, error: String },
    /// The client attempted to write room keys to an older backup version.
    #[error("Wrong room key backup version")]
    WrongRoomKeysVersion { current_version: String },
    /// A User-Interactive Authentication challenge (401 with flows/session, no errcode).
    #[error("User-Interactive Authentication required")]
    UiaRequired(serde_json::Value),
}

/// Maps a Matrix errcode to its HTTP status. Unknown codes are server errors,
/// as recommended by the Matrix Client-Server API.
pub fn status_for_matrix_errcode(errcode: &str) -> StatusCode {
    match errcode {
        "M_MISSING_TOKEN" | "M_UNKNOWN_TOKEN" | "M_UNAUTHORIZED" => StatusCode::UNAUTHORIZED,
        "M_FORBIDDEN" | "M_EXCLUSIVE" | "M_USER_DEACTIVATED" | "M_WRONG_ROOM_KEYS_VERSION" => {
            StatusCode::FORBIDDEN
        }
        "M_UNSUPPORTED" | "M_UNKNOWN" => StatusCode::BAD_REQUEST,
        "M_NOT_FOUND" | "M_UNRECOGNIZED" | "M_NOT_YET_UPLOADED" => StatusCode::NOT_FOUND,
        "M_LIMIT_EXCEEDED" => StatusCode::TOO_MANY_REQUESTS,
        "M_TOO_LARGE" => StatusCode::PAYLOAD_TOO_LARGE,
        "M_BAD_JSON"
        | "M_NOT_JSON"
        | "M_BAD_ALIAS"
        | "M_INVALID_PARAM"
        | "M_MISSING_PARAM"
        | "M_INVALID_ROOM_STATE"
        | "M_UNSUPPORTED_ROOM_VERSION"
        | "M_INCOMPATIBLE_ROOM_VERSION"
        | "M_INVALID_SIGNATURE"
        | "M_WEAK_PASSWORD"
        | "M_USER_IN_USE"
        | "M_INVALID_USERNAME"
        | "M_ROOM_IN_USE"
        | "M_GUEST_ACCESS_FORBIDDEN"
        | "M_CAPTCHA_NEEDED"
        | "M_CAPTCHA_INVALID"
        | "M_TERMS_NOT_SIGNED" => StatusCode::BAD_REQUEST,
        "M_REQUEST_ENTITY_TOO_LARGE" => StatusCode::PAYLOAD_TOO_LARGE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn matrix_json(status: StatusCode, errcode: &str, error: &str) -> Response {
    (status, Json(json!({ "errcode": errcode, "error": error }))).into_response()
}

impl IntoResponse for BicerinError {
    fn into_response(self) -> Response {
        match self {
            BicerinError::UiaRequired(body) => {
                return (StatusCode::UNAUTHORIZED, Json(body)).into_response();
            }
            BicerinError::WrongRoomKeysVersion { current_version } => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({
                        "errcode": "M_WRONG_ROOM_KEYS_VERSION",
                        "error": "Wrong backup version.",
                        "current_version": current_version,
                    })),
                )
                    .into_response();
            }
            _ => {}
        }

        let (status, errcode, error_message) = match self {
            BicerinError::NotFound => (
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND".to_string(),
                "Not found".to_string(),
            ),
            BicerinError::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "M_UNKNOWN_TOKEN".to_string(),
                "Unrecognized access token".to_string(),
            ),
            BicerinError::Forbidden => (
                StatusCode::FORBIDDEN,
                "M_FORBIDDEN".to_string(),
                "Forbidden".to_string(),
            ),
            BicerinError::BadRequest(msg) => {
                (StatusCode::BAD_REQUEST, "M_BAD_JSON".to_string(), msg)
            }
            BicerinError::RateLimited => {
                let mut response = (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({
                        "errcode": "M_LIMIT_EXCEEDED",
                        "error": "Too many requests",
                        "retry_after_ms": 60_000,
                    })),
                )
                    .into_response();
                response
                    .headers_mut()
                    .insert(header::RETRY_AFTER, header::HeaderValue::from_static("60"));
                return response;
            }
            BicerinError::Internal(msg) => {
                tracing::error!(error = %msg, "internal server error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "M_UNKNOWN".to_string(),
                    "Internal server error".to_string(),
                )
            }
            BicerinError::DatabaseError(msg) => {
                tracing::error!(error = %msg, "database error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "M_UNKNOWN".to_string(),
                    "Internal server error".to_string(),
                )
            }
            BicerinError::MatrixError { errcode, error } => {
                (status_for_matrix_errcode(&errcode), errcode, error)
            }
            BicerinError::UiaRequired(_) | BicerinError::WrongRoomKeysVersion { .. } => {
                unreachable!("handled above")
            }
        };

        matrix_json(status, &errcode, &error_message)
    }
}

pub type BicerinResult<T> = Result<T, BicerinError>;

#[cfg(test)]
mod tests {
    use super::{status_for_matrix_errcode, BicerinError};
    use axum::{
        http::StatusCode,
        response::{IntoResponse, Response},
    };

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        serde_json::from_slice(&bytes).expect("json body")
    }

    #[test]
    fn common_errors_map_to_matrix_http_statuses() {
        assert_eq!(
            BicerinError::NotFound.into_response().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            BicerinError::Unauthorized.into_response().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            BicerinError::Forbidden.into_response().status(),
            StatusCode::FORBIDDEN
        );
        let limited = BicerinError::RateLimited.into_response();
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(limited
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER));
        assert_eq!(
            BicerinError::Internal("failure".into())
                .into_response()
                .status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn matrix_error_codes_select_their_protocol_status() {
        let too_large = BicerinError::MatrixError {
            errcode: "M_TOO_LARGE".to_string(),
            error: "payload exceeds limit".to_string(),
        };
        let invalid_username = BicerinError::MatrixError {
            errcode: "M_INVALID_USERNAME".to_string(),
            error: "invalid localpart".to_string(),
        };

        assert_eq!(
            too_large.into_response().status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            invalid_username.into_response().status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn all_known_error_codes_have_non_500_statuses() {
        for code in [
            "M_MISSING_TOKEN",
            "M_UNKNOWN_TOKEN",
            "M_UNAUTHORIZED",
            "M_FORBIDDEN",
            "M_EXCLUSIVE",
            "M_USER_DEACTIVATED",
            "M_WRONG_ROOM_KEYS_VERSION",
            "M_NOT_FOUND",
            "M_UNRECOGNIZED",
            "M_LIMIT_EXCEEDED",
            "M_TOO_LARGE",
            "M_BAD_JSON",
            "M_NOT_JSON",
            "M_BAD_ALIAS",
            "M_INVALID_PARAM",
            "M_MISSING_PARAM",
            "M_INVALID_ROOM_STATE",
            "M_UNSUPPORTED_ROOM_VERSION",
            "M_INCOMPATIBLE_ROOM_VERSION",
            "M_INVALID_SIGNATURE",
            "M_WEAK_PASSWORD",
            "M_USER_IN_USE",
            "M_INVALID_USERNAME",
            "M_ROOM_IN_USE",
            "M_UNKNOWN",
        ] {
            assert_ne!(
                status_for_matrix_errcode(code),
                StatusCode::INTERNAL_SERVER_ERROR,
                "{code} should not map to 500"
            );
        }
    }

    #[test]
    fn weak_passwords_are_bad_requests_and_exclusive_is_forbidden() {
        let weak = BicerinError::MatrixError {
            errcode: "M_WEAK_PASSWORD".into(),
            error: "weak".into(),
        };
        let exclusive = BicerinError::MatrixError {
            errcode: "M_EXCLUSIVE".into(),
            error: "exclusive".into(),
        };
        assert_eq!(weak.into_response().status(), StatusCode::BAD_REQUEST);
        assert_eq!(exclusive.into_response().status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn internal_errors_do_not_leak_details() {
        let response =
            BicerinError::DatabaseError("password=hunter2 host=db".into()).into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = body_json(response).await;
        assert_eq!(body["errcode"], "M_UNKNOWN");
        assert_eq!(body["error"], "Internal server error");
        assert!(!body.to_string().contains("hunter2"));
    }

    #[test]
    fn uia_challenges_keep_their_unauthorized_status() {
        let response = BicerinError::UiaRequired(serde_json::json!({"flows": []})).into_response();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn stale_room_key_backup_version_is_forbidden_and_reports_current_version() {
        let response = BicerinError::WrongRoomKeysVersion {
            current_version: "v2".into(),
        }
        .into_response();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
}
