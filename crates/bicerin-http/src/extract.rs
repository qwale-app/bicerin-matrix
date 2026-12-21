use crate::state::AppState;
use axum::{extract::FromRequestParts, http::request::Parts};
use bicerin_error::BicerinError;

/// Extractor that authenticates a request via `Authorization: Bearer <token>`
/// or the deprecated `?access_token=` query parameter.
pub struct AuthUser {
    pub user_id: String,
    pub device_id: String,
    pub access_token: String,
    /// True only when the request authenticated with an appservice `as_token`
    /// (or the appservice is acting through identity assertion).
    pub is_appservice: bool,
}

#[axum::async_trait]
impl FromRequestParts<AppState> for AuthUser {
    type Rejection = BicerinError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let token = extract_token(parts).ok_or_else(|| BicerinError::MatrixError {
            errcode: "M_MISSING_TOKEN".to_string(),
            error: "Missing access token".to_string(),
        })?;

        // Application services impersonate a user via `?user_id=`; see
        // AuthService::authenticate for identity assertion.
        let requested_user_id = extract_query_param(parts, "user_id");

        let identity = state
            .auth
            .authenticate(&token, requested_user_id.as_deref())
            .await?;
        Ok(AuthUser {
            user_id: identity.user_id,
            device_id: identity.device_id,
            access_token: token,
            is_appservice: identity.is_appservice,
        })
    }
}

fn extract_token(parts: &Parts) -> Option<String> {
    if let Some(header) = parts.headers.get(axum::http::header::AUTHORIZATION) {
        if let Ok(value) = header.to_str() {
            if let Some(token) = value.strip_prefix("Bearer ") {
                let token = token.trim();
                return (!token.is_empty()).then(|| token.to_string());
            }
        }
    }

    extract_query_param(parts, "access_token").and_then(|token| {
        let token = token.trim().to_string();
        (!token.is_empty()).then_some(token)
    })
}

fn extract_query_param(parts: &Parts, name: &str) -> Option<String> {
    url::form_urlencoded::parse(parts.uri.query()?.as_bytes())
        .find_map(|(key, value)| (key == name).then(|| value.into_owned()))
}

/// Extractor guarding the `/_bicerin/admin/*` API. Requires
/// `Authorization: Bearer <admin.api_token>`; the whole admin API is
/// disabled (every request rejected) if no token is configured.
pub struct AdminAuth;

#[axum::async_trait]
impl FromRequestParts<AppState> for AdminAuth {
    type Rejection = BicerinError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let Some(expected) = state.admin_api_token.as_deref() else {
            return Err(BicerinError::NotFound);
        };
        let provided = extract_token(parts).ok_or(BicerinError::Unauthorized)?;
        use subtle::ConstantTimeEq;
        if !bool::from(provided.as_bytes().ct_eq(expected.as_bytes())) {
            return Err(BicerinError::Unauthorized);
        }
        Ok(AdminAuth)
    }
}

#[cfg(test)]
mod tests {
    use super::{extract_query_param, extract_token};
    use axum::http::{header, Request};

    #[test]
    fn bearer_header_takes_precedence_over_query_token() {
        let request = Request::builder()
            .uri("/_matrix/client/v3/sync?access_token=query-token")
            .header(header::AUTHORIZATION, "Bearer header-token")
            .body(())
            .expect("valid request");
        let (parts, _) = request.into_parts();

        assert_eq!(extract_token(&parts), Some("header-token".to_string()));
    }

    #[test]
    fn access_token_can_be_read_from_the_legacy_query_parameter() {
        let request = Request::builder()
            .uri("/_matrix/client/v3/sync?since=s12&access_token=query-token")
            .body(())
            .expect("valid request");
        let (parts, _) = request.into_parts();

        assert_eq!(extract_token(&parts), Some("query-token".to_string()));
        assert_eq!(extract_query_param(&parts, "user_id"), None);
    }

    #[test]
    fn query_parameters_are_percent_decoded() {
        let request = Request::builder()
            .uri("/_matrix/client/v3/account/whoami?user_id=%40instagrambot%3Amatrix.mokachat.app")
            .body(())
            .expect("valid request");
        let (parts, _) = request.into_parts();

        assert_eq!(
            extract_query_param(&parts, "user_id"),
            Some("@instagrambot:matrix.mokachat.app".to_string())
        );
    }
}
