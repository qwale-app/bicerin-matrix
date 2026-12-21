pub mod extract;
pub mod handlers;
pub mod metrics;
pub mod ratelimit;
pub mod server_keys;
pub mod state;
pub mod uia;
pub mod util;

pub use state::AppState;

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header, HeaderName, HeaderValue, Method, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, on, post, put, MethodFilter},
    Router,
};
use std::time::Duration;
use tower_http::{
    compression::CompressionLayer,
    cors::{AllowOrigin, CorsLayer},
    trace::{DefaultOnResponse, TraceLayer},
};
use tracing::Level;

/// Request correlation ID inserted into request extensions by the middleware.
#[derive(Debug, Clone)]
pub struct RequestId(pub String);

pub fn router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::mirror_request())
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
            Method::HEAD,
        ])
        .allow_headers([
            header::ACCEPT,
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::ORIGIN,
            header::CACHE_CONTROL,
            HeaderName::from_static("x-requested-with"),
            HeaderName::from_static("x-request-id"),
        ])
        .expose_headers([
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
            header::RETRY_AFTER,
            HeaderName::from_static("x-request-id"),
        ]);

    let client_routes = Router::new()
        .route("/versions", get(handlers::auth::get_versions))
        .route(
            "/v3/login",
            get(handlers::auth::get_login_flows).post(handlers::auth::login),
        )
        .route("/v3/logout", post(handlers::auth::logout))
        .route("/v3/logout/all", post(handlers::auth::logout_all))
        .route("/v3/register", post(handlers::auth::register))
        .route(
            "/v3/register/available",
            get(handlers::auth::register_available),
        )
        .route("/v3/account/whoami", get(handlers::auth::whoami))
        .route(
            "/v3/account/password",
            post(handlers::auth::change_password),
        )
        .route(
            "/v3/account/deactivate",
            post(handlers::auth::deactivate_account),
        )
        .route("/v3/delete_devices", post(handlers::auth::delete_devices))
        .route("/v3/profile/:userId", get(handlers::auth::get_profile))
        .route(
            "/v3/profile/:userId/displayname",
            get(handlers::auth::get_display_name).put(handlers::auth::set_display_name),
        )
        .route(
            "/v3/profile/:userId/avatar_url",
            get(handlers::auth::get_avatar_url).put(handlers::auth::set_avatar_url),
        )
        .route("/v3/devices", get(handlers::auth::list_devices))
        .route(
            "/v3/devices/:deviceId",
            get(handlers::auth::get_device)
                .put(handlers::auth::update_device)
                .delete(handlers::auth::delete_device),
        )
        .route("/v3/createRoom", post(handlers::rooms::create_room))
        .route("/v3/joined_rooms", get(handlers::rooms::get_joined_rooms))
        .route("/v3/join/:roomIdOrAlias", post(handlers::rooms::join_room))
        .route("/v3/rooms/:roomId/join", post(handlers::rooms::join_room))
        .route("/v3/rooms/:roomId/leave", post(handlers::rooms::leave_room))
        .route(
            "/v3/rooms/:roomId/forget",
            post(handlers::rooms::forget_room),
        )
        .route(
            "/v3/rooms/:roomId/invite",
            post(handlers::rooms::invite_user),
        )
        .route("/v3/rooms/:roomId/kick", post(handlers::rooms::kick_user))
        .route("/v3/rooms/:roomId/ban", post(handlers::rooms::ban_user))
        .route("/v3/rooms/:roomId/unban", post(handlers::rooms::unban_user))
        .route(
            "/v3/rooms/:roomId/event/:eventId",
            get(handlers::rooms::get_room_event),
        )
        .route(
            "/v3/rooms/:roomId/receipt/:receiptType/:eventId",
            post(handlers::ephemeral::send_receipt),
        )
        .route(
            "/v3/rooms/:roomId/read_markers",
            post(handlers::ephemeral::set_read_markers),
        )
        .route(
            "/v3/rooms/:roomId/typing/:userId",
            put(handlers::ephemeral::set_typing),
        )
        .route(
            "/v3/rooms/:roomId/send/:eventType/:txnId",
            put(handlers::rooms::send_event),
        )
        .route(
            "/unstable/com.beeper.backfill/rooms/:roomId/batch_send",
            post(handlers::rooms::batch_send_events),
        )
        .route(
            "/v3/rooms/:roomId/redact/:eventId/:txnId",
            put(handlers::rooms::redact_event),
        )
        .route(
            "/v3/rooms/:roomId/state",
            get(handlers::rooms::get_room_state),
        )
        .route(
            "/v3/rooms/:roomId/state/:eventType",
            get(handlers::rooms::get_state_event_no_key)
                .put(handlers::rooms::put_state_event_no_key),
        )
        .route(
            "/v3/rooms/:roomId/state/:eventType/:stateKey",
            get(handlers::rooms::get_state_event).put(handlers::rooms::put_state_event),
        )
        .route(
            "/v3/rooms/:roomId/messages",
            get(handlers::rooms::get_messages),
        )
        .route(
            "/v3/rooms/:roomId/members",
            get(handlers::rooms::get_members),
        )
        .route(
            "/v3/rooms/:roomId/joined_members",
            get(handlers::rooms::get_joined_members),
        )
        .route("/v3/capabilities", get(handlers::auth::get_capabilities))
        .route(
            "/v1/media/config",
            get(handlers::media::media_config_authenticated),
        )
        .route(
            "/v1/media/download/:serverName/:mediaId",
            on(
                MethodFilter::GET,
                handlers::media::download_media_authenticated,
            )
            .on(
                MethodFilter::HEAD,
                handlers::media::download_media_authenticated,
            ),
        )
        .route(
            "/v1/media/download/:serverName/:mediaId/:fileName",
            on(
                MethodFilter::GET,
                handlers::media::download_media_authenticated_named,
            )
            .on(
                MethodFilter::HEAD,
                handlers::media::download_media_authenticated_named,
            ),
        )
        .route(
            "/v1/media/thumbnail/:serverName/:mediaId",
            get(handlers::media::thumbnail_media_authenticated),
        )
        .route(
            "/v3/rooms/:roomId/context/:eventId",
            get(handlers::rooms::get_context),
        )
        .route(
            "/v1/rooms/:roomId/relations/:eventId",
            get(handlers::rooms::get_relations),
        )
        .route(
            "/v1/rooms/:roomId/relations/:eventId/:relType",
            get(handlers::rooms::get_relations_by_type),
        )
        .route(
            "/v1/rooms/:roomId/relations/:eventId/:relType/:eventType",
            get(handlers::rooms::get_relations_by_type_and_event_type),
        )
        .route(
            "/v3/directory/room/:roomAlias",
            get(handlers::rooms::get_room_id_for_alias)
                .put(handlers::rooms::put_room_alias)
                .delete(handlers::rooms::delete_room_alias),
        )
        .route(
            "/v3/directory/list/room/:roomId",
            get(handlers::rooms::get_room_visibility).put(handlers::rooms::put_room_visibility),
        )
        .route("/v3/publicRooms", get(handlers::rooms::get_public_rooms))
        .route("/v3/notifications", get(handlers::push::get_notifications))
        .route("/v3/refresh", post(handlers::auth::refresh_token))
        .route("/v3/sync", get(handlers::sync::sync))
        .route(
            "/unstable/org.bicerin.ws",
            get(handlers::websocket::sync_socket),
        )
        .route(
            "/v3/user/:userId/filter",
            post(handlers::filters::create_filter),
        )
        .route(
            "/v3/user/:userId/filter/:filterId",
            get(handlers::filters::get_filter),
        )
        .route(
            "/v3/user/:userId/account_data/:type",
            get(handlers::client_data::get_account_data)
                .put(handlers::client_data::put_account_data),
        )
        .route(
            "/v3/user/:userId/rooms/:roomId/account_data/:type",
            get(handlers::client_data::get_room_account_data)
                .put(handlers::client_data::put_room_account_data),
        )
        .route(
            "/v3/user/:userId/rooms/:roomId/tags",
            get(handlers::client_data::get_room_tags),
        )
        .route(
            "/v3/user/:userId/rooms/:roomId/tags/:tag",
            put(handlers::client_data::put_room_tag).delete(handlers::client_data::delete_room_tag),
        )
        .route(
            "/v3/sendToDevice/:eventType/:txnId",
            put(handlers::client_data::send_to_device),
        )
        .route("/v3/keys/upload", post(handlers::keys::upload_keys))
        .route("/v3/keys/query", post(handlers::keys::query_keys))
        .route("/v3/keys/claim", post(handlers::keys::claim_keys))
        .route(
            "/v3/presence/:userId/status",
            get(handlers::presence::get_presence).put(handlers::presence::set_presence),
        )
        .route("/v3/pushers", get(handlers::push::list_pushers))
        .route("/v3/pushers/set", post(handlers::push::set_pusher))
        // Spec uses no trailing slash; keep the old slash route as an alias.
        .route("/v3/pushrules", get(handlers::push::get_push_rules))
        .route("/v3/pushrules/", get(handlers::push::get_push_rules))
        .route(
            "/v3/pushrules/global/:kind/:ruleId/enabled",
            get(handlers::push::get_rule_enabled).put(handlers::push::set_rule_enabled),
        )
        .route(
            "/v3/pushrules/global/:kind/:ruleId/actions",
            get(handlers::push::get_rule_actions).put(handlers::push::set_rule_actions),
        )
        .route(
            "/v3/pushrules/global/:kind/:ruleId",
            put(handlers::push::put_push_rule).delete(handlers::push::delete_push_rule),
        )
        .route(
            "/v1/appservice/:appserviceId/ping",
            post(handlers::appservice::ping_appservice),
        )
        .route("/v3/keys/changes", get(handlers::keys::keys_changes))
        .route(
            "/v3/keys/device_signing/upload",
            post(handlers::keys::upload_device_signing_keys),
        )
        .route(
            "/v3/keys/signatures/upload",
            post(handlers::keys::upload_signatures),
        );

    // Room-key backups can be large, so give this route group a 64 MiB body cap
    // instead of the 2 MiB JSON default.
    let key_backup_routes = Router::new()
        .route(
            "/v3/room_keys/version",
            get(handlers::key_backup::get_current_version)
                .post(handlers::key_backup::create_version),
        )
        .route(
            "/v3/room_keys/version/:version",
            get(handlers::key_backup::get_version)
                .put(handlers::key_backup::update_version)
                .delete(handlers::key_backup::delete_version),
        )
        .route(
            "/v3/room_keys/keys",
            get(handlers::key_backup::get_keys)
                .put(handlers::key_backup::put_keys)
                .delete(handlers::key_backup::delete_keys),
        )
        .route(
            "/v3/room_keys/keys/:roomId",
            get(handlers::key_backup::get_room_keys)
                .put(handlers::key_backup::put_room_keys)
                .delete(handlers::key_backup::delete_room_keys),
        )
        .route(
            "/v3/room_keys/keys/:roomId/:sessionId",
            get(handlers::key_backup::get_room_session)
                .put(handlers::key_backup::put_room_session)
                .delete(handlers::key_backup::delete_room_session),
        )
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024 * 1024));

    let client_routes = client_routes
        .merge(key_backup_routes)
        .layer(CompressionLayer::new());

    let media_routes = Router::new()
        .route("/v3/upload", post(handlers::media::upload_media))
        .route(
            "/v3/download/:serverName/:mediaId",
            on(MethodFilter::GET, handlers::media::download_media)
                .on(MethodFilter::HEAD, handlers::media::download_media),
        )
        .route("/v3/config", get(handlers::media::media_config))
        // The handler enforces max_upload_size while streaming; keep a matching
        // body cap for any limited extractor on this router.
        .layer(axum::extract::DefaultBodyLimit::max(
            usize::try_from(state.max_upload_size).unwrap_or(usize::MAX),
        ));

    let matrix_routes = Router::new()
        .nest("/_matrix/client", client_routes)
        .nest("/_matrix/media", media_routes)
        .layer(cors);

    let ops_routes = Router::new()
        .route(
            "/.well-known/matrix/client",
            get(handlers::auth::well_known_client),
        )
        .route("/_matrix/key/v2/server", get(server_keys::get_server_key))
        .route("/_bicerin/metrics", get(metrics::get_metrics))
        .route("/_bicerin/health", get(handlers::admin::health))
        .route("/_bicerin/ws", get(handlers::websocket::sync_socket))
        .route("/_bicerin/admin/stats", get(handlers::admin::get_stats))
        .route("/_bicerin/admin/users", get(handlers::admin::list_users))
        .route(
            "/_bicerin/admin/users/:userId/deactivate",
            post(handlers::admin::deactivate_user),
        )
        .route(
            "/_bicerin/admin/users/:userId",
            delete(handlers::admin::delete_user),
        )
        .route(
            "/_bicerin/admin/rooms/:roomId",
            delete(handlers::admin::delete_room),
        )
        .route(
            "/_bicerin/admin/register/nonce",
            get(handlers::admin::registration_nonce),
        )
        .route(
            "/_bicerin/admin/register",
            post(handlers::admin::shared_secret_register),
        );

    Router::new()
        .merge(matrix_routes)
        .merge(ops_routes)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            ratelimit::rate_limit_middleware,
        ))
        .layer(middleware::from_fn(metrics::metrics_middleware))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request<Body>| {
                    let request_id = request
                        .extensions()
                        .get::<RequestId>()
                        .map(|id| id.0.as_str())
                        .unwrap_or("-");
                    tracing::info_span!(
                        "http.request",
                        method = %request.method(),
                        path = %request.uri().path(),
                        request_id = %request_id
                    )
                })
                .on_response(DefaultOnResponse::new().level(Level::INFO)),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            request_id_middleware,
        ))
        .layer(middleware::from_fn(normalize_errors))
        .layer(middleware::from_fn(request_timeout_middleware))
        .with_state(state)
}

async fn request_id_middleware(
    State(state): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let configured = state.request_id_header.as_deref().unwrap_or("x-request-id");
    let header_name = HeaderName::from_bytes(configured.as_bytes())
        .unwrap_or_else(|_| HeaderName::from_static("x-request-id"));
    let incoming = request
        .headers()
        .get(&header_name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| {
            !value.is_empty()
                && value.len() <= 128
                && value.bytes().all(|byte| byte.is_ascii_graphic())
        })
        .map(str::to_string);
    let request_id = incoming.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
    request
        .extensions_mut()
        .insert(RequestId(request_id.clone()));

    let mut response = next.run(request).await;
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert(header_name, value);
    }
    response
}

/// Converts framework-generated plain-text rejections (malformed JSON, body
/// limits, unsupported media types) into Matrix JSON error bodies.
async fn normalize_errors(request: Request<Body>, next: Next) -> Response {
    let response = next.run(request).await;
    let status = response.status();
    if !matches!(
        status,
        StatusCode::BAD_REQUEST
            | StatusCode::PAYLOAD_TOO_LARGE
            | StatusCode::UNSUPPORTED_MEDIA_TYPE
            | StatusCode::UNPROCESSABLE_ENTITY
    ) {
        return response;
    }
    let is_json = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("application/json"));
    if is_json {
        return response;
    }

    let (mut parts, body) = response.into_parts();
    let _ = axum::body::to_bytes(body, 64 * 1024).await;
    let (errcode, message) = match status {
        StatusCode::PAYLOAD_TOO_LARGE => ("M_TOO_LARGE", "Request body is too large"),
        StatusCode::UNSUPPORTED_MEDIA_TYPE => ("M_NOT_JSON", "Request body must be JSON"),
        StatusCode::UNPROCESSABLE_ENTITY => ("M_BAD_JSON", "Malformed JSON request body"),
        _ => ("M_BAD_JSON", "Malformed request body"),
    };
    let payload = serde_json::to_vec(&serde_json::json!({
        "errcode": errcode,
        "error": message,
    }))
    .unwrap_or_else(|_| b"{\"errcode\":\"M_UNKNOWN\",\"error\":\"Bad request\"}".to_vec());
    parts.headers.remove(header::CONTENT_TYPE);
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Ok(value) = HeaderValue::from_str(&payload.len().to_string()) {
        parts.headers.insert(header::CONTENT_LENGTH, value);
    }
    Response::from_parts(parts, Body::from(Bytes::from(payload)))
}

/// Applies a generous timeout to ordinary requests while leaving long-poll
/// sync, WebSockets, uploads/downloads and room-key backups alone.
async fn request_timeout_middleware(request: Request<Body>, next: Next) -> Response {
    let path = request.uri().path();
    let exempt = path.ends_with("/sync")
        || path.contains("/ws")
        || path.ends_with("/upload")
        || path.contains("/download/")
        || path.contains("/thumbnail/")
        || path.contains("/room_keys/");
    if exempt {
        return next.run(request).await;
    }
    match tokio::time::timeout(Duration::from_secs(60), next.run(request)).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::GATEWAY_TIMEOUT,
            axum::Json(serde_json::json!({
                "errcode": "M_UNKNOWN",
                "error": "Request timed out",
            })),
        )
            .into_response(),
    }
}
