pub mod appservice_dispatch;
pub mod push_dispatch;
pub mod push_rules;
pub mod push_url;
pub mod redaction;
pub mod relations;
pub mod retention;
pub mod service;
pub mod validation;

pub use service::EventService;

/// Wakes the application-service delivery worker as soon as a transaction is
/// queued, instead of waiting for its polling interval.
pub static APPSERVICE_DELIVERY: tokio::sync::Notify = tokio::sync::Notify::const_new();
/// Same for the push-gateway delivery worker.
pub static PUSH_DELIVERY: tokio::sync::Notify = tokio::sync::Notify::const_new();
