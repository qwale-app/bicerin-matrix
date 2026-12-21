use bicerin_error::{BicerinError, BicerinResult};

/// Turns a login/register `username` field into a fully-qualified Matrix user ID.
/// Accepts either a bare localpart or an already-qualified `@user:server` ID.
pub fn normalize_user_id(username: &str, server_name: &str) -> String {
    if username.starts_with('@') {
        username.to_string()
    } else {
        format!("@{}:{}", username, server_name)
    }
}

/// Reserved service-account localparts that cannot be registered by users or
/// authenticated with a password.
pub const RESERVED_LOCALPARTS: &[&str] = &["admin"];

pub fn is_reserved_localpart(localpart: &str) -> bool {
    RESERVED_LOCALPARTS
        .iter()
        .any(|reserved| localpart.eq_ignore_ascii_case(reserved))
}

/// Validates a localpart against the (simplified) Matrix user ID grammar:
/// lowercase ascii letters, digits, and `._=-/`.
pub fn validate_localpart(localpart: &str) -> BicerinResult<()> {
    if localpart.is_empty() || localpart.len() > 255 {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_USERNAME".to_string(),
            error: "Localpart has invalid length".to_string(),
        });
    }
    let valid = localpart.bytes().all(|b| {
        b.is_ascii_lowercase()
            || b.is_ascii_digit()
            || matches!(b, b'.' | b'_' | b'=' | b'-' | b'/')
    });
    if !valid {
        return Err(BicerinError::MatrixError {
            errcode: "M_INVALID_USERNAME".to_string(),
            error: "Localpart contains invalid characters".to_string(),
        });
    }
    Ok(())
}

/// Maps a user-insert failure, turning a unique-key race into `M_USER_IN_USE`.
pub fn user_creation_error(error: bicerin_storage::db::StorageError) -> BicerinError {
    match error {
        bicerin_storage::db::StorageError::Conflict(_) => BicerinError::MatrixError {
            errcode: "M_USER_IN_USE".to_string(),
            error: "Desired user ID is already taken.".to_string(),
        },
        other => BicerinError::Internal(other.to_string()),
    }
}

/// For idempotent ghost-user provisioning: an already-existing user is fine.
pub fn ignore_user_exists(error: bicerin_storage::db::StorageError) -> BicerinResult<()> {
    match error {
        bicerin_storage::db::StorageError::Conflict(_) => Ok(()),
        other => Err(BicerinError::Internal(other.to_string())),
    }
}

pub fn generate_localpart() -> String {
    format!("guest{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
}

#[cfg(test)]
mod tests {
    use super::{generate_localpart, normalize_user_id, validate_localpart};

    #[test]
    fn username_normalization_preserves_qualified_ids() {
        assert_eq!(
            normalize_user_id("alice", "example.org"),
            "@alice:example.org"
        );
        assert_eq!(
            normalize_user_id("@bob:remote.org", "example.org"),
            "@bob:remote.org"
        );
    }

    #[test]
    fn localpart_validation_accepts_matrix_characters_and_rejects_invalid_values() {
        assert!(validate_localpart("alice_1/test-name").is_ok());
        assert!(validate_localpart("").is_err());
        assert!(validate_localpart("Alice").is_err());
        assert!(validate_localpart("has space").is_err());
        assert!(validate_localpart(&"a".repeat(256)).is_err());
    }

    #[test]
    fn generated_guest_localparts_are_valid_and_have_expected_shape() {
        let localpart = generate_localpart();

        assert_eq!(localpart.len(), 17);
        assert!(localpart.starts_with("guest"));
        assert!(validate_localpart(&localpart).is_ok());
    }
}
