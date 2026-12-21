//! Server signing-key identity for federation/tooling interop (designplan.txt `#87`).
//!
//! Bicerin is single-tenant/unfederated today, but still generates and
//! persists a standard Matrix Ed25519 server signing key (Synapse-compatible
//! on-disk format: `ed25519 <key_id_suffix> <base64_unpadded_seed>`).
//!
//! Loading is fail-closed: only a missing file is generated. A file that
//! exists but cannot be read or parsed is an error, because silently replacing
//! it changes the server identity.

use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine as _};
use ed25519_dalek::{Signer, SigningKey};
use rand::RngCore;
use std::io::{ErrorKind, Write};
use std::path::Path;

pub struct ServerSigningKey {
    pub key_id: String,
    signing_key: SigningKey,
}

impl ServerSigningKey {
    pub fn load_or_generate(path: &str) -> std::io::Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(contents) => Self::parse(&contents).ok_or_else(|| {
                std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("signing key file {path} is corrupt or has an invalid format"),
                )
            }),
            Err(error) if error.kind() == ErrorKind::NotFound => Self::generate_new(path),
            Err(error) => Err(error),
        }
    }

    fn generate_new(path: &str) -> std::io::Result<Self> {
        let mut seed = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut seed);
        let signing_key = SigningKey::from_bytes(&seed);
        let suffix = generate_key_id_suffix();
        let contents = format!("ed25519 {} {}\n", suffix, STANDARD_NO_PAD.encode(seed));

        if let Some(parent) = Path::new(path).parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(path) {
            Ok(mut file) => {
                file.write_all(contents.as_bytes())?;
                file.sync_all()?;
                Ok(Self {
                    key_id: format!("ed25519:{}", suffix),
                    signing_key,
                })
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                // Another process created the file first. Load its key instead
                // of overwriting it.
                let contents = std::fs::read_to_string(path)?;
                Self::parse(&contents).ok_or_else(|| {
                    std::io::Error::new(
                        ErrorKind::InvalidData,
                        format!("signing key file {path} is corrupt or has an invalid format"),
                    )
                })
            }
            Err(error) => Err(error),
        }
    }

    fn parse(contents: &str) -> Option<Self> {
        let mut lines = contents.lines().filter(|line| !line.trim().is_empty());
        let line = lines.next()?;
        if lines.next().is_some() {
            return None;
        }
        let mut parts = line.split_whitespace();
        if parts.next()? != "ed25519" {
            return None;
        }
        let suffix = parts.next()?;
        let seed_b64 = parts.next()?;
        if parts.next().is_some()
            || suffix.is_empty()
            || !suffix.chars().all(|c| c.is_ascii_alphanumeric())
        {
            return None;
        }
        let seed_bytes = STANDARD_NO_PAD.decode(seed_b64).ok()?;
        let seed: [u8; 32] = seed_bytes.try_into().ok()?;
        Some(Self {
            key_id: format!("ed25519:{}", suffix),
            signing_key: SigningKey::from_bytes(&seed),
        })
    }

    pub fn verify_key_base64(&self) -> String {
        STANDARD_NO_PAD.encode(self.signing_key.verifying_key().to_bytes())
    }

    pub fn sign_base64(&self, payload: &[u8]) -> String {
        STANDARD_NO_PAD.encode(self.signing_key.sign(payload).to_bytes())
    }
}

fn generate_key_id_suffix() -> String {
    use rand::Rng;
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::thread_rng();
    (0..8)
        .map(|_| CHARS[rng.gen_range(0..CHARS.len())] as char)
        .collect()
}

pub async fn get_server_key(
    axum::extract::State(state): axum::extract::State<crate::AppState>,
) -> axum::Json<serde_json::Value> {
    let valid_until_ts = chrono::Utc::now().timestamp_millis() + 24 * 60 * 60 * 1000;
    let mut body = serde_json::json!({
        "server_name": state.server_name,
        "verify_keys": {
            state.signing_key.key_id.clone(): { "key": state.signing_key.verify_key_base64() }
        },
        "old_verify_keys": {},
        "valid_until_ts": valid_until_ts,
    });
    let payload = serde_json::to_vec(&body).unwrap_or_default();
    let signature = state.signing_key.sign_base64(&payload);
    body["signatures"] = serde_json::json!({
        state.server_name.clone(): { state.signing_key.key_id.clone(): signature }
    });
    axum::Json(body)
}

#[cfg(test)]
mod tests {
    use super::ServerSigningKey;

    #[test]
    fn generates_once_and_reloads_the_same_key() {
        let dir = std::env::temp_dir().join(format!(
            "bicerin-signing-key-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("signing.key");
        let path_str = path.to_string_lossy().to_string();

        let first = ServerSigningKey::load_or_generate(&path_str).expect("generate");
        let second = ServerSigningKey::load_or_generate(&path_str).expect("reload");
        assert_eq!(first.key_id, second.key_id);
        assert_eq!(first.verify_key_base64(), second.verify_key_base64());

        std::fs::write(&path, "not a valid key\n").expect("corrupt key");
        assert!(ServerSigningKey::load_or_generate(&path_str).is_err());
        let after = std::fs::read_to_string(&path).expect("read corrupt file");
        assert_eq!(after, "not a valid key\n");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
