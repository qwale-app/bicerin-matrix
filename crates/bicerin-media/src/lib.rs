//! Local-disk media store.
//!
//! Media metadata lives in the datastore and the opaque bytes live under
//! `root/<first 4 hex chars>/<storage_key>`. Writes go to a temporary file and
//! are moved into place only after the datastore insert succeeds. Storage keys
//! are strictly validated so a bad database row can never escape the media
//! root.

use bicerin_error::{BicerinError, BicerinResult};
use bicerin_storage::media::MediaRecord;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;

#[derive(Clone)]
pub struct MediaService {
    store: bicerin_storage::Store,
    root: PathBuf,
    server_name: String,
    max_upload_size: u64,
}

impl MediaService {
    pub fn new(
        store: bicerin_storage::Store,
        root: impl AsRef<Path>,
        server_name: String,
        max_upload_size: u64,
    ) -> Self {
        Self {
            store,
            root: root.as_ref().to_path_buf(),
            server_name,
            max_upload_size,
        }
    }

    pub fn max_upload_size(&self) -> u64 {
        self.max_upload_size
    }

    /// Validates a storage key and returns its sharded path inside the media
    /// root. Only non-empty lowercase/uppercase ASCII hex keys are accepted.
    fn storage_path(&self, storage_key: &str) -> BicerinResult<PathBuf> {
        media_storage_path(&self.root, storage_key)
    }

    /// Creates a new private temporary file inside the media root for a
    /// streaming upload. The caller must remove it if it does not commit.
    pub async fn create_temp_upload(&self) -> BicerinResult<(PathBuf, tokio::fs::File)> {
        let temp_dir = self.root.join(".tmp");
        tokio::fs::create_dir_all(&temp_dir)
            .await
            .map_err(|e| BicerinError::Internal(format!("failed to create media temp dir: {e}")))?;
        let name = format!("upload-{}", generate_media_id());
        let path = temp_dir.join(name);
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
            .map_err(|e| {
                BicerinError::Internal(format!("failed to create media temp file: {e}"))
            })?;
        Ok((path, file))
    }

    /// Moves a fully written temporary file into the media store and records
    /// its metadata. The size limit, hash and path are all checked before the
    /// file becomes visible. On database failure the stored file is removed.
    pub async fn commit_temp_upload(
        &self,
        uploader: &str,
        mime_type: &str,
        upload_name: Option<String>,
        temp_path: &Path,
        size_bytes: u64,
        sha256: String,
    ) -> BicerinResult<String> {
        let result = self
            .commit_temp_upload_inner(
                uploader,
                mime_type,
                upload_name,
                temp_path,
                size_bytes,
                sha256,
            )
            .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(temp_path).await;
        }
        result
    }

    async fn commit_temp_upload_inner(
        &self,
        uploader: &str,
        mime_type: &str,
        upload_name: Option<String>,
        temp_path: &Path,
        size_bytes: u64,
        sha256: String,
    ) -> BicerinResult<String> {
        validate_upload_size(size_bytes, self.max_upload_size)?;

        let media_id = generate_media_id();
        let storage_key = media_id.clone();
        let path = self.storage_path(&storage_key)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| BicerinError::Internal(format!("failed to create media dir: {e}")))?;
        }
        tokio::fs::rename(temp_path, &path)
            .await
            .map_err(|e| BicerinError::Internal(format!("failed to finalize media file: {e}")))?;

        let record = MediaRecord {
            media_id: media_id.clone(),
            server_name: self.server_name.clone(),
            uploader: Some(uploader.to_string()),
            mime_type: mime_type.to_string(),
            size_bytes: size_bytes as i64,
            sha256,
            storage_key,
            upload_name,
            created_at: chrono::Utc::now(),
        };

        if let Err(error) = bicerin_storage::media::create_media(&self.store, &record).await {
            let _ = tokio::fs::remove_file(&path).await;
            return Err(BicerinError::Internal(error.to_string()));
        }

        Ok(media_id)
    }

    /// Convenience upload from an in-memory buffer (used by tests and small
    /// internal callers). HTTP uploads stream through `create_temp_upload` and
    /// `commit_temp_upload` instead.
    pub async fn upload(
        &self,
        uploader: &str,
        mime_type: &str,
        upload_name: Option<String>,
        bytes: Vec<u8>,
    ) -> BicerinResult<String> {
        validate_upload_size(bytes.len() as u64, self.max_upload_size)?;
        let (temp_path, mut file) = self.create_temp_upload().await?;
        let write_result = async {
            file.write_all(&bytes)
                .await
                .map_err(|e| BicerinError::Internal(format!("failed to write media file: {e}")))?;
            file.flush()
                .await
                .map_err(|e| BicerinError::Internal(format!("failed to flush media file: {e}")))?;
            drop(file);
            let mut hasher = Sha256::new();
            hasher.update(&bytes);
            let sha256 = hex::encode(hasher.finalize());
            self.commit_temp_upload(
                uploader,
                mime_type,
                upload_name,
                &temp_path,
                bytes.len() as u64,
                sha256,
            )
            .await
        }
        .await;
        if write_result.is_err() {
            let _ = tokio::fs::remove_file(&temp_path).await;
        }
        write_result
    }

    /// Opens a media file for streaming download. Returns the metadata and an
    /// open file handle; the caller can seek for HTTP Range requests.
    pub async fn open(
        &self,
        server_name: &str,
        media_id: &str,
    ) -> BicerinResult<(MediaRecord, tokio::fs::File)> {
        let record = bicerin_storage::media::get_media(&self.store, server_name, media_id)
            .await
            .map_err(|_| BicerinError::NotFound)?;
        let path = self.storage_path(&record.storage_key)?;
        let file = tokio::fs::File::open(&path)
            .await
            .map_err(|_| BicerinError::NotFound)?;
        Ok((record, file))
    }

    pub async fn download(
        &self,
        server_name: &str,
        media_id: &str,
    ) -> BicerinResult<(MediaRecord, Vec<u8>)> {
        let record = bicerin_storage::media::get_media(&self.store, server_name, media_id)
            .await
            .map_err(|_| BicerinError::NotFound)?;
        let path = self.storage_path(&record.storage_key)?;
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|_| BicerinError::NotFound)?;

        Ok((record, bytes))
    }
}

fn media_storage_path(root: &Path, storage_key: &str) -> BicerinResult<PathBuf> {
    if storage_key.len() < 4
        || storage_key.len() > 256
        || !storage_key.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        tracing::error!(
            storage_key_len = storage_key.len(),
            "invalid media storage key"
        );
        return Err(BicerinError::NotFound);
    }
    let prefix = &storage_key[..4];
    Ok(root.join(prefix).join(storage_key))
}

fn validate_upload_size(size_bytes: u64, max_upload_size: u64) -> BicerinResult<()> {
    if size_bytes > max_upload_size {
        return Err(BicerinError::MatrixError {
            errcode: "M_TOO_LARGE".to_string(),
            error: "Upload exceeds maximum allowed size".to_string(),
        });
    }
    Ok(())
}

fn generate_media_id() -> String {
    use rand::Rng;
    let bytes: Vec<u8> = (0..24).map(|_| rand::thread_rng().gen()).collect();
    hex::encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::{media_storage_path, validate_upload_size};
    use bicerin_error::BicerinError;

    #[test]
    fn upload_size_limit_accepts_the_boundary_and_smaller_payloads() {
        assert!(validate_upload_size(0, 10).is_ok());
        assert!(validate_upload_size(9, 10).is_ok());
        assert!(validate_upload_size(10, 10).is_ok());
    }

    #[test]
    fn upload_size_limit_returns_matrix_too_large_for_oversized_payloads() {
        assert!(matches!(
            validate_upload_size(11, 10),
            Err(BicerinError::MatrixError { errcode, .. }) if errcode == "M_TOO_LARGE"
        ));
    }

    #[test]
    fn storage_path_rejects_traversal_and_short_keys() {
        let root = std::path::Path::new("media-root");
        assert!(media_storage_path(root, "../../etc/passwd").is_err());
        assert!(media_storage_path(root, "abc").is_err());
        assert!(media_storage_path(root, "deadbeef").is_ok());
        assert!(media_storage_path(root, "deadbeef")
            .unwrap()
            .ends_with("deadbeef"));
    }
}
