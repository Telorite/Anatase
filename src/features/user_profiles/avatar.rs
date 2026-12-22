use std::path::{Path, PathBuf};

use base64::Engine;
use teloxide::prelude::*;

const MAX_PROFILE_AVATAR_BYTES: usize = 10 * 1024 * 1024;

pub struct CachedProfileAvatar {
    filename: String,
    // The next classifier slice reads the cached image through `base64()`.
    #[allow(dead_code)]
    path: PathBuf,
}

impl CachedProfileAvatar {
    pub fn filename(&self) -> &str {
        &self.filename
    }

    #[allow(dead_code)] // Public for the avatar classifier added in the next slice.
    pub async fn base64(&self) -> anyhow::Result<String> {
        let bytes = tokio::fs::read(&self.path).await?;
        if bytes.len() > MAX_PROFILE_AVATAR_BYTES {
            anyhow::bail!("cached profile avatar exceeds byte limit");
        }
        Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
    }
}

pub async fn cache_profile_avatar(
    bot: &Bot,
    static_files_dir: &str,
    user_id: i64,
    file_id: Option<&str>,
    unique_id: Option<&str>,
) -> anyhow::Result<Option<CachedProfileAvatar>> {
    let Some(file_id) = file_id.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };

    let avatars_dir = Path::new(static_files_dir).join("avatars");
    let filename = format!(
        "{}_{}.jpg",
        user_id,
        safe_static_name(unique_id.unwrap_or("photo"))
    );
    let path = avatars_dir.join(&filename);

    if tokio::fs::metadata(&path).await.is_err() {
        download_profile_avatar(bot, file_id, &avatars_dir, &path).await?;
    }

    Ok(Some(CachedProfileAvatar { filename, path }))
}

async fn download_profile_avatar(
    bot: &Bot,
    file_id: &str,
    avatars_dir: &Path,
    path: &Path,
) -> anyhow::Result<()> {
    tokio::fs::create_dir_all(avatars_dir).await?;
    let bytes =
        crate::telegram::media::download_file_bounded(bot, file_id, MAX_PROFILE_AVATAR_BYTES)
            .await
            .map_err(|error| match error {
                crate::telegram::media::BoundedDownloadError::TooLarge(_) => {
                    anyhow::anyhow!("profile avatar exceeds byte limit")
                }
                crate::telegram::media::BoundedDownloadError::Failed(error)
                | crate::telegram::media::BoundedDownloadError::LookupFailed(error) => error,
            })?;
    if bytes.is_empty() {
        anyhow::bail!("downloaded profile avatar is empty");
    }

    // Unique temp name per download: parallel refreshes for the same
    // (user, photo) must not rename each other's partial file.
    let tmp_path = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4().simple()));
    tokio::fs::write(&tmp_path, bytes).await?;
    tokio::fs::rename(&tmp_path, path).await?;
    Ok(())
}

fn safe_static_name(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
        .collect::<String>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limited_writer::LimitedBytesWriter;

    #[tokio::test]
    async fn bounded_writer_rejects_overflow() {
        use tokio::io::AsyncWriteExt;

        let mut writer = LimitedBytesWriter::new(3);
        let error = writer
            .write_all(b"abcd")
            .await
            .expect_err("the byte beyond the limit must fail");
        assert_eq!(error.kind(), std::io::ErrorKind::WriteZero);
        assert_eq!(writer.bytes(), b"abc");
        assert_eq!(writer.attempted_bytes(), 5);
    }

    #[test]
    fn static_filename_removes_unsafe_characters() {
        assert_eq!(safe_static_name("a/b:c_1"), "abc_1");
    }
}
