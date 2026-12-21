#[cfg(any(feature = "ask", feature = "auto-comment"))]
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
#[cfg(any(feature = "ask", feature = "auto-comment", feature = "moderation"))]
use teloxide::prelude::*;

use crate::limited_writer::LimitedBytesWriter;

#[cfg(any(feature = "ask", feature = "auto-comment"))]
use crate::config::Config;
#[cfg(feature = "ask")]
use crate::features::ask::python_sandbox::{
    MAX_FILE_BYTES, is_supported_sandbox_filename, sanitize_sandbox_filename,
};
#[cfg(feature = "ask")]
use crate::features::ask::types::AskSandboxFile;

#[cfg(feature = "ask")]
pub(crate) async fn download_largest_photo_base64(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
    config: &Config,
) -> anyhow::Result<Option<String>> {
    let image_file_id = msg
        .photo()
        .and_then(|photos| photos.iter().max_by_key(|photo| photo.width * photo.height))
        .map(|photo| photo.file.id.0.as_str());
    download_photo_base64(bot, image_file_id, config).await
}

#[cfg(any(feature = "auto-comment", feature = "ask"))]
pub(crate) async fn download_photo_base64(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    image_file_id: Option<&str>,
    config: &Config,
) -> anyhow::Result<Option<String>> {
    let Some(image_file_id) = image_file_id else {
        return Ok(None);
    };

    let max_bytes = usize::try_from(u64::from(config.first_comment_max_image_mb) * 1024 * 1024)
        .map_err(|_| anyhow::anyhow!("image limit is too large"))?;
    let bytes = download_file_bounded(bot, image_file_id, max_bytes)
        .await
        .map_err(|error| match error {
            BoundedDownloadError::TooLarge(_) => anyhow::anyhow!(
                "post image exceeds configured limit of {} MB",
                config.first_comment_max_image_mb
            ),
            BoundedDownloadError::Failed(error) | BoundedDownloadError::LookupFailed(error) => {
                error
            }
        })?;

    Ok(Some(BASE64.encode(bytes)))
}

#[cfg(feature = "ask")]
pub(crate) async fn download_ask_sandbox_document(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    msg: &Message,
) -> anyhow::Result<Option<AskSandboxFile>> {
    let Some(document) = msg.document() else {
        return Ok(None);
    };
    let Some(original_name) = document.file_name.as_deref() else {
        return Ok(None);
    };
    let Some(name) = sanitize_sandbox_filename(original_name) else {
        return Ok(None);
    };
    if !is_supported_sandbox_filename(&name) {
        return Ok(None);
    }

    let bytes = download_file_bounded(bot, &document.file.id.0, MAX_FILE_BYTES)
        .await
        .map_err(|error| match error {
            BoundedDownloadError::TooLarge(_) => {
                anyhow::anyhow!("reply document exceeds Python sandbox size limit")
            }
            BoundedDownloadError::Failed(error) | BoundedDownloadError::LookupFailed(error) => {
                error
            }
        })?;
    std::str::from_utf8(&bytes).map_err(|_| anyhow::anyhow!("reply document is not UTF-8 text"))?;

    Ok(Some(AskSandboxFile { name, bytes }))
}

/// Ошибка bounded-загрузки файла Telegram: размер из метаданных или
/// фактический размер превысил лимит, либо загрузка не состоялась.
#[derive(Debug)]
pub(crate) enum BoundedDownloadError {
    TooLarge(u64),
    LookupFailed(anyhow::Error),
    Failed(anyhow::Error),
}

/// Единственный путь загрузки файла в память под лимитом: metadata
/// precheck по `file.size`, затем `LimitedBytesWriter`; превышение
/// фактического размера классифицируется по attempted bytes писателя.
pub(crate) async fn download_file_bounded<B>(
    bot: &B,
    file_id: &str,
    limit: usize,
) -> Result<Vec<u8>, BoundedDownloadError>
where
    B: teloxide::net::Download + teloxide::prelude::Requester,
    <B as teloxide::prelude::Requester>::Err: std::error::Error + Send + Sync + 'static,
    for<'a> <B as teloxide::net::Download>::Err<'a>: std::error::Error + Send + Sync + 'static,
{
    let file = <B as teloxide::prelude::Requester>::get_file(
        bot,
        teloxide::types::FileId(file_id.to_owned()),
    )
    .await
    .map_err(|error| BoundedDownloadError::LookupFailed(error.into()))?;
    if let Some(size) = oversized_declared_size(file.size, limit) {
        return Err(BoundedDownloadError::TooLarge(size));
    }
    let download_path = file
        .download_path()
        .map_err(|error| BoundedDownloadError::LookupFailed(anyhow::Error::new(error)))?;
    let mut writer = LimitedBytesWriter::new(limit);
    <B as teloxide::net::Download>::download_file(bot, download_path, &mut writer)
        .await
        .map_err(|error| {
            if writer.attempted_bytes() > limit as u64 {
                BoundedDownloadError::TooLarge(writer.attempted_bytes())
            } else {
                BoundedDownloadError::Failed(error.into())
            }
        })?;
    Ok(writer.into_inner())
}

fn oversized_declared_size(size: Option<u64>, limit: usize) -> Option<u64> {
    size.filter(|size| u128::from(*size) > limit as u128)
}

#[cfg(test)]
#[cfg(any(feature = "ask", feature = "auto-comment", feature = "moderation"))]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn bounded_download_preserves_unknown_zero_and_64_bit_metadata() {
        assert_eq!(oversized_declared_size(None, 0), None);
        assert_eq!(oversized_declared_size(Some(0), 0), None);
        assert_eq!(oversized_declared_size(Some(12), 12), None);
        assert_eq!(oversized_declared_size(Some(13), 12), Some(13));
        let big = u64::from(u32::MAX) + 1;
        assert_eq!(oversized_declared_size(Some(big), 12), Some(big));
        assert_eq!(oversized_declared_size(Some(u64::MAX), 12), Some(u64::MAX));
    }

    #[tokio::test]
    async fn limited_bytes_writer_rejects_overflow() {
        let mut writer = LimitedBytesWriter::new(4);
        writer.write_all(b"1234").await.unwrap();
        let err = writer.write_all(b"5").await.unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
        assert_eq!(writer.into_inner(), b"1234");
    }
}
