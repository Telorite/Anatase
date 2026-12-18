#[cfg(any(feature = "ask", feature = "auto-comment"))]
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
#[cfg(any(feature = "ask", feature = "auto-comment", feature = "moderation"))]
use teloxide::{net::Download, prelude::*, types::FileId};

#[cfg(any(feature = "ask", feature = "auto-comment", feature = "moderation"))]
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

#[cfg(feature = "auto-comment")]
pub(crate) async fn download_photo_base64(
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    image_file_id: Option<&str>,
    config: &Config,
) -> anyhow::Result<Option<String>> {
    let Some(image_file_id) = image_file_id else {
        return Ok(None);
    };

    let file = bot.get_file(FileId(image_file_id.to_owned())).await?;
    let max_bytes = u64::from(config.first_comment_max_image_mb) * 1024 * 1024;
    if u64::from(file.size) > max_bytes {
        anyhow::bail!(
            "post image exceeds configured limit of {} MB",
            config.first_comment_max_image_mb
        );
    }
    let max_bytes =
        usize::try_from(max_bytes).map_err(|_| anyhow::anyhow!("image limit is too large"))?;
    let mut bytes = LimitedBytesWriter::new(max_bytes);
    bot.download_file(&file.path, &mut bytes).await?;

    Ok(Some(BASE64.encode(bytes.into_inner())))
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

    let file = bot.get_file(document.file.id.clone()).await?;
    anyhow::ensure!(
        usize::try_from(file.size).unwrap_or(usize::MAX) <= MAX_FILE_BYTES,
        "reply document exceeds Python sandbox size limit"
    );
    let mut bytes = LimitedBytesWriter::new(MAX_FILE_BYTES);
    bot.download_file(&file.path, &mut bytes).await?;
    let bytes = bytes.into_inner();
    std::str::from_utf8(&bytes).map_err(|_| anyhow::anyhow!("reply document is not UTF-8 text"))?;

    Ok(Some(AskSandboxFile { name, bytes }))
}

#[cfg(test)]
#[cfg(any(feature = "ask", feature = "auto-comment", feature = "moderation"))]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn limited_bytes_writer_rejects_overflow() {
        let mut writer = LimitedBytesWriter::new(4);
        writer.write_all(b"1234").await.unwrap();
        let err = writer.write_all(b"5").await.unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
        assert_eq!(writer.into_inner(), b"1234");
    }
}
