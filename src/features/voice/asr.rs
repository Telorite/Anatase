use std::{path::Path, sync::Arc, time::Duration};

use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use speechkit::{
    AudioBuffer, SampleRate, Secret, SpeechError,
    asr::{AsrEngine, AsrOptions},
    audio::{DecodeLimits, decode as decode_audio},
    cloud::{CloudRuntime, GeminiTranscribe, GeminiTranscribeConfig},
};

use crate::config::Config;
use crate::features::voice::types::{AsrSegment, AsrTranscript};
use crate::http;

const GROQ_TRANSCRIPTIONS_URL: &str = "https://api.groq.com/openai/v1/audio/transcriptions";
const GEMINI_TRANSCRIBE_TIMEOUT: Duration = Duration::from_secs(180);
const GEMINI_TOTAL_ASR_TIMEOUT: Duration = Duration::from_secs(420);

/// Production endpoints and credentials remain unchanged. The only other
/// capability is test-only, constructed from an explicit loopback endpoint;
/// it never reads provider secret environment variables.
pub(crate) enum AsrExecution {
    Production,
    #[cfg(test)]
    Loopback(LoopbackAsrEndpoints),
}
#[cfg(test)]
pub(crate) struct LoopbackAsrEndpoints {
    groq: String,
    gemini: Option<String>,
}
impl AsrExecution {
    #[cfg(test)]
    pub(crate) fn loopback(groq: String, gemini: Option<String>) -> anyhow::Result<Self> {
        for endpoint in std::iter::once(groq.as_str()).chain(gemini.as_deref()) {
            let url = reqwest::Url::parse(endpoint)?;
            anyhow::ensure!(
                url.scheme() == "http"
                    && url.host_str() == Some("127.0.0.1")
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.port().is_some(),
                "ASR fixture endpoint must be explicit HTTP loopback"
            );
        }
        Ok(Self::Loopback(LoopbackAsrEndpoints { groq, gemini }))
    }

    pub(crate) async fn transcribe(
        &self,
        config: &Config,
        path: &Path,
        filename: &str,
        mime_type: Option<&str>,
    ) -> anyhow::Result<(AsrTranscript, Vec<AsrTranscript>)> {
        match self {
            Self::Production => {
                transcribe_audio_with_shadow(config, path, filename, mime_type).await
            }
            #[cfg(test)]
            Self::Loopback(_) => {
                transcribe_audio_with_shadow_using(config, path, filename, mime_type, self).await
            }
        }
    }
}

pub async fn transcribe_audio_with_shadow(
    config: &Config,
    path: &Path,
    filename: &str,
    mime_type: Option<&str>,
) -> anyhow::Result<(AsrTranscript, Vec<AsrTranscript>)> {
    transcribe_audio_with_shadow_using(config, path, filename, mime_type, &AsrExecution::Production)
        .await
}

async fn transcribe_audio_with_shadow_using(
    config: &Config,
    path: &Path,
    filename: &str,
    mime_type: Option<&str>,
    execution: &AsrExecution,
) -> anyhow::Result<(AsrTranscript, Vec<AsrTranscript>)> {
    let primary_provider = config.voice.asr_provider.trim().to_ascii_lowercase();
    let shadow_provider = shadow_provider_for(&primary_provider);
    let shadow_mime_type = shadow_audio_mime_type(filename, mime_type);
    if primary_provider == "gemini" && shadow_mime_type.is_none() {
        // Видео-кружки Whisper принимает напрямую. Shadow flag управляет
        // сравнением расшифровок, а не доступностью этого media route.
        let transcript = transcribe_configured_audio(
            config,
            path,
            filename,
            mime_type,
            "groq",
            &config.voice.asr_shadow_model,
            execution,
        )
        .await?;
        return Ok((transcript, Vec::new()));
    }
    let shadow_enabled = config.voice.asr_shadow_enabled && shadow_provider.is_some();
    let primary = async {
        match execution {
            AsrExecution::Production => transcribe_audio(config, path, filename, mime_type).await,
            #[cfg(test)]
            AsrExecution::Loopback(_) => {
                transcribe_audio_using(config, path, filename, mime_type, execution).await
            }
        }
    };
    let shadow = async {
        if !shadow_enabled {
            return Ok(None);
        }
        let shadow_provider = shadow_provider.expect("shadow provider checked above");
        if shadow_provider == "gemini" && shadow_mime_type.is_none() {
            return Ok(None);
        }
        transcribe_configured_audio(
            config,
            path,
            filename,
            mime_type,
            shadow_provider,
            &config.voice.asr_shadow_model,
            execution,
        )
        .await
        .map(Some)
    };
    let (primary, shadow) = tokio::join!(primary, shadow);
    match primary {
        Ok(primary) => {
            let alternatives = match shadow {
                Ok(Some(transcript)) => vec![transcript],
                Ok(None) => Vec::new(),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        model = %config.voice.asr_shadow_model,
                        "shadow ASR failed; keeping primary transcript"
                    );
                    Vec::new()
                }
            };
            Ok((primary, alternatives))
        }
        Err(primary_error) => match shadow {
            Ok(Some(fallback)) => {
                tracing::warn!(
                    error = %primary_error,
                    primary = %primary_provider,
                    fallback = %fallback.provider,
                    "primary ASR failed; using the second transcript"
                );
                Ok((fallback, Vec::new()))
            }
            Ok(None) => Err(primary_error),
            Err(shadow_error) => {
                tracing::warn!(
                    %shadow_error,
                    primary = %primary_provider,
                    "primary and shadow ASR both failed"
                );
                Err(primary_error)
            }
        },
    }
}

pub async fn transcribe_audio(
    config: &Config,
    path: &Path,
    filename: &str,
    mime_type: Option<&str>,
) -> anyhow::Result<AsrTranscript> {
    transcribe_audio_using(config, path, filename, mime_type, &AsrExecution::Production).await
}
async fn transcribe_audio_using(
    config: &Config,
    path: &Path,
    filename: &str,
    mime_type: Option<&str>,
    execution: &AsrExecution,
) -> anyhow::Result<AsrTranscript> {
    let started = std::time::Instant::now();
    let result = transcribe_configured_audio(
        config,
        path,
        filename,
        mime_type,
        config.voice.asr_provider.trim(),
        &config.voice.asr_model,
        execution,
    )
    .await;
    crate::features::health::observe("asr", result.is_ok(), started.elapsed());
    result
}

async fn transcribe_configured_audio(
    config: &Config,
    path: &Path,
    filename: &str,
    mime_type: Option<&str>,
    provider: &str,
    model: &str,
    execution: &AsrExecution,
) -> anyhow::Result<AsrTranscript> {
    let provider = provider.trim().to_ascii_lowercase();
    let model = model.trim();
    if model.is_empty() {
        anyhow::bail!("ASR model is empty for provider {provider}");
    }

    match provider.as_str() {
        "groq" => {
            let (api_key, endpoint) = match execution {
                AsrExecution::Production => (config.groq_api_key.trim(), GROQ_TRANSCRIPTIONS_URL),
                #[cfg(test)]
                AsrExecution::Loopback(endpoints) => ("local-fixture-key", endpoints.groq.as_str()),
            };
            if api_key.is_empty() {
                anyhow::bail!("GROQ_API_KEY is empty")
            }
            transcribe_groq_audio(GroqTranscriptionRequest {
                path,
                filename,
                mime_type,
                api_key,
                model,
                language: &config.voice.language,
                temperature: config.voice.asr_temperature,
                endpoint,
            })
            .await
        }
        "gemini" => {
            let mime_type = shadow_audio_mime_type(filename, mime_type)
                .ok_or_else(|| anyhow::anyhow!("Gemini ASR requires an audio MIME type"))?;
            tokio::time::timeout(GEMINI_TOTAL_ASR_TIMEOUT, async {
                match execution {
                    AsrExecution::Production => {
                        transcribe_gemini_audio(config, path, &mime_type, model).await
                    }
                    #[cfg(test)]
                    AsrExecution::Loopback(endpoints) => {
                        let endpoint = endpoints.gemini.as_deref().ok_or_else(|| {
                            anyhow::anyhow!("Gemini loopback endpoint not configured")
                        })?;
                        let bytes = tokio::fs::read(path).await?;
                        transcribe_gemini_bytes(
                            &config.voice.language,
                            model,
                            "local-fixture-key",
                            Some(endpoint),
                            bytes,
                        )
                        .await
                    }
                }
            })
            .await
            .map_err(|_| anyhow::anyhow!("Gemini ASR total deadline exceeded"))?
        }
        provider => anyhow::bail!("unsupported VOICE_ASR_PROVIDER: {provider}"),
    }
}

fn shadow_provider_for(primary_provider: &str) -> Option<&'static str> {
    match primary_provider {
        "groq" => Some("gemini"),
        "gemini" => Some("groq"),
        _ => None,
    }
}

struct GroqTranscriptionRequest<'a> {
    path: &'a Path,
    filename: &'a str,
    mime_type: Option<&'a str>,
    api_key: &'a str,
    model: &'a str,
    language: &'a str,
    temperature: f32,
    endpoint: &'a str,
}

async fn transcribe_groq_audio(
    request: GroqTranscriptionRequest<'_>,
) -> anyhow::Result<AsrTranscript> {
    let bytes = tokio::fs::read(request.path).await?;
    let mut file_part = Part::bytes(bytes).file_name(request.filename.to_string());
    if let Some(mime_type) = request.mime_type {
        file_part = file_part.mime_str(mime_type)?;
    }

    let form = Form::new()
        .text("model", request.model.to_string())
        .text("response_format", "verbose_json")
        .text("language", request.language.to_string())
        .text("temperature", request.temperature.to_string())
        .text("timestamp_granularities[]", "segment")
        .part("file", file_part);

    // Fixture endpoint access cannot inherit an external HTTP proxy or
    // follow a redirect. Production keeps the original cached client.
    #[cfg(test)]
    let client = if request.endpoint.starts_with("http://127.0.0.1:") {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?
    } else {
        http::client(Duration::from_secs(120))?
    };
    #[cfg(not(test))]
    let client = http::client(Duration::from_secs(120))?;
    let response = client
        .post(request.endpoint)
        .bearer_auth(request.api_key)
        .multipart(form)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?
        .json::<GroqTranscriptionResponse>()
        .await
        .map_err(reqwest::Error::without_url)?;

    let raw_json = serde_json::to_value(&response)?;
    let text = response.text.trim().to_string();

    Ok(AsrTranscript {
        provider: "groq".to_string(),
        model: request.model.to_string(),
        request_id: response.x_groq.and_then(|value| value.id),
        text,
        segments: response
            .segments
            .into_iter()
            .map(|segment| AsrSegment {
                start_sec: segment.start,
                end_sec: segment.end,
                text: segment.text.trim().to_string(),
            })
            .filter(|segment| !segment.text.is_empty())
            .collect(),
        raw_json,
    })
}

async fn transcribe_gemini_audio(
    config: &Config,
    path: &Path,
    _mime_type: &str,
    model: &str,
) -> anyhow::Result<AsrTranscript> {
    let api_key = std::env::var("GEMINI_API_KEY")
        .map_err(|_| anyhow::anyhow!("GEMINI_API_KEY is not configured for shadow ASR"))?;
    let api_key = api_key.trim();
    if api_key.is_empty() {
        anyhow::bail!("GEMINI_API_KEY is empty for shadow ASR");
    }
    let bytes = tokio::fs::read(path).await?;
    transcribe_gemini_bytes(&config.voice.language, model, api_key, None, bytes).await
}

/// Transcribes downloaded audio through speechkit's Gemini backend.
///
/// The audio is decoded to samples here (speechkit's decoder, plus a
/// pure-Rust Opus decoder for Telegram voice notes) and handed to the
/// engine, which resamples to the backend's 16 kHz. The old
/// three-request Files API upload (start, finalize, delete) and its
/// best-effort cleanup are gone: one inline, stateless request.
/// `endpoint` overrides the API root for tests.
async fn transcribe_gemini_bytes(
    language: &str,
    model: &str,
    api_key: &str,
    endpoint: Option<&str>,
    bytes: Vec<u8>,
) -> anyhow::Result<AsrTranscript> {
    let language = language.to_string();
    let model = model.to_string();
    let api_key = api_key.to_string();
    let endpoint = endpoint.map(str::to_owned);
    // The engine blocks on the cloud runtime from its session thread,
    // so it runs on a blocking thread outside the async runtime.
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        transcribe_gemini_blocking(
            &bytes,
            &language,
            &model,
            &api_key,
            endpoint.as_deref(),
            handle,
        )
    })
    .await
    .map_err(|e| anyhow::anyhow!("Gemini ASR task failed: {e}"))?
}

fn transcribe_gemini_blocking(
    bytes: &[u8],
    language: &str,
    model: &str,
    api_key: &str,
    endpoint: Option<&str>,
    handle: tokio::runtime::Handle,
) -> anyhow::Result<AsrTranscript> {
    let audio = decode_audio_buffer(bytes)?;
    let mut config = GeminiTranscribeConfig::new(model, Arc::new(Secret::new(api_key.to_string())))
        .with_timeout(GEMINI_TRANSCRIBE_TIMEOUT);
    if let Some(endpoint) = endpoint {
        config = config.with_endpoint(endpoint);
    }
    let backend = GeminiTranscribe::new(config, CloudRuntime::from_handle(handle))
        .map_err(speechkit_error)?;
    let engine = AsrEngine::new(backend);
    let mut opts = AsrOptions::default();
    if let Some(code) = gemini_language_codes(language).into_iter().next() {
        opts = opts.with_language(code);
    }
    let transcript = engine
        .transcribe(&audio, opts, GEMINI_TOTAL_ASR_TIMEOUT)
        .map_err(|failure| speechkit_error(failure.error))?;
    let text = transcript.text();
    if text.is_empty() {
        anyhow::bail!("Gemini Transcribe returned no text output");
    }
    Ok(AsrTranscript {
        provider: "gemini".to_string(),
        model: model.to_string(),
        // speechkit does not expose the interaction id (and with
        // store=false there is nothing to look it up by either).
        request_id: None,
        text,
        segments: Vec::new(),
        raw_json: serde_json::json!({"engine": "speechkit"}),
    })
}

fn speechkit_error(error: SpeechError) -> anyhow::Error {
    match std::error::Error::source(&error) {
        Some(source) => anyhow::anyhow!("{error}: {source}"),
        None => anyhow::anyhow!("{error}"),
    }
}

/// Decodes downloaded audio to mono samples at its native rate: the
/// speechkit decoder for the formats it covers, and a pure-Rust Opus
/// decoder for Ogg/Opus voice notes it does not.
fn decode_audio_buffer(bytes: &[u8]) -> anyhow::Result<AudioBuffer> {
    match decode_audio(bytes, DecodeLimits::default()) {
        Ok(audio) => Ok(audio),
        Err(_error) if is_opus_in_ogg(bytes) => decode_opus_in_ogg(bytes),
        Err(error) => Err(speechkit_error(error)),
    }
}

fn is_opus_in_ogg(bytes: &[u8]) -> bool {
    bytes.starts_with(b"OggS") && bytes.windows(8).any(|window| window == b"OpusHead")
}

fn decode_opus_in_ogg(bytes: &[u8]) -> anyhow::Result<AudioBuffer> {
    use std::io::Cursor;

    let failed =
        |error: opus_pure::Error| anyhow::anyhow!("cannot decode Opus voice note: {error}");
    let mut reader = opus_pure::OggOpusReader::new(Cursor::new(bytes)).map_err(failed)?;
    let head = reader.head().clone();
    let channels = usize::from(head.channel_count).max(1);
    let mut decoder = head.decoder(48_000).map_err(failed)?;
    let mut trim = opus_pure::Trim::new(&head, 48_000, channels).map_err(failed)?;
    let mut block = vec![0.0_f32; opus_pure::MAX_PACKET_SAMPLES * channels];
    let mut mono = Vec::new();
    // The same 20-minute bound as speechkit's DecodeLimits::default().
    let max_frames = 48_000 * 20 * 60;
    for packet in reader.packets() {
        let packet = packet.map_err(failed)?;
        let decoded = decoder
            .decode(&packet.data, opus_pure::MAX_PACKET_SAMPLES, &mut block)
            .map_err(failed)?;
        let kept = trim.keep(&packet, &block[..decoded * channels]);
        #[expect(clippy::cast_precision_loss, reason = "channel counts are tiny")]
        let scale = 1.0 / channels as f32;
        for frame in kept.chunks_exact(channels) {
            mono.push(frame.iter().sum::<f32>() * scale);
        }
        if mono.len() > max_frames {
            anyhow::bail!("the audio is longer than the 20 min limit");
        }
    }
    if mono.is_empty() {
        anyhow::bail!("cannot decode Opus voice note: no audio frames");
    }
    Ok(AudioBuffer::new(SampleRate::HZ_48000, mono))
}

fn gemini_language_codes(language: &str) -> Vec<String> {
    let language = language.trim();
    if language.is_empty() {
        return Vec::new();
    }
    let code = match language.to_ascii_lowercase().as_str() {
        "ru" => "ru-RU",
        "en" => "en-US",
        "uk" => "uk-UA",
        "be" => "be-BY",
        _ => language,
    };
    vec![code.to_string()]
}

/// Native staged Gemini follows the already existing source routing:
/// audio uses SpeechKit, a typed video note goes to Groq with the fallback
/// model even when shadow comparison is disabled. Other MIME fallbacks
/// remain outside the qualified stage (no synthetic reinterpretation).
#[cfg(feature = "turso-ops")]
pub(crate) fn staged_media_supported(
    config: &Config,
    media: &crate::features::voice::types::VoiceMedia,
) -> bool {
    staged_media_format_supported(config, media.kind, media.mime_type.as_deref())
}
#[cfg(feature = "turso-ops")]
pub(crate) fn staged_media_format_supported(
    config: &Config,
    kind: crate::features::voice::types::VoiceMediaKind,
    mime: Option<&str>,
) -> bool {
    use crate::features::voice::types::{VIDEO_NOTE_MIME_TYPE, VoiceMediaKind};
    if !config
        .voice
        .asr_provider
        .trim()
        .eq_ignore_ascii_case("gemini")
    {
        return true;
    }
    match kind {
        VoiceMediaKind::Voice | VoiceMediaKind::Audio => {
            mime.is_none_or(|m| m.starts_with("audio/") || m == "application/ogg")
        }
        // Historical SQL rows may have no MIME; the original downloader
        // assigns .mp4 by media kind in that case, also invoking Groq.
        VoiceMediaKind::VideoNote => {
            mime.is_none_or(|m| m == VIDEO_NOTE_MIME_TYPE)
                && !config.voice.asr_shadow_model.trim().is_empty()
        }
    }
}

fn shadow_audio_mime_type(filename: &str, mime_type: Option<&str>) -> Option<String> {
    if mime_type.is_some_and(|value| value.starts_with("audio/")) {
        return mime_type.map(ToOwned::to_owned);
    }
    match filename
        .rsplit_once('.')
        .map(|(_, suffix)| suffix.to_ascii_lowercase())
    {
        Some(suffix) if suffix == "ogg" || suffix == "oga" => Some("audio/ogg".to_string()),
        Some(suffix) if suffix == "opus" => Some("audio/opus".to_string()),
        Some(suffix) if suffix == "mp3" => Some("audio/mp3".to_string()),
        Some(suffix) if suffix == "m4a" => Some("audio/m4a".to_string()),
        Some(suffix) if suffix == "wav" => Some("audio/wav".to_string()),
        Some(suffix) if suffix == "flac" => Some("audio/flac".to_string()),
        Some(suffix) if suffix == "webm" => Some("audio/webm".to_string()),
        _ => None,
    }
}

#[derive(Debug, Deserialize, serde::Serialize)]
struct GroqTranscriptionResponse {
    text: String,
    #[serde(default)]
    segments: Vec<GroqSegment>,
    #[serde(default)]
    x_groq: Option<GroqRequestMeta>,
}

#[derive(Debug, Deserialize, serde::Serialize)]
struct GroqSegment {
    #[serde(default)]
    start: f32,
    #[serde(default)]
    end: f32,
    #[serde(default)]
    text: String,
}

#[derive(Debug, Deserialize, serde::Serialize)]
struct GroqRequestMeta {
    id: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{Json, Router, body::Bytes, extract::State, http::HeaderMap, routing::post};
    use serde_json::json;

    use super::*;

    #[derive(Debug)]
    struct CapturedRequest {
        authorization: Option<String>,
        content_type: Option<String>,
        body: Bytes,
    }

    async fn mock_groq_transcription(
        State(captured): State<Arc<Mutex<Option<CapturedRequest>>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Json<serde_json::Value> {
        *captured.lock().unwrap() = Some(CapturedRequest {
            authorization: headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            content_type: headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            body,
        });

        Json(json!({
            "text": " Привет, мир ",
            "segments": [{
                "start": 0.0,
                "end": 1.25,
                "text": " Привет, мир "
            }],
            "x_groq": { "id": "req_mock_123" }
        }))
    }

    #[tokio::test]
    async fn groq_asr_multipart_request_contains_required_wire_fields() {
        let captured = Arc::new(Mutex::new(None));
        let app = Router::new()
            .route("/audio/transcriptions", post(mock_groq_transcription))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let audio_bytes = b"mock-opus-audio\0bytes";
        let audio_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(audio_file.path(), audio_bytes).unwrap();
        let endpoint = format!("http://{address}/audio/transcriptions");

        let transcript = transcribe_groq_audio(GroqTranscriptionRequest {
            path: audio_file.path(),
            filename: "voice-message.ogg",
            mime_type: Some("audio/ogg"),
            api_key: "test-groq-key",
            model: "whisper-large-v3-turbo",
            language: "ru",
            temperature: 0.0,
            endpoint: &endpoint,
        })
        .await
        .unwrap();

        let request = captured.lock().unwrap().take().unwrap();
        server.abort();

        assert_eq!(
            request.authorization.as_deref(),
            Some("Bearer test-groq-key")
        );
        assert!(
            request
                .content_type
                .as_deref()
                .is_some_and(|value| value.starts_with("multipart/form-data; boundary="))
        );

        let body = String::from_utf8_lossy(&request.body);
        assert!(body.contains("name=\"model\"\r\n\r\nwhisper-large-v3-turbo"));
        assert!(body.contains("name=\"response_format\"\r\n\r\nverbose_json"));
        assert!(body.contains("name=\"language\"\r\n\r\nru"));
        assert!(body.contains("name=\"timestamp_granularities[]\"\r\n\r\nsegment"));
        assert!(body.contains("name=\"file\"; filename=\"voice-message.ogg\""));
        assert!(
            request
                .body
                .windows(audio_bytes.len())
                .any(|bytes| bytes == audio_bytes)
        );

        assert_eq!(transcript.provider, "groq");
        assert_eq!(transcript.model, "whisper-large-v3-turbo");
        assert_eq!(transcript.request_id.as_deref(), Some("req_mock_123"));
        assert_eq!(transcript.text, "Привет, мир");
        assert_eq!(
            transcript.segments,
            vec![AsrSegment {
                start_sec: 0.0,
                end_sec: 1.25,
                text: "Привет, мир".to_string(),
            }]
        );
        assert_eq!(transcript.raw_json["x_groq"]["id"], "req_mock_123");
    }

    async fn mock_gemini_interaction(
        State(captured): State<Arc<Mutex<Option<CapturedRequest>>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Json<serde_json::Value> {
        *captured.lock().unwrap() = Some(CapturedRequest {
            authorization: headers
                .get("x-goog-api-key")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            content_type: headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            body,
        });
        Json(json!({
            "status": "completed",
            "steps": [{"type": "model_output", "content": [{"type": "text", "text": "Привет, мир"}]}],
        }))
    }

    #[tokio::test]
    async fn gemini_asr_goes_through_speechkit_interactions() {
        let captured = Arc::new(Mutex::new(None::<CapturedRequest>));
        let app = Router::new()
            .route("/v1beta/interactions", post(mock_gemini_interaction))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tone: Vec<f32> = (0..8_000).map(|i| 0.1 * (i as f32 * 0.17).sin()).collect();
        let wav =
            speechkit::audio::encode_wav(&AudioBuffer::new(speechkit::SampleRate::HZ_16000, tone))
                .unwrap();
        let endpoint = format!("http://{address}/v1beta");

        let transcript = transcribe_gemini_bytes(
            "ru",
            "gemini-3.5-transcribe",
            "test-gemini-key",
            Some(&endpoint),
            wav,
        )
        .await
        .unwrap();

        let request = captured.lock().unwrap().take().unwrap();
        server.abort();

        assert_eq!(request.authorization.as_deref(), Some("test-gemini-key"));
        let body = String::from_utf8_lossy(&request.body);
        assert!(body.contains("\"store\":false"), "{body}");
        assert!(body.contains("gemini-3.5-transcribe"), "{body}");
        assert!(body.contains("ru-RU"), "{body}");
        assert_eq!(transcript.provider, "gemini");
        assert_eq!(transcript.model, "gemini-3.5-transcribe");
        assert_eq!(transcript.text, "Привет, мир");
        assert!(transcript.segments.is_empty());
        assert!(transcript.request_id.is_none());
    }

    #[test]
    fn opus_voice_notes_decode_to_mono_samples() {
        use opus_pure::{Application, MAX_PACKET_BYTES, OggOpusWriter, OpusEncoder, OpusHead};

        let (rate, frame) = (48_000, 960);
        let pcm: Vec<f32> = (0..rate / 2)
            .map(|i| 0.25 * (i as f32 * 440.0 * std::f32::consts::TAU / rate as f32).sin())
            .collect();
        let mut encoder = OpusEncoder::new(rate, 1, Application::Audio).unwrap();
        let head = OpusHead::for_encoder(&encoder, u32::try_from(rate).unwrap());
        let mut writer = OggOpusWriter::new(Vec::new(), head).unwrap();
        let mut packet = vec![0_u8; MAX_PACKET_BYTES];
        for block in pcm.chunks_exact(frame) {
            let n = encoder.encode(block, frame, &mut packet).unwrap();
            writer.write_packet(&packet[..n]).unwrap();
        }
        let encoded = writer.finish().unwrap();

        let audio = decode_audio_buffer(&encoded).unwrap();
        assert_eq!(audio.sample_rate, speechkit::SampleRate::HZ_48000);
        assert!(
            audio.samples.len() > 20_000,
            "{} samples",
            audio.samples.len()
        );
        let energy: f32 =
            audio.samples.iter().map(|s| s * s).sum::<f32>() / audio.samples.len() as f32;
        assert!(energy.sqrt() > 0.05, "rms {energy}");
    }

    #[test]
    fn shadow_audio_mime_type_rejects_video_and_infers_audio_suffix() {
        assert_eq!(
            shadow_audio_mime_type("telegram-voice.oga", None).as_deref(),
            Some("audio/ogg")
        );
        assert_eq!(
            shadow_audio_mime_type("telegram-video.mp4", Some("video/mp4")),
            None
        );
        assert_eq!(
            shadow_audio_mime_type("telegram-audio.bin", Some("audio/mpeg")).as_deref(),
            Some("audio/mpeg")
        );
    }

    #[cfg(feature = "turso-ops")]
    #[test]
    fn staged_gemini_manual_video_gate_is_typed_and_requires_fallback_model() {
        use crate::features::voice::types::VoiceMediaKind::*;
        let mut cfg = crate::config::test_config();
        cfg.voice.asr_provider = "gemini".into();
        cfg.voice.asr_shadow_enabled = false;
        cfg.voice.asr_shadow_model = "fixture-groq-model".into();
        for (kind, mime, expected) in [
            (VideoNote, Some("video/mp4"), true),
            (VideoNote, None, true),
            (VideoNote, Some("video/webm"), false),
            (VideoNote, Some("audio/mp4"), false),
            (Audio, Some("audio/mp4"), true),
            (Audio, Some("video/mp4"), false),
            (Voice, Some("application/ogg"), true),
            (Voice, Some("application/octet-stream"), false),
        ] {
            assert_eq!(
                staged_media_format_supported(&cfg, kind, mime),
                expected,
                "{kind:?} {mime:?}"
            );
        }
        cfg.voice.asr_shadow_model = " ".into();
        assert!(!staged_media_format_supported(
            &cfg,
            VideoNote,
            Some("video/mp4")
        ));
        assert!(staged_media_format_supported(
            &cfg,
            Audio,
            Some("audio/wav")
        ));
    }

    #[test]
    fn gemini_language_codes_map_project_language_to_bcp47() {
        assert_eq!(gemini_language_codes("ru"), vec!["ru-RU"]);
        assert_eq!(gemini_language_codes(""), Vec::<String>::new());
        assert_eq!(gemini_language_codes("en-US"), vec!["en-US"]);
    }

    #[test]
    fn dual_mode_uses_the_other_asr_provider_as_shadow() {
        assert_eq!(shadow_provider_for("gemini"), Some("groq"));
        assert_eq!(shadow_provider_for("groq"), Some("gemini"));
        assert_eq!(shadow_provider_for("unknown"), None);
    }
}
