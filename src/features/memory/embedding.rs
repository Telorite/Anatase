use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::{config::Config, http};

pub const EMBEDDINGGEMMA2_DIMENSIONS: usize = 512;
pub const CHAT_EMBEDDING_DIMENSIONS: usize = EMBEDDINGGEMMA2_DIMENSIONS;
pub const EMBEDDINGGEMMA2_MODEL_ID: &str =
    "onnx-community/embeddinggemma-2-ONNX@daa72c51243991dfcaf9f9137d2c573d8f7790c0:q4";

pub const EMBEDDINGGEMMA2_CLASSIFICATION_PREFIX: &str = "task: classification | query: ";
pub const EMBEDDINGGEMMA2_RAG_QUERY_PREFIX: &str = "task: search result | query: ";
pub const EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX: &str = "title: none | text: ";

#[derive(Serialize)]
struct EmbedRequest<'a> {
    inputs: &'a str,
    truncate: bool,
}

#[derive(Serialize)]
struct EmbedImageRequest<'a> {
    image_base64: &'a str,
}

#[derive(Serialize)]
struct EmbedBatchRequest<'a> {
    inputs: &'a [String],
    truncate: bool,
}

enum EmbedResponse {
    Single(Vec<f32>),
    Batch(Vec<Vec<f32>>),
}

// serde_json arbitrary_precision represents decimal/exponent tokens as
// private maps when serde's derived untagged enum buffers deserialize_any.
// Select the actual JSON array shape before decoding numbers instead.
// Preserve the old non-arbitrary_precision Content number conversion:
// fitting unsigned/signed integer -> f32, other JSON number -> f64 -> f32.
// Direct typed f32 parsing with float_roundtrip can round differently.
fn embedding_number(raw: &serde_json::value::RawValue) -> serde_json::Result<f32> {
    let token = raw.get();
    if !matches!(token.as_bytes().first(), Some(b'-' | b'0'..=b'9')) {
        return Err(<serde_json::Error as serde::de::Error>::custom(
            "embedding component must be a JSON number",
        ));
    }
    // RawValue has already validated the JSON syntax. In particular -0
    // must keep its sign, as in serde_json's old deserialize_any parser.
    if !token.contains(['.', 'e', 'E']) && token != "-0" {
        if token.starts_with('-') {
            if let Ok(value) = token.parse::<i64>() {
                return Ok(value as f32);
            }
        } else if let Ok(value) = token.parse::<u64>() {
            return Ok(value as f32);
        }
    }
    Ok(serde_json::from_str::<f64>(token)? as f32)
}

fn embedding_row(values: Vec<&serde_json::value::RawValue>) -> serde_json::Result<Vec<f32>> {
    values.into_iter().map(embedding_number).collect()
}

fn decode_embedding_response(json: &str) -> serde_json::Result<EmbedResponse> {
    let values: Vec<&serde_json::value::RawValue> = serde_json::from_str(json)?;
    // Empty arrays still choose Single, as the original untagged variant
    // order did. A heterogeneous array cannot fit either shape.
    if values
        .first()
        .is_some_and(|value| value.get().starts_with('['))
    {
        Ok(EmbedResponse::Batch(
            values
                .into_iter()
                .map(|value| embedding_row(serde_json::from_str(value.get())?))
                .collect::<serde_json::Result<_>>()?,
        ))
    } else {
        Ok(EmbedResponse::Single(embedding_row(values)?))
    }
}

impl<'de> Deserialize<'de> for EmbedResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Keep reqwest's existing .json() decode/error contract and reject
        // actual object/string/null components, including serde's private
        // number sentinel encoded as a wire object.
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        decode_embedding_response(raw.get()).map_err(serde::de::Error::custom)
    }
}

pub async fn embed_classification_text(config: &Config, text: &str) -> anyhow::Result<Vec<f32>> {
    embed_text_with_prefix(config, EMBEDDINGGEMMA2_CLASSIFICATION_PREFIX, text).await
}

pub async fn embed_rag_query(config: &Config, text: &str) -> anyhow::Result<Vec<f32>> {
    embed_text_with_prefix(config, EMBEDDINGGEMMA2_RAG_QUERY_PREFIX, text).await
}

pub async fn embed_rag_document(config: &Config, text: &str) -> anyhow::Result<Vec<f32>> {
    embed_text_with_prefix(config, EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX, text).await
}

pub async fn embed_profile_image(config: &Config, image_base64: &str) -> anyhow::Result<Vec<f32>> {
    let embedding = http::client(Duration::from_secs(config.rag_embedding_timeout_sec))?
        .post(format!(
            "{}/embed-image",
            config.rag_embedding_url.trim_end_matches('/')
        ))
        .json(&EmbedImageRequest { image_base64 })
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<f32>>()
        .await?;
    validate_embedding(&embedding)?;
    Ok(embedding)
}

async fn embed_text_with_prefix(
    config: &Config,
    prefix: &str,
    text: &str,
) -> anyhow::Result<Vec<f32>> {
    let input = format!("{prefix}{text}");
    let embedding = embed_text_at(
        &config.rag_embedding_url,
        config.rag_embedding_timeout_sec,
        &input,
    )
    .await?;
    tracing::info!(
        model = %config.rag_embedding_model,
        dimensions = embedding.len(),
        "RAG embedding completed"
    );
    Ok(embedding)
}

pub async fn embed_text_at(
    embedding_url: &str,
    timeout_sec: u64,
    text: &str,
) -> anyhow::Result<Vec<f32>> {
    let started = Instant::now();
    let response = http::client(Duration::from_secs(timeout_sec))?
        .post(format!("{}/embed", embedding_url.trim_end_matches('/')))
        .json(&EmbedRequest {
            inputs: text,
            truncate: true,
        })
        .send()
        .await?
        .error_for_status()?
        .json::<EmbedResponse>()
        .await?;

    let embedding = match response {
        EmbedResponse::Single(values) => values,
        EmbedResponse::Batch(mut rows) if rows.len() == 1 => rows.remove(0),
        EmbedResponse::Batch(rows) => {
            anyhow::bail!(
                "embedding service returned {} rows for one input",
                rows.len()
            )
        }
    };
    validate_embedding(&embedding)?;
    tracing::debug!(
        dimensions = embedding.len(),
        latency_ms = started.elapsed().as_millis(),
        "query embedding completed"
    );
    Ok(embedding)
}

pub async fn embed_chat_query_at(
    embedding_url: &str,
    timeout_sec: u64,
    model: &str,
    query_prefix: &str,
    text: &str,
) -> anyhow::Result<Vec<f32>> {
    let input = format!("{query_prefix}{text}");
    anyhow::ensure!(
        model == EMBEDDINGGEMMA2_MODEL_ID,
        "chat retrieval embedding model must match the pinned EmbeddingGemma 2 encoder"
    );
    let embedding = embed_text_at(embedding_url, timeout_sec, &input).await?;
    validate_embedding_dimensions(&embedding, CHAT_EMBEDDING_DIMENSIONS)?;
    Ok(embedding)
}

pub async fn embed_chat_documents_batch(
    config: &Config,
    texts: &[&str],
) -> anyhow::Result<Vec<Vec<f32>>> {
    embed_chat_documents_batch_using(config, texts, None).await
}

/// Shared document-provider contract. A staged loopback owner can provide
/// its strict no-proxy/no-redirect client without changing JSON or validation.
pub(crate) async fn embed_chat_documents_batch_using(
    config: &Config,
    texts: &[&str],
    client: Option<&reqwest::Client>,
) -> anyhow::Result<Vec<Vec<f32>>> {
    if texts.is_empty() {
        return Ok(Vec::new());
    }

    let inputs = texts
        .iter()
        .map(|text| format!("{}{text}", config.chat_retrieval_embedding_document_prefix))
        .collect::<Vec<_>>();
    anyhow::ensure!(
        config.chat_retrieval_embedding_model == EMBEDDINGGEMMA2_MODEL_ID,
        "chat retrieval embedding model must match the pinned EmbeddingGemma 2 encoder"
    );
    let owned;
    let client = if let Some(client) = client {
        client
    } else {
        owned = http::client(Duration::from_secs(
            config.chat_retrieval_embedding_timeout_sec,
        ))?;
        &owned
    };
    let embeddings =
        embed_texts_using(client, &config.chat_retrieval_embedding_url, &inputs).await?;
    for embedding in &embeddings {
        validate_embedding_dimensions(embedding, CHAT_EMBEDDING_DIMENSIONS)?;
        // Both PostgreSQL cosine search and exact native Gemma2 publication
        // require nonzero vectors. Do not mark an unsearchable vector ready.
        anyhow::ensure!(
            embedding.iter().any(|value| *value != 0.0),
            "chat document embedding has zero norm"
        );
    }
    Ok(embeddings)
}

pub async fn embed_chat_queries_batch(
    config: &Config,
    texts: &[&str],
) -> anyhow::Result<Vec<Vec<f32>>> {
    if texts.is_empty() {
        return Ok(Vec::new());
    }
    anyhow::ensure!(
        config.chat_retrieval_embedding_model == EMBEDDINGGEMMA2_MODEL_ID,
        "chat retrieval embedding model must match the pinned EmbeddingGemma 2 encoder"
    );
    let inputs = texts
        .iter()
        .map(|text| format!("{}{text}", config.chat_retrieval_embedding_query_prefix))
        .collect::<Vec<_>>();
    let embeddings = embed_texts_at(
        &config.chat_retrieval_embedding_url,
        config.chat_retrieval_embedding_timeout_sec,
        &inputs,
    )
    .await?;
    for embedding in &embeddings {
        validate_embedding_dimensions(embedding, CHAT_EMBEDDING_DIMENSIONS)?;
    }
    Ok(embeddings)
}

pub async fn embed_texts_at(
    embedding_url: &str,
    timeout_sec: u64,
    inputs: &[String],
) -> anyhow::Result<Vec<Vec<f32>>> {
    anyhow::ensure!(!inputs.is_empty(), "embedding batch cannot be empty");
    let client = http::client(Duration::from_secs(timeout_sec))?;
    embed_texts_using(&client, embedding_url, inputs).await
}

async fn embed_texts_using(
    client: &reqwest::Client,
    embedding_url: &str,
    inputs: &[String],
) -> anyhow::Result<Vec<Vec<f32>>> {
    anyhow::ensure!(!inputs.is_empty(), "embedding batch cannot be empty");
    let response = client
        .post(format!("{}/embed", embedding_url.trim_end_matches('/')))
        .json(&EmbedBatchRequest {
            inputs,
            truncate: true,
        })
        .send()
        .await?
        .error_for_status()?
        .json::<EmbedResponse>()
        .await?;

    let embeddings = match response {
        EmbedResponse::Single(values) if inputs.len() == 1 => vec![values],
        EmbedResponse::Batch(values) => values,
        EmbedResponse::Single(values) => vec![values],
    };
    anyhow::ensure!(
        embeddings.len() == inputs.len(),
        "embedding service returned {} rows for {} inputs",
        embeddings.len(),
        inputs.len()
    );
    for embedding in &embeddings {
        validate_embedding(embedding)?;
    }
    Ok(embeddings)
}

pub fn pgvector_literal(values: &[f32]) -> anyhow::Result<String> {
    validate_embedding_dimensions(values, EMBEDDINGGEMMA2_DIMENSIONS)?;
    pgvector_literal_unchecked(values)
}

pub fn pgvector_literal_for_dimensions(
    values: &[f32],
    dimensions: usize,
) -> anyhow::Result<String> {
    validate_embedding_dimensions(values, dimensions)?;
    pgvector_literal_unchecked(values)
}

fn pgvector_literal_unchecked(values: &[f32]) -> anyhow::Result<String> {
    let body = values
        .iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!("[{body}]"))
}

fn validate_embedding(values: &[f32]) -> anyhow::Result<()> {
    validate_embedding_dimensions(values, EMBEDDINGGEMMA2_DIMENSIONS)
}

fn validate_embedding_dimensions(values: &[f32], dimensions: usize) -> anyhow::Result<()> {
    if values.len() != dimensions {
        anyhow::bail!(
            "unexpected embedding dimensions: expected {}, got {}",
            dimensions,
            values.len()
        );
    }
    if values.iter().any(|value| !value.is_finite()) {
        anyhow::bail!("embedding contains a non-finite value");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedding_response_preserves_legacy_bits_under_json_feature_unification() {
        // Independently measured with serde_json 1.0.157, float_roundtrip,
        // preserve_order and raw_value, before arbitrary_precision was
        // unified by the optional migration core. Values on either side of
        // a binary32 midpoint also protect the old f64 intermediate.
        let cases: &[(&str, &[u32])] = &[
            ("[]", &[]),
            ("[1,2,-3]", &[1065353216, 1073741824, 3225419776]),
            ("[0.25,-0.5]", &[1048576000, 3204448256]),
            ("[-0,0,-0.0,-0e0]", &[2147483648, 0, 2147483648, 2147483648]),
            (
                "[16777217,16777219,9007199254740993,18446744073709551615,-9223372036854775808,-9223372036854775809,18446744073709551616]",
                &[
                    1266679808, 1266679810, 1509949440, 1602224128, 3741319168, 3741319168,
                    1602224128,
                ],
            ),
            (
                "[1.0000000596046448,1.000000059604644775390625,1.000000059604644775390626,1.0000001788139343]",
                &[1065353216, 1065353216, 1065353216, 1065353218],
            ),
            (
                "[3.4028234663852886e38,3.5e38,1e-46,1e-45,1e-400,-1e-400]",
                &[2139095039, 2139095040, 0, 1, 0, 2147483648],
            ),
            ("[ 0.25 , 1 ]", &[1048576000, 1065353216]),
        ];
        for (json, expected) in cases {
            let EmbedResponse::Single(values) = serde_json::from_str(json).unwrap() else {
                panic!("expected single embedding");
            };
            assert_eq!(
                values.into_iter().map(f32::to_bits).collect::<Vec<_>>(),
                *expected
            );
        }
        let cases: &[(&str, &[&[u32]])] = &[
            ("[[]]", &[&[]]),
            (
                "[[0.25,1],[2,3e-4]]",
                &[&[1048576000, 1065353216], &[1073741824, 966609234]],
            ),
            (" [ [ 0.25 ], [ -0 ] ] ", &[&[1048576000], &[2147483648]]),
        ];
        for (json, expected) in cases {
            let EmbedResponse::Batch(values) = serde_json::from_str(json).unwrap() else {
                panic!("expected batch embedding");
            };
            let bits = values
                .into_iter()
                .map(|row| row.into_iter().map(f32::to_bits).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            assert_eq!(
                bits,
                expected.iter().map(|row| row.to_vec()).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn embedding_response_rejects_non_numeric_and_mixed_shapes() {
        for json in [
            "[1e309]",
            "[1e]",
            "[NaN]",
            "[Infinity]",
            "[01]",
            "[+1]",
            "[1,]",
            "[1,[2]]",
            "[[1],2]",
            "[[[1]]]",
            "[null]",
            "[true]",
            r#"["0.25"]"#,
            "{}",
            "null",
            "1",
            "[] trailing",
            r#"[{"$serde_json::private::Number":"0.25"}]"#,
            r#"[[{"$serde_json::private::Number":"0.25"}]]"#,
        ] {
            assert!(
                serde_json::from_str::<EmbedResponse>(json).is_err(),
                "{json}"
            );
        }
        // Numeric response shape is distinct from the existing embedding
        // validity contract: finite values and exact dimensions are still
        // verified afterwards, not silently clamped during decoding.
        let EmbedResponse::Single(values) = serde_json::from_str("[3.5e38]").unwrap() else {
            panic!("expected single embedding")
        };
        assert!(validate_embedding_dimensions(&values, 1).is_err());
    }

    #[tokio::test]
    async fn chat_document_zero_norm_does_not_change_generic_embedding_contract() {
        use axum::{Json, Router, routing::post};
        use serde_json::{Value, json};
        async fn zero(Json(body): Json<Value>) -> Json<Value> {
            assert_eq!(body["truncate"], true);
            let inputs = body["inputs"].as_array().unwrap();
            assert_eq!(inputs.len(), 1);
            let actual = inputs[0].as_str().unwrap();
            assert!(
                actual == format!("{EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX}fixture")
                    || actual == "generic fixture"
            );
            Json(json!([vec![0.0f32; EMBEDDINGGEMMA2_DIMENSIONS]]))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route("/embed", post(zero));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let mut cfg = crate::config::test_config();
        cfg.chat_retrieval_embedding_url = url.clone();
        cfg.chat_retrieval_embedding_model = EMBEDDINGGEMMA2_MODEL_ID.into();
        cfg.chat_retrieval_embedding_document_prefix = EMBEDDINGGEMMA2_RAG_DOCUMENT_PREFIX.into();
        let invalid = embed_chat_documents_batch_using(&cfg, &["fixture"], Some(&client))
            .await
            .unwrap_err();
        assert!(format!("{invalid:#}").contains("zero norm"));
        assert_eq!(
            embed_texts_using(&client, &url, &["generic fixture".into()])
                .await
                .unwrap(),
            vec![vec![0.0f32; EMBEDDINGGEMMA2_DIMENSIONS]]
        );
        assert!(pgvector_literal(&vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS]).is_ok());
        task.abort();
    }

    #[test]
    fn pgvector_literal_requires_embeddinggemma2_dimensions() {
        let error = pgvector_literal(&[0.1, 0.2]).unwrap_err();
        assert!(error.to_string().contains("expected 512"));
    }

    #[test]
    fn pgvector_literal_rejects_non_finite_values() {
        let mut values = vec![0.0; EMBEDDINGGEMMA2_DIMENSIONS];
        values[4] = f32::NAN;
        assert!(pgvector_literal(&values).is_err());
    }

    #[test]
    fn pgvector_literal_formats_valid_vector() {
        let values = vec![0.25; EMBEDDINGGEMMA2_DIMENSIONS];
        let literal = pgvector_literal(&values).unwrap();
        assert!(literal.starts_with("[0.25,0.25"));
        assert!(literal.ends_with(']'));
    }

    #[test]
    fn chat_pgvector_literal_accepts_full_embedding_dimensions() {
        let literal = pgvector_literal_for_dimensions(
            &vec![0.25; CHAT_EMBEDDING_DIMENSIONS],
            CHAT_EMBEDDING_DIMENSIONS,
        )
        .unwrap();
        assert!(literal.starts_with("[0.25,0.25"));
        assert!(literal.ends_with(']'));
    }
}
