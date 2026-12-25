use super::*;
use teloxide_url::Source;

/// Owns the SQL write boundary for URL evidence materialization.
pub(super) struct UrlEvidenceStore;

impl UrlEvidenceStore {
    pub(super) async fn materialize(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        message: &Message,
        qr_urls: Option<&[QrUrlEvidence]>,
    ) -> anyhow::Result<usize> {
        materialize_message_url_evidence(tx, message, qr_urls).await
    }
}

async fn materialize_message_url_evidence(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    message: &Message,
    qr_urls: Option<&[QrUrlEvidence]>,
) -> anyhow::Result<usize> {
    let rows = project_rows(message, qr_urls)?;

    let mut delete = sqlx::query(
        "delete from public.telegram_message_url_evidence where chat_id = $1 and message_id = $2 and parser_version <= $3",
    );
    if qr_urls.is_none() {
        delete = sqlx::query(
            "delete from public.telegram_message_url_evidence where chat_id = $1 and message_id = $2 and parser_version <= $3 and (parser_version < $3 or source <> 'qr')",
        );
    }
    delete
        .bind(message.chat.id.0)
        .bind(message.id.0)
        .bind(URL_EVIDENCE_PARSER_VERSION)
        .execute(&mut **tx)
        .await?;

    if !rows.is_empty() {
        let count = rows.len();
        sqlx::query(
            r#"insert into public.telegram_message_url_evidence
                (chat_id, message_id, parser_version, item_index, kind, source,
                 target_sha256, host, display_hint, privacy_sensitive, qr_relation)
               select $1, $2, $3, u.index, u.kind, u.source,
                      u.target_sha256, u.host, u.display_hint,
                      u.privacy_sensitive, u.qr_relation
               from unnest(
                   $4::smallint[], $5::text[], $6::text[], $7::text[],
                   $8::text[], $9::text[], $10::boolean[], $11::text[]
               ) as u(index, kind, source, target_sha256, host, display_hint,
                        privacy_sensitive, qr_relation)
               on conflict do nothing"#,
        )
        .bind(message.chat.id.0)
        .bind(message.id.0)
        .bind(URL_EVIDENCE_PARSER_VERSION)
        .bind(rows.iter().map(|row| row.index).collect::<Vec<_>>())
        .bind(rows.iter().map(|row| row.kind).collect::<Vec<_>>())
        .bind(rows.iter().map(|row| row.source).collect::<Vec<_>>())
        .bind(
            rows.iter()
                .map(|row| row.target_sha256.clone())
                .collect::<Vec<_>>(),
        )
        .bind(rows.iter().map(|row| row.host.clone()).collect::<Vec<_>>())
        .bind(
            rows.iter()
                .map(|row| row.display_hint.clone())
                .collect::<Vec<_>>(),
        )
        .bind(
            rows.iter()
                .map(|row| row.privacy_sensitive)
                .collect::<Vec<_>>(),
        )
        .bind(rows.iter().map(|row| row.qr_relation).collect::<Vec<_>>())
        .execute(&mut **tx)
        .await?;
        debug_assert_eq!(count, rows.len());
    }
    let qr_hashes: Vec<String> = sqlx::query_scalar(
        "select coalesce(array_agg(target_sha256::text order by item_index), array[]::text[]) from public.telegram_message_url_evidence where chat_id = $1 and message_id = $2 and parser_version = $3 and source = 'qr'",
    )
    .bind(message.chat.id.0)
    .bind(message.id.0)
    .bind(URL_EVIDENCE_PARSER_VERSION)
        .fetch_one(&mut **tx)
    .await?;
    let source_fingerprint = source_fingerprint(message, &qr_hashes)?;
    let total_count: i16 = sqlx::query_scalar(
        "select count(*)::smallint from public.telegram_message_url_evidence where chat_id = $1 and message_id = $2 and parser_version = $3",
    )
    .bind(message.chat.id.0)
    .bind(message.id.0)
    .bind(URL_EVIDENCE_PARSER_VERSION)
        .fetch_one(&mut **tx)
    .await?;
    sqlx::query(
        r#"insert into public.telegram_message_url_evidence_runs
              (chat_id, message_id, parser_version, source_fingerprint, target_count, processed_at)
           values ($1, $2, $3, $4, $5, now())
           on conflict (chat_id, message_id, parser_version) do update
             set source_fingerprint = excluded.source_fingerprint,
                 target_count = excluded.target_count,
                 processed_at = excluded.processed_at"#,
    )
    .bind(message.chat.id.0)
    .bind(message.id.0)
    .bind(URL_EVIDENCE_PARSER_VERSION)
    .bind(source_fingerprint)
    .bind(total_count)
    .execute(&mut **tx)
    .await?;
    Ok(usize::try_from(total_count)?)
}

/// Shared evidence projection: PostgreSQL and the staged native writer use
/// identical parser labels, redaction, ordering and hashing.
pub(super) fn project_rows(
    message: &Message,
    qr_urls: Option<&[QrUrlEvidence]>,
) -> anyhow::Result<Vec<EvidenceRow>> {
    let mut found = crate::telegram::url_targets::extract_message_evidence(message);
    let mut qr_relations = std::collections::HashMap::<String, &'static str>::new();
    if let Some(qr_urls) = qr_urls {
        for qr_url in qr_urls.iter().take(MAX_QR_URLS_PER_MESSAGE) {
            for mut url in teloxide_url::find_urls(&qr_url.target)
                .into_iter()
                .filter(|item| item.kind != teloxide_url::Kind::Email)
            {
                if found
                    .iter()
                    .filter(|item| item.source == Source::Qr)
                    .count()
                    >= MAX_QR_URLS_PER_MESSAGE
                {
                    break;
                }
                url.source = Source::Qr;
                let canonical_url = canonical_url_identity(&url.value);
                qr_relations.insert(canonical_url.clone(), qr_url.relation.as_str());
                if !found.iter().any(|known| {
                    known.source == Source::Qr
                        && canonical_url_identity(&known.value) == canonical_url
                }) {
                    found.push(url);
                }
            }
        }
    }
    found.truncate(teloxide_url::MAX_ITEMS + MAX_QR_URLS_PER_MESSAGE);
    let mut source_indices = std::collections::HashMap::<&'static str, usize>::new();
    found
        .iter()
        .map(|item| {
            let source = source_name(item.source);
            let index = source_indices.get(source).copied().unwrap_or_default();
            let row = encode(
                item,
                index,
                (item.source == Source::Qr)
                    .then(|| {
                        qr_relations
                            .get(&canonical_url_identity(&item.value))
                            .copied()
                    })
                    .flatten(),
            )?;
            *source_indices.entry(source).or_default() += 1;
            Ok(row)
        })
        .collect::<anyhow::Result<Vec<_>>>()
}
