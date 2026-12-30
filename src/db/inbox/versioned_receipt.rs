//! Read-only Native79 versioned inbox data facts. Not an admission, replay,
//! owner, or transport capability. The caller supplies its existing connection
//! (or transaction); this module opens no file, writes no row and consumes no
//! attempt. The original owner generation is historical provenance, not the
//! current owner. Legacy all-NULL rows remain explicitly unqualified.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StoredReceiptEvidence {
    LegacyUnqualified,
    VersionedShape {
        lineage: String,
        epoch: i64,
        original_generation: i64,
        chat: i64,
        disposition: StoredDisposition,
    },
}
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StoredDisposition {
    Pinned(i64),
    ExplicitDisabled,
}
#[derive(sqlx::FromRow)]
pub(crate) struct ProvenanceColumns {
    admission_version: Option<i16>,
    source_lineage_id: Option<String>,
    source_epoch: Option<i64>,
    admitted_owner_generation: Option<i64>,
    admitted_chat_id: Option<i64>,
    rule_disposition: Option<String>,
    admitted_rule_revision_id: Option<i64>,
    rule_disposition_reason: Option<String>,
}
impl ProvenanceColumns {
    pub(crate) fn decode(self) -> anyhow::Result<StoredReceiptEvidence> {
        let Self {
            admission_version,
            source_lineage_id,
            source_epoch,
            admitted_owner_generation,
            admitted_chat_id,
            rule_disposition,
            admitted_rule_revision_id,
            rule_disposition_reason,
        } = self;
        if admission_version.is_none() {
            anyhow::ensure!(
                source_lineage_id.is_none()
                    && source_epoch.is_none()
                    && admitted_owner_generation.is_none()
                    && admitted_chat_id.is_none()
                    && rule_disposition.is_none()
                    && admitted_rule_revision_id.is_none()
                    && rule_disposition_reason.is_none(),
                "partial legacy provenance"
            );
            return Ok(StoredReceiptEvidence::LegacyUnqualified);
        }
        anyhow::ensure!(
            admission_version == Some(1),
            "unsupported provenance version"
        );
        let (Some(lineage), Some(epoch), Some(original_generation), Some(chat)) = (
            source_lineage_id,
            source_epoch,
            admitted_owner_generation,
            admitted_chat_id,
        ) else {
            anyhow::bail!("incomplete provenance fields")
        };
        anyhow::ensure!(
            !lineage.is_empty() && epoch > 0 && original_generation > 0,
            "invalid provenance fields"
        );
        let disposition = match (
            rule_disposition.as_deref(),
            admitted_rule_revision_id,
            rule_disposition_reason.as_deref(),
        ) {
            (Some("pinned"), Some(revision), None) if revision > 0 => {
                StoredDisposition::Pinned(revision)
            }
            (Some("authoritative_disabled"), None, Some("rules_disabled")) => {
                StoredDisposition::ExplicitDisabled
            }
            _ => anyhow::bail!("invalid rule disposition shape"),
        };
        Ok(StoredReceiptEvidence::VersionedShape {
            lineage,
            epoch,
            original_generation,
            chat,
            disposition,
        })
    }
}

#[cfg(feature = "turso-ops")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArchiveStatus {
    Pending,
    Done,
    Dead,
}

#[cfg(feature = "turso-ops")]
impl ArchiveStatus {
    pub(crate) fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Dead)
    }
}

/// Archive lifecycle only: terminal archival status says nothing about rule
/// completion or transport acknowledgement. Keep exact stored clock strings.
#[cfg(feature = "turso-ops")]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ArchiveLifecycle {
    pub(crate) status: ArchiveStatus,
    pub(crate) attempts: i32,
    pub(crate) last_error: Option<String>,
    pub(crate) processed_at: Option<String>,
}

#[cfg(feature = "turso-ops")]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct StoredNativeReceipt {
    pub(crate) bot_id: i64,
    pub(crate) update_id: i64,
    pub(crate) kind: String,
    // Preserve the exact canonical storage TEXT as well as a parsed value.
    // Neither this parser nor these fields classify a Telegram actor/scope.
    pub(crate) payload_text: String,
    pub(crate) payload: serde_json::Value,
    pub(crate) received_at: String,
    pub(crate) archive: ArchiveLifecycle,
    pub(crate) evidence: StoredReceiptEvidence,
}

/// Read one exact key from an existing versioned inbox storage connection.
/// Missing row is None; missing versioned columns or invalid row values are errors,
/// never a reason to create a table, repair data or fall back to another DB.
/// This is not a full catalogue verifier. Uncommitted transaction rows are
/// readable here but are not durable proof.
#[cfg(feature = "turso-ops")]
pub(crate) async fn read_native_receipt_on(
    conn: &turso::Connection,
    bot_id: i64,
    update_id: i64,
) -> anyhow::Result<Option<StoredNativeReceipt>> {
    use crate::db::turso_time::canonical_imported_timestamp;
    use anyhow::ensure;
    let mut rows = conn.query("SELECT bot_id,update_id,kind,payload,status,attempts,last_error,received_at,processed_at,admission_version,source_lineage_id,source_epoch,admitted_owner_generation,admitted_chat_id,rule_disposition,admitted_rule_revision_id,rule_disposition_reason FROM telegram_update_inbox WHERE bot_id=?1 AND update_id=?2", (bot_id,update_id)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let kind: String = row.get(2)?;
    ensure!(
        matches!(
            kind.as_str(),
            "message"
                | "edited_message"
                | "message_reaction"
                | "message_reaction_count"
                | "chat_member"
        ),
        "unsupported stored inbox kind"
    );
    let payload_text: String = row.get(3)?;
    let payload = serde_json::from_str(&payload_text)
        .map_err(|_| anyhow::anyhow!("invalid stored inbox JSON"))?;
    let status = match row.get::<String>(4)?.as_str() {
        "pending" => ArchiveStatus::Pending,
        "done" => ArchiveStatus::Done,
        "dead" => ArchiveStatus::Dead,
        _ => anyhow::bail!("invalid stored archive status"),
    };
    let attempts = i32::try_from(row.get::<i64>(5)?)
        .map_err(|_| anyhow::anyhow!("invalid stored archive attempts"))?;
    ensure!(attempts >= 0, "negative stored archive attempts");
    let received_at: String = row.get(7)?;
    let processed_at: Option<String> = row.get(8)?;
    ensure!(
        canonical_imported_timestamp(&received_at)
            && processed_at
                .as_deref()
                .is_none_or(canonical_imported_timestamp),
        "invalid stored archive clock"
    );
    let evidence = ProvenanceColumns {
        admission_version: row.get::<Option<i64>>(9)?.map(i16::try_from).transpose()?,
        source_lineage_id: row.get(10)?,
        source_epoch: row.get(11)?,
        admitted_owner_generation: row.get(12)?,
        admitted_chat_id: row.get(13)?,
        rule_disposition: row.get(14)?,
        admitted_rule_revision_id: row.get(15)?,
        rule_disposition_reason: row.get(16)?,
    }
    .decode()?;
    ensure!(
        row.get::<i64>(0)? == bot_id
            && row.get::<i64>(1)? == update_id
            && rows.next().await?.is_none(),
        "stored receipt key mismatch"
    );
    Ok(Some(StoredNativeReceipt {
        bot_id,
        update_id,
        kind,
        payload_text,
        payload,
        received_at,
        archive: ArchiveLifecycle {
            status,
            attempts,
            last_error: row.get(6)?,
            processed_at,
        },
        evidence,
    }))
}
