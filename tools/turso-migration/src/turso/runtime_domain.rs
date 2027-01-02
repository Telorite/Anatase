//! Explicit opt-in runtime domains for native direct-final snapshots. This
//! supplements, not replaces, exact source catalog and native DDL gates.
use crate::model::{
    canonicalize_json_value, LogicalValue, SnapshotHeader, SnapshotRow, TableSchema,
};
use crate::native_schema::{NativeImportPolicy, NativeSchemaManifest};
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum NativeImportDomain {
    VoiceV1,
    ReactionV1,
    MembershipV1,
    ManualModerationV1,
    ArchiveCombinedV1,
    ArchiveDerivedStorageV1,
    SpamLabelV1,
    AuditActionStorageV1,
    CombinedDecisionStorageV1,
    CombinedDecisionAvatarReviewStorageV1,
    CombinedUrlV1,
    CombinedAskDispatchV1,
    AskDeliveryV2,
    AskStorageV1,
    VoiceV2LegacyUpgrade,
    CombinedQrGemma2V1,
    CoreIdentityStorageV1,
    ModerationReportsStorageV1,
    ReportDeliveryV2,
    AvatarStorageV1,
    ResearchStorageV1,
    UnifiedDataV1,
    Gemma2GenerationV2,
    UnifiedDataGemma2V2,
    UnifiedCompositeV2,
    UnifiedCompositeVoiceV3,
    UnifiedCompositeVoiceV3OrderedReactionsV1,
    UnifiedCompositeVoiceV3OrderedReactionsRulesV1,
    UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
}

impl NativeImportDomain {
    pub(crate) fn validate_header(
        self,
        header: &SnapshotHeader,
        manifest: &NativeSchemaManifest,
    ) -> Result<()> {
        match self {
            Self::VoiceV1
                if header.tables.len() == 1
                    && header.tables[0].name == "voice_transcription_jobs" =>
            {
                Ok(())
            }
            Self::ReactionV1 => validate_reaction_header(header, manifest),
            Self::MembershipV1 => validate_membership_header(header, manifest),
            Self::ArchiveCombinedV1 => validate_combined_archive_header(header, manifest),
            Self::ArchiveDerivedStorageV1 => validate_derived_storage_header(header, manifest),
            Self::SpamLabelV1 => validate_spam_label_header(header, manifest),
            Self::AuditActionStorageV1 => validate_audit_action_header(header, manifest),
            Self::CombinedDecisionStorageV1 => {
                validate_combined_decision_header(header, manifest, false)
            }
            Self::CombinedDecisionAvatarReviewStorageV1 => {
                validate_combined_decision_header(header, manifest, true)
            }
            Self::CombinedUrlV1 => validate_combined_url_header(header, manifest),
            Self::CombinedAskDispatchV1 => validate_combined_ask_dispatch_header(header, manifest),
            Self::AskDeliveryV2
                if manifest.evidence.import_policy == Some(NativeImportPolicy::AskDeliveryV2) =>
            {
                manifest.require_header(header)?;
                if header.tables.iter().any(|t| {
                    t.columns
                        .iter()
                        .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
                }) {
                    bail!("Ask delivery v2 timestamp source type drift");
                }
                Ok(())
            }
            Self::AskStorageV1 => validate_ask_storage_header(header, manifest),
            Self::VoiceV2LegacyUpgrade => validate_voice_v2_header(header, manifest),
            Self::CombinedQrGemma2V1 => validate_combined_qr_gemma2_header(header, manifest),
            Self::CoreIdentityStorageV1 => validate_core_identity_header(header, manifest),
            Self::ModerationReportsStorageV1 => {
                validate_moderation_reports_header(header, manifest)
            }
            Self::ReportDeliveryV2
                if manifest.evidence.import_policy
                    == Some(NativeImportPolicy::ReportDeliveryV2) =>
            {
                manifest.require_header(header)?;
                validate_remaining_storage_header(
                    header,
                    manifest,
                    &MODERATION_REPORTS_NAMES,
                    include_str!("../../real-schema/moderation_reports_v2_native.sql"),
                )
            }
            Self::AvatarStorageV1 => validate_remaining_storage_header(
                header,
                manifest,
                &AVATAR_NAMES,
                include_str!("../../real-schema/avatar_storage_snapshot_native.sql"),
            ),
            Self::ResearchStorageV1 => validate_remaining_storage_header(
                header,
                manifest,
                &RESEARCH_NAMES,
                include_str!("../../real-schema/research_storage_snapshot_native.sql"),
            ),
            Self::Gemma2GenerationV2 | Self::UnifiedDataGemma2V2
                if manifest.evidence.import_policy
                    == Some(if self == Self::Gemma2GenerationV2 {
                        NativeImportPolicy::Gemma2GenerationV2
                    } else {
                        NativeImportPolicy::UnifiedDataGemma2V2
                    }) =>
            {
                manifest.require_header(header)?;
                if header.tables.iter().any(|t| {
                    t.columns
                        .iter()
                        .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
                }) {
                    bail!("Gemma2 v2 timestamp source type drift");
                }
                Ok(())
            }
            Self::UnifiedCompositeV2
            | Self::UnifiedCompositeVoiceV3
            | Self::UnifiedCompositeVoiceV3OrderedReactionsV1
            | Self::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
            | Self::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
                if manifest.evidence.import_policy
                    == Some(match self {
                        Self::UnifiedCompositeVoiceV3 => {
                            NativeImportPolicy::UnifiedCompositeVoiceV3
                        }
                        Self::UnifiedCompositeVoiceV3OrderedReactionsV1 => {
                            NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1
                        }
                        Self::UnifiedCompositeVoiceV3OrderedReactionsRulesV1 => {
                            NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                        }
                        Self::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2 => NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
                        _ => NativeImportPolicy::UnifiedCompositeV2,
                    }) =>
            {
                manifest.require_header(header)?;
                if header.tables.iter().any(|t| {
                    t.columns
                        .iter()
                        .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
                }) {
                    bail!("composite source timestamp type drift");
                }
                Ok(())
            }
            Self::UnifiedDataV1
                if manifest.evidence.import_policy == Some(NativeImportPolicy::UnifiedDataV1) =>
            {
                manifest.require_header(header)?;
                if header.tables.iter().any(|t| {
                    t.columns
                        .iter()
                        .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
                }) {
                    bail!("unified source timestamp type drift");
                }
                Ok(())
            }
            Self::ManualModerationV1
                if manifest.evidence.import_policy
                    == Some(NativeImportPolicy::ManualModerationV1) =>
            {
                Ok(())
            }
            _ => bail!("native runtime domain selected for incompatible source table set"),
        }
    }
    pub(crate) fn validate_row(self, row: &SnapshotRow, table: &TableSchema) -> Result<()> {
        match self {
            Self::VoiceV1 => validate_voice(row),
            Self::ReactionV1 => validate_reaction(row),
            Self::MembershipV1 => validate_membership(row),
            Self::ManualModerationV1 => validate_manual_moderation(row),
            Self::ArchiveCombinedV1 => validate_combined_archive_row(row, table),
            Self::ArchiveDerivedStorageV1 => validate_derived_storage_row(row, table),
            Self::SpamLabelV1 => validate_spam_label_row(row),
            Self::AuditActionStorageV1 => validate_audit_action_row(row, table),
            Self::CombinedDecisionStorageV1 => validate_combined_decision_row(row, table),
            Self::CombinedDecisionAvatarReviewStorageV1 => {
                if DECISION_AVATAR_ADDITIONS.contains(&row.table.as_str()) {
                    validate_avatar_storage_row(row, table)
                } else if DECISION_REVIEW_ADDITIONS.contains(&row.table.as_str()) {
                    validate_moderation_reports_row(row, table)
                } else {
                    validate_combined_decision_row(row, table)
                }
            }
            Self::CombinedUrlV1 => validate_combined_url_row(row, table),
            Self::CombinedAskDispatchV1 => validate_combined_ask_dispatch_row(row, table),
            Self::AskDeliveryV2 => {
                if row.table == "ask_gateway_delivery" {
                    validate_ask_delivery_v2_row(row, table)
                } else {
                    validate_combined_ask_dispatch_row(row, table)
                }
            }
            Self::AskStorageV1 => validate_ask_storage_row(row, table),
            Self::VoiceV2LegacyUpgrade => validate_voice_v2_legacy_row(row),
            Self::CombinedQrGemma2V1 => validate_combined_qr_gemma2_row(row, table),
            Self::CoreIdentityStorageV1 => validate_core_identity_row(row, table),
            Self::ModerationReportsStorageV1 | Self::ReportDeliveryV2 => {
                validate_moderation_reports_row(row, table)
            }
            Self::AvatarStorageV1 => validate_avatar_storage_row(row, table),
            Self::ResearchStorageV1 => validate_research_storage_row(row, table),
            Self::UnifiedDataV1 => validate_unified_row(row, table),
            Self::Gemma2GenerationV2 => {
                if row.table == "telegram_gemma2_claim_clock" {
                    return Ok(());
                }
                validate_combined_qr_gemma2_row(row, table)
            }
            Self::UnifiedDataGemma2V2 => {
                if row.table == "telegram_gemma2_claim_clock" {
                    return Ok(());
                }
                validate_unified_row(row, table)
            }
            Self::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2 => {
                if row.table == "spammer_avatar_embeddings" {
                    validate_avatar_storage_row(row, table)?;
                    match row.values.get("claim_token") {
                        Some(LogicalValue::Null) => Ok(()),
                        Some(LogicalValue::Text(token)) if text(row, "status")? == "processing" => {
                            validate_claim_uuid(token).context("invalid avatar claim token")
                        }
                        _ => bail!("invalid avatar claim token or status"),
                    }
                } else {
                    Self::UnifiedCompositeVoiceV3OrderedReactionsRulesV1.validate_row(row, table)
                }
            }
            Self::UnifiedCompositeVoiceV3OrderedReactionsRulesV1 => {
                // Storage-only: keep existing per-domain checks. The new rules
                // rows are shape-checked by the exact source contract, typed
                // bindings, timestamp validation and native table constraints.
                if matches!(
                    row.table.as_str(),
                    "rule_revisions"
                        | "rule_scope_state"
                        | "rule_event_progress"
                        | "rule_event_dedup"
                        | "rule_rewards"
                        | "rule_timers"
                        | "rule_outbox"
                        | "rule_message_likes"
                        | "rule_flood_events"
                        | "rule_first_text_claims"
                        | "rule_audit_log"
                        | "rule_reaction_events"
                ) {
                    validate_combined_archive_row(row, table)?;
                    for col in &table.columns {
                        if col.is_json()
                            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
                        {
                            let _: serde_json::Value = serde_json::from_str(text(row, &col.name)?)
                                .context("rules source JSON value invalid")?;
                        }
                    }
                    Ok(())
                } else {
                    Self::UnifiedCompositeVoiceV3OrderedReactionsV1.validate_row(row, table)
                }
            }
            Self::UnifiedCompositeV2
            | Self::UnifiedCompositeVoiceV3
            | Self::UnifiedCompositeVoiceV3OrderedReactionsV1 => match row.table.as_str() {
                "telegram_message_reaction_state"
                    if self == Self::UnifiedCompositeVoiceV3OrderedReactionsV1 =>
                {
                    validate_ordered_reaction_state(row)
                }
                "telegram_message_reactions" | "telegram_message_reaction_counts"
                    if self == Self::UnifiedCompositeVoiceV3OrderedReactionsV1 =>
                {
                    validate_ordered_reaction_metadata(row)?;
                    validate_combined_archive_row(row, table)
                }
                "voice_transcription_jobs"
                    if matches!(
                        self,
                        Self::UnifiedCompositeVoiceV3
                            | Self::UnifiedCompositeVoiceV3OrderedReactionsV1
                    ) =>
                {
                    validate_voice_v3_document_row(row)
                }
                "telegram_gemma2_claim_clock" => Ok(()),
                "ask_gateway_delivery" => validate_ask_delivery_v2_row(row, table),
                _ => validate_unified_row(row, table),
            },
        }
    }
}

/// Constant-memory cross-row clock proof over the already independently
/// digest-validated private spool, before any target is opened or claimed.
#[derive(Default)]
pub(crate) struct Gemma2GenerationEvidence {
    clock: Option<i64>,
    maximum_retained: i64,
}
impl Gemma2GenerationEvidence {
    pub(crate) fn for_domain(domain: Option<NativeImportDomain>) -> Option<Self> {
        matches!(
            domain,
            Some(
                NativeImportDomain::Gemma2GenerationV2
                    | NativeImportDomain::UnifiedDataGemma2V2
                    | NativeImportDomain::UnifiedCompositeV2
                    | NativeImportDomain::UnifiedCompositeVoiceV3
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1
                    | NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2
            )
        )
        .then(Self::default)
    }
    pub(crate) fn observe(&mut self, row: &SnapshotRow) -> Result<()> {
        match row.table.as_str() {
            "telegram_gemma2_claim_clock" => {
                if !matches!(row.values.get("singleton"), Some(LogicalValue::Int(1))) {
                    bail!("Gemma2 v2 clock singleton must equal one");
                }
                let Some(LogicalValue::Int(value)) = row.values.get("generation") else {
                    bail!("Gemma2 v2 clock generation must be integer");
                };
                if !(0..i64::MAX).contains(value) || self.clock.replace(*value).is_some() {
                    bail!("Gemma2 v2 clock exhausted, negative or duplicate");
                }
            }
            "telegram_message_embeddings_gemma2" => {
                let Some(LogicalValue::Int(value)) = row.values.get("claim_generation") else {
                    bail!("Gemma2 v2 claim generation must be integer");
                };
                if *value < 0 {
                    bail!("Gemma2 v2 claim generation must not be negative");
                }
                // Zero is a valid legacy/private unstamped state. Do not
                // synthesize a worker claim or reset positive generations.
                self.maximum_retained = self.maximum_retained.max(*value);
            }
            _ => {}
        }
        Ok(())
    }
    pub(crate) fn finish(self) -> Result<()> {
        let clock = self.clock.context("Gemma2 v2 clock singleton missing")?;
        if clock < self.maximum_retained {
            bail!("Gemma2 v2 clock below retained claim high-water");
        }
        Ok(())
    }
}

fn text<'a>(row: &'a SnapshotRow, name: &str) -> Result<&'a str> {
    match row.values.get(name) {
        Some(LogicalValue::Text(v)) => Ok(v),
        _ => bail!("missing runtime domain text column {name}"),
    }
}

fn timestamp(s: &str) -> Result<()> {
    let b = s.as_bytes();
    if !(b.len() >= 25
        && b[..4].iter().all(u8::is_ascii_digit)
        && b.get(4) == Some(&b'-')
        && b.get(10) == Some(&b' '))
    {
        bail!("unsupported native timestamp");
    }
    let parsed = DateTime::parse_from_rfc3339(&s.replacen(' ', "T", 1))?.with_timezone(&Utc);
    if format!("{}+00:00", parsed.format("%Y-%m-%d %H:%M:%S%.f")) != s {
        bail!("noncanonical native timestamp");
    }
    Ok(())
}

fn validate_voice(row: &SnapshotRow) -> Result<()> {
    validate_voice_common(row, false)
}
fn validate_voice_common(row: &SnapshotRow, preview_sending: bool) -> Result<()> {
    for key in ["created_at", "updated_at", "next_attempt_at"] {
        timestamp(text(row, key)?).with_context(|| format!("voice {key}"))?;
    }
    for key in ["processing_started_at", "lease_expires_at"] {
        if !matches!(row.values.get(key), Some(LogicalValue::Null)) {
            timestamp(text(row, key)?).with_context(|| format!("voice {key}"))?;
        }
    }
    if !matches!(text(row, "media_kind")?, "voice" | "audio" | "video_note") {
        bail!("unknown imported voice media kind");
    }
    let status = text(row, "status")?;
    if !matches!(
        status,
        "pending"
            | "retry_wait"
            | "processing"
            | "downloading"
            | "transcribing"
            | "cleaning"
            | "delivering"
            | "delivery_unknown"
            | "sent"
            | "failed"
            | "skipped"
    ) && !(preview_sending && status == "preview_sending")
    {
        bail!("unknown imported voice status");
    }
    Ok(())
}

// Exact runtime expression index, pinned to tested adapter 859fbc1c. SQL
// keyword/identifier case and whitespace may vary; all tokens must match.
const REACTION_INDEX:&str="CREATE UNIQUE INDEX telegram_message_reactions_unique_event_idx ON telegram_message_reactions(chat_id,message_id,coalesce(user_id,0),coalesce(actor_chat_id,0),event_at,new_reactions)";
fn sql_tokens(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut word = String::new();
    for c in s.trim().trim_end_matches(';').chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            word.push(c.to_ascii_lowercase());
            continue;
        }
        if !word.is_empty() {
            out.push(std::mem::take(&mut word));
        }
        if !c.is_whitespace() {
            out.push(c.to_string());
        }
    }
    if !word.is_empty() {
        out.push(word);
    }
    out
}
fn validate_reaction_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let expected = [
        "post_comment_jobs",
        "telegram_chat_users",
        "telegram_message_reaction_counts",
        "telegram_message_reactions",
        "telegram_profile_refresh_intents",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected.into_iter().collect() {
        bail!("native reaction domain selected for incompatible source table set");
    }
    validate_reaction_index(manifest)
}
fn validate_reaction_index(manifest: &NativeSchemaManifest) -> Result<()> {
    let mut objects = manifest.evidence.objects.iter().filter(|o| {
        o.kind == "index"
            && o.name == "telegram_message_reactions_unique_event_idx"
            && o.table_name == "telegram_message_reactions"
    });
    let actual = objects
        .next()
        .and_then(|o| o.sql.as_deref())
        .context("missing native reaction expression index")?;
    if objects.next().is_some() || sql_tokens(actual) != sql_tokens(REACTION_INDEX) {
        bail!("incompatible native reaction expression index");
    }
    Ok(())
}

// Exact Bot API ReactionType and historical Telegram Desktop export
// identity (`document_id`), not generic PostgreSQL JSONB equality. Both
// shapes contain only strings; preserve the key name, object order is
// immaterial, array order is meaningful. Never alias historical IDs.
fn validate_reaction_key(s: &str) -> Result<()> {
    let value: serde_json::Value = serde_json::from_str(s)?;
    let entries = value
        .as_array()
        .context("reaction dedup key must be an array")?;
    for entry in entries {
        let map = entry
            .as_object()
            .context("reaction dedup entry must be an object")?;
        let valid = match map.get("type").and_then(serde_json::Value::as_str) {
            Some("emoji") => {
                map.len() == 2
                    && map
                        .get("emoji")
                        .and_then(serde_json::Value::as_str)
                        .is_some()
            }
            Some("custom_emoji") => {
                map.len() == 2
                    && map
                        .get("custom_emoji_id")
                        .or_else(|| map.get("document_id"))
                        .and_then(serde_json::Value::as_str)
                        .is_some()
            }
            Some("paid") => map.len() == 1,
            _ => false,
        };
        if !valid {
            bail!("reaction dedup key outside supported typed Telegram ReactionType domain");
        }
    }
    if serde_json::to_string(&canonicalize_json_value(&value))? != s {
        bail!("reaction dedup key is not canonical JSON text");
    }
    Ok(())
}
fn validate_ordered_reaction_metadata(row: &SnapshotRow) -> Result<()> {
    match (
        row.values.get("reaction_bot_id"),
        row.values.get("reaction_update_id"),
    ) {
        (Some(LogicalValue::Null), Some(LogicalValue::Null)) => Ok(()),
        (Some(LogicalValue::Int(bot)), Some(LogicalValue::Int(update)))
            if *bot > 0 && (0..=i64::from(u32::MAX)).contains(update) =>
        {
            Ok(())
        }
        _ => bail!("invalid ordered reaction source identity"),
    }
}

fn validate_ordered_reaction_state(row: &SnapshotRow) -> Result<()> {
    let get = |name| match row.values.get(name) {
        Some(LogicalValue::Int(value)) => Ok(*value),
        _ => bail!("ordered reaction state integer is missing"),
    };
    let kind = get("actor_kind")?;
    let actor = get("actor_id")?;
    let origin = get("origin")?;
    let bot = get("bot_id")?;
    let id = get("source_id")?;
    let total = get("total_count")?;
    timestamp(text(row, "event_at")?)?;
    let raw = text(row, "reactions")?;
    let value: serde_json::Value = serde_json::from_str(raw)?;
    let len = value
        .as_array()
        .context("ordered reaction state payload is not an array")?
        .len();
    if total < 0
        || !((kind == 0 && actor == 0)
            || ((kind == 1 || kind == 2) && actor != 0 && i64::try_from(len)? == total))
        || !((origin == 0 && bot == 0 && id >= 0)
            || (origin == 1 && bot > 0 && (0..=i64::from(u32::MAX)).contains(&id)))
    {
        bail!("invalid ordered reaction current state");
    }
    if kind != 0 {
        validate_reaction_key(raw)?;
    } else if serde_json::to_string(&canonicalize_json_value(&value))? != raw {
        bail!("ordered aggregate payload is not canonical JSON text");
    }
    Ok(())
}

fn validate_reaction(row: &SnapshotRow) -> Result<()> {
    if row.table == "telegram_message_reactions" {
        validate_reaction_key(text(row, "new_reactions")?)?;
        validate_reaction_key(text(row, "old_reactions")?)?;
        timestamp(text(row, "event_at")?).context("reaction event_at")?;
    }
    Ok(())
}

// Membership's PG dedup index is deliberately NON-UNIQUE. Preserve physical
// historical duplicates; a new runtime write uses NOT EXISTS under its
// serialized transaction. Reject a schema whose extra UNIQUE would change
// that contract even if the current snapshot happened to contain no duplicates.
const MEMBERSHIP_INDEXES:[(&str,&str);3]=[
 ("telegram_chat_member_events_chat_idx","CREATE INDEX telegram_chat_member_events_chat_idx ON telegram_chat_member_events(chat_id,event_at DESC)"),
 ("telegram_chat_member_events_dedup_idx","CREATE INDEX telegram_chat_member_events_dedup_idx ON telegram_chat_member_events(chat_id,telegram_user_id,event_at)"),
 ("telegram_chat_member_events_user_idx","CREATE INDEX telegram_chat_member_events_user_idx ON telegram_chat_member_events(telegram_user_id,event_at DESC)"),
];
fn validate_membership_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let expected = [
        "post_comment_jobs",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_chat_users",
        "telegram_profile_refresh_intents",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected.into_iter().collect() {
        bail!("native membership domain selected for incompatible source table set");
    }
    validate_membership_indexes(manifest)
}
fn validate_membership_indexes(manifest: &NativeSchemaManifest) -> Result<()> {
    let objects = manifest
        .evidence
        .objects
        .iter()
        .filter(|o| {
            o.kind == "index" && o.table_name == "telegram_chat_member_events" && o.sql.is_some()
        })
        .collect::<Vec<_>>();
    if objects.len() != MEMBERSHIP_INDEXES.len()
        || MEMBERSHIP_INDEXES.iter().any(|(name, sql)| {
            !objects.iter().any(|o| {
                o.name == *name
                    && o.sql
                        .as_deref()
                        .is_some_and(|actual| sql_tokens(actual) == sql_tokens(sql))
            })
        })
    {
        bail!("incompatible native membership nonunique indexes");
    }
    Ok(())
}
fn validate_membership(row: &SnapshotRow) -> Result<()> {
    let required: &[&str] = match row.table.as_str() {
        "telegram_chat_member_events" => &["event_at"],
        "telegram_chat_member_snapshots" => &["observed_at"],
        "telegram_user_profiles" => &["last_seen_at", "updated_at"],
        _ => &[],
    };
    for key in required {
        timestamp(text(row, key)?).with_context(|| format!("membership {}.{key}", row.table))?;
    }
    if row.table == "telegram_chat_users" {
        for key in [
            "member_observed_at",
            "first_joined_at",
            "last_joined_at",
            "last_left_at",
            "membership_first_confirmed_at",
            "membership_last_confirmed_at",
        ] {
            if !matches!(row.values.get(key), Some(LogicalValue::Null)) {
                timestamp(text(row, key)?)
                    .with_context(|| format!("membership {}.{key}", row.table))?;
            }
        }
    }
    Ok(())
}

// Finite canonical UTC text is required for the exact source ordering
// semantics, especially the expiry > creation CHECK in the authored DDL.
fn validate_manual_moderation(row: &SnapshotRow) -> Result<()> {
    timestamp(text(row, "created_at")?)
        .with_context(|| format!("manual moderation {}.created_at", row.table))?;
    if matches!(
        row.table.as_str(),
        "manual_moderation_batches" | "manual_moderation_operations"
    ) {
        timestamp(text(row, "updated_at")?)
            .with_context(|| format!("manual moderation {}.updated_at", row.table))?;
    }
    let optional: &[&str] = match row.table.as_str() {
        "manual_moderation_batches" => &["processing_lease_expires_at"],
        "manual_moderation_actions" => &["expires_at", "processing_lease_expires_at"],
        "manual_moderation_operations" => &["lease_expires_at"],
        "manual_sender_chat_operations" => &["completed_at", "reconciled_at"],
        _ => &[],
    };
    for key in optional {
        if !matches!(row.values.get(*key), Some(LogicalValue::Null)) {
            timestamp(text(row, key)?)
                .with_context(|| format!("manual moderation {}.{key}", row.table))?;
        }
    }
    Ok(())
}

/// Narrow forward-closed archive fixture, not full production closure. The
/// source contract independently pins 17 reverse FK dependencies not selected.
fn validate_combined_archive_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let expected = [
        "post_comment_jobs",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_chat_users",
        "telegram_message_edits",
        "telegram_message_reaction_counts",
        "telegram_message_reactions",
        "telegram_messages",
        "telegram_poll_answers",
        "telegram_poll_inbox",
        "telegram_poll_option_events",
        "telegram_profile_refresh_intents",
        "telegram_update_inbox",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected.into_iter().collect() {
        bail!("combined archive domain requires exact fifteen-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("combined archive timestamp source type drift");
        }
    }
    validate_reaction_index(manifest)?;
    validate_membership_indexes(manifest)?;
    Ok(())
}
fn validate_combined_archive_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("combined archive row/table mismatch");
    }
    for col in &table.columns {
        // Every selected actual source time column is timestamptz. Finite,
        // canonical text is the staged runtime ordering/lease key domain.
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("combined archive {}.{}", row.table, col.name))?;
        }
    }
    validate_reaction(row)?;
    Ok(())
}

// This is explicitly storage-only. Source vector/halfvec values remain exact
// PostgreSQL text; no native ANN codec or worker eligibility is claimed.
const DERIVED_STORAGE_TABLES: [&str; 11] = [
    "sticker_message_embeddings",
    "telegram_linked_chat_cache",
    "telegram_message_embeddings",
    "telegram_message_embeddings_gemma",
    "telegram_message_embeddings_gemma2",
    "telegram_message_url_evidence",
    "telegram_message_url_evidence_runs",
    "telegram_messages",
    "telegram_qr_scan_jobs",
    "telegram_url_shadow_observations",
    "telegram_url_shadow_refresh_jobs",
];

fn validate_derived_storage_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != DERIVED_STORAGE_TABLES.into_iter().collect() {
        bail!("derived archive storage domain requires exact eleven-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("derived archive timestamp source type drift");
        }
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &names,
        include_str!("../../real-schema/derived_snapshot_native.sql"),
    )?;
    Ok(())
}

fn validate_hash(row: &SnapshotRow, column: &str) -> Result<()> {
    let s = text(row, column)?;
    if s.len() != 64
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        bail!("unsupported derived archive hash representation");
    }
    Ok(())
}

fn validate_vector_text(s: &str, dimensions: usize) -> Result<()> {
    let coordinates: Vec<f32> = serde_json::from_str(s).context("invalid source vector text")?;
    if coordinates.len() != dimensions || coordinates.iter().any(|n| !n.is_finite()) {
        bail!("unsupported source vector dimension or non-finite value");
    }
    Ok(())
}

fn validate_derived_storage_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("derived archive row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("derived archive {}.{}", row.table, col.name))?;
        }
    }
    match row.table.as_str() {
        "telegram_message_url_evidence" => validate_hash(row, "target_sha256")?,
        "telegram_message_url_evidence_runs" | "telegram_url_shadow_observations" => {
            validate_hash(row, "source_fingerprint")?
        }
        "telegram_url_shadow_refresh_jobs" => validate_hash(row, "evidence_revision")?,
        name => {
            let dimensions = match name {
                "telegram_message_embeddings" => 312,
                "telegram_message_embeddings_gemma" => 768,
                "telegram_message_embeddings_gemma2" | "sticker_message_embeddings" => 512,
                _ => return Ok(()),
            };
            if !matches!(row.values.get("embedding"), Some(LogicalValue::Null)) {
                validate_vector_text(text(row, "embedding")?, dimensions)
                    .with_context(|| format!("derived archive {name}.embedding"))?;
            }
        }
    }
    Ok(())
}

fn validate_spam_label_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    if header.tables.len() != 1 || header.tables[0].name != "spam_label_events" {
        bail!("spam-label domain requires exact singleton source table");
    }
    let table = &header.tables[0];
    if !table
        .column("created_at")
        .is_some_and(|c| c.data_type == "timestamp with time zone")
    {
        bail!("spam-label created_at source type drift");
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &["spam_label_events"].into_iter().collect(),
        include_str!("../../real-schema/spam_label_snapshot_native.sql"),
    )
}

fn validate_spam_label_row(row: &SnapshotRow) -> Result<()> {
    if row.table != "spam_label_events" {
        bail!("spam-label row/table mismatch");
    }
    timestamp(text(row, "created_at")?).context("spam-label created_at")?;
    let evidence = text(row, "evidence")?;
    let value: serde_json::Value = serde_json::from_str(evidence)?;
    if serde_json::to_string(&canonicalize_json_value(&value))? != evidence {
        bail!("spam-label evidence is not canonical JSON text");
    }
    Ok(())
}

fn validate_audit_action_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let expected = [
        "moderation_decision_budget",
        "moderation_decision_jobs",
        "moderation_text_observations",
        "new_user_audit_jobs",
        "telegram_new_user_profile_audits",
        "telegram_risk_captcha_challenges",
    ];
    if names.len() != header.tables.len() || names != expected.into_iter().collect() {
        bail!("audit-action storage domain requires exact six-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("audit-action timestamp source type drift");
        }
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &names,
        include_str!("../../real-schema/audit_action_snapshot_native.sql"),
    )
}

fn validate_audit_action_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("audit-action row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("audit-action {}.{}", row.table, col.name))?;
        }
    }
    match row.table.as_str() {
        "telegram_new_user_profile_audits" => {
            if !matches!(
                row.values.get("telegram_user_id_spam_probability"),
                Some(LogicalValue::Null)
            ) {
                let v: f64 = text(row, "telegram_user_id_spam_probability")?
                    .parse()
                    .context("invalid audit spam probability")?;
                if !v.is_finite() || !(0.0..=1.0).contains(&v) {
                    bail!("audit spam probability outside finite source domain");
                }
            }
            for (column, dim) in [
                ("first_message_embedding", 312),
                ("first_message_embedding_gemma2", 512),
            ] {
                if !matches!(row.values.get(column), Some(LogicalValue::Null)) {
                    validate_vector_text(text(row, column)?, dim)
                        .with_context(|| format!("audit-action {column}"))?;
                }
            }
        }
        "telegram_risk_captcha_challenges" => {
            let id = text(row, "id")?.as_bytes();
            if id.len() != 36
                || id.iter().enumerate().any(|(i, b)| {
                    if [8, 13, 18, 23].contains(&i) {
                        *b != b'-'
                    } else {
                        !b.is_ascii_digit() && !(b'a'..=b'f').contains(b)
                    }
                })
            {
                bail!("unsupported audit challenge UUID representation");
            }
        }
        _ => {}
    }
    Ok(())
}

const AUDIT_ACTION_NAMES: [&str; 6] = [
    "moderation_decision_budget",
    "moderation_decision_jobs",
    "moderation_text_observations",
    "new_user_audit_jobs",
    "telegram_new_user_profile_audits",
    "telegram_risk_captcha_challenges",
];
const DECISION_AVATAR_ADDITIONS: [&str; 4] = [
    "avatar_analysis_jobs",
    "avatar_image_analyses",
    "avatar_profile_assessments",
    "spammer_avatar_embeddings",
];
const DECISION_REVIEW_ADDITIONS: [&str; 6] = [
    "admin_events",
    "first_message_spam_analysis_jobs",
    "shared_spam_reputation",
    "spam_review_requests",
    "telegram_reports",
    "telegram_report_deliveries",
];
fn validate_combined_decision_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
    expanded: bool,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let archive = [
        "post_comment_jobs",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_chat_users",
        "telegram_message_edits",
        "telegram_message_reaction_counts",
        "telegram_message_reactions",
        "telegram_messages",
        "telegram_poll_answers",
        "telegram_poll_inbox",
        "telegram_poll_option_events",
        "telegram_profile_refresh_intents",
        "telegram_update_inbox",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let mut expected = archive
        .into_iter()
        .chain(AUDIT_ACTION_NAMES)
        .chain(["spam_label_events"])
        .collect::<std::collections::BTreeSet<_>>();
    if expanded {
        expected.extend(DECISION_AVATAR_ADDITIONS);
        expected.extend(DECISION_REVIEW_ADDITIONS);
    }
    if names.len() != header.tables.len() || names != expected {
        bail!("combined Decision storage requires exact selected 22/32-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("combined Decision timestamp source type drift");
        }
    }
    validate_reaction_index(manifest)?;
    validate_membership_indexes(manifest)?;
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &AUDIT_ACTION_NAMES.into_iter().collect(),
        include_str!("../../real-schema/audit_action_snapshot_native.sql"),
    )?;
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &["spam_label_events"].into_iter().collect(),
        include_str!("../../real-schema/spam_label_snapshot_native.sql"),
    )?;
    if expanded {
        crate::native_schema::require_authored_domain_objects(
            &manifest.evidence.objects,
            &DECISION_AVATAR_ADDITIONS
                .into_iter()
                .chain(DECISION_REVIEW_ADDITIONS)
                .collect(),
            include_str!("../../real-schema/combined_decision_avatar_review_additional_native.sql"),
        )?;
    }
    Ok(())
}
fn validate_combined_decision_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table == "spam_label_events" {
        validate_spam_label_row(row)
    } else if AUDIT_ACTION_NAMES.contains(&row.table.as_str()) {
        validate_audit_action_row(row, table)
    } else {
        validate_combined_archive_row(row, table)
    }
}

const URL_PAIR_NAMES: [&str; 2] = [
    "telegram_message_url_evidence",
    "telegram_message_url_evidence_runs",
];
fn validate_combined_url_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let archive = [
        "post_comment_jobs",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_chat_users",
        "telegram_message_edits",
        "telegram_message_reaction_counts",
        "telegram_message_reactions",
        "telegram_messages",
        "telegram_poll_answers",
        "telegram_poll_inbox",
        "telegram_poll_option_events",
        "telegram_profile_refresh_intents",
        "telegram_update_inbox",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let expected = archive
        .into_iter()
        .chain(URL_PAIR_NAMES)
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected {
        bail!("combined URL domain requires exact seventeen-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("combined URL timestamp source type drift");
        }
    }
    validate_reaction_index(manifest)?;
    validate_membership_indexes(manifest)?;
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &URL_PAIR_NAMES.into_iter().collect(),
        include_str!("../../real-schema/combined_url_additional_native.sql"),
    )
}
fn validate_combined_url_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    validate_combined_archive_row(row, table)?;
    match row.table.as_str() {
        "telegram_message_url_evidence" => validate_hash(row, "target_sha256"),
        "telegram_message_url_evidence_runs" => validate_hash(row, "source_fingerprint"),
        _ => Ok(()),
    }
}

fn validate_combined_ask_dispatch_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let archive = [
        "post_comment_jobs",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_chat_users",
        "telegram_message_edits",
        "telegram_message_reaction_counts",
        "telegram_message_reactions",
        "telegram_messages",
        "telegram_poll_answers",
        "telegram_poll_inbox",
        "telegram_poll_option_events",
        "telegram_profile_refresh_intents",
        "telegram_update_inbox",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let expected = archive
        .into_iter()
        .chain(URL_PAIR_NAMES)
        .chain(ASK_STORAGE_NAMES)
        .chain(["voice_transcription_jobs"])
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected || names.len() != 25 {
        bail!("combined Ask dispatcher domain requires exact twenty-five-table source set");
    }
    if header.tables.iter().any(|t| {
        t.columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
    }) {
        bail!("combined Ask timestamp source type drift");
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &names,
        include_str!("../../real-schema/combined_ask_dispatch_native.sql"),
    )
}
fn validate_combined_ask_dispatch_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table == "voice_transcription_jobs" {
        return validate_voice_v2_legacy_row(row);
    }
    if ASK_STORAGE_NAMES.contains(&row.table.as_str()) && row.table != "telegram_user_profiles" {
        return validate_ask_storage_row(row, table);
    }
    validate_combined_url_row(row, table)
}

fn validate_ask_delivery_v2_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("Ask delivery row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)?;
        }
    }
    validate_claim_uuid(text(row, "claim_token")?)?;
    if text(row, "instance_id")?.trim().is_empty()
        || !matches!(row.values.get("chat_id"),Some(LogicalValue::Int(chat)) if *chat!=0)
        || !matches!(row.values.get("requester_user_id"),Some(LogicalValue::Int(actor)) if *actor>0)
    {
        bail!("invalid Ask delivery owner key");
    }
    if !matches!(row.values.get("rich_state"), Some(LogicalValue::Null))
        && !matches!(
            text(row, "preview_state")?,
            "public_addressable" | "private_acknowledged" | "rejected" | "not_attempted"
        )
    {
        bail!("Ask delivery rich attempt follows unconfirmed preview");
    }
    match row.values.get("ask_run_id") {
        Some(LogicalValue::Null) => {}
        Some(LogicalValue::Int(id)) if *id > 0 => {}
        _ => bail!("invalid Ask delivery audit ID"),
    }
    Ok(())
}
fn validate_claim_uuid(value: &str) -> Result<()> {
    let id = value.as_bytes();
    if id.len() != 36
        || id.iter().enumerate().any(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                *b != b'-'
            } else {
                !b.is_ascii_digit() && !(b'a'..=b'f').contains(b)
            }
        })
    {
        bail!("unsupported Ask gateway claim UUID representation");
    }
    Ok(())
}

const ASK_STORAGE_NAMES: [&str; 8] = [
    "ask_conversation_memory",
    "ask_conversation_memory_epochs",
    "ask_gateway_invocations",
    "ask_runs",
    "ask_tool_calls",
    "telegram_chat_notes",
    "telegram_user_notes",
    "telegram_user_profiles",
];
fn validate_ask_storage_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != ASK_STORAGE_NAMES.into_iter().collect() {
        bail!("Ask storage domain requires exact eight-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("Ask storage timestamp source type drift");
        }
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &names,
        include_str!("../../real-schema/ask_storage_snapshot_native.sql"),
    )
}
fn validate_ask_storage_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("Ask storage row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("Ask storage {}.{}", row.table, col.name))?;
        }
    }
    match row.table.as_str() {
        "ask_conversation_memory" => {
            let _: Vec<i32> = serde_json::from_str(text(row, "source_message_ids")?)
                .context("unsupported Ask memory source message IDs")?;
            let _: Vec<String> = serde_json::from_str(text(row, "source_urls")?)
                .context("unsupported Ask memory source URLs")?;
        }
        "telegram_user_notes" => {
            let _: Vec<i32> = serde_json::from_str(text(row, "source_message_ids")?)
                .context("unsupported Ask note source message IDs")?;
        }
        "ask_gateway_invocations" => {
            validate_claim_uuid(text(row, "claim_token")?)?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_voice_v2_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    if header.tables.len() != 1 || header.tables[0].name != "voice_transcription_jobs" {
        bail!("voice v2 legacy upgrade requires exact singleton source table");
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &["voice_transcription_jobs"].into_iter().collect(),
        include_str!("../../real-schema/voice_v2_snapshot_native.sql"),
    )
}
fn validate_voice_v2_legacy_row(row: &SnapshotRow) -> Result<()> {
    validate_voice_common(row, true)?;
    let status = text(row, "status")?;
    if matches!(
        status,
        "pending"
            | "retry_wait"
            | "processing"
            | "downloading"
            | "transcribing"
            | "cleaning"
            | "delivering"
    ) {
        let attempts = match row.values.get("attempts") {
            Some(LogicalValue::Int(n)) => *n,
            _ => bail!("invalid voice attempts"),
        };
        let ambiguous = match row.values.get("progress_message_id") {
            Some(LogicalValue::Int(n)) => *n <= 0,
            Some(LogicalValue::Null) => status != "pending" || attempts > 0,
            _ => bail!("invalid voice progress message identity"),
        };
        if ambiguous {
            bail!("unquarantined legacy ambiguous voice preview");
        }
    }
    Ok(())
}

/// Match exact additive SQL receipt/phase checks and typed imported row
/// semantics before the importer opens or claims the target. Historical
/// NULL marker retains the pre-upgrade file ID without inventing a receipt.
fn validate_voice_v3_document_row(row: &SnapshotRow) -> Result<()> {
    validate_voice_v2_legacy_row(row)?;
    let state = row.values.get("full_text_delivery_state");
    let message = row.values.get("full_text_message_id");
    let file = row.values.get("full_text_file_id");
    let status = text(row, "status")?;
    let valid = match (state, message, file) {
        (
            Some(LogicalValue::Null),
            Some(LogicalValue::Null),
            Some(LogicalValue::Null | LogicalValue::Text(_)),
        ) => true,
        (Some(LogicalValue::Text(s)), Some(LogicalValue::Null), Some(LogicalValue::Null)) => {
            match s.as_str() {
                "sending" => status == "delivering",
                "unknown" | "rejected" => matches!(status, "delivering" | "delivery_unknown"),
                _ => false,
            }
        }
        (
            Some(LogicalValue::Text(s)),
            Some(LogicalValue::Int(id)),
            Some(LogicalValue::Text(file)),
        ) => {
            s == "confirmed"
                && (1..=i64::from(i32::MAX)).contains(id)
                && !file.is_empty()
                && matches!(status, "delivering" | "sent" | "delivery_unknown")
        }
        _ => false,
    };
    if !valid {
        bail!("invalid voice v3 document receipt or phase")
    }
    Ok(())
}

const QR_GEMMA2_NAMES: [&str; 2] = [
    "telegram_qr_scan_jobs",
    "telegram_message_embeddings_gemma2",
];
fn validate_combined_qr_gemma2_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    let archive = [
        "post_comment_jobs",
        "telegram_chat_member_events",
        "telegram_chat_member_snapshots",
        "telegram_chat_users",
        "telegram_message_edits",
        "telegram_message_reaction_counts",
        "telegram_message_reactions",
        "telegram_messages",
        "telegram_poll_answers",
        "telegram_poll_inbox",
        "telegram_poll_option_events",
        "telegram_profile_refresh_intents",
        "telegram_update_inbox",
        "telegram_user_profiles",
        "telegram_username_aliases",
    ];
    let expected = archive
        .into_iter()
        .chain(URL_PAIR_NAMES)
        .chain(QR_GEMMA2_NAMES)
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected {
        bail!("combined QR/Gemma2 domain requires exact nineteen-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("combined QR/Gemma2 timestamp source type drift");
        }
    }
    validate_reaction_index(manifest)?;
    validate_membership_indexes(manifest)?;
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &URL_PAIR_NAMES.into_iter().collect(),
        include_str!("../../real-schema/combined_url_additional_native.sql"),
    )?;
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &QR_GEMMA2_NAMES.into_iter().collect(),
        include_str!("../../real-schema/combined_qr_gemma2_additional_native.sql"),
    )
}
fn validate_combined_qr_gemma2_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    validate_combined_url_row(row, table)?;
    if QR_GEMMA2_NAMES.contains(&row.table.as_str()) {
        validate_derived_storage_row(row, table)?;
    }
    Ok(())
}

const CORE_IDENTITY_NAMES: [&str; 5] = [
    "bot_settings",
    "telegram_chats",
    "telegram_profile_identity_observations",
    "telegram_user_profiles",
    "telegram_users",
];
fn validate_core_identity_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != CORE_IDENTITY_NAMES.into_iter().collect() {
        bail!("core identity storage domain requires exact five-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("core identity timestamp source type drift");
        }
    }
    let identity = header
        .tables
        .iter()
        .find(|t| t.name == "telegram_profile_identity_observations")
        .context("missing profile observation source")?;
    if identity.primary_key != ["telegram_user_id", "snapshot_key"]
        || !identity
            .column("observation_id")
            .is_some_and(|c| c.data_type == "bigint" && !c.nullable)
    {
        bail!("core identity source public ID layout drift");
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &names,
        include_str!("../../real-schema/core_identity_snapshot_native.sql"),
    )
}
fn validate_core_identity_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("core identity row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("core identity {}.{}", row.table, col.name))?;
        }
    }
    Ok(())
}

const MODERATION_REPORTS_NAMES: [&str; 6] = [
    "admin_events",
    "first_message_spam_analysis_jobs",
    "shared_spam_reputation",
    "spam_review_requests",
    "telegram_report_deliveries",
    "telegram_reports",
];
fn validate_moderation_reports_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != MODERATION_REPORTS_NAMES.into_iter().collect()
    {
        bail!("moderation reports storage domain requires exact six-table source set");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("moderation reports timestamp source type drift");
        }
    }
    crate::native_schema::require_authored_domain_objects(
        &manifest.evidence.objects,
        &names,
        include_str!("../../real-schema/moderation_reports_snapshot_native.sql"),
    )
}
fn validate_moderation_reports_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("moderation reports row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("moderation reports {}.{}", row.table, col.name))?;
        }
    }
    Ok(())
}

const AVATAR_NAMES: [&str; 6] = [
    "avatar_analysis_jobs",
    "avatar_image_analyses",
    "avatar_profile_assessments",
    "spammer_avatar_embeddings",
    "telegram_chat_users",
    "telegram_user_profiles",
];
const RESEARCH_NAMES: [&str; 6] = [
    "chat_research_runs",
    "llm_generations",
    "post_comment_job_operator_audit",
    "post_comment_jobs",
    "post_history_entries",
    "search_runs",
];
fn validate_remaining_storage_header(
    header: &SnapshotHeader,
    manifest: &NativeSchemaManifest,
    expected: &[&str],
    ddl: &str,
) -> Result<()> {
    let names = header
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if names.len() != header.tables.len() || names != expected.iter().copied().collect() {
        bail!("remaining storage domain exact source table set mismatch");
    }
    for table in &header.tables {
        if table
            .columns
            .iter()
            .any(|c| c.is_timestamp_like() && c.data_type != "timestamp with time zone")
        {
            bail!("remaining storage timestamp source type drift");
        }
    }
    crate::native_schema::require_authored_domain_objects(&manifest.evidence.objects, &names, ddl)
}
fn validate_remaining_times(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    if row.table != table.name {
        bail!("remaining storage row/table mismatch");
    }
    for col in &table.columns {
        if col.data_type == "timestamp with time zone"
            && !matches!(row.values.get(&col.name), Some(LogicalValue::Null))
        {
            timestamp(text(row, &col.name)?)
                .with_context(|| format!("remaining storage {}.{}", row.table, col.name))?;
        }
    }
    Ok(())
}
fn validate_avatar_storage_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    validate_remaining_times(row, table)?;
    if row.table == "spammer_avatar_embeddings"
        && !matches!(row.values.get("embedding"), Some(LogicalValue::Null))
    {
        validate_vector_text(text(row, "embedding")?, 512).context("avatar embedding storage")?;
    }
    Ok(())
}
fn validate_research_storage_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    validate_remaining_times(row, table)?;
    match row.table.as_str() {
        "chat_research_runs" | "llm_generations" => {
            let _: Vec<i32> = serde_json::from_str(text(row, "used_chat_message_ids")?)
                .context("unsupported research source message-ID array")?;
        }
        "post_history_entries" => {
            let _: Vec<String> = serde_json::from_str(text(row, "entities")?)
                .context("unsupported history entity array")?;
            for (field, dim) in [("embedding", 312), ("embedding_gemma2", 512)] {
                if !matches!(row.values.get(field), Some(LogicalValue::Null)) {
                    validate_vector_text(text(row, field)?, dim)
                        .context("history embedding storage")?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_unified_row(row: &SnapshotRow, table: &TableSchema) -> Result<()> {
    let name = row.table.as_str();
    match name {
        "voice_transcription_jobs" => validate_voice_v2_legacy_row(row),
        "manual_moderation_actions"
        | "manual_moderation_batches"
        | "manual_moderation_events"
        | "manual_moderation_operations"
        | "manual_sender_chat_operations" => validate_manual_moderation(row),
        "spam_label_events" => validate_spam_label_row(row),
        "telegram_messages"
        | "telegram_user_profiles"
        | "telegram_chat_users"
        | "telegram_chat_member_events"
        | "telegram_chat_member_snapshots"
        | "telegram_message_edits"
        | "telegram_message_reaction_counts"
        | "telegram_message_reactions"
        | "telegram_poll_answers"
        | "telegram_poll_inbox"
        | "telegram_poll_option_events"
        | "telegram_profile_refresh_intents"
        | "telegram_update_inbox"
        | "telegram_username_aliases" => validate_combined_archive_row(row, table),
        _ if AUDIT_ACTION_NAMES.contains(&name) => validate_audit_action_row(row, table),
        _ if DERIVED_STORAGE_TABLES.contains(&name) => validate_derived_storage_row(row, table),
        _ if DECISION_AVATAR_ADDITIONS.contains(&name) => validate_avatar_storage_row(row, table),
        _ if DECISION_REVIEW_ADDITIONS.contains(&name) => {
            validate_moderation_reports_row(row, table)
        }
        _ if RESEARCH_NAMES.contains(&name) => validate_research_storage_row(row, table),
        _ if ASK_STORAGE_NAMES.contains(&name) => validate_ask_storage_row(row, table),
        _ if CORE_IDENTITY_NAMES.contains(&name) => validate_core_identity_row(row, table),
        _ => bail!("unclassified unified source logical row domain"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ordered_reaction_current_state_rejects_incompatible_facts() {
        let state = |kind, actor, origin, bot, seq, total, payload: &str| SnapshotRow {
            table: "telegram_message_reaction_state".into(),
            values: [
                ("actor_kind".into(), LogicalValue::Int(kind)),
                ("actor_id".into(), LogicalValue::Int(actor)),
                ("origin".into(), LogicalValue::Int(origin)),
                ("bot_id".into(), LogicalValue::Int(bot)),
                ("source_id".into(), LogicalValue::Int(seq)),
                ("total_count".into(), LogicalValue::Int(total)),
                ("reactions".into(), LogicalValue::Text(payload.into())),
                (
                    "event_at".into(),
                    LogicalValue::Text("2026-01-01 00:00:00+00:00".into()),
                ),
            ]
            .into_iter()
            .collect(),
        };
        let paid = r#"[{"type":"paid"}]"#;
        for valid in [
            state(0, 0, 0, 0, 0, 9, "[]"),
            state(0, 0, 1, 91, 7, 0, "[]"),
            state(1, 7, 1, 91, 8, 1, paid),
            state(2, 7, 0, 0, 42, 0, "[]"),
        ] {
            validate_ordered_reaction_state(&valid).unwrap();
        }
        for invalid in [
            state(0, 7, 1, 91, 8, 1, paid),
            state(1, 0, 1, 91, 8, 1, paid),
            state(3, 7, 1, 91, 8, 1, paid),
            state(1, 7, 1, 91, 8, 2, paid),
            state(1, 7, 0, 91, 8, 1, paid),
            state(1, 7, 1, 0, 8, 1, paid),
            state(1, 7, 1, 91, i64::from(u32::MAX) + 1, 1, paid),
            state(1, 7, 1, 91, 8, -1, paid),
            state(1, 7, 1, 91, 8, 0, "{}"),
            state(1, 7, 1, 91, 8, 1, r#"[{"type":"future"}]"#),
        ] {
            assert!(validate_ordered_reaction_state(&invalid).is_err());
        }
    }

    #[test]
    fn ordered_reaction_source_metadata_requires_complete_scoped_identity() {
        let row = |bot, update| SnapshotRow {
            table: "telegram_message_reactions".into(),
            values: [
                ("reaction_bot_id".into(), bot),
                ("reaction_update_id".into(), update),
            ]
            .into_iter()
            .collect(),
        };
        assert!(
            validate_ordered_reaction_metadata(&row(LogicalValue::Null, LogicalValue::Null))
                .is_ok()
        );
        assert!(validate_ordered_reaction_metadata(&row(
            LogicalValue::Int(93),
            LogicalValue::Int(0)
        ))
        .is_ok());
        assert!(validate_ordered_reaction_metadata(&row(
            LogicalValue::Int(93),
            LogicalValue::Null
        ))
        .is_err());
        assert!(validate_ordered_reaction_metadata(&row(
            LogicalValue::Int(0),
            LogicalValue::Int(1)
        ))
        .is_err());
        assert!(validate_ordered_reaction_metadata(&row(
            LogicalValue::Int(93),
            LogicalValue::Int(-1)
        ))
        .is_err());
    }

    #[test]
    fn reaction_typed_keys_canonical_only() {
        for valid in [
            "[]",
            r#"[{"type":"paid"}]"#,
            r#"[{"emoji":"👍","type":"emoji"}]"#,
            r#"[{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"},{"type":"paid"}]"#,
            r#"[{"document_id":"90071992547409931234","type":"custom_emoji"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]"#,
        ] {
            validate_reaction_key(valid).unwrap();
        }
        for invalid in [
            "{}",
            "null",
            r#"[{"type":"emoji","emoji":"👍"}]"#,
            r#"[{"type":"paid","unknown":1}]"#,
            r#"[{"custom_emoji_id":9,"type":"custom_emoji"}]"#,
            r#"[{"document_id":9,"type":"custom_emoji"}]"#,
            r#"[{"custom_emoji_id":"9","document_id":"9","type":"custom_emoji"}]"#,
            r#"[{"type":"future"}]"#,
            r#"[{"type":"paid","type":"paid"}]"#,
            r#"[{"emoji":null,"type":"emoji"}]"#,
        ] {
            assert!(validate_reaction_key(invalid).is_err(), "{invalid}");
        }
        assert_ne!(
            sql_tokens(REACTION_INDEX),
            sql_tokens(&REACTION_INDEX.replace("UNIQUE ", ""))
        );
    }
    #[test]
    fn gemma2_generation_clock_cross_row_boundary() {
        let clock = |singleton: i64, generation: i64| SnapshotRow {
            table: "telegram_gemma2_claim_clock".into(),
            values: [
                ("singleton".into(), LogicalValue::Int(singleton)),
                ("generation".into(), LogicalValue::Int(generation)),
            ]
            .into_iter()
            .collect(),
        };
        let claim = |generation: i64| SnapshotRow {
            table: "telegram_message_embeddings_gemma2".into(),
            values: [("claim_generation".into(), LogicalValue::Int(generation))]
                .into_iter()
                .collect(),
        };
        let mut valid = Gemma2GenerationEvidence::default();
        valid.observe(&claim(7)).unwrap();
        valid.observe(&clock(1, 11)).unwrap();
        valid.observe(&claim(0)).unwrap();
        valid.finish().unwrap();
        let mut low = Gemma2GenerationEvidence::default();
        low.observe(&clock(1, 6)).unwrap();
        low.observe(&claim(7)).unwrap();
        assert!(low.finish().is_err());
        assert!(Gemma2GenerationEvidence::default().finish().is_err());
        let mut state = Gemma2GenerationEvidence::default();
        assert!(state.observe(&clock(2, 0)).is_err());
        assert!(state.observe(&clock(1, -1)).is_err());
        assert!(state.observe(&clock(1, i64::MAX)).is_err());
        assert!(state.observe(&claim(-1)).is_err());
        state.observe(&clock(1, 0)).unwrap();
        assert!(state.observe(&clock(1, 0)).is_err());
        let mut empty = Gemma2GenerationEvidence::default();
        empty.observe(&clock(1, 0)).unwrap();
        empty.finish().unwrap();
    }
    #[test]
    fn timestamp_domain_exactly_canonical() {
        for s in [
            "2026-01-01 00:00:00+00:00",
            "2026-01-01 00:00:00.123456+00:00",
        ] {
            timestamp(s).unwrap();
        }
        for s in [
            "infinity",
            "-infinity",
            "2026-01-01T00:00:00Z",
            "2026-01-01 01:00:00+01:00",
            "2026-01-01 00:00:00.10+00:00",
            "+10000-01-01 00:00:00+00:00",
            "-0001-01-01 00:00:00+00:00",
        ] {
            assert!(timestamp(s).is_err(), "{s}");
        }
    }
}
