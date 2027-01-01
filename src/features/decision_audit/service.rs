use super::{
    client::{DecisionAssessment, DecisionClient, Failure, POLICY_VERSION, QUESTIONS},
    repeated_offer,
    repo::{self, DecisionJob},
};
use crate::{
    config::Config,
    config_file::LocalCascadeMode,
    features::{
        jobs::{
            policy::EXTERNAL_ANALYSIS_POLL,
            worker::{PollOutcome, WorkerId, WorkerSpec, WorkerSupervisor, run_poll_worker},
        },
        new_user_analysis::profile_context::{
            PROFILE_CONTEXT_VERSION, looks_like_feminine_first_name, telegram_id_model_for_date,
        },
        new_user_audit::{deterministic, local_cascade::hash_bytes, structure},
        user_profiles::avatar::cache_profile_avatar,
    },
};
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::{FromRow, PgPool};
use teloxide::Bot;
use teloxide_antispam::{
    preprocess::{PREPROCESSING_VERSION, prepare_text},
    signals::telegram_id_spam_probability,
};

#[derive(Debug, Clone, PartialEq, FromRow)]
pub struct DecisionObservationInputs {
    pub user_id: i64,
    pub text: String,
    pub edited_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub message_count: i64,
    pub text_ordinal: i64,
    pub entities: serde_json::Value,
    pub age_seconds: Option<i64>,
    pub label_id: i64,
    pub normal_veto: bool,
    pub trusted: bool,
    pub sticker_obj: Option<serde_json::Value>,
    pub parent_text: Option<String>,
    pub first_name: Option<String>,
    pub avatar_file_id: Option<String>,
    pub avatar_unique_id: Option<String>,
}

const SHORT_BAIT_MAX_CHARS: usize = 80;

/// Bounded versioned Unicode view для коротких эвфемизмов. Длинный текст
/// не обрезается до bait-префикса и не считается коротким приглашением.
fn normalized_short_text(text: &str) -> Option<String> {
    let bounded: String = text.chars().take(structure::MAX_INPUT_CHARS + 1).collect();
    if bounded.chars().count() > structure::MAX_INPUT_CHARS {
        return None;
    }
    let prepared = prepare_text(&bounded);
    let normalized = prepared
        .canonical
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    (normalized.chars().count() <= SHORT_BAIT_MAX_CHARS).then_some(normalized)
}

fn contains_word(normalized: &str, word: &str) -> bool {
    normalized.split(' ').any(|token| token == word)
}

fn is_priimu_bait(normalized: &str) -> bool {
    contains_word(normalized, "приму")
}

/// Отдельный токен «приму» после bounded Unicode-нормализации. Это только
/// локальный hint: санкцию по-прежнему разрешает модель и общий threshold.
#[cfg(test)]
fn contains_priimu_bait(text: &str) -> bool {
    normalized_short_text(text).is_some_and(|normalized| is_priimu_bait(&normalized))
}

fn short_invitation_normalized(normalized: &str) -> bool {
    matches!(
        normalized,
        "приму"
            | "приму к себе"
            | "приму мужчину"
            | "есть время сегодня"
            | "свободна сегодня"
            | "жду в гости"
            | "встречусь"
            | "встречусь свободна"
            | "свободна для встреч"
            | "свободна для встреч есть выезд"
            | "свободна сейчас встречусь пиши"
    ) || normalized == "кто в гости"
        || normalized.ends_with(" кто в гости")
}

/// Короткие завуалированные приглашения не доказывают спам.
/// Это лишь повод запросить Decision с доступными сигналами профиля.
#[cfg(test)]
fn short_adult_contact_bait(text: &str) -> bool {
    normalized_short_text(text).is_some_and(|normalized| short_invitation_normalized(&normalized))
}

fn short_bait_for_decision(
    priimu_bait: bool,
    short_invitation: bool,
    feminine_name_pattern: bool,
    avatar_observable: bool,
) -> bool {
    priimu_bait || ((feminine_name_pattern || avatar_observable) && short_invitation)
}

/// Actual PostgreSQL source projection shared with native staging comparison.
/// No database writes or provider calls occur in this function.
pub async fn load_observation_inputs_pg(
    pool: &PgPool,
    chat_id: i64,
    message_id: i32,
) -> anyhow::Result<Option<DecisionObservationInputs>> {
    let source_sql = r#"
        select m.user_id,coalesce(m.text,'') as text,m.edited_at,m.created_at,activity.message_count,
          (select count(*)+1 from (select 1 from telegram_messages earlier
            where earlier.chat_id=m.chat_id and earlier.user_id=m.user_id
              and earlier.message_id<m.message_id and AUTHORED_CONTENT_PREDICATE
              and nullif(trim(earlier.text),'') is not null limit 10
          ) prior_texts) as text_ordinal,
          coalesce(m.raw_json->'entities',m.raw_json->'caption_entities','[]'::jsonb) as entities,
          extract(epoch from (now()-activity.first_content_at))::bigint as age_seconds,
          coalesce(l.id,0) as label_id,coalesce(l.label='not_spam',false) as normal_veto,
          (coalesce(p.is_bot,false) or (coalesce(s.is_admin,false) and coalesce(s.is_present,false) and s.observed_at >= now() - interval '30 days')) as trusted,
          m.raw_json->'sticker' as sticker_obj,
          parent.text as parent_text,
          p.first_name,
          p.profile_photo_file_id as avatar_file_id,p.profile_photo_file_unique_id as avatar_unique_id
        from telegram_messages m join telegram_chat_users u on u.chat_id=m.chat_id and u.telegram_user_id=m.user_id
        cross join lateral (AUTHORED_ACTIVITY) activity
        left join telegram_user_profiles p on p.telegram_user_id=m.user_id
        left join telegram_chat_member_snapshots s on s.chat_id=m.chat_id and s.telegram_user_id=m.user_id
        left join lateral (select id,label from spam_label_events where chat_id=m.chat_id and telegram_user_id=m.user_id
          order by created_at desc,id desc limit 1) l on true
        left join lateral (select p.text from telegram_messages p
          where p.chat_id=m.chat_id and p.message_id=m.reply_to_message_id limit 1) parent on true
        where m.chat_id=$1 and m.message_id=$2 and m.source_channel_id is null and m.sender_chat_id is null and not m.is_automatic_forward"#;
    let activity_sql = crate::db::telegram::AUTHORED_ACTIVITY_SQL
        .replace(
            "AUTHORED_CONTENT_PREDICATE",
            crate::db::telegram::AUTHORED_CONTENT_SQL,
        )
        .replace("$LIMIT", "$3");
    let source_sql = source_sql
        .replace("AUTHORED_ACTIVITY", &activity_sql)
        .replace(
            "AUTHORED_CONTENT_PREDICATE",
            crate::db::telegram::AUTHORED_CONTENT_SQL,
        );
    let source: Option<DecisionObservationInputs> = sqlx::query_as(sqlx::AssertSqlSafe(source_sql))
        .bind(chat_id)
        .bind(message_id)
        .bind(deterministic::text_stream_limits().0)
        .fetch_optional(pool)
        .await?;
    Ok(source)
}

/// SQL-only дешёвая стадия после ingest; не ждёт profile API, LLM или embedding.
/// Родитель, биография и текст чужих сообщений в author_message не попадают.
pub async fn observe_message(
    pool: &PgPool,
    config: &Config,
    chat_id: i64,
    message_id: i32,
) -> anyhow::Result<()> {
    if !config.community.moderation.enabled
        || !config.chat_allows(chat_id, |chat| chat.ingest && chat.moderation)
    {
        return Ok(());
    }
    let local_enabled =
        config.community.moderation.local_cascade.mode != LocalCascadeMode::Disabled;
    if !local_enabled && !repo::enabled_for_chat(config, chat_id) {
        return Ok(());
    }
    let source = load_observation_inputs_pg(pool, chat_id, message_id).await?;
    let Some(source) = source else {
        return Ok(());
    };
    if crate::telegram::identity::is_channel_sender_proxy(source.user_id) {
        return Ok(());
    }
    let allowed = !source.normal_veto && !source.trusted;
    let prior_offer_ids = if allowed
        && super::repo::enabled_for_chat(config, chat_id)
        && repeated_offer::matches(&source.text)
    {
        let mut conn = pool.acquire().await?;
        repeated_offer::prior_ids(
            &mut conn,
            chat_id,
            message_id,
            source.user_id,
            &source.text,
            false,
        )
        .await?
    } else {
        Vec::new()
    };
    let eligible = observation_eligible(&source, &prior_offer_ids);
    let contacts = if eligible {
        super::contacts::extract(
            pool,
            chat_id,
            source.user_id,
            &source.text,
            &source.entities,
        )
        .await?
    } else {
        Default::default()
    };
    let Some(draft) = prepare_observation(config, &source, contacts, prior_offer_ids) else {
        tracing::debug!(
            chat_id,
            message_id,
            reason = observation_skip_reason(&source),
            "cheap moderation skipped"
        );
        return Ok(());
    };
    sqlx::query("insert into moderation_text_observations (instance_id,chat_id,message_id,user_id,source_hash,eligible,reason,local_candidate,features) values ($1,$2,$3,$4,$5,$6,$7,$8,$9) on conflict (instance_id,chat_id,message_id) do update set source_hash=excluded.source_hash,eligible=excluded.eligible,reason=excluded.reason,local_candidate=excluded.local_candidate,features=excluded.features,observed_at=now()")
        .bind(&config.community.instance.id).bind(chat_id).bind(message_id).bind(source.user_id).bind(&draft.source_hash)
        .bind(true).bind(draft.reason).bind(draft.local_candidate).bind(&draft.observation).execute(pool).await?;
    // Shadow-наблюдение статичного стикера eligible-автора: текстовый путь
    // ниже стикер-only сообщения отсекает, а картинка может быть самой
    // рекламой. Ошибка постановки не влияет на остальную модерацию.
    if config
        .community
        .moderation
        .decision
        .sticker_embeddings_enabled
        && repo::enabled_for_chat(config, chat_id)
        && let Some(sticker_obj) = &source.sticker_obj
        && let Some(sticker_ref) =
            crate::features::sticker_embeddings::sticker_ref_from_object(sticker_obj)
        && let Err(error) = crate::features::sticker_embeddings::enqueue_sticker_message(
            pool,
            chat_id,
            source.user_id,
            message_id,
            &sticker_ref,
        )
        .await
    {
        tracing::warn!(
            chat_id,
            message_id,
            error_kind = "sticker_embedding_enqueue_failed",
            "sticker embedding observation enqueue failed: {error:#}"
        );
    }
    if !draft.requires_job(config, &source, chat_id) {
        return Ok(());
    }
    let local_candidate = draft.local_candidate;
    let post_topic = super::topics::load_post_topic(pool, config, chat_id, message_id).await?;
    let spam_examples = super::examples::load_for_message(pool, chat_id, source.user_id).await?;
    let job = prepare_job(
        config,
        chat_id,
        message_id,
        source,
        draft,
        post_topic,
        spam_examples,
    )?;
    let queued = repo::enqueue(pool, config, &job).await?;
    sqlx::query("update moderation_text_observations set features=jsonb_set(features,'{decision_enqueue}',$4) where instance_id=$1 and chat_id=$2 and message_id=$3")
        .bind(&config.community.instance.id).bind(chat_id).bind(message_id).bind(serde_json::to_value(queued)?).execute(pool).await?;
    tracing::info!(
        chat_id,
        message_id,
        local_candidate,
        decision_enqueue = ?queued,
        "cheap moderation observed"
    );
    Ok(())
}

/// Private shared policy. No runtime effects or source ownership separated
/// from the actual backend snapshot are inferred here.
pub(crate) fn observation_eligible(
    source: &DecisionObservationInputs,
    prior_offer_ids: &[i32],
) -> bool {
    !source.normal_veto
        && !source.trusted
        && (source
            .age_seconds
            .is_some_and(|age| deterministic::text_stream_eligible(source.message_count, age))
            || prior_offer_ids.len() == 2)
}
fn observation_skip_reason(source: &DecisionObservationInputs) -> &'static str {
    if source.normal_veto {
        "manual_not_spam"
    } else if source.trusted {
        "trusted"
    } else {
        "not_eligible"
    }
}
pub(crate) struct ObservationDraft {
    pub source_hash: String,
    pub reason: &'static str,
    pub local_candidate: bool,
    pub observation: serde_json::Value,
    features: structure::StructuralFeatures,
    contacts: super::contacts::ContactFeatures,
    prior_offer_ids: Vec<i32>,
    short_invitation: bool,
    priimu_bait: bool,
    feminine_name_pattern: bool,
    avatar_observable: bool,
}
impl ObservationDraft {
    pub(crate) fn requires_job(
        &self,
        config: &Config,
        source: &DecisionObservationInputs,
        chat_id: i64,
    ) -> bool {
        repo::enabled_for_chat(config, chat_id)
            && !source.text.trim().is_empty()
            && (source.text_ordinal <= config.community.moderation.decision.initial_texts
                || self.local_candidate
                || self.contacts.external_candidate()
                || self.features.obfuscation_score >= 40)
    }
}
pub(crate) fn prepare_observation(
    config: &Config,
    source: &DecisionObservationInputs,
    contacts: super::contacts::ContactFeatures,
    prior_offer_ids: Vec<i32>,
) -> Option<ObservationDraft> {
    if !observation_eligible(source, &prior_offer_ids) {
        return None;
    }
    let repeated_offer = prior_offer_ids.len() == 2;
    let campaign = deterministic::classify(
        Some(&source.text),
        source.message_count,
        source.age_seconds,
        false,
    );
    // Местный hint не является диагнозом или санкцией: он только возвращает
    // в очередь Decision короткий текст ПОСЛЕ первых initial_texts сообщений.
    // ФИО и username не отправляем внешней модели; передаём только boolean.
    let feminine_name_pattern = looks_like_feminine_first_name(source.first_name.as_deref());
    let avatar_observable = config.community.moderation.decision.avatar_enabled
        && source.avatar_file_id.is_some()
        && source.avatar_unique_id.is_some();
    // Один normalized_short_text на оба предиката вместо двух prepare_text.
    let normalized_short = normalized_short_text(&source.text);
    let short_invitation = normalized_short
        .as_deref()
        .is_some_and(short_invitation_normalized);
    let priimu_bait = normalized_short.as_deref().is_some_and(is_priimu_bait);
    let short_bait_candidate = short_bait_for_decision(
        priimu_bait,
        short_invitation,
        feminine_name_pattern,
        avatar_observable,
    );
    let local_candidate = campaign.is_some() || short_bait_candidate || repeated_offer;
    let reason = if repeated_offer {
        "repeated_budget_offer"
    } else if contacts.external_candidate() {
        "external_contact"
    } else if local_candidate {
        "local_candidate"
    } else {
        "no_local_signal"
    };
    let features = structure::extract(&source.text);
    let source_hash = hash_bytes(source.text.as_bytes());
    let mut observation = json!({"structure":features,"normalization":prepare_text(&source.text.chars().take(structure::MAX_INPUT_CHARS).collect::<String>()).flags,
        "external_contacts":contacts,"normalization_version":PREPROCESSING_VERSION,"rule":campaign.as_ref().map(|c|&c.rule),"rule_version":deterministic::RULE_VERSION,
        "short_bait_candidate":short_bait_candidate});
    if repeated_offer {
        observation["repeated_offer"] =
            json!({"version": repeated_offer::VERSION, "prior_ids": &prior_offer_ids});
    }
    Some(ObservationDraft {
        source_hash,
        reason,
        local_candidate,
        observation,
        features,
        contacts,
        prior_offer_ids,
        short_invitation,
        priimu_bait,
        feminine_name_pattern,
        avatar_observable,
    })
}

pub(crate) fn prepare_job(
    config: &Config,
    chat_id: i64,
    message_id: i32,
    source: DecisionObservationInputs,
    draft: ObservationDraft,
    post_topic: Option<(String, super::topics::PostSnapshot)>,
    spam_examples: super::examples::Context,
) -> anyhow::Result<DecisionJob> {
    let ObservationDraft {
        source_hash,
        features,
        contacts,
        prior_offer_ids,
        short_invitation,
        priimu_bait,
        feminine_name_pattern,
        avatar_observable,
        ..
    } = draft;
    let repeated_offer = prior_offer_ids.len() == 2;
    let settings = &config.community.moderation.decision;
    let id_model = config
        .moderation_risk_profile()
        .and_then(|profile| telegram_id_model_for_date(profile, source.created_at.date_naive()));
    let id_probability = id_model
        .as_ref()
        .map(|model| telegram_id_spam_probability(source.user_id, model));
    let mut input = json!({"author_message":crate::features::new_user_analysis::bounded_audit_text_with_limit(Some(&source.text.chars().take(structure::MAX_INPUT_CHARS).collect::<String>()), settings.max_input_chars),
        "chat_policy":settings.chat_policy,"structural_features":features,"external_contacts":contacts,
        "profile_signals":{"version":PROFILE_CONTEXT_VERSION,
            "feminine_first_name_pattern":feminine_name_pattern,"avatar_observable":avatar_observable,
            "telegram_id_spam_probability":id_probability,"telegram_id_model_version":id_model.as_ref().map(|model|&model.version),
            "evaluated_on_utc":source.created_at.date_naive()},
        "text_signals":{"short_invitation":short_invitation,"priimu_bait":priimu_bait,
            "rkn_vpn_context":teloxide_antispam::scoring::is_rkn_vpn_restriction_context(source.parent_text.as_deref().unwrap_or_default())},
        "topic_context":{"chat_topic":settings.chat_topic,"post_topic":post_topic.as_ref().map(|(text,_)|text)},
        "spam_examples":spam_examples.texts,
        "_spam_example_sources":spam_examples.sources,
        "_post_context":post_topic.as_ref().map(|(_,snapshot)|snapshot),
        "score_captcha":settings.mode==crate::config_file::DecisionMode::ScoreCaptcha,
        "configuration_hash":configuration_hash(config)});
    // The bounded activity query is exact only inside the newcomer limit.
    // Outside it disclose a lower bound, never present it as an exact count.
    let count_field = if source.message_count > deterministic::text_stream_limits().0 {
        "observed_message_count_at_least"
    } else {
        "observed_message_count"
    };
    input["profile_signals"][count_field] = json!(source.message_count);
    if repeated_offer {
        input["text_signals"]["same_author_exact_offer_repeat_min"] = json!(3);
        input["_repeated_offer"] =
            json!({"version": repeated_offer::VERSION, "prior_ids": prior_offer_ids});
    }
    let (avatar_file_id, avatar_unique_id) = match (
        settings.avatar_enabled,
        source.avatar_file_id,
        source.avatar_unique_id,
    ) {
        (true, Some(file), Some(unique)) => (Some(file), Some(unique)),
        _ => (None, None),
    };
    let question_version = hash_bytes(QUESTIONS.as_bytes());
    let snapshot_hash = hash_bytes(&serde_json::to_vec(
        &json!({"source_hash":source_hash,"edited_at":source.edited_at,
        "input":input,"label_id":source.label_id,"avatar_unique_id":avatar_unique_id,
        "model":settings.model,"questions":question_version,"normalization":PREPROCESSING_VERSION,"policy":POLICY_VERSION}),
    )?);
    Ok(DecisionJob {
        id: 0,
        instance_id: config.community.instance.id.clone(),
        chat_id,
        message_id,
        user_id: source.user_id,
        snapshot_hash,
        source_hash,
        source_edited_at: source.edited_at,
        label_event_id: source.label_id,
        question_version,
        normalization_version: PREPROCESSING_VERSION.into(),
        policy_version: POLICY_VERSION.into(),
        model: settings.model.clone(),
        status: repo::DecisionJobStatus::Pending,
        input_json: input,
        avatar_file_id,
        avatar_unique_id,
        attempts: 0,
        fence: 0,
    })
}

/// Уже существующий bounded profile worker может добавить доступный аватар к
/// тому же тексту. Обновление профиля не превращается в внешний запрос на каждый пост.
pub async fn observe_latest_author_message(
    pool: &PgPool,
    config: &Config,
    chat_id: i64,
    user_id: i64,
) -> anyhow::Result<()> {
    if !repo::enabled_for_chat(config, chat_id)
        || !config.community.moderation.decision.avatar_enabled
    {
        return Ok(());
    }
    let message: Option<i32> = sqlx::query_scalar("select message_id from telegram_messages where chat_id=$1 and user_id=$2 and source_channel_id is null order by created_at desc,message_id desc limit 1")
        .bind(chat_id).bind(user_id).fetch_optional(pool).await?;
    if let Some(message_id) = message {
        observe_message(pool, config, chat_id, message_id).await?;
    }
    Ok(())
}

pub fn configuration_hash(config: &Config) -> String {
    let moderation = &config.community.moderation;
    hash_bytes(&serde_json::to_vec(&json!({"decision":moderation.decision,
        "profile_context_version":PROFILE_CONTEXT_VERSION,
        "topic_sources":{"primary_chat":config.discussion_chat_id,"primary_channel":config.source_channel_id,
            "routes":config.community.first_comment.routes.iter().map(|r|(r.source_channel_id,&r.discussion_chat)).collect::<Vec<_>>()},
        "id_risk_profile":config.moderation_risk_profile().map(|p|json!({"version":p.version,"telegram_id":p.telegram_id.as_ref().map(|m|json!({"floor":m.floor,"ceil":m.ceil,"k":m.k,"midpoint_billion":m.midpoint_billion,"version":m.version})),"telegram_id_time":p.telegram_id_time})),
        "captcha_enabled":moderation.captcha_enabled,"captcha_dry_run":moderation.captcha_dry_run,
        "captcha_threshold":moderation.captcha_threshold,"captcha_ttl_sec":moderation.captcha_ttl_sec}))
        .expect("validated serializable decision configuration"))
}

// Only the assessment lifecycle is shared. The existing PG action
// executor remains unchanged and native shadow must never execute it.
#[derive(Clone, Copy)]
enum AssessmentStore<'a> {
    Postgres(&'a PgPool),
    #[cfg(feature = "turso-ops")]
    Native(&'a repo::embedded::TursoDecisionRepository),
}

impl AssessmentStore<'_> {
    async fn claim(self, config: &Config) -> anyhow::Result<Option<DecisionJob>> {
        match self {
            Self::Postgres(pool) => repo::claim(pool, config).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(native) => native.claim().await,
        }
    }

    async fn complete(
        self,
        job: &DecisionJob,
        assessment: &DecisionAssessment,
        latency: u64,
    ) -> anyhow::Result<bool> {
        match self {
            Self::Postgres(pool) => repo::complete(pool, job, assessment, latency).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(native) => native.complete(job, assessment, latency).await,
        }
    }

    async fn fail(self, job: &DecisionJob, error: Failure) -> anyhow::Result<bool> {
        match self {
            Self::Postgres(pool) => repo::fail(pool, job, error).await,
            #[cfg(feature = "turso-ops")]
            Self::Native(native) => native.fail(job, error).await,
        }
    }

    fn accepts_job(self, job: &DecisionJob) -> bool {
        #[cfg(not(feature = "turso-ops"))]
        let _ = job;
        match self {
            Self::Postgres(_) => true,
            // Imported or malformed jobs must not create orphaned action
            // handoff or trigger vendor traffic under a shadow-only worker.
            #[cfg(feature = "turso-ops")]
            Self::Native(_) => {
                job.input_json
                    .get("score_captcha")
                    .and_then(serde_json::Value::as_bool)
                    == Some(false)
            }
        }
    }
}

// One narrow transport boundary allows the real worker and durable stores to
// be tested with a deterministic local assessor without any provider call.
pub(super) trait DecisionAssessor: Send + Sync {
    fn assess<'a>(
        &'a self,
        input: &'a serde_json::Value,
        avatar: Option<&'a str>,
    ) -> impl std::future::Future<Output = Result<(DecisionAssessment, u64), Failure>> + Send + 'a;
}

impl DecisionAssessor for DecisionClient {
    async fn assess(
        &self,
        input: &serde_json::Value,
        avatar: Option<&str>,
    ) -> Result<(DecisionAssessment, u64), Failure> {
        DecisionClient::assess(self, input, avatar).await
    }
}

pub(super) enum DecisionWorkerStore {
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    NativeShadow(std::sync::Arc<repo::embedded::TursoDecisionRepository>),
}

impl DecisionWorkerStore {
    fn assessment(&self) -> AssessmentStore<'_> {
        match self {
            Self::Postgres(pool) => AssessmentStore::Postgres(pool),
            #[cfg(feature = "turso-ops")]
            Self::NativeShadow(native) => AssessmentStore::Native(native),
        }
    }
}

pub fn spawn_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    pool: PgPool,
    config: std::sync::Arc<Config>,
) -> anyhow::Result<()> {
    if !config.community.moderation.enabled || !config.community.moderation.decision.enabled {
        return Ok(());
    }
    let client = DecisionClient::new(&config.community.moderation.decision)?;
    spawn_decision_worker(
        supervisor,
        bot,
        DecisionWorkerStore::Postgres(pool),
        config,
        client,
    )
}

// Explicit shadow-only worker for a separately qualified instance database.
// The application does not yet select a native owner, and ScoreCaptcha
// still requires a fully qualified action executor.
#[cfg(feature = "turso-ops")]
#[allow(dead_code)] // Not registered by app::run until native runtime qualification.
pub(crate) fn spawn_native_shadow_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    native: std::sync::Arc<repo::embedded::TursoDecisionRepository>,
    config: std::sync::Arc<Config>,
) -> anyhow::Result<()> {
    native.require_shadow_worker_config(&config)?;
    let client = DecisionClient::new(&config.community.moderation.decision)?;
    spawn_decision_worker(
        supervisor,
        bot,
        DecisionWorkerStore::NativeShadow(native),
        config,
        client,
    )
}

pub(super) fn spawn_decision_worker<C: DecisionAssessor + 'static>(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    backend: DecisionWorkerStore,
    config: std::sync::Arc<Config>,
    client: C,
) -> anyhow::Result<()> {
    #[cfg(feature = "turso-ops")]
    if let DecisionWorkerStore::NativeShadow(native) = &backend {
        native.require_shadow_worker_config(&config)?;
    }
    supervisor.spawn(WorkerId::DecisionAudit, move |shutdown| async move {
        run_poll_worker(
            WorkerSpec::new(WorkerId::DecisionAudit, EXTERNAL_ANALYSIS_POLL),
            shutdown,
            || async {
                let action_failed = match &backend {
                    DecisionWorkerStore::Postgres(pool) => {
                        match super::actions::process_next(&bot, pool, &config).await {
                            Ok(true) => return PollOutcome::Processed,
                            Ok(false) => false,
                            Err(_) => true,
                        }
                    }
                    #[cfg(feature = "turso-ops")]
                    DecisionWorkerStore::NativeShadow(_) => false,
                };
                match process_next_assessment(&bot, backend.assessment(), &config, &client).await {
                    Ok(true) => PollOutcome::Processed,
                    Ok(false) if action_failed => PollOutcome::Failed("action_operation_failed"),
                    Ok(false) => PollOutcome::Idle,
                    Err(_) => PollOutcome::Failed("decision_operation_failed"),
                }
            },
        )
        .await;
    });
    Ok(())
}

pub async fn process_next(
    bot: &Bot,
    pool: &PgPool,
    config: &Config,
    client: &DecisionClient,
) -> anyhow::Result<bool> {
    process_next_assessment(bot, AssessmentStore::Postgres(pool), config, client).await
}

async fn process_next_assessment<C: DecisionAssessor>(
    bot: &Bot,
    store: AssessmentStore<'_>,
    config: &Config,
    client: &C,
) -> anyhow::Result<bool> {
    let Some(job) = store.claim(config).await? else {
        return Ok(false);
    };
    if !store.accepts_job(&job) {
        store.fail(&job, Failure::Configuration).await?;
        return Ok(true);
    }
    let avatar = if job.avatar_file_id.is_some() {
        match tokio::time::timeout(
            std::time::Duration::from_secs(30),
            cache_profile_avatar(
                bot,
                &config.static_files_dir,
                job.user_id,
                job.avatar_file_id.as_deref(),
                job.avatar_unique_id.as_deref(),
            ),
        )
        .await
        {
            Ok(Ok(Some(image))) => image.base64().await.ok(),
            _ => None,
        }
    } else {
        None
    };
    if job.avatar_file_id.is_some() && avatar.is_none() {
        store.fail(&job, Failure::ImageUnavailable).await?;
        return Ok(true);
    }
    match client.assess(&job.input_json, avatar.as_deref()).await {
        Ok((assessment, latency)) => {
            let current = store.complete(&job, &assessment, latency).await?;
            tracing::info!(job_id=job.id,current,latency_ms=latency,verdict=?assessment.verdict(),"decision shadow completed");
        }
        Err(error) => {
            store.fail(&job, error).await?;
            tracing::warn!(
                job_id = job.id,
                error_kind = error.kind(),
                "decision shadow unavailable; local moderation unaffected"
            );
        }
    }
    Ok(true)
}

#[cfg(test)]
mod short_bait_tests {
    use super::{contains_priimu_bait, short_adult_contact_bait, short_bait_for_decision};

    #[test]
    fn short_invitations_reach_decision_candidate_gate() {
        for sample in [
            "Приму",
            "Приму к себе!!!",
            "Пpиму\u{200b} к себе!!!",
            "Есть время сегодня?",
            "Котики, мне скучно, кто в гости?",
            "\u{200b}Котики, мне скучно, кто в гости? 😘",
            "Есть время сегодня 💖",
            "Приму мужчину ❤️",
            "Встречусь,свободна ❤️🥰",
            "Свободна для встреч\nЕсть выезд ❤️",
        ] {
            assert!(short_adult_contact_bait(sample), "{sample}");
        }
    }

    #[test]
    fn standalone_priimu_is_a_hint_without_profile_context() {
        for sample in [
            "Приму",
            "Приму сегодня",
            "Приму для встречи",
            "Пpиму\u{200b} к себе!!!",
            "Приму PR после тестов",
        ] {
            assert!(contains_priimu_bait(sample), "{sample}");
        }
        for sample in [
            "Прuму",
            "Приём ведётся по записи",
            "примут заявку",
            "Хороший день",
        ] {
            assert!(!contains_priimu_bait(sample), "{sample}");
        }
        assert!(!contains_priimu_bait(&format!(
            "Приму{}",
            " ".repeat(20_000)
        )));
    }

    #[test]
    fn profile_context_is_only_needed_for_other_short_invitations() {
        assert!(short_bait_for_decision(true, false, false, false));
        assert!(short_bait_for_decision(false, true, true, false));
        assert!(short_bait_for_decision(false, true, false, true));
        assert!(!short_bait_for_decision(false, true, false, false));
        assert!(!short_bait_for_decision(false, false, true, true));
    }

    #[test]
    fn unrelated_mentions_do_not_match_short_invitation() {
        for sample in [
            "Приём ведётся по записи",
            "Приму PR после тестов",
            "Есть время сегодня посмотреть логи?",
            "Встречусь с командой после работы",
            "Свободна для встреч с партнёрами по проекту",
            "Кто в гости к нам приехал на фестиваль? Тут будет длинное обсуждение, а не краткое приглашение.",
        ] {
            assert!(!short_adult_contact_bait(sample), "{sample}");
        }
        assert!(!short_adult_contact_bait(&format!(
            "Приму{}",
            " ".repeat(20_000)
        )));
    }
}
