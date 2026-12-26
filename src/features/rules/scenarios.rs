//! T09 (award, quiz, game timers) and T10 (first text, unique likes, 24h flood)
//! authoritative native Rust handlers using `RuleStore` transactional semantics.

use serde_json::Value;

use super::{
    plan::{CommitOutcome, Grant, NormalizedEvent, PlanRejection, RuleAction, ScopePolicy},
    store::{CommitRequest, RuleStore, StoreError, run_with_conflict_retry},
};

/// T09: Admin replies `"спикер"` (+10) or `"польза"` (+2) to another user's message.
/// Business key `(bot, chat, message, reason)` deduplicates even across new `update_id`s.
pub async fn run_award<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
) -> Result<CommitOutcome, StoreError> {
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id) || !policy.authorized() {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::DisabledOrUnconfirmed,
        ));
    }
    if event.event_kind != "message.created" || event.actor_is_admin != Some(true) {
        return Ok(CommitOutcome::Duplicate); // no-op
    }
    let (Some(actor), Some(target), Some(reply_id)) =
        (&event.actor, &event.target, event.reply_message_id)
    else {
        return Ok(CommitOutcome::Duplicate);
    };
    if actor == target {
        return Ok(CommitOutcome::Duplicate);
    }
    let cmd = event.command_text();
    let (delta, reason) = match cmd.as_str() {
        "спикер" => (10i64, "спикер"),
        "польза" => (2i64, "польза"),
        _ => return Ok(CommitOutcome::Duplicate),
    };
    let biz_key = format!("award/{reply_id}/{reason}");
    let plan = vec![RuleAction::Points {
        user_id: target.clone(),
        delta,
        business_key: biz_key,
        reason: reason.to_owned(),
    }];
    store
        .commit_plan(CommitRequest {
            policy,
            revision_id,
            event_id: &event.event_id,
            rule_id: "award",
            is_stop: false,
            now: event.occurred_at,
            read_set: &[],
            plan: &plan,
            timer_job_key: None,
            timer_generation: None,
        })
        .await
}

/// T09: Concurrent quiz — first successful atomic capture of `winner/<round>` wins.
/// Uses optimistic read-set versioning + conflict retry (same logical time).
pub async fn run_quiz<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
) -> Result<CommitOutcome, StoreError> {
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id) || !policy.authorized() {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::DisabledOrUnconfirmed,
        ));
    }
    if event.event_kind != "message.created" || event.actor_is_admin != Some(false) {
        return Ok(CommitOutcome::Duplicate);
    }
    let (Some(round), Some(answer), Some(actor), Some(text)) = (
        &event.quiz_round,
        &event.quiz_answer,
        &event.actor,
        &event.text,
    ) else {
        return Ok(CommitOutcome::Duplicate);
    };
    if text != answer {
        return Ok(CommitOutcome::Duplicate);
    }
    let winner_key = format!("winner/{round}");
    let biz_key = format!("quiz/{round}");
    run_with_conflict_retry(|_| async {
        if !policy.allows(Grant::StateRead) {
            return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
                Grant::StateRead,
            )));
        }
        let observed = store
            .read_state(policy.bot_id, policy.chat_id, "quiz", &winner_key)
            .await?;
        if observed.value.is_some() {
            return Ok(CommitOutcome::Duplicate);
        }
        let read_set = vec![(winner_key.clone(), observed.version)];
        let plan = vec![
            RuleAction::StatePut {
                key: winner_key.clone(),
                value: Value::String(actor.clone()),
            },
            RuleAction::Points {
                user_id: actor.clone(),
                delta: 5,
                business_key: biz_key.clone(),
                reason: format!("quiz round {round}"),
            },
            RuleAction::Reply {
                text: "Верно!".into(),
            },
        ];
        store
            .commit_plan(CommitRequest {
                policy,
                revision_id,
                event_id: &event.event_id,
                rule_id: "quiz",
                is_stop: false,
                now: event.occurred_at,
                read_set: &read_set,
                plan: &plan,
                timer_job_key: None,
                timer_generation: None,
            })
            .await
    })
    .await
}

/// T09: Game delayed delete (5s) with generation-fenced cancellation on edit
/// and fresh deadline on subsequent violation.
pub async fn run_game<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
) -> Result<CommitOutcome, StoreError> {
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id) || !policy.authorized() {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::DisabledOrUnconfirmed,
        ));
    }
    let Some(msg_id) = event.message_id else {
        return Ok(CommitOutcome::Duplicate);
    };
    let job_key = msg_id.to_string();
    let pending_key = format!("pending/{msg_id}");
    if !policy.allows(Grant::StateRead) {
        return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
            Grant::StateRead,
        )));
    }

    if event.event_kind == "timer.fired" {
        if event.timer_rule_id.as_deref() != Some("game")
            || event.timer_job_key.as_deref() != Some(&job_key)
            || event.timer_generation.is_none()
        {
            return Ok(CommitOutcome::Duplicate);
        }
        let observed = store
            .read_state(policy.bot_id, policy.chat_id, "game", &pending_key)
            .await?;
        let Some(mut pending) = observed.value else {
            return Ok(CommitOutcome::Duplicate);
        };
        if pending["status"] != "pending" {
            return Ok(CommitOutcome::Duplicate);
        }
        if let Some(generation) = event.timer_generation
            && !store
                .timer_is_current(policy.bot_id, policy.chat_id, "game", &job_key, generation)
                .await?
        {
            return Ok(CommitOutcome::Duplicate);
        }
        pending["status"] = Value::String("queued".into());
        let read_set = vec![(pending_key.clone(), observed.version)];
        let plan = vec![
            RuleAction::StatePut {
                key: pending_key,
                value: pending,
            },
            RuleAction::Delete { message_id: msg_id },
        ];
        return store
            .commit_plan(CommitRequest {
                policy,
                revision_id,
                event_id: &event.event_id,
                rule_id: "game",
                is_stop: false,
                now: event.occurred_at,
                read_set: &read_set,
                plan: &plan,
                timer_job_key: Some(&job_key),
                timer_generation: event.timer_generation,
            })
            .await;
    }

    if !matches!(
        event.event_kind.as_str(),
        "message.created" | "message.edited"
    ) {
        return Ok(CommitOutcome::Duplicate);
    }

    let observed = store
        .read_state(policy.bot_id, policy.chat_id, "game", &pending_key)
        .await?;
    let previous = observed.value.unwrap_or(Value::Null);
    let update = event.event_id.parse::<i64>().unwrap_or_default();
    if let Some(at) = previous["at"].as_i64()
        && (event.occurred_at, update) < (at, previous["update"].as_i64().unwrap_or_default())
    {
        return Ok(CommitOutcome::Duplicate);
    }
    let status = previous["status"].as_str();
    let active = matches!(status, Some("queued" | "pending"));
    let blocked = event.blocked && event.actor_is_admin == Some(false) && event.actor.is_some();
    if !active && !blocked && event.event_kind == "message.created" {
        return Ok(CommitOutcome::Duplicate);
    }
    let read_set = vec![(pending_key.clone(), observed.version)];
    // Keep an edit watermark even when a correction arrived before the original.
    // Another violating edit does not extend an existing deadline.
    let next = if !blocked {
        "clear"
    } else if status == Some("queued") {
        "queued"
    } else {
        "pending"
    };
    let mut plan = vec![RuleAction::StatePut {
        key: pending_key,
        value: serde_json::json!({"status":next,"at":event.occurred_at,"update":update}),
    }];
    if blocked && !active {
        plan.push(RuleAction::Schedule {
            job_key,
            after_seconds: 5,
            payload: serde_json::json!({ "message_id": msg_id }),
        });
    } else if !blocked && active {
        plan.push(RuleAction::Cancel { job_key });
    }
    store
        .commit_plan(CommitRequest {
            policy,
            revision_id,
            event_id: &event.event_id,
            rule_id: "game",
            is_stop: false,
            now: event.occurred_at,
            read_set: &read_set,
            plan: &plan,
            timer_job_key: None,
            timer_generation: None,
        })
        .await
}

/// T10: First observable non-empty text check (atomic claim via PK).
/// Stickers, joins, and whitespace never consume the claim.
pub async fn run_first_text<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
    count_caption: bool,
) -> Result<CommitOutcome, StoreError> {
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id) || !policy.authorized() {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::DisabledOrUnconfirmed,
        ));
    }
    if event.event_kind != "message.created"
        || event.actor_is_admin != Some(false)
        || event.is_sticker
    {
        return Ok(CommitOutcome::Duplicate);
    }
    let effective_text = event
        .text
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            if count_caption {
                event.caption.as_deref().filter(|s| !s.trim().is_empty())
            } else {
                None
            }
        });
    if effective_text.is_none() {
        return Ok(CommitOutcome::Duplicate);
    }
    let (Some(actor), Some(msg_id)) = (&event.actor, event.message_id) else {
        return Ok(CommitOutcome::Duplicate);
    };
    let plan = [
        RuleAction::ClaimFirst {
            user_id: actor.clone(),
            message_id: msg_id,
        },
        RuleAction::Review { message_id: msg_id },
    ];
    store
        .commit_plan(CommitRequest {
            policy,
            revision_id,
            event_id: &event.event_id,
            rule_id: "first",
            is_stop: false,
            now: event.occurred_at,
            read_set: &[],
            plan: &plan,
            timer_job_key: None,
            timer_generation: None,
        })
        .await
}

/// T10: Authoritative unique-liker set reaction handler.
/// Ignores self-likes, anonymous count aggregates, and unknown authors.
/// Removal + re-add never pays twice (enforced by business key).
pub async fn run_likes<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
    threshold: i64,
) -> Result<CommitOutcome, StoreError> {
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id) || !policy.authorized() {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::DisabledOrUnconfirmed,
        ));
    }
    if event.event_kind != "reaction.changed" || event.is_anonymous_reaction_count {
        return Ok(CommitOutcome::Duplicate);
    }
    let (Some(actor), Some(author), Some(msg_id)) =
        (&event.actor, &event.message_author, event.message_id)
    else {
        return Ok(CommitOutcome::Duplicate);
    };
    if actor == author {
        return Ok(CommitOutcome::Duplicate);
    }
    if !policy.allows(Grant::StateRead) {
        return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
            Grant::StateRead,
        )));
    }
    if !policy.allows(super::plan::Grant::StateWrite) {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::PermissionDenied(super::plan::Grant::StateWrite),
        ));
    }
    let like = |items: &[String]| {
        items
            .iter()
            .any(|emoji| emoji == "👍" || emoji == "❤" || emoji == "❤️")
    };
    let liked = like(&event.new_reactions);
    if like(&event.old_reactions) == liked {
        return Ok(CommitOutcome::Duplicate);
    }
    let count = store
        .apply_reaction(
            policy.bot_id,
            policy.chat_id,
            msg_id,
            actor,
            liked,
            &event.event_id,
        )
        .await?;
    if !liked || count < threshold {
        return Ok(CommitOutcome::Duplicate);
    }
    let paid_key = format!("likes/{msg_id}/paid");
    run_with_conflict_retry(|_| async {
        if !policy.allows(Grant::StateRead) {
            return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
                Grant::StateRead,
            )));
        }
        let observed = store
            .read_state(policy.bot_id, policy.chat_id, "likes", &paid_key)
            .await?;
        if observed.value.and_then(|v| v.as_bool()).unwrap_or(false) {
            return Ok(CommitOutcome::Duplicate);
        }
        let read_set = vec![(paid_key.clone(), observed.version)];
        let plan = vec![
            RuleAction::StatePut {
                key: paid_key.clone(),
                value: Value::Bool(true),
            },
            RuleAction::Points {
                user_id: author.clone(),
                delta: 1,
                business_key: format!("likes/{msg_id}/threshold"),
                reason: "likes threshold".into(),
            },
        ];
        store
            .commit_plan(CommitRequest {
                policy,
                revision_id,
                event_id: &event.event_id,
                rule_id: "likes",
                is_stop: false,
                now: event.occurred_at,
                read_set: &read_set,
                plan: &plan,
                timer_job_key: None,
                timer_generation: None,
            })
            .await
    })
    .await
}

/// T10: Exact `(t - 24h, t]` flood counter with cooldown rollback on denied mute.
/// Edits and duplicate message_ids never double-count; admins are exempt.
pub async fn run_flood<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
    limit_24h: i64,
    mute_seconds: i64,
) -> Result<CommitOutcome, StoreError> {
    run_flood_inner(
        store,
        policy,
        revision_id,
        event,
        limit_24h,
        mute_seconds,
        false,
    )
    .await
}

async fn run_flood_inner<S: RuleStore + ?Sized>(
    store: &S,
    policy: &ScopePolicy,
    revision_id: i64,
    event: &NormalizedEvent,
    limit_24h: i64,
    mute_seconds: i64,
    already_recorded: bool,
) -> Result<CommitOutcome, StoreError> {
    if (event.bot_id, event.chat_id) != (policy.bot_id, policy.chat_id) || !policy.authorized() {
        return Ok(CommitOutcome::Rejected(
            super::plan::PlanRejection::DisabledOrUnconfirmed,
        ));
    }
    if event.event_kind != "message.created" || event.actor_is_admin != Some(false) {
        return Ok(CommitOutcome::Duplicate);
    }
    let (Some(actor), Some(msg_id)) = (&event.actor, event.message_id) else {
        return Ok(CommitOutcome::Duplicate);
    };
    if !policy.allows(Grant::StatsRead) {
        return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
            Grant::StatsRead,
        )));
    }
    // A loader that collected statistics for this exact event need not
    // write the identical observation a second time for the native preset.
    if !already_recorded {
        store
            .record_flood_message(
                policy.bot_id,
                policy.chat_id,
                actor,
                msg_id,
                event.occurred_at,
            )
            .await?;
    }
    if !policy.allows(Grant::StatsRead) {
        return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
            Grant::StatsRead,
        )));
    }
    let count = store
        .flood_count_24h(policy.bot_id, policy.chat_id, actor, event.occurred_at)
        .await?;
    if count <= limit_24h {
        return Ok(CommitOutcome::Duplicate);
    }
    if !policy.allows(Grant::StateRead) {
        return Ok(CommitOutcome::Rejected(PlanRejection::PermissionDenied(
            Grant::StateRead,
        )));
    }
    let cd_key = format!("mute/{actor}");
    let observed = store
        .read_state(policy.bot_id, policy.chat_id, "flood", &cd_key)
        .await?;
    let until = observed.value.and_then(|v| v.as_i64()).unwrap_or(0);
    if until > event.occurred_at {
        return Ok(CommitOutcome::Duplicate);
    }
    let read_set = vec![(cd_key.clone(), observed.version)];
    let plan = vec![
        RuleAction::StatePut {
            key: cd_key,
            value: Value::from(event.occurred_at.saturating_add(mute_seconds)),
        },
        RuleAction::Mute {
            user_id: actor.clone(),
            seconds: mute_seconds,
        },
    ];
    store
        .commit_plan(CommitRequest {
            policy,
            revision_id,
            event_id: &event.event_id,
            rule_id: "flood",
            is_stop: false,
            now: event.occurred_at,
            read_set: &read_set,
            plan: &plan,
            timer_job_key: None,
            timer_generation: None,
        })
        .await
}

/// The durable generation can be read by several workers. Only the transaction
/// that changes pending -> fired is allowed to create the deletion outbox row.
pub async fn fire_game_timer(
    store: &dyn RuleStore,
    policy: &ScopePolicy,
    timer: &super::store::DueTimer,
    now: i64,
) -> Result<CommitOutcome, StoreError> {
    if timer.rule_id != "game"
        || timer.due_at > now
        || (timer.bot_id, timer.chat_id) != (policy.bot_id, policy.chat_id)
    {
        return Ok(CommitOutcome::Duplicate);
    }
    let Some(id) = timer.payload["message_id"].as_i64() else {
        return Err(StoreError::System("invalid game payload".into()));
    };
    if timer.job_key != id.to_string() {
        return Err(StoreError::System("mismatched game timer".into()));
    }
    // Only the native preset's validated durable payload supplies a message id.
    let mut event = super::ingress::timer_event(timer, now);
    event.message_id = Some(id);
    run_game(store, policy, timer.rule_revision, &event).await
}

/// Opt-in, typed presets. Values such as the winning answer and violation term
/// stay on the Rust side of the guest boundary.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Preset {
    Award {},
    Quiz { round: String, answer: String },
    Game { blocked_term: String },
    First { count_caption: bool },
    Likes {},
    Flood {},
}
impl Preset {
    pub fn contract(
        &self,
    ) -> (
        &'static str,
        &'static [&'static str],
        &'static [super::plan::Grant],
    ) {
        use super::plan::Grant::*;
        match self {
            Self::Award {} => ("award", &["message.created"], &[Points]),
            Self::Quiz { .. } => (
                "quiz",
                &["message.created"],
                &[StateRead, StateWrite, Points, Reply],
            ),
            Self::Game { .. } => (
                "game",
                &["message.created", "message.edited"],
                &[StateRead, StateWrite, After, Cancel, Delete],
            ),
            Self::First { .. } => ("first", &["message.created"], &[StateWrite, Review]),
            Self::Likes {} => (
                "likes",
                &["reaction.changed"],
                &[StateRead, StateWrite, Points],
            ),
            Self::Flood {} => (
                "flood",
                &["message.created"],
                &[StatsRead, StateRead, StateWrite, Mute],
            ),
        }
    }
    pub fn valid(&self) -> bool {
        match self {
            Self::Quiz { round, answer } => {
                !round.trim().is_empty() && round.len() <= 128 && !answer.is_empty()
            }
            Self::Game { blocked_term } => !super::registry::fold_text(blocked_term).is_empty(),
            _ => true,
        }
    }
    pub async fn run(
        &self,
        db: &dyn RuleStore,
        p: &ScopePolicy,
        revision: i64,
        e: &NormalizedEvent,
    ) -> Result<CommitOutcome, StoreError> {
        self.run_with_recorded_flood(db, p, revision, e, false)
            .await
    }

    pub(super) async fn run_with_recorded_flood(
        &self,
        db: &dyn RuleStore,
        p: &ScopePolicy,
        revision: i64,
        e: &NormalizedEvent,
        already_recorded: bool,
    ) -> Result<CommitOutcome, StoreError> {
        match self {
            Self::Award {} => run_award(db, p, revision, e).await,
            Self::Quiz { round, answer } => {
                let mut msg = e.clone();
                msg.quiz_round = Some(round.clone());
                msg.quiz_answer = Some(answer.clone());
                run_quiz(db, p, revision, &msg).await
            }
            Self::Game { blocked_term } => {
                let mut msg = e.clone();
                msg.blocked = e.text.as_ref().is_some_and(|s| {
                    super::registry::fold_text(s)
                        .contains(&super::registry::fold_text(blocked_term))
                });
                run_with_conflict_retry(|_| run_game(db, p, revision, &msg)).await
            }
            Self::First { count_caption } => {
                run_first_text(db, p, revision, e, *count_caption).await
            }
            Self::Likes {} => run_likes(db, p, revision, e, 10).await,
            Self::Flood {} => {
                run_with_conflict_retry(|_| {
                    run_flood_inner(db, p, revision, e, 500, 300, already_recorded)
                })
                .await
            }
        }
    }
}

#[cfg(test)]
mod flood_retention_tests {
    use super::*;

    async fn assert_retention_is_scoped(db: &impl RuleStore) {
        for (bot, chat) in [(9, -1), (10, -1), (9, -2)] {
            db.record_flood_message(bot, chat, "17", 1, 100)
                .await
                .unwrap();
        }
        // Scope A advances its own retention clock; the other two scopes
        // still have their original independent event histories.
        db.record_flood_message(9, -1, "17", 2, 200_000)
            .await
            .unwrap();
        assert_eq!(db.flood_count_24h(9, -1, "17", 100).await.unwrap(), 0);
        assert_eq!(db.flood_count_24h(10, -1, "17", 100).await.unwrap(), 1);
        assert_eq!(db.flood_count_24h(9, -2, "17", 100).await.unwrap(), 1);
        db.record_flood_message(9, -1, "17", 2, 200_000)
            .await
            .unwrap();
        assert_eq!(db.flood_count_24h(9, -1, "17", 200_000).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn sqlite_flood_retention_scope() {
        let db = super::super::store::SqliteRuleStore::in_memory()
            .await
            .unwrap();
        assert_retention_is_scoped(&db).await;
    }

    #[cfg(feature = "rules-turso")]
    #[tokio::test]
    async fn turso_flood_retention_scope() {
        let db = super::super::store_turso::TursoRuleStore::in_memory()
            .await
            .unwrap();
        assert_retention_is_scoped(&db).await;
    }
}
