//! Typed event envelope, permissions, action plans, and execution errors
//! shared across declarative rules (`*.rule.json`) and djs scripts
//! (`*.trigger.ts`).

use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Single normalized event envelope produced per Telegram update or timer.
/// IDs are strings so TypeScript/JS never loses 53-bit integer precision;
/// missing identity fields are `None` (never replaced by sender_chat/inviter).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedEvent {
    /// Subscription kind: `message.created`, `message.edited`,
    /// `member.joined`, `member.left`, `reaction.changed`, or `timer.fired`.
    pub event_kind: String,
    /// Bot scope identifier.
    pub bot_id: i64,
    /// Chat scope identifier.
    pub chat_id: i64,
    /// Forum topic identifier, if present.
    pub topic_id: Option<String>,
    /// Stable delivery identifier (update id or synthetic timer event id).
    pub event_id: String,
    /// Causation identifier (e.g. triggering event id for timers).
    pub causation_id: Option<String>,
    /// Origin: `"telegram"`, `"timer"`, `"dry_run"`, `"test"`.
    pub origin: String,
    /// Message id inside the chat, if any.
    pub message_id: Option<i64>,
    /// Author of the message being reacted to (for `reaction.changed`).
    pub message_author: Option<String>,
    /// Replied-to message id, if any.
    pub reply_message_id: Option<i64>,
    /// Event timestamp (Unix seconds).
    pub occurred_at: i64,
    /// Reception timestamp (Unix seconds).
    pub received_at: i64,
    /// Edit timestamp for `message.edited`.
    pub revision: Option<i64>,
    /// Acting user id (`None` for anonymous sender_chat / count aggregates).
    pub actor: Option<String>,
    /// True when the sender is a chat acting anonymously.
    pub actor_via_sender_chat: bool,
    /// Whether the acting user is currently an administrator in this chat.
    /// `None` = admin status unknown (no membership snapshot): sanctions
    /// and admin-gated awards must fail closed on unknown.
    pub actor_is_admin: Option<bool>,
    /// Author of the replied-to message, if observable.
    pub target: Option<String>,
    /// Message text (kept separate from caption).
    pub text: Option<String>,
    /// Media caption (kept separate from text).
    pub caption: Option<String>,
    /// Whether the message is non-text media such as a sticker.
    pub is_sticker: bool,
    /// Reaction delta for user-attributed `reaction.changed`.
    pub old_reactions: Vec<String>,
    pub new_reactions: Vec<String>,
    /// True when `reaction.changed` came from anonymous count aggregate.
    pub is_anonymous_reaction_count: bool,
    /// Optional quiz round id supplied by host context.
    pub quiz_round: Option<String>,
    /// Optional quiz expected answer supplied by host context.
    pub quiz_answer: Option<String>,
    /// Optional game-rule violation flag supplied by host classifier.
    pub blocked: bool,
    /// For `timer.fired`: the job key and generation.
    pub timer_job_key: Option<String>,
    pub timer_generation: Option<i64>,
    /// Rule id targeted by a timer event (scopes delivery cleanly).
    pub timer_rule_id: Option<String>,
}

impl NormalizedEvent {
    pub fn message(
        bot_id: i64,
        chat_id: i64,
        event_id: impl Into<String>,
        user: &str,
        text: Option<&str>,
    ) -> Self {
        Self {
            event_kind: "message.created".into(),
            bot_id,
            chat_id,
            topic_id: Some("7".into()),
            event_id: event_id.into(),
            causation_id: None,
            origin: "test".into(),
            message_id: Some(42),
            message_author: None,
            reply_message_id: None,
            occurred_at: 100,
            received_at: 100,
            revision: None,
            actor: Some(user.to_owned()),
            actor_via_sender_chat: false,
            actor_is_admin: Some(false),
            target: None,
            text: text.map(str::to_owned),
            caption: None,
            is_sticker: false,
            old_reactions: Vec::new(),
            new_reactions: Vec::new(),
            is_anonymous_reaction_count: false,
            quiz_round: None,
            quiz_answer: None,
            blocked: false,
            timer_job_key: None,
            timer_generation: None,
            timer_rule_id: None,
        }
    }

    pub fn command_text(&self) -> String {
        self.text.as_deref().unwrap_or("").trim().to_lowercase()
    }
}

/// Capabilities a rule must request and the host scope must explicitly grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Grant {
    StateRead,
    StatsRead,
    StateWrite,
    Reply,
    Interaction,
    Points,
    PointsCompensate,
    Review,
    Mute,
    Delete,
    After,
    Cancel,
}

impl Grant {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "state.get" => Some(Self::StateRead),
            "stats.count" => Some(Self::StatsRead),
            "state.put" | "put" | "state_write" => Some(Self::StateWrite),
            "reply" => Some(Self::Reply),
            "interaction" => Some(Self::Interaction),
            "points" => Some(Self::Points),
            "points.compensate" | "points_compensate" => Some(Self::PointsCompensate),
            "review" => Some(Self::Review),
            "mute" => Some(Self::Mute),
            "delete" => Some(Self::Delete),
            "after" | "schedule" => Some(Self::After),
            "cancel" => Some(Self::Cancel),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::StateRead => "state.get",
            Self::StatsRead => "stats.count",
            Self::StateWrite => "state.put",
            Self::Reply => "reply",
            Self::Interaction => "interaction",
            Self::Points => "points",
            Self::PointsCompensate => "points.compensate",
            Self::Review => "review",
            Self::Mute => "mute",
            Self::Delete => "delete",
            Self::After => "after",
            Self::Cancel => "cancel",
        }
    }
}

/// Host-owned authority binding for one `(bot_id, chat_id)` scope.
/// Source files never grant themselves permissions.
#[derive(Clone, Debug)]
pub struct ScopePolicy {
    // Clones handed to an in-flight native plan must notice replacement
    // even while awaiting a lock on the write transaction.
    current: Arc<AtomicBool>,
    pub bot_id: i64,
    pub chat_id: i64,
    /// Admin user id responsible for this scope's rules.
    pub responsible_admin: String,
    /// True when the responsible admin is still present & authorized.
    pub admin_confirmed: bool,
    /// Emergency kill-switch: disables user rules while keeping built-in
    /// moderation active.
    pub enabled: bool,
    /// Grants allowed by the instance policy AND chat policy AND bot rights.
    pub grants: BTreeSet<Grant>,
    pub(super) bot_admin: bool,
    // Observed negative bot capability is independent of responsible-admin
    // confirmation. It is sticky for this running scope; no binding edit or
    // unauthenticated positive membership observation restores authority.
    bot_authority_revoked: bool,
    bot_delete_missing: bool,
    bot_restrict_missing: bool,
}

impl ScopePolicy {
    pub fn new(bot_id: i64, chat_id: i64, responsible_admin: impl Into<String>) -> Self {
        // Fail-closed: a fresh policy is unconfirmed until the operator
        // (or binding) explicitly reconfirms the responsible admin.
        Self {
            current: Arc::new(AtomicBool::new(true)),
            bot_id,
            chat_id,
            responsible_admin: responsible_admin.into(),
            admin_confirmed: false,
            enabled: true,
            grants: BTreeSet::new(),
            bot_admin: false,
            bot_authority_revoked: false,
            bot_delete_missing: false,
            bot_restrict_missing: false,
        }
    }

    pub fn with_grants(mut self, grants: impl IntoIterator<Item = Grant>) -> Self {
        self.grants.extend(grants);
        self
    }

    pub fn allows(&self, grant: Grant) -> bool {
        self.authorized()
            && self.grants.contains(&grant)
            && match grant {
                Grant::Mute => self.bot_admin && !self.bot_restrict_missing,
                Grant::Delete => self.bot_admin && !self.bot_delete_missing,
                _ => true,
            }
    }

    pub fn authorized(&self) -> bool {
        self.enabled && self.admin_confirmed && !self.bot_authority_revoked && self.is_current()
    }

    pub(super) fn is_current(&self) -> bool {
        self.current.load(Ordering::Acquire)
    }

    pub(super) fn same_generation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.current, &other.current) && self.is_current()
    }

    fn enforce_observed_bot_rights(&mut self) {
        self.bot_authority_revoked |= (self.bot_delete_missing
            && self.grants.contains(&Grant::Delete))
            || (self.bot_restrict_missing && self.grants.contains(&Grant::Mute));
        if self.bot_authority_revoked {
            self.bot_admin = false;
            self.revoke_admin();
        }
    }

    /// Retain negative evidence even for capabilities not yet requested.
    /// Positive events cannot clear the latch: the current observer has
    /// no separately authenticated freshness/reconfirmation contract.
    pub(super) fn observe_bot_rights(
        &mut self,
        privileged: bool,
        can_delete: bool,
        can_restrict: bool,
    ) -> bool {
        let before = (
            self.bot_authority_revoked,
            self.bot_delete_missing,
            self.bot_restrict_missing,
        );
        self.bot_authority_revoked |= !privileged;
        self.bot_delete_missing |= !privileged || !can_delete;
        self.bot_restrict_missing |= !privileged || !can_restrict;
        self.enforce_observed_bot_rights();
        before
            != (
                self.bot_authority_revoked,
                self.bot_delete_missing,
                self.bot_restrict_missing,
            )
    }

    pub(super) fn replace_with(&mut self, mut next: Self) {
        self.current.store(false, Ordering::Release);
        next.bot_authority_revoked |= self.bot_authority_revoked;
        next.bot_delete_missing |= self.bot_delete_missing;
        next.bot_restrict_missing |= self.bot_restrict_missing;
        next.enforce_observed_bot_rights();
        next.current = Arc::new(AtomicBool::new(true));
        *self = next;
    }

    pub fn revoke_admin(&mut self) {
        self.admin_confirmed = false;
    }

    pub fn reconfirm_admin(&mut self, admin_id: impl Into<String>) {
        self.responsible_admin = admin_id.into();
        self.admin_confirmed = !self.bot_authority_revoked;
    }
}

/// One typed element of a rule's action plan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RuleAction {
    ClaimFirst {
        user_id: String,
        message_id: i64,
    },
    StatePut {
        key: String,
        value: Value,
    },
    Reply {
        text: String,
    },
    Interaction {
        actor: String,
        verb: String,
        target: String,
    },
    Points {
        user_id: String,
        delta: i64,
        business_key: String,
        reason: String,
    },
    PointsCompensate {
        original_business_key: String,
        reason: String,
    },
    Review {
        message_id: i64,
    },
    Mute {
        user_id: String,
        seconds: i64,
    },
    Delete {
        message_id: i64,
    },
    Schedule {
        job_key: String,
        after_seconds: i64,
        payload: Value,
    },
    Cancel {
        job_key: String,
    },
}

impl RuleAction {
    pub fn required_grant(&self) -> Grant {
        match self {
            Self::ClaimFirst { .. } | Self::StatePut { .. } => Grant::StateWrite,
            Self::Reply { .. } => Grant::Reply,
            Self::Interaction { .. } => Grant::Interaction,
            Self::Points { .. } => Grant::Points,
            Self::PointsCompensate { .. } => Grant::PointsCompensate,
            Self::Review { .. } => Grant::Review,
            Self::Mute { .. } => Grant::Mute,
            Self::Delete { .. } => Grant::Delete,
            Self::Schedule { .. } => Grant::After,
            Self::Cancel { .. } => Grant::Cancel,
        }
    }

    /// True if the action emits an external effect queued in the outbox.
    pub fn is_external(&self) -> bool {
        matches!(
            self,
            Self::Reply { .. }
                | Self::Interaction { .. }
                | Self::Review { .. }
                | Self::Mute { .. }
                | Self::Delete { .. }
        )
    }

    /// Compact representation matching the bundle's test arrays for
    /// differential checks against `examples/cases.json` and `demo/test.mjs`.
    pub fn to_compact_json(&self) -> Value {
        match self {
            Self::ClaimFirst {
                user_id,
                message_id,
            } => serde_json::json!(["claim", user_id, message_id]),
            Self::StatePut { key, value } => serde_json::json!(["put", key, value]),
            Self::Reply { text } => serde_json::json!(["reply", text]),
            Self::Interaction {
                actor,
                verb,
                target,
            } => {
                serde_json::json!(["interaction", actor, verb, target])
            }
            Self::Points { user_id, delta, .. } => serde_json::json!(["points", user_id, delta]),
            Self::PointsCompensate {
                original_business_key,
                reason,
            } => serde_json::json!(["compensate", original_business_key, reason]),
            Self::Review { message_id } => serde_json::json!(["review", message_id.to_string()]),
            Self::Mute { user_id, seconds } => serde_json::json!(["mute", user_id, seconds]),
            Self::Delete { message_id } => serde_json::json!(["delete", message_id.to_string()]),
            Self::Schedule {
                job_key,
                after_seconds,
                ..
            } => serde_json::json!(["after", after_seconds, job_key]),
            Self::Cancel { job_key } => serde_json::json!(["cancel", job_key]),
        }
    }
}

/// Versioned read of one state key (missing key is `version = 0, value = None`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedValue {
    pub key: String,
    pub value: Option<Value>,
    pub version: i64,
}

/// What happened when attempting to commit one rule's plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanRejection {
    PermissionDenied(Grant),
    DisabledOrUnconfirmed,
    InvalidAction(String),
    ConflictExhausted { attempts: u32 },
    AlreadyStoppedBy(String),
}

impl std::fmt::Display for PlanRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PermissionDenied(g) => write!(f, "denied {}", g.as_str()),
            Self::DisabledOrUnconfirmed => f.write_str("scope disabled or admin unconfirmed"),
            Self::InvalidAction(msg) => write!(f, "invalid action: {msg}"),
            Self::ConflictExhausted { attempts } => {
                write!(
                    f,
                    "optimistic concurrency conflict after {attempts} attempts"
                )
            }
            Self::AlreadyStoppedBy(rule) => write!(f, "event already stopped by `{rule}`"),
        }
    }
}

/// Outcome of `RuleStore::commit_plan`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    /// Committed atomically in one transaction.
    Committed { outbox_ids: Vec<i64> },
    /// Event+rule was already committed earlier (redelivery no-op).
    Duplicate,
    /// Skipped because an earlier rule with `flow = stop` already committed
    /// for this event (redelivery never re-opens subsequent rules).
    SkippedAfterStop { stopped_by: String },
    /// Plan was rejected atomically — zero state/reward/timer/outbox writes.
    Rejected(PlanRejection),
}

/// Error returned by pure predicate/action evaluation inside `dptree`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuleError(pub String);

impl std::fmt::Display for RuleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RuleError {}

/// Effect targets come from the captured envelope, never a guest-selected identity.
pub fn validate_targets(event: &NormalizedEvent, plan: &[RuleAction]) -> Result<(), String> {
    if plan.len() > 32 || serde_json::to_vec(plan).map_or(true, |v| v.len() > 65536) {
        return Err("plan limit".into());
    }
    for action in plan {
        let valid = match action {
            RuleAction::Interaction {
                actor,
                verb,
                target,
            } => {
                Some(actor) == event.actor.as_ref()
                    && Some(target) == event.target.as_ref()
                    && actor != target
                    && !verb.trim().is_empty()
                    && verb.len() <= 256
            }
            RuleAction::Review { message_id } | RuleAction::Delete { message_id } => {
                Some(*message_id) == event.message_id
            }
            RuleAction::Mute { user_id, seconds } => {
                Some(user_id) == event.actor.as_ref()
                    && event.actor_is_admin == Some(false)
                    && (1..=86400).contains(seconds)
            }
            RuleAction::Reply { text } => {
                !text.trim().is_empty() && text.encode_utf16().count() <= 4096
            }
            RuleAction::StatePut { key, .. } => {
                !key.is_empty() && key.len() <= 256 && !key.contains("..")
            }
            _ => false,
        };
        if !valid {
            return Err("invalid action or target".into());
        }
    }
    Ok(())
}
