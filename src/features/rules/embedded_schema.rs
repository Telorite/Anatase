//! One SQLite-dialect query contract for standalone SQLite and embedded Turso.
//! Legacy stores have no retained history clocks: keep them legacy rather than
//! inventing timestamps. A freshly created store has the complete clock schema.
//! Layout detection is not data-migration or serving qualification.
use super::store::StoreError;

pub(super) const TABLE_CLOCKS: &[(&str, &[&str])] = &[
    ("PRAGMA table_info(rule_revisions)", &["accepted_at"]),
    ("PRAGMA table_info(rule_scope_state)", &["updated_at"]),
    ("PRAGMA table_info(rule_event_progress)", &["updated_at"]),
    ("PRAGMA table_info(rule_event_dedup)", &["committed_at"]),
    ("PRAGMA table_info(rule_rewards)", &["created_at"]),
    ("PRAGMA table_info(rule_timers)", &["updated_at"]),
    (
        "PRAGMA table_info(rule_outbox)",
        &["created_at", "updated_at"],
    ),
    ("PRAGMA table_info(rule_reaction_events)", &[]),
    ("PRAGMA table_info(rule_message_likes)", &["created_at"]),
    ("PRAGMA table_info(rule_flood_events)", &[]),
    ("PRAGMA table_info(rule_first_text_claims)", &[]),
    ("PRAGMA table_info(rule_audit_log)", &["created_at"]),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Layout {
    Empty,
    Legacy,
    Clocked,
}

impl Layout {
    pub(super) fn classify(tables: usize, clocks: usize) -> Result<Self, StoreError> {
        match (tables, clocks) {
            (0, 0) => Ok(Self::Empty),
            (12, 0) => Ok(Self::Legacy),
            (12, 10) => Ok(Self::Clocked),
            _ => Err(StoreError::System(
                "incomplete rules clock schema; explicit repair required".into(),
            )),
        }
    }

    pub(super) fn queries(self) -> &'static Queries {
        match self {
            Self::Legacy => &LEGACY,
            Self::Clocked | Self::Empty => &CLOCKED,
        }
    }

    pub(super) fn after_migrate(self) -> Self {
        match self {
            Self::Empty => Self::Clocked,
            current => current,
        }
    }
}

pub(super) struct Queries {
    pub state_put: &'static str,
    pub timer_schedule: &'static str,
    pub timer_cancel: &'static str,
    pub stop_event: &'static str,
    pub complete_event: &'static str,
    pub cancel_rule_timers: &'static str,
}

// Exactly the six mutation sites that update updated_at in PostgreSQL.
// No timestamp change on dedup, failed transactions, mere event pin, or timer fire.
macro_rules! queries {
    ($clock:literal) => {
        Queries {
            state_put: concat!(
                "insert into rule_scope_state (bot_id, chat_id, rule_id, state_key, value_json, version) ",
                "values (?, ?, ?, ?, ?, 1) ",
                "on conflict (bot_id, chat_id, rule_id, state_key) do update ",
                "set value_json = excluded.value_json, version = rule_scope_state.version + 1", $clock),
            timer_schedule: concat!(
                "insert into rule_timers (bot_id, chat_id, rule_id, job_key, generation, rule_revision, due_at, payload_json, status) ",
                "values (?, ?, ?, ?, 1, ?, ?, ?, 'pending') ",
                "on conflict (bot_id, chat_id, rule_id, job_key) do update ",
                "set generation = rule_timers.generation + 1, rule_revision = excluded.rule_revision, ",
                "due_at = excluded.due_at, payload_json = excluded.payload_json, status = 'pending'", $clock),
            timer_cancel: concat!(
                "update rule_timers set status = 'cancelled', generation = generation + 1", $clock,
                " where bot_id = ? and chat_id = ? and rule_id = ? and job_key = ?"),
            stop_event: concat!(
                "update rule_event_progress set stopped_by_rule_id = ?, status = 'completed'", $clock,
                " where bot_id = ? and chat_id = ? and event_id = ?"),
            complete_event: concat!(
                "insert into rule_event_progress (bot_id, chat_id, event_id, revision_id, status) ",
                "values (?, ?, ?, ?, 'completed') ",
                "on conflict (bot_id, chat_id, event_id) do update set status = 'completed'", $clock),
            cancel_rule_timers: concat!(
                "update rule_timers set status = 'cancelled', generation = generation + 1", $clock,
                " where bot_id = ? and chat_id = ? and rule_id = ? and status in ('pending','fired')"),
        }
    };
}

static LEGACY: Queries = queries!("");
static CLOCKED: Queries = queries!(", updated_at = strftime('%Y-%m-%d %H:%M:%f+00:00','now')");
