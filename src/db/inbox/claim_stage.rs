//! Explicit test-only version 1 adjacent layout, copied from qualified 646ad706.
//! Distinct v2 admits existing archive event kinds, never upgrades v1.
//! Synthetic only; no physical process fencing or production DDL.
use super::{PreadmitKind, TursoInbox, canonical_pg_timestamp};
use crate::db::inbox::Preadmission;
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use teloxide::types::{Update, UpdateKind};
use turso::{Connection, transaction::TransactionBehavior};

const OWNER_DDL: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=1),
 started_at TEXT NOT NULL)";
const RECEIPT_DDL: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','command_topword','chat_member','poll_orphan','bot_membership','callback_reply','discard')),
 mode TEXT NOT NULL CHECK(mode IN ('inbox','poll_staged','membership','callback','discard')),
 scope_chat INTEGER, inbox_bot INTEGER, inbox_update INTEGER, poll_target TEXT,
 member_flags INTEGER, callback_id TEXT, reason TEXT,
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','deferred','applied','dead','discarded','expired')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK((claim_open=1 AND phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0)
       OR (claim_open=0 AND phase!='claimed')),
 CHECK((phase IN('applied','dead','discarded','expired') AND completed_at IS NOT NULL)
       OR (phase IN('admitted','claimed','deferred') AND completed_at IS NULL)),
 CHECK(
  (mode='inbox' AND route IN('message','command_topword','chat_member') AND scope_chat IS NOT NULL
   AND inbox_bot IS NOT NULL AND inbox_update IS NOT NULL AND inbox_bot=bot_id AND inbox_update=update_id
   AND poll_target IS NULL AND member_flags IS NULL AND callback_id IS NULL AND reason IS NULL AND phase IN('admitted','claimed','applied','dead'))
 OR (mode='poll_staged' AND route='poll_orphan' AND scope_chat IS NULL AND inbox_bot IS NULL AND inbox_update IS NULL
   AND poll_target IS NOT NULL AND member_flags IS NULL AND callback_id IS NULL
   AND ((phase='deferred' AND reason IS NULL) OR (phase='expired' AND reason IS NOT NULL AND reason='poll_expired')))
 OR (mode='membership' AND route='bot_membership' AND scope_chat IS NOT NULL AND inbox_bot IS NULL AND inbox_update IS NULL
   AND poll_target IS NULL AND member_flags IS NOT NULL AND member_flags BETWEEN 0 AND 255 AND callback_id IS NULL AND reason IS NULL
   AND phase='applied')
 OR (mode='callback' AND route='callback_reply' AND scope_chat IS NOT NULL AND inbox_bot IS NULL AND inbox_update IS NULL
   AND poll_target IS NULL AND member_flags IS NULL AND callback_id IS NOT NULL AND reason IS NULL
   AND phase='admitted')
 OR (mode='discard' AND route='discard' AND scope_chat IS NULL AND inbox_bot IS NULL AND inbox_update IS NULL
   AND poll_target IS NULL AND member_flags IS NULL AND callback_id IS NULL AND reason IS NOT NULL AND reason='fixture_no_route'
   AND phase='discarded')
 ),
 CHECK(mode='inbox' OR (claim_open=0 AND first_claimed=0 AND claim_serial=0 AND claim_generation IS NULL))
 )";

// Deliberately separate version with the same adjacent table identities,
// no migration or implicit reinterpretation of a v1 marker. v2 can express
// precisely the five existing archive inbox kinds and no other disposition.
const OWNER_DDL_V2: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=2),
 started_at TEXT NOT NULL)";
const RECEIPT_DDL_V2: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
// Distinct effect-receipt version: only reaction counts, never no-effect completion.
const OWNER_DDL_V3: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=3),
 started_at TEXT NOT NULL)";
const RECEIPT_DDL_V3: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route='message_reaction_count'),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
// Shared reaction effect version: the two existing typed routes.
const OWNER_DDL_V4: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=4),
 started_at TEXT NOT NULL)";
const RECEIPT_DDL_V4: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message_reaction','message_reaction_count')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
// Closed actual archive effect stage: reactions and membership only.
const OWNER_DDL_V5: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=5),
 started_at TEXT NOT NULL)";
const RECEIPT_DDL_V5: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message_reaction','message_reaction_count','chat_member')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
// Closed first-text + archive event effect stage (base owner only).
const OWNER_DDL_V6: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=6),
 started_at TEXT NOT NULL)";
const RECEIPT_DDL_V6: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','message_reaction','message_reaction_count','chat_member')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
const OWNER_DDL_V7: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=7),
 started_at TEXT NOT NULL,
 legacy_count INTEGER NOT NULL CHECK(legacy_count>=0), legacy_max INTEGER NOT NULL,
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32))";
const OWNER_DDL_V8: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=8),
 started_at TEXT NOT NULL,
 legacy_count INTEGER NOT NULL CHECK(legacy_count>=0), legacy_max INTEGER NOT NULL,
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32))";
const RECEIPT_DDL_V7: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
const OWNER_DDL_V9: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=9),
 started_at TEXT NOT NULL,
 legacy_count INTEGER NOT NULL CHECK(legacy_count>=0), legacy_max INTEGER NOT NULL,
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32))";
const RECEIPT_DDL_V9: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','message_reaction','message_reaction_count','chat_member')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
const OWNER_DDL_V10: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=10),
 started_at TEXT NOT NULL,
 legacy_count INTEGER NOT NULL CHECK(legacy_count>=0), legacy_max INTEGER NOT NULL,
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32))";
const RECEIPT_DDL_V10: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
const OWNER_DDL_V11: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=11),
 started_at TEXT NOT NULL,
 legacy_count INTEGER NOT NULL CHECK(legacy_count>=0), legacy_max INTEGER NOT NULL,
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32))";
const RECEIPT_DDL_V11: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','edited_message','message_reaction','message_reaction_count','chat_member')),
 mode TEXT NOT NULL CHECK(mode='inbox'),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','applied')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL))
 )";
const OWNER_DDL_V12: &str = "CREATE TABLE telegram_ingress_owner (
 bot_id INTEGER PRIMARY KEY CHECK(bot_id>0), generation INTEGER NOT NULL CHECK(generation>0),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 parser_version INTEGER NOT NULL CHECK(parser_version=1),
 admission_version INTEGER NOT NULL CHECK(admission_version=12),
 started_at TEXT NOT NULL,
 legacy_count INTEGER NOT NULL CHECK(legacy_count>=0), legacy_max INTEGER NOT NULL,
 legacy_digest BLOB NOT NULL CHECK(typeof(legacy_digest)='blob' AND length(legacy_digest)=32))";
const RECEIPT_DDL_V12: &str = crate::db::inbox::receipt_schema::ARCHIVE_STATS_RECEIPT_DDL;
pub(crate) fn selected_v12_objects() -> [(&'static str, &'static str); 2] {
    [
        ("telegram_ingress_owner", OWNER_DDL_V12),
        ("telegram_ingress_receipt", RECEIPT_DDL_V12),
    ]
}
pub(crate) fn selected_v7_objects() -> [(&'static str, &'static str); 2] {
    [
        ("telegram_ingress_owner", OWNER_DDL_V7),
        ("telegram_ingress_receipt", RECEIPT_DDL_V7),
    ]
}
pub(crate) fn selected_v9_objects() -> [(&'static str, &'static str); 2] {
    [
        ("telegram_ingress_owner", OWNER_DDL_V9),
        ("telegram_ingress_receipt", RECEIPT_DDL_V9),
    ]
}
pub(crate) fn selected_v10_objects() -> [(&'static str, &'static str); 2] {
    [
        ("telegram_ingress_owner", OWNER_DDL_V10),
        ("telegram_ingress_receipt", RECEIPT_DDL_V10),
    ]
}
pub(crate) fn selected_v11_objects() -> [(&'static str, &'static str); 2] {
    [
        ("telegram_ingress_owner", OWNER_DDL_V11),
        ("telegram_ingress_receipt", RECEIPT_DDL_V11),
    ]
}
pub(crate) fn selected_ingress_objects(durable: bool) -> [(&'static str, &'static str); 2] {
    if durable {
        [
            ("telegram_ingress_owner", OWNER_DDL_V8),
            ("telegram_ingress_receipt", RECEIPT_DDL_V7),
        ]
    } else {
        selected_v7_objects()
    }
}
#[derive(Clone, Copy, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LegacyInbox {
    count: i64,
    max: i64,
    digest: [u8; 32],
}
#[cfg(feature = "search-turso")]
impl LegacyInbox {
    /// Diagnostic comparison only; never authorizes an owner/receipt.
    pub(crate) async fn matches_unmarked_fixture(&self, conn: &Connection) -> Result<bool> {
        Ok(legacy_inbox(conn).await? == *self)
    }
}

/// Deliberately bounded synthetic fixture census, never production admission.
async fn legacy_inbox(conn: &Connection) -> Result<LegacyInbox> {
    legacy_inbox_census(conn, false).await
}
#[cfg(feature = "search-turso")]
pub(crate) async fn selected_legacy_source_fixture(conn: &Connection) -> Result<LegacyInbox> {
    let source = legacy_inbox_census(conn, true).await?;
    ensure!(source.count == 4, "wrong full66 legacy source census");
    Ok(source)
}
async fn legacy_inbox_census(conn: &Connection, pristine: bool) -> Result<LegacyInbox> {
    let sql = if pristine {
        "SELECT i.* FROM telegram_update_inbox i ORDER BY i.bot_id,i.update_id"
    } else {
        "SELECT i.* FROM telegram_update_inbox i LEFT JOIN telegram_ingress_receipt r ON i.bot_id=r.bot_id AND i.update_id=r.update_id WHERE r.bot_id IS NULL ORDER BY i.bot_id,i.update_id"
    };
    let mut rows = conn.query(sql, ()).await?;
    let mut hash = Sha256::new();
    let mut count = 0i64;
    let mut max = -1i64;
    while let Some(row) = rows.next().await? {
        count += 1;
        ensure!(count <= 256, "synthetic legacy inbox census limit");
        // Source table starts bot_id, update_id; all typed cells hashed,
        // including opaque legacy payload/status, without reinterpretation.
        max = max.max(row.get::<i64>(1)?);
        hash_row(&mut hash, &row)?;
    }
    Ok(LegacyInbox {
        count,
        max,
        digest: hash.finalize().into(),
    })
}
fn hash_row(hash: &mut Sha256, row: &turso::Row) -> Result<()> {
    hash.update((row.column_count() as u64).to_be_bytes());
    for i in 0..row.column_count() {
        match row.get_value(i)? {
            turso::Value::Null => hash.update([0]),
            turso::Value::Integer(v) => {
                hash.update([1]);
                hash.update(v.to_be_bytes());
            }
            turso::Value::Real(v) => {
                hash.update([2]);
                hash.update(v.to_bits().to_be_bytes());
            }
            turso::Value::Text(v) => {
                hash.update([3]);
                hash.update((v.len() as u64).to_be_bytes());
                hash.update(v.as_bytes());
            }
            turso::Value::Blob(v) => {
                hash.update([4]);
                hash.update((v.len() as u64).to_be_bytes());
                hash.update(v);
            }
        }
    }
    Ok(())
}
/// Exact closed synthetic receipt checkpoint. Projection revisions alone
/// do not track inbox/claim writes. Compare every typed cell and phase.
#[cfg(feature = "search-turso")]
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReceiptCheckpoint {
    generation: i64,
    profile: [u8; 32],
    digest: [u8; 32],
}
#[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StatsReceiptCheckpoint {
    generation: i64,
    profile: [u8; 32],
    digest: [u8; 32],
}
#[cfg(feature = "search-turso")]
impl ReceiptCheckpoint {
    pub(crate) fn generation_fixture(&self) -> i64 {
        self.generation
    }
    /// Diagnostic equality only; never authorizes reclaim or owner change.
    pub(crate) async fn matches_fixture(&self, conn: &Connection) -> Result<bool> {
        Ok(receipt_digest(conn).await? == self.digest)
    }
    /// Diagnostic observed digest, never an approved external checkpoint.
    pub(crate) async fn observed_digest_fixture(conn: &Connection) -> Result<[u8; 32]> {
        receipt_digest(conn).await
    }
}
#[cfg(feature = "search-turso")]
async fn receipt_digest(conn: &Connection) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    for sql in [
        "SELECT * FROM telegram_ingress_owner ORDER BY bot_id",
        "SELECT * FROM telegram_update_inbox ORDER BY bot_id,update_id",
        "SELECT * FROM telegram_ingress_receipt ORDER BY bot_id,update_id",
    ] {
        hash.update(sql.as_bytes());
        let mut rows = conn.query(sql, ()).await?;
        let mut n = 0u64;
        while let Some(row) = rows.next().await? {
            n += 1;
            ensure!(n <= 256, "synthetic receipt checkpoint census limit");
            hash_row(&mut hash, &row)?;
        }
        hash.update(n.to_be_bytes());
    }
    Ok(hash.finalize().into())
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Contract {
    TextV1,
    ArchiveV2,
    CountEffectV3,
    ReactionEffectV4,
    ArchiveEffectsV5,
    ArchiveEffectsV6,
    SelectedTextV7,
    DurableTextV8,
    SelectedMixedV9,
    SelectedMixedV10,
    SelectedMixedV11,
    SelectedMixedV12,
}
impl Contract {
    fn version(self) -> i64 {
        match self {
            Self::TextV1 => 1,
            Self::ArchiveV2 => 2,
            Self::CountEffectV3 => 3,
            Self::ReactionEffectV4 => 4,
            Self::ArchiveEffectsV5 => 5,
            Self::ArchiveEffectsV6 => 6,
            Self::SelectedTextV7 => 7,
            Self::DurableTextV8 => 8,
            Self::SelectedMixedV9 => 9,
            Self::SelectedMixedV10 => 10,
            Self::SelectedMixedV11 => 11,
            Self::SelectedMixedV12 => 12,
        }
    }
    fn domain(self) -> &'static [u8] {
        match self {
            Self::TextV1 => b"archive-text-claim-v1",
            Self::ArchiveV2 => b"archive-event-claim-v2",
            Self::CountEffectV3 => b"archive-count-effect-v3",
            Self::ReactionEffectV4 => b"archive-reaction-effect-v4",
            Self::ArchiveEffectsV5 => b"archive-effects-v5",
            Self::ArchiveEffectsV6 => b"archive-first-text-effects-v6",
            Self::SelectedTextV7 => b"selected-full66-first-text-v7",
            Self::DurableTextV8 => b"selected-full66-durable-text-v8",
            Self::SelectedMixedV9 => b"selected-full66-mixed-v9",
            Self::SelectedMixedV10 => b"selected-full66-mixed-v10",
            Self::SelectedMixedV11 => b"selected-full66-manual-voice-v11",
            Self::SelectedMixedV12 => b"selected-full66-stats-owner-v12",
        }
    }
    fn ddl(self) -> (&'static str, &'static str) {
        match self {
            Self::TextV1 => (OWNER_DDL, RECEIPT_DDL),
            Self::ArchiveV2 => (OWNER_DDL_V2, RECEIPT_DDL_V2),
            Self::CountEffectV3 => (OWNER_DDL_V3, RECEIPT_DDL_V3),
            Self::ReactionEffectV4 => (OWNER_DDL_V4, RECEIPT_DDL_V4),
            Self::ArchiveEffectsV5 => (OWNER_DDL_V5, RECEIPT_DDL_V5),
            Self::ArchiveEffectsV6 => (OWNER_DDL_V6, RECEIPT_DDL_V6),
            Self::SelectedTextV7 => (OWNER_DDL_V7, RECEIPT_DDL_V7),
            Self::DurableTextV8 => (OWNER_DDL_V8, RECEIPT_DDL_V7),
            Self::SelectedMixedV9 => (OWNER_DDL_V9, RECEIPT_DDL_V9),
            Self::SelectedMixedV10 => (OWNER_DDL_V10, RECEIPT_DDL_V10),
            Self::SelectedMixedV11 => (OWNER_DDL_V11, RECEIPT_DDL_V11),
            Self::SelectedMixedV12 => (OWNER_DDL_V12, RECEIPT_DDL_V12),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Claim {
    id: i64,
    generation: i64,
    serial: i64,
    profile: [u8; 32],
    pub(crate) attempts: i64,
}

#[derive(Debug)]
struct Receipt {
    first: i64,
    generation: Option<i64>,
    serial: i64,
    open: i64,
    phase: String,
}

enum EffectRepository<'a> {
    Reaction(&'a crate::db::telegram::TursoReactionRepository),
    Member(&'a crate::db::telegram::TursoMembershipRepository),
    FirstText(&'a crate::db::telegram::TursoArchiveRepository),
    #[cfg(feature = "search-turso")]
    SelectedText(&'a crate::db::telegram::TursoArchiveRepository),
    #[cfg(feature = "search-turso")]
    SelectedEdit(&'a crate::db::telegram::TursoArchiveRepository),
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    SelectedVoice(&'a crate::db::telegram::TursoArchiveRepository),
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    SelectedManualVoice(
        &'a crate::db::telegram::TursoArchiveRepository,
        &'a crate::features::voice::repo::embedded::TursoVoiceRepository,
    ),
}
impl EffectRepository<'_> {
    async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        match self {
            Self::Reaction(repo) => repo.lock_reaction_fixture().await,
            Self::Member(repo) => repo.lock_member_fixture().await,
            Self::FirstText(repo) => repo.lock_first_text_fixture().await,
            #[cfg(feature = "search-turso")]
            Self::SelectedText(repo) | Self::SelectedEdit(repo) => {
                repo.lock_first_text_fixture().await
            }
            #[cfg(all(feature = "search-turso", feature = "voice"))]
            Self::SelectedVoice(repo) | Self::SelectedManualVoice(repo, _) => {
                repo.lock_first_text_fixture().await
            }
        }
    }
    async fn lock_extra(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        #[cfg(all(feature = "search-turso", feature = "voice"))]
        if let Self::SelectedManualVoice(_, voice) = self {
            return Some(voice.lock_selected_enqueue_fixture().await);
        }
        None
    }
    async fn prepare_connection(&self, conn: &Connection) -> Result<()> {
        if let Self::FirstText(repo) = self {
            repo.require_first_text_connection_fixture(conn).await?;
        }
        #[cfg(feature = "search-turso")]
        if let Self::SelectedText(repo) | Self::SelectedEdit(repo) = self {
            repo.require_first_text_connection_fixture(conn).await?;
        }
        #[cfg(all(feature = "search-turso", feature = "voice"))]
        if let Self::SelectedVoice(repo) | Self::SelectedManualVoice(repo, _) = self {
            repo.require_first_text_connection_fixture(conn).await?;
        }
        Ok(())
    }
    async fn apply(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &Update,
        config: &crate::config::Config,
    ) -> Result<()> {
        match self {
            Self::Reaction(repo) => repo.apply_reaction_effect_fixture(tx, update, config).await,
            Self::Member(repo) => repo.apply_member_effect_fixture(tx, update, config).await,
            #[cfg(feature = "search-turso")]
            Self::SelectedText(repo) => {
                repo.apply_first_text_for_stage_fixture(tx, update, config, true)
                    .await
            }
            #[cfg(feature = "search-turso")]
            Self::SelectedEdit(repo) => repo.apply_selected_edit_fixture(tx, update, config).await,
            #[cfg(all(feature = "search-turso", feature = "voice"))]
            Self::SelectedVoice(repo) => {
                repo.apply_selected_voice_fixture(tx, update, config).await
            }
            #[cfg(all(feature = "search-turso", feature = "voice"))]
            Self::SelectedManualVoice(repo, voice) => {
                let media = repo
                    .apply_selected_manual_voice_fixture(tx, update, config)
                    .await?;
                voice.enqueue_selected_in_tx_fixture(tx, &media).await
            }
            Self::FirstText(repo) => {
                repo.apply_first_text_effect_fixture(tx, update, config)
                    .await
            }
        }
    }
}

pub(crate) struct TextClaimStage {
    inbox: Arc<TursoInbox>,
    bot: i64,
    chat: i64,
    profile: [u8; 32],
    generation: i64,
    contract: Contract,
    legacy: Option<LegacyInbox>,
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    adapter_taken: std::sync::atomic::AtomicBool,
}
impl TextClaimStage {
    /// A synthetic witness identifies the expected immutable scope and epoch.
    /// `previous` is only supplied after the fixture's old owner has closed.
    /// It does NOT prove independent-process quiescence or a physical fence.
    pub(crate) async fn open(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> Result<Self> {
        Self::open_contract(inbox, bot, chat, epoch, previous, Contract::TextV1).await
    }
    pub(crate) async fn open_archive_v2(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> Result<Self> {
        Self::open_contract(inbox, bot, chat, epoch, previous, Contract::ArchiveV2).await
    }
    pub(crate) async fn open_count_effect_v3(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> Result<Self> {
        Self::open_contract(inbox, bot, chat, epoch, previous, Contract::CountEffectV3).await
    }
    pub(crate) async fn open_reaction_effect_v4(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> Result<Self> {
        Self::open_contract(
            inbox,
            bot,
            chat,
            epoch,
            previous,
            Contract::ReactionEffectV4,
        )
        .await
    }
    pub(crate) async fn open_archive_effects_v5(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> Result<Self> {
        Self::open_contract(
            inbox,
            bot,
            chat,
            epoch,
            previous,
            Contract::ArchiveEffectsV5,
        )
        .await
    }
    pub(crate) async fn open_archive_effects_v6(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> Result<Self> {
        Self::open_contract(
            inbox,
            bot,
            chat,
            epoch,
            previous,
            Contract::ArchiveEffectsV6,
        )
        .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn open_selected_text_v7(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        expected_legacy: LegacyInbox,
    ) -> Result<Self> {
        Self::open_selected_text(
            inbox,
            bot,
            chat,
            epoch,
            expected_legacy,
            Contract::SelectedTextV7,
        )
        .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn open_selected_text_v8(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
    ) -> Result<Self> {
        Self::open_selected_text(inbox, bot, chat, epoch, legacy, Contract::DurableTextV8).await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn open_selected_mixed_v9(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
    ) -> Result<Self> {
        Self::open_selected_text(inbox, bot, chat, epoch, legacy, Contract::SelectedMixedV9).await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn open_selected_mixed_v10(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
    ) -> Result<Self> {
        Self::open_selected_text(inbox, bot, chat, epoch, legacy, Contract::SelectedMixedV10).await
    }
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    pub(crate) async fn open_selected_mixed_v11(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
    ) -> Result<Self> {
        Self::open_selected_text(inbox, bot, chat, epoch, legacy, Contract::SelectedMixedV11).await
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn open_selected_mixed_v12(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
    ) -> Result<Self> {
        Self::open_selected_text(inbox, bot, chat, epoch, legacy, Contract::SelectedMixedV12).await
    }
    #[cfg(feature = "search-turso")]
    fn selected_stage(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        contract: Contract,
        generation: i64,
    ) -> Result<Self> {
        ensure!(
            bot > 0 && chat < 0 && epoch != [0; 32] && legacy.count == 4 && generation > 0,
            "invalid selected synthetic epoch"
        );
        let mut h = Sha256::new();
        h.update(contract.domain());
        h.update(bot.to_be_bytes());
        h.update(chat.to_be_bytes());
        h.update(epoch);
        h.update(legacy.count.to_be_bytes());
        h.update(legacy.max.to_be_bytes());
        h.update(legacy.digest);
        Ok(Self {
            inbox,
            bot,
            chat,
            profile: h.finalize().into(),
            generation,
            contract,
            legacy: Some(legacy),
            #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
            adapter_taken: std::sync::atomic::AtomicBool::new(false),
        })
    }
    #[cfg(feature = "search-turso")]
    async fn open_selected_text(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        expected_legacy: LegacyInbox,
        contract: Contract,
    ) -> Result<Self> {
        let stage = Self::selected_stage(inbox, bot, chat, epoch, expected_legacy, contract, 1)?;

        let inbox = stage.inbox.clone();
        let _guard = inbox.gate.lock().await;
        let mut conn = stage.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        for (name, ddl) in if stage.is_selected_mixed_v12() {
            selected_v12_objects()
        } else if stage.is_selected_mixed_v11() {
            selected_v11_objects()
        } else if stage.is_selected_mixed_v10() {
            selected_v10_objects()
        } else if stage.is_selected_mixed_v9() {
            selected_v9_objects()
        } else {
            selected_ingress_objects(stage.is_selected_text_v8())
        } {
            let mut rows = tx
                .query(
                    "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
                    (name,),
                )
                .await?;
            let got = rows
                .next()
                .await?
                .context("missing sealed runtime receipt DDL")?
                .get::<String>(0)?;
            ensure!(
                crate::db::turso_native::norm_ddl(&got) == crate::db::turso_native::norm_ddl(ddl)
                    && rows.next().await?.is_none(),
                "sealed runtime receipt DDL mismatch"
            );
            drop(rows);
            let mut rows = tx
                .query(&format!("SELECT count(*) FROM {name}"), ())
                .await?;
            ensure!(
                rows.next()
                    .await?
                    .context("missing receipt census")?
                    .get::<i64>(0)?
                    == 0,
                "selected fresh constructor refuses existing owner/receipt; no implicit reopen"
            );
        }
        let legacy = legacy_inbox(&tx).await?;
        ensure!(
            legacy == expected_legacy && legacy.count == 4,
            "legacy inbox differs from independently copied full66 source"
        );
        tx.execute(
            "INSERT INTO telegram_ingress_owner VALUES(?,1,?,1,?,?,?,?,?)",
            (
                bot,
                stage.profile.to_vec(),
                stage.contract.version(),
                canonical_pg_timestamp(chrono::Utc::now())?,
                legacy.count,
                legacy.max,
                legacy.digest.to_vec(),
            ),
        )
        .await?;
        stage.verify(&tx, 1).await?;
        if stage.is_selected_mixed_v12() {
            stage.verify_closed_world(&tx, 1).await?;
        }
        tx.commit().await?;
        Ok(stage)
    }
    #[cfg(feature = "search-turso")]
    async fn receipt_checkpoint_on(
        &self,
        conn: &Connection,
        generation: i64,
    ) -> Result<ReceiptCheckpoint> {
        self.verify(conn, generation).await?;
        self.verify_closed_world(conn, generation).await?;
        Ok(ReceiptCheckpoint {
            generation,
            profile: self.profile,
            digest: receipt_digest(conn).await?,
        })
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    async fn stats_checkpoint_on(
        &self,
        conn: &Connection,
        generation: i64,
        stats: &crate::features::stats::native_topword::NativeTopWordStage,
    ) -> Result<StatsReceiptCheckpoint> {
        ensure!(
            self.is_selected_mixed_v12(),
            "stats checkpoint requires v12"
        );
        stats.validate_v12_stats_fixture(conn, self).await?;
        let base = self.receipt_checkpoint_on(conn, generation).await?;
        let mut h = Sha256::new();
        h.update(b"selected-v12-stats-receipt-checkpoint");
        h.update(base.digest);
        for sql in [
            "SELECT * FROM native_topword_reply_intents ORDER BY bot_id,update_id",
            "SELECT * FROM native_stats_reply_batches ORDER BY bot_id,update_id",
            "SELECT * FROM native_stats_reply_pages ORDER BY bot_id,update_id,ordinal",
        ] {
            h.update(sql.as_bytes());
            let mut rows = conn.query(sql, ()).await?;
            let mut n = 0u64;
            while let Some(row) = rows.next().await? {
                n += 1;
                ensure!(n <= 256, "synthetic stats checkpoint census limit");
                hash_row(&mut h, &row)?;
            }
            h.update(n.to_be_bytes());
        }
        Ok(StatsReceiptCheckpoint {
            generation,
            profile: self.profile,
            digest: h.finalize().into(),
        })
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn checkpoint_mixed_v12(
        &self,
        stats: &crate::features::stats::native_topword::NativeTopWordStage,
    ) -> Result<StatsReceiptCheckpoint> {
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let pin = self
            .stats_checkpoint_on(&tx, self.generation, stats)
            .await?;
        tx.commit().await?;
        Ok(pin)
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn receipt_checkpoint_v8(&self) -> Result<ReceiptCheckpoint> {
        ensure!(self.is_selected_text_v8(), "durable checkpoint requires v8");
        self.selected_checkpoint().await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn checkpoint_mixed_v9(&self) -> Result<ReceiptCheckpoint> {
        ensure!(self.is_selected_mixed_v9(), "checkpoint requires mixed v9");
        self.selected_checkpoint().await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn checkpoint_mixed_v10(&self) -> Result<ReceiptCheckpoint> {
        ensure!(
            self.is_selected_mixed_v10(),
            "checkpoint requires mixed v10"
        );
        self.selected_checkpoint().await
    }
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    pub(crate) async fn checkpoint_mixed_v11(&self) -> Result<ReceiptCheckpoint> {
        ensure!(
            self.is_selected_mixed_v11(),
            "checkpoint requires mixed v11"
        );
        self.selected_checkpoint().await
    }
    #[cfg(feature = "search-turso")]
    async fn selected_checkpoint(&self) -> Result<ReceiptCheckpoint> {
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let checkpoint = self.receipt_checkpoint_on(&tx, self.generation).await?;
        tx.commit().await?;
        Ok(checkpoint)
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn reopen_selected_text_v8(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        expected: &ReceiptCheckpoint,
    ) -> Result<Self> {
        Self::reopen_selected(
            inbox,
            bot,
            chat,
            epoch,
            legacy,
            expected,
            Contract::DurableTextV8,
        )
        .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn reopen_mixed_v9(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        expected: &ReceiptCheckpoint,
    ) -> Result<Self> {
        Self::reopen_selected(
            inbox,
            bot,
            chat,
            epoch,
            legacy,
            expected,
            Contract::SelectedMixedV9,
        )
        .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn reopen_mixed_v10(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        expected: &ReceiptCheckpoint,
    ) -> Result<Self> {
        Self::reopen_selected(
            inbox,
            bot,
            chat,
            epoch,
            legacy,
            expected,
            Contract::SelectedMixedV10,
        )
        .await
    }
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    pub(crate) async fn reopen_mixed_v11(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        expected: &ReceiptCheckpoint,
    ) -> Result<Self> {
        Self::reopen_selected(
            inbox,
            bot,
            chat,
            epoch,
            legacy,
            expected,
            Contract::SelectedMixedV11,
        )
        .await
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn reopen_mixed_v12(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        expected: &StatsReceiptCheckpoint,
        stats: &crate::features::stats::native_topword::NativeTopWordStage,
    ) -> Result<Self> {
        let generation = expected
            .generation
            .checked_add(1)
            .context("generation overflow")?;
        let stage = Self::selected_stage(
            inbox,
            bot,
            chat,
            epoch,
            legacy,
            Contract::SelectedMixedV12,
            generation,
        )?;
        let inbox = stage.inbox.clone();
        let _guard = inbox.gate.lock().await;
        let mut conn = stage.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        ensure!(
            stage
                .stats_checkpoint_on(&tx, expected.generation, stats)
                .await?
                == *expected,
            "stale stats receipt checkpoint"
        );
        stage
            .rotate_selected_generation(&tx, expected.generation)
            .await?;
        tx.commit().await?;
        Ok(stage)
    }
    #[cfg(feature = "search-turso")]
    async fn rotate_selected_generation(&self, tx: &Connection, old: i64) -> Result<()> {
        ensure!(tx.execute("UPDATE telegram_ingress_owner SET generation=?,started_at=? WHERE bot_id=? AND generation=?",(self.generation,canonical_pg_timestamp(chrono::Utc::now())?,self.bot,old)).await?==1,"stale durable owner generation");
        self.verify(tx, self.generation).await
    }
    #[cfg(feature = "search-turso")]
    async fn reopen_selected(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        legacy: LegacyInbox,
        expected: &ReceiptCheckpoint,
        contract: Contract,
    ) -> Result<Self> {
        let generation = expected
            .generation
            .checked_add(1)
            .context("generation overflow")?;
        let stage = Self::selected_stage(inbox, bot, chat, epoch, legacy, contract, generation)?;
        let inbox = stage.inbox.clone();
        let _guard = inbox.gate.lock().await;
        let mut conn = stage.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        ensure!(
            stage
                .receipt_checkpoint_on(&tx, expected.generation)
                .await?
                == *expected,
            "durable receipt checkpoint mismatch"
        );
        stage
            .rotate_selected_generation(&tx, expected.generation)
            .await?;
        tx.commit().await?;
        Ok(stage)
    }
    pub(crate) fn is_selected_text_v8(&self) -> bool {
        self.contract == Contract::DurableTextV8
    }
    pub(crate) fn is_selected_mixed_v9(&self) -> bool {
        self.contract == Contract::SelectedMixedV9
    }
    pub(crate) fn is_selected_mixed_v10(&self) -> bool {
        self.contract == Contract::SelectedMixedV10
    }
    pub(crate) fn is_selected_mixed_v11(&self) -> bool {
        self.contract == Contract::SelectedMixedV11
    }
    pub(crate) fn is_selected_mixed_v12(&self) -> bool {
        self.contract == Contract::SelectedMixedV12
    }
    fn supports_v11_archive(&self) -> bool {
        self.is_selected_mixed_v11() || self.is_selected_mixed_v12()
    }
    fn is_selected_text(&self) -> bool {
        self.is_selected_text_v7()
            || self.is_selected_text_v8()
            || self.is_selected_mixed_v9()
            || self.is_selected_mixed_v10()
            || self.supports_v11_archive()
    }
    pub(crate) fn is_selected_text_v7(&self) -> bool {
        self.contract == Contract::SelectedTextV7
    }
    pub(crate) fn is_archive_effects_v6(&self) -> bool {
        self.contract == Contract::ArchiveEffectsV6
    }
    pub(crate) fn is_archive_effects_v5(&self) -> bool {
        self.contract == Contract::ArchiveEffectsV5
    }
    pub(crate) fn is_reaction_effect_v4(&self) -> bool {
        self.contract == Contract::ReactionEffectV4
    }
    fn is_effect_contract(&self) -> bool {
        self.is_count_effect_v3()
            || self.is_reaction_effect_v4()
            || self.is_archive_effects_v5()
            || self.is_archive_effects_v6()
            || self.is_selected_text()
    }
    pub(crate) fn is_text_v1(&self) -> bool {
        self.contract == Contract::TextV1
    }
    pub(crate) fn is_count_effect_v3(&self) -> bool {
        self.contract == Contract::CountEffectV3
    }
    async fn open_contract(
        inbox: Arc<TursoInbox>,
        bot: i64,
        chat: i64,
        epoch: [u8; 32],
        previous: Option<i64>,
        contract: Contract,
    ) -> Result<Self> {
        ensure!(
            bot > 0 && chat < 0 && epoch != [0; 32],
            "invalid synthetic claim scope"
        );
        let mut h = Sha256::new();
        h.update(contract.domain());
        h.update(bot.to_be_bytes());
        h.update(chat.to_be_bytes());
        h.update(epoch);
        let profile: [u8; 32] = h.finalize().into();
        let generation = previous
            .unwrap_or(0)
            .checked_add(1)
            .context("generation overflow")?;
        ensure!(generation > 0, "invalid generation");
        let stage = Self {
            inbox,
            bot,
            chat,
            profile,
            generation,
            contract,
            legacy: None,
            #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
            adapter_taken: std::sync::atomic::AtomicBool::new(false),
        };
        let _guard = stage.inbox.gate.lock().await;
        let mut conn = stage.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        if let Some(old) = previous {
            stage.verify(&tx, old).await?;
            stage.verify_closed_world(&tx, old).await?;
            ensure!(tx.execute("UPDATE telegram_ingress_owner SET generation=?,started_at=? WHERE bot_id=? AND generation=?", (generation, canonical_pg_timestamp(chrono::Utc::now())?, bot, old)).await? == 1, "stale generation");
        } else {
            let mut rows = tx
                .query("SELECT count(*) FROM telegram_update_inbox", ())
                .await?;
            ensure!(
                rows.next()
                    .await?
                    .context("missing inbox count")?
                    .get::<i64>(0)?
                    == 0,
                "unmarked legacy inbox cannot initialize claim stage"
            );
            drop(rows);
            let (owner_ddl, receipt_ddl) = contract.ddl();
            tx.execute(owner_ddl, ()).await?;
            tx.execute(receipt_ddl, ()).await?;
            tx.execute(
                "INSERT INTO telegram_ingress_owner VALUES(?,1,?,1,?,?)",
                (
                    bot,
                    profile.to_vec(),
                    contract.version(),
                    canonical_pg_timestamp(chrono::Utc::now())?,
                ),
            )
            .await?;
        }
        stage.verify(&tx, generation).await?;
        tx.commit().await?;
        drop(_guard);
        Ok(stage)
    }
    async fn connect(&self) -> Result<Connection> {
        let conn = self.inbox.connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        Ok(conn)
    }
    pub(crate) fn same_binding(&self, inbox: &Arc<TursoInbox>, bot: i64, chat: i64) -> bool {
        Arc::ptr_eq(&self.inbox, inbox) && self.bot == bot && self.chat == chat
    }
    pub(crate) fn is_archive_v2(&self) -> bool {
        self.contract == Contract::ArchiveV2
    }
    async fn verify(&self, conn: &Connection, generation: i64) -> Result<()> {
        let (owner_ddl, receipt_ddl) = self.contract.ddl();
        for (table, ddl) in [
            ("telegram_ingress_owner", owner_ddl),
            ("telegram_ingress_receipt", receipt_ddl),
        ] {
            let mut rows = conn
                .query(
                    "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
                    (table,),
                )
                .await?;
            let got = rows
                .next()
                .await?
                .context("missing adjacent claim DDL")?
                .get::<String>(0)?;
            ensure!(
                crate::db::turso_native::norm_ddl(&got) == crate::db::turso_native::norm_ddl(ddl)
                    && rows.next().await?.is_none(),
                "claim DDL mismatch"
            );
        }
        if self.is_archive_effects_v6() {
            ensure!(
                !crate::db::native_decision_change::has_closure(conn).await?,
                "first text effect refuses Decision closure"
            );
        }
        if !self.is_text_v1() {
            let mut rows=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_update_inbox','telegram_ingress_owner','telegram_ingress_receipt') LIMIT 1",()).await?;
            ensure!(
                rows.next().await?.is_none(),
                "unexpected archive claim trigger"
            );
        }
        let mut rows = conn.query("SELECT bot_id,generation,profile_digest,parser_version,admission_version FROM telegram_ingress_owner",()).await?;
        let row = rows.next().await?.context("missing claim owner")?;
        ensure!(
            row.get::<i64>(0)? == self.bot
                && row.get::<i64>(1)? == generation
                && row.get_value(2)? == turso::Value::Blob(self.profile.to_vec())
                && row.get::<i64>(3)? == 1
                && row.get::<i64>(4)? == self.contract.version()
                && rows.next().await?.is_none(),
            "claim owner/epoch mismatch"
        );
        drop(rows);
        if let Some(legacy) = self.legacy {
            ensure!(
                legacy_inbox(conn).await? == legacy,
                "legacy inbox changed in selected fixture"
            );
            let mut rows = conn
                .query(
                    "SELECT legacy_count,legacy_max,legacy_digest FROM telegram_ingress_owner",
                    (),
                )
                .await?;
            let row = rows.next().await?.context("missing legacy provenance")?;
            ensure!(
                row.get::<i64>(0)? == legacy.count
                    && row.get::<i64>(1)? == legacy.max
                    && row.get_value(2)? == turso::Value::Blob(legacy.digest.to_vec())
                    && rows.next().await?.is_none(),
                "legacy provenance mismatch"
            );
        }
        Ok(())
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn require_delegated_stats(
        &self,
        conn: &Connection,
        bot: i64,
        id: i64,
        chat: i64,
    ) -> Result<()> {
        ensure!(
            self.is_selected_mixed_v12() && self.bot == bot && self.chat == chat,
            "stats receipt scope mismatch"
        );
        self.verify(conn, self.generation).await?;
        let mut rows=conn.query("SELECT r.phase,i.status,i.attempts FROM telegram_ingress_receipt r JOIN telegram_update_inbox i ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.bot_id=? AND r.update_id=? AND r.profile_digest=? AND r.scope_chat=? AND r.mode='stats' AND r.route='command_stats' AND i.kind='message'",(bot,id,self.profile.to_vec(),chat)).await?;
        let row = rows
            .next()
            .await?
            .context("missing delegated stats marker")?;
        ensure!(
            row.get::<String>(0)? == "delegated"
                && row.get::<String>(1)? == "pending"
                && row.get::<i64>(2)? == 0
                && rows.next().await?.is_none(),
            "stats inbox/marker not claimable"
        );
        Ok(())
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn finish_delegated_stats(
        &self,
        conn: &Connection,
        bot: i64,
        id: i64,
        chat: i64,
        status: &str,
        now: &str,
    ) -> Result<()> {
        ensure!(
            self.is_selected_mixed_v12() && self.bot == bot && self.chat == chat,
            "stats receipt scope mismatch"
        );
        self.verify(conn, self.generation).await?;
        let phase = match status {
            "done" => "applied",
            "dead" => "dead",
            _ => anyhow::bail!("nonterminal stats status"),
        };
        ensure!(conn.execute("UPDATE telegram_ingress_receipt SET phase=?,completed_at=? WHERE bot_id=? AND update_id=? AND profile_digest=? AND scope_chat=? AND mode='stats' AND route='command_stats' AND phase='delegated' AND EXISTS (SELECT 1 FROM telegram_update_inbox i WHERE i.bot_id=telegram_ingress_receipt.inbox_bot AND i.update_id=telegram_ingress_receipt.inbox_update AND i.status=? AND i.processed_at=?)",(phase,now,bot,id,self.profile.to_vec(),chat,status,now)).await?==1,"stats marker terminal CAS lost");
        Ok(())
    }
    async fn stats_marker(&self, conn: &Connection, id: i64) -> Result<Option<serde_json::Value>> {
        ensure!(self.is_selected_mixed_v12(), "stats marker requires v12");
        let marker = crate::features::stats::receipt_validation::stats_marker_on(
            conn,
            self.bot,
            self.chat,
            &self.profile,
            id,
        )
        .await?;
        if marker.is_some() {
            ensure!(
                self.legacy.is_some_and(|legacy| id > legacy.max),
                "stats marker origin mismatch"
            );
        }
        Ok(marker.map(|marker| marker.canonical))
    }
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn admit_stats_v12(
        &self,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
        stats: &crate::features::stats::native_topword::NativeTopWordStage,
        key: &crate::features::stats::native_topword::Key,
        rollback: u8,
    ) -> Result<Preadmission> {
        ensure!(
            self.is_selected_mixed_v12()
                && self
                    .legacy
                    .is_some_and(|legacy| i64::from(update.id.0) > legacy.max),
            "stats preadmission owner mismatch"
        );
        ensure!(rollback <= 2, "invalid stats rollback probe");
        stats.require_v12_stats_key(key, self, update)?;
        let canonical = serde_json::to_value(update)?;
        let id = i64::from(update.id.0);
        let _archive = repo.lock_first_text_fixture().await;
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        repo.require_first_text_connection_fixture(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.verify(&tx, self.generation).await?;
        let decision = TursoInbox::preadmit_text_in_transaction(
            &tx,
            self.bot,
            id,
            &canonical,
            serde_json::to_string(&canonical)?,
        )
        .await?;
        if decision == Preadmission::InsertedPending {
            let UpdateKind::Message(msg) = &update.kind else {
                anyhow::bail!("not stats message")
            };
            let mut rows=tx.query("SELECT payload FROM telegram_update_inbox WHERE bot_id=? AND kind='message' AND update_id<>? AND update_id>?",(self.bot,id,self.legacy.context("stats legacy pin missing")?.max)).await?;
            while let Some(row) = rows.next().await? {
                let other: Update = serde_json::from_str(&row.get::<String>(0)?)?;
                let UpdateKind::Message(other) = other.kind else {
                    anyhow::bail!("unexpected stored message kind")
                };
                ensure!(
                    other.chat.id != msg.chat.id || other.id != msg.id,
                    "stats message identity conflict"
                );
            }
            drop(rows);
            // Shared real archive kernel refuses existing physical message ID.
            repo.apply_selected_stats_command_fixture(&tx, update, config)
                .await?;
            ensure!(
                rollback != 1,
                "synthetic stats archive-before-intent rollback"
            );
            tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(?,?,?,'command_stats','stats',?,?,?,0,0,0,'delegated',?)",(self.bot,id,self.profile.to_vec(),self.chat,self.bot,id,canonical_pg_timestamp(chrono::Utc::now())?)).await?;
            stats.prepare_v12_initial_in_tx(&tx, key).await?;
            ensure!(
                rollback != 2,
                "synthetic stats intent-before-commit rollback"
            );
        }
        ensure!(
            self.stats_marker(&tx, id).await?.as_ref() == Some(&canonical),
            "missing or conflicting delegated stats marker"
        );
        stats.validate_v12_stats_fixture(&tx, self).await?;
        tx.commit().await?;
        Ok(decision)
    }
    async fn verify_closed_world(&self, conn: &Connection, generation: i64) -> Result<()> {
        if self.is_selected_text_v8()
            || self.is_selected_mixed_v9()
            || self.is_selected_mixed_v10()
            || self.supports_v11_archive()
        {
            ensure!(
                self.legacy.is_some_and(|expected| expected.count == 4),
                "durable legacy pin missing"
            );
            ensure!(
                legacy_inbox(conn).await? == self.legacy.context("durable legacy pin missing")?,
                "durable legacy rows changed"
            );
        } else {
            let mut bad = conn.query("SELECT 1 FROM telegram_update_inbox i LEFT JOIN telegram_ingress_receipt r ON i.bot_id=r.bot_id AND i.update_id=r.update_id WHERE r.bot_id IS NULL OR i.bot_id<>? LIMIT 1",(self.bot,)).await?;
            ensure!(
                bad.next().await?.is_none(),
                "unmarked inbox row in claim stage"
            );
            drop(bad);
        }
        let mut rows = conn
            .query(
                "SELECT update_id FROM telegram_ingress_receipt WHERE bot_id=?",
                (self.bot,),
            )
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.get::<i64>(0)?);
        }
        drop(rows);
        let mut first_text_ids = std::collections::BTreeSet::new();
        for id in ids {
            if self.is_selected_mixed_v12()
                && let Some(payload) = self.stats_marker(conn, id).await?
            {
                let update: Update = serde_json::from_value(payload)?;
                let UpdateKind::Message(msg) = update.kind else {
                    anyhow::bail!("stats origin mismatch")
                };
                ensure!(
                    first_text_ids.insert((msg.chat.id.0, msg.id.0)),
                    "duplicate stats message identity"
                );
                continue;
            }
            let (r, _, _, payload) = self.state(conn, id).await?.context("missing claim state")?;
            if self.is_archive_effects_v6()
                || self.is_selected_text_v8()
                || self.is_selected_mixed_v9()
                || self.is_selected_mixed_v10()
                || self.supports_v11_archive()
            {
                let update: Update = serde_json::from_value(payload)?;
                if let UpdateKind::Message(msg) = update.kind {
                    ensure!(
                        first_text_ids.insert((msg.chat.id.0, msg.id.0)),
                        "duplicate first text message identity in claim stage"
                    );
                }
            }
            ensure!(
                r.generation.is_none_or(|old| old <= generation),
                "future generation marker"
            );
        }
        if self.is_selected_mixed_v12() {
            let mut rows=conn.query("SELECT 1 FROM native_topword_reply_intents p LEFT JOIN telegram_ingress_receipt r ON r.bot_id=p.bot_id AND r.update_id=p.update_id WHERE r.mode IS NULL OR r.mode<>'stats' LIMIT 1",()).await?;
            ensure!(rows.next().await?.is_none(), "unowned stats intent");
        }
        let mut bad = conn
            .query(
                "SELECT 1 FROM telegram_ingress_receipt WHERE bot_id<>? LIMIT 1",
                (self.bot,),
            )
            .await?;
        ensure!(bad.next().await?.is_none(), "foreign claim marker");
        Ok(())
    }
    /// One adapter per stage generation. Never release/reset this local
    /// ownership claim; reopening requires the pre-existing generation CAS.
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) fn claim_v12_adapter_fixture(&self) -> Result<()> {
        use std::sync::atomic::Ordering;
        ensure!(
            self.is_selected_mixed_v12(),
            "selected adapter requires V12"
        );
        ensure!(
            self.adapter_taken
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok(),
            "selected adapter already owns generation"
        );
        Ok(())
    }

    /// Local selected diagnostics only. Archived and stats markers are
    /// validated in the same read transaction, never adopted from legacy rows.
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn selected_v12_pending(
        &self,
        stats: &crate::features::stats::native_topword::NativeTopWordStage,
    ) -> Result<(bool, Vec<crate::db::inbox::PendingUpdate>)> {
        ensure!(self.is_selected_mixed_v12(), "selected replay requires V12");
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.verify(&tx, self.generation).await?;
        self.verify_closed_world(&tx, self.generation).await?;
        stats.validate_v12_stats_fixture(&tx, self).await?;
        let mut rows = tx.query(
            "SELECT i.update_id,i.kind,i.payload FROM telegram_update_inbox i JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.bot_id=? AND i.status='pending' ORDER BY i.update_id LIMIT 257",
            (self.bot,),
        ).await?;
        let mut pending = Vec::new();
        while let Some(row) = rows.next().await? {
            ensure!(pending.len() < 256, "selected marked replay limit exceeded");
            pending.push(crate::db::inbox::PendingUpdate {
                update_id: row.get(0)?,
                kind: row.get(1)?,
                payload: serde_json::from_str(&row.get::<String>(2)?)?,
            });
        }
        drop(rows);
        let mut rows = tx.query(
            "SELECT 1 FROM telegram_update_inbox i LEFT JOIN telegram_ingress_receipt r ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE i.status='pending' AND r.bot_id IS NULL LIMIT 1",
            (),
        ).await?;
        let legacy_pending = rows.next().await?.is_some();
        drop(rows);
        tx.commit().await?;
        Ok((legacy_pending, pending))
    }

    /// Inspect an exact existing receipt; absence or a payload mismatch
    /// is not a successful terminal observation.
    #[cfg(all(feature = "search-turso", feature = "voice", feature = "ask"))]
    pub(crate) async fn selected_v12_receipt_status(
        &self,
        stats: &crate::features::stats::native_topword::NativeTopWordStage,
        update: &Update,
    ) -> Result<&'static str> {
        ensure!(self.is_selected_mixed_v12(), "selected status requires V12");
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        self.verify(&tx, self.generation).await?;
        self.verify_closed_world(&tx, self.generation).await?;
        stats.validate_v12_stats_fixture(&tx, self).await?;
        let id = i64::from(update.id.0);
        let canonical = serde_json::to_value(update)?;
        let status = if let Some(payload) = self.stats_marker(&tx, id).await? {
            ensure!(payload == canonical, "selected stats payload mismatch");
            let mut rows = tx
                .query(
                    "SELECT phase FROM telegram_ingress_receipt WHERE bot_id=? AND update_id=?",
                    (self.bot, id),
                )
                .await?;
            let phase: String = rows
                .next()
                .await?
                .context("missing selected stats receipt")?
                .get(0)?;
            ensure!(
                rows.next().await?.is_none(),
                "duplicate selected stats receipt"
            );
            match phase.as_str() {
                "delegated" => "pending",
                "applied" => "applied",
                "dead" => "dead",
                _ => anyhow::bail!("unexpected selected stats phase"),
            }
        } else {
            let (_, status, _, payload) = self
                .state(&tx, id)
                .await?
                .context("missing selected archive receipt")?;
            ensure!(payload == canonical, "selected archive payload mismatch");
            match status.as_str() {
                "pending" => "pending",
                "done" => "applied",
                _ => anyhow::bail!("unexpected selected archive status"),
            }
        };
        tx.commit().await?;
        Ok(status)
    }

    /// Dry shape/scope check for the private selected router plan. A
    /// classification is not preadmission, a generation check or a claim.
    pub(crate) fn selected_route_plan_kind(&self, update: &Update) -> Result<&'static str> {
        ensure!(
            self.supports_v11_archive(),
            "selected route-plan version mismatch"
        );
        Ok(self.canonical(update)?.0.as_str())
    }

    pub(crate) fn selected_route_plan_update_id(&self, update: &Update) -> Result<()> {
        ensure!(
            self.supports_v11_archive()
                && self
                    .legacy
                    .is_some_and(|legacy| i64::from(update.id.0) > legacy.max),
            "selected route-plan refuses legacy update ID"
        );
        Ok(())
    }

    fn canonical(&self, update: &Update) -> Result<(PreadmitKind, serde_json::Value)> {
        let (kind, chat) = match &update.kind {
            #[cfg(feature="voice")]
            UpdateKind::Message(msg) if self.supports_v11_archive() && crate::db::telegram::TursoArchiveRepository::selected_voice_or_manual_shape_fixture(msg)? => (PreadmitKind::Message,&msg.chat),
            UpdateKind::Message(msg)
                if (!self.is_effect_contract()
                    || self.is_archive_effects_v6()
                    || self.is_selected_text())
                    && msg.text().is_some_and(|x| !x.trim_start().starts_with('/')) =>
            {
                if self.is_archive_effects_v6() {
                    crate::db::telegram::TursoArchiveRepository::require_plain_first_text_shape_fixture(msg)?;
                } else if self.is_selected_text() {
                    crate::db::telegram::TursoArchiveRepository::require_first_text_shape_fixture(
                        msg, true,
                    )?;
                    ensure!(
                        msg.text().is_some_and(|text| !text.trim().is_empty()),
                        "selected first text must be substantive"
                    );
                }
                (PreadmitKind::Message, &msg.chat)
            }
            UpdateKind::EditedMessage(msg) if self.is_selected_mixed_v10() || self.supports_v11_archive() => {
                crate::db::telegram::TursoArchiveRepository::require_selected_edit_shape_fixture(
                    msg,
                )?;
                (PreadmitKind::EditedMessage, &msg.chat)
            }
            UpdateKind::EditedMessage(msg) if self.is_archive_v2() && msg.text().is_some() => {
                (PreadmitKind::EditedMessage, &msg.chat)
            }
            UpdateKind::MessageReaction(event)
                if self.is_archive_v2()
                    || self.is_reaction_effect_v4()
                    || self.is_archive_effects_v5()
                    || self.is_archive_effects_v6()
                    || self.is_selected_mixed_v9()
                    || self.is_selected_mixed_v10() || self.supports_v11_archive() =>
            {
                (PreadmitKind::Reaction, &event.chat)
            }
            UpdateKind::MessageReactionCount(event)
                if self.is_archive_v2()
                    || (self.is_effect_contract() && !self.is_selected_text())
                    || self.is_selected_mixed_v9()
                    || self.is_selected_mixed_v10() || self.supports_v11_archive() =>
            {
                (PreadmitKind::ReactionCount, &event.chat)
            }
            UpdateKind::ChatMember(event)
                if self.is_archive_v2()
                    || self.is_archive_effects_v5()
                    || self.is_archive_effects_v6()
                    || self.is_selected_mixed_v9()
                    || self.is_selected_mixed_v10() || self.supports_v11_archive() =>
            {
                (PreadmitKind::ChatMember, &event.chat)
            }
            _ => anyhow::bail!("unsupported synthetic archive claim kind"),
        };
        ensure!(
            self.legacy
                .is_none_or(|legacy| i64::from(update.id.0) > legacy.max),
            "selected fixture refuses legacy update ID"
        );
        ensure!(
            chat.id.0 == self.chat && !chat.is_private(),
            "unsupported claim scope"
        );
        Ok((kind, serde_json::to_value(update)?))
    }
    async fn state(
        &self,
        conn: &Connection,
        id: i64,
    ) -> Result<Option<(Receipt, String, i64, serde_json::Value)>> {
        let mut rows=conn.query("SELECT r.route,r.mode,r.scope_chat,r.inbox_bot,r.inbox_update,r.profile_digest,r.first_claimed,r.claim_generation,r.claim_serial,r.claim_open,r.phase,i.kind,i.status,i.attempts,i.payload FROM telegram_ingress_receipt r LEFT JOIN telegram_update_inbox i ON i.bot_id=r.inbox_bot AND i.update_id=r.inbox_update WHERE r.bot_id=? AND r.update_id=?",(self.bot,id)).await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        ensure!(
            row.get::<String>(1)? == "inbox"
                && row.get::<i64>(2)? == self.chat
                && row.get::<i64>(3)? == self.bot
                && row.get::<i64>(4)? == id
                && row.get_value(5)? == turso::Value::Blob(self.profile.to_vec()),
            "unexpected marker identity"
        );
        let r = Receipt {
            first: row.get(6)?,
            generation: row.get(7)?,
            serial: row.get(8)?,
            open: row.get(9)?,
            phase: row.get(10)?,
        };
        let status: String = row.get(12)?;
        let attempts: i64 = row.get(13)?;
        let payload: serde_json::Value = serde_json::from_str(&row.get::<String>(14)?)?;
        let typed: Update = serde_json::from_value(payload.clone())?;
        ensure!(
            i64::from(typed.id.0) == id && {
                let (kind, canonical) = self.canonical(&typed)?;
                row.get::<String>(0)? == kind.as_str()
                    && row.get::<String>(11)? == kind.as_str()
                    && canonical == payload
            },
            "noncanonical claim payload"
        );
        ensure!(
            attempts >= 0
                && match (
                    r.first,
                    r.generation,
                    r.serial,
                    r.open,
                    r.phase.as_str(),
                    status.as_str()
                ) {
                    (0, None, 0, 0, "admitted", "pending") => attempts == 0,
                    (1, Some(g), s, 1, "claimed", "pending") =>
                        g > 0 && g <= self.generation && s > 0 && attempts == s - 1,
                    (1, Some(g), s, 0, "applied", "done") =>
                        g > 0 && g <= self.generation && s > 0 && attempts == s - 1,
                    _ => false,
                },
            "claim marker/status mismatch"
        );
        ensure!(rows.next().await?.is_none(), "duplicate marker");
        Ok(Some((r, status, attempts, payload)))
    }
    pub(crate) async fn preadmit(&self, update: &Update) -> Result<Preadmission> {
        self.preadmit_inner(update, false, None).await
    }
    pub(crate) async fn rollback_preadmission_probe(
        &self,
        update: &Update,
    ) -> Result<Preadmission> {
        ensure!(
            self.is_archive_v2(),
            "rollback probe requires archive claim-v2"
        );
        self.preadmit_inner(update, true, None).await
    }
    pub(crate) async fn preadmit_first_text_v6(
        &self,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
    ) -> Result<Preadmission> {
        ensure!(
            self.is_archive_effects_v6(),
            "first text preadmission requires v6"
        );
        let UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not first text")
        };
        repo.require_plain_first_text_fixture(msg, config)?;
        self.preadmit_inner(update, false, Some((repo, config)))
            .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn preadmit_selected_text(
        &self,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
    ) -> Result<Preadmission> {
        ensure!(
            self.is_selected_text(),
            "selected text requires explicit version"
        );
        let UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected text")
        };
        repo.require_selected_first_text_fixture(msg, config)?;
        self.preadmit_inner(update, false, Some((repo, config)))
            .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn preadmit_selected_edit_v10(
        &self,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
    ) -> Result<Preadmission> {
        ensure!(
            self.is_selected_mixed_v10() || self.supports_v11_archive(),
            "edit requires mixed v10/v11"
        );
        let UpdateKind::EditedMessage(msg) = &update.kind else {
            anyhow::bail!("not selected edit")
        };
        repo.require_selected_edit_fixture(msg, config)?;
        self.preadmit_inner(update, false, Some((repo, config)))
            .await
    }
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    pub(crate) async fn preadmit_selected_voice_v11(
        &self,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
    ) -> Result<Preadmission> {
        ensure!(self.supports_v11_archive(), "voice requires mixed v11");
        let UpdateKind::Message(msg) = &update.kind else {
            anyhow::bail!("not selected voice message")
        };
        repo.require_selected_voice_fixture(msg, config)?;
        self.preadmit_inner(update, false, Some((repo, config)))
            .await
    }
    async fn preadmit_inner(
        &self,
        update: &Update,
        rollback_probe: bool,
        first_text: Option<(
            &crate::db::telegram::TursoArchiveRepository,
            &crate::config::Config,
        )>,
    ) -> Result<Preadmission> {
        let (kind, canonical) = self.canonical(update)?;
        let id = i64::from(update.id.0);
        ensure!(
            first_text.is_some()
                == ((self.is_archive_effects_v6() || self.is_selected_text())
                    && matches!(kind, PreadmitKind::Message)
                    || ((self.is_selected_mixed_v10() || self.supports_v11_archive())
                        && matches!(kind, PreadmitKind::EditedMessage))),
            "first text preadmission requires exact archive owner"
        );
        // Exactly the same repository-before-inbox lock order as completion.
        let _selected = if let Some((repo, _)) = first_text {
            Some(repo.lock_first_text_fixture().await)
        } else {
            None
        };
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        if let Some((repo, _)) = first_text {
            repo.require_first_text_connection_fixture(&conn).await?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.verify(&tx, self.generation).await?;
        let payload = serde_json::to_string(&canonical)?;
        let result = if matches!(kind, PreadmitKind::Message) {
            TursoInbox::preadmit_text_in_transaction(&tx, self.bot, id, &canonical, payload).await?
        } else {
            TursoInbox::preadmit_in_transaction(&tx, self.bot, id, kind, &canonical, payload)
                .await?
        };
        if let Some((repo, config)) = first_text {
            if let UpdateKind::EditedMessage(msg) = &update.kind {
                #[cfg(feature = "search-turso")]
                if result != Preadmission::ExistingTerminal {
                    repo.require_existing_selected_edit_fixture(&tx, msg, config)
                        .await?;
                }
                #[cfg(not(feature = "search-turso"))]
                anyhow::bail!("selected edit requires search revision owner");
            } else {
                let UpdateKind::Message(msg) = &update.kind else {
                    anyhow::bail!("not first text")
                };
                // Existing terminal canonical receipt is an observation, not a second archive write.
                if result != Preadmission::ExistingTerminal {
                    #[cfg(all(feature="search-turso",feature="voice"))]
                    let voice=self.supports_v11_archive() && crate::db::telegram::TursoArchiveRepository::selected_voice_or_manual_shape_fixture(msg)?;
                    #[cfg(not(all(feature = "search-turso", feature = "voice")))]
                    let voice = false;
                    #[cfg(all(feature = "search-turso", feature = "voice"))]
                    if voice {
                        repo.require_first_voice_absent_fixture(&tx, msg, config)
                            .await?;
                    }
                    if !voice {
                        repo.require_first_text_absent_for_stage_fixture(
                            &tx,
                            msg,
                            config,
                            self.is_selected_text(),
                        )
                        .await?;
                    }
                }
                // Private bounded synthetic stage only. Prevent two distinct pending updates
                // claiming the same logical first-text identity. No second ledger/index.
                let mut rows = if let Some(legacy) = self.legacy {
                    tx.query("SELECT payload FROM telegram_update_inbox WHERE bot_id=? AND kind='message' AND update_id<>? AND update_id>?",(self.bot,id,legacy.max)).await?
                } else {
                    tx.query("SELECT payload FROM telegram_update_inbox WHERE bot_id=? AND kind='message' AND update_id<>?",(self.bot,id)).await?
                };
                while let Some(row) = rows.next().await? {
                    let other: Update = serde_json::from_str(&row.get::<String>(0)?)?;
                    let UpdateKind::Message(other) = &other.kind else {
                        anyhow::bail!("unexpected text marker kind")
                    };
                    ensure!(
                        other.chat.id != msg.chat.id || other.id != msg.id,
                        "first text effect refuses another update for same message identity"
                    );
                }
            }
        }
        if rollback_probe {
            ensure!(
                result == Preadmission::InsertedPending,
                "rollback probe requires fresh canonical row"
            );
            anyhow::bail!("synthetic canonical-before-marker rollback");
        }
        if result == Preadmission::InsertedPending {
            ensure!(tx.execute("INSERT INTO telegram_ingress_receipt(bot_id,update_id,profile_digest,route,mode,scope_chat,inbox_bot,inbox_update,first_claimed,claim_serial,claim_open,phase,admitted_at) VALUES(?,?,?,?,'inbox',?,?,?,0,0,0,'admitted',?)",(self.bot,id,self.profile.to_vec(),kind.as_str(),self.chat,self.bot,id,canonical_pg_timestamp(chrono::Utc::now())?)).await?==1, "marker insertion failed");
        }
        self.state(&tx, id)
            .await?
            .context("legacy row lacks explicit claim marker")?;
        tx.commit().await?;
        Ok(result)
    }
    pub(crate) async fn claim(&self, update: &Update) -> Result<Option<Claim>> {
        let (_, canonical) = self.canonical(update)?;
        let id = i64::from(update.id.0);
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.verify(&tx, self.generation).await?;
        let (r, status, attempts, payload) = self
            .state(&tx, id)
            .await?
            .context("missing admitted marker")?;
        ensure!(payload == canonical, "conflicting claim payload");
        if status == "done" || r.generation == Some(self.generation) {
            tx.commit().await?;
            return Ok(None);
        }
        let next = attempts.checked_add(r.first).context("attempt overflow")?;
        ensure!(
            next < i64::from(super::MAX_INBOX_ATTEMPTS),
            "unqualified reclaim budget exhausted"
        );
        if r.first == 1 {
            ensure!(tx.execute("UPDATE telegram_update_inbox SET attempts=? WHERE bot_id=? AND update_id=? AND status='pending' AND attempts=?",(next,self.bot,id,attempts)).await?==1,"stale inbox claim");
        }
        let serial = r.serial.checked_add(1).context("claim serial overflow")?;
        ensure!(tx.execute("UPDATE telegram_ingress_receipt SET first_claimed=1,claim_generation=?,claim_serial=?,claim_open=1,phase='claimed' WHERE bot_id=? AND update_id=? AND claim_serial=?",(self.generation,serial,self.bot,id,r.serial)).await?==1,"stale marker claim");
        tx.commit().await?;
        Ok(Some(Claim {
            id,
            generation: self.generation,
            serial,
            profile: self.profile,
            attempts: next,
        }))
    }
    /// One actual count write and terminal receipt share the same transaction.
    /// Call only through the same-owner archive wrapper, under its delivery gate.
    pub(crate) async fn complete_count_effect_v3(
        &self,
        claim: &Claim,
        update: &Update,
        repo: &crate::db::telegram::TursoReactionRepository,
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.is_count_effect_v3(), "count effect requires v3");
        self.complete_archive_effect(
            claim,
            update,
            EffectRepository::Reaction(repo),
            config,
            rollback_probe,
        )
        .await
    }
    pub(crate) async fn complete_reaction_effect_v4(
        &self,
        claim: &Claim,
        update: &Update,
        repo: &crate::db::telegram::TursoReactionRepository,
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.is_reaction_effect_v4(), "reaction effect requires v4");
        self.complete_archive_effect(
            claim,
            update,
            EffectRepository::Reaction(repo),
            config,
            rollback_probe,
        )
        .await
    }
    pub(crate) async fn complete_archive_effects_v5(
        &self,
        claim: &Claim,
        update: &Update,
        reaction: &crate::db::telegram::TursoReactionRepository,
        member: &crate::db::telegram::TursoMembershipRepository,
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.is_archive_effects_v5(), "archive effect requires v5");
        let repo = match &update.kind {
            UpdateKind::MessageReaction(_) | UpdateKind::MessageReactionCount(_) => {
                EffectRepository::Reaction(reaction)
            }
            UpdateKind::ChatMember(_) => EffectRepository::Member(member),
            _ => anyhow::bail!("unsupported archive effect"),
        };
        self.complete_archive_effect(claim, update, repo, config, rollback_probe)
            .await
    }
    pub(crate) async fn complete_archive_effects_v6(
        &self,
        claim: &Claim,
        update: &Update,
        (reaction, member, archive): (
            &crate::db::telegram::TursoReactionRepository,
            &crate::db::telegram::TursoMembershipRepository,
            &crate::db::telegram::TursoArchiveRepository,
        ),
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.is_archive_effects_v6(), "archive effect requires v6");
        let repo = match &update.kind {
            UpdateKind::MessageReaction(_) | UpdateKind::MessageReactionCount(_) => {
                EffectRepository::Reaction(reaction)
            }
            UpdateKind::ChatMember(_) => EffectRepository::Member(member),
            UpdateKind::Message(_) => EffectRepository::FirstText(archive),
            _ => anyhow::bail!("unsupported archive effect"),
        };
        self.complete_archive_effect(claim, update, repo, config, rollback_probe)
            .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn complete_mixed_v9(
        &self,
        claim: &Claim,
        update: &Update,
        (reaction, member, archive): (
            &crate::db::telegram::TursoReactionRepository,
            &crate::db::telegram::TursoMembershipRepository,
            &crate::db::telegram::TursoArchiveRepository,
        ),
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.is_selected_mixed_v9(), "mixed effect requires v9");
        let repo = match &update.kind {
            UpdateKind::Message(_) => EffectRepository::SelectedText(archive),
            UpdateKind::MessageReaction(_) | UpdateKind::MessageReactionCount(_) => {
                EffectRepository::Reaction(reaction)
            }
            UpdateKind::ChatMember(_) => EffectRepository::Member(member),
            _ => anyhow::bail!("unsupported mixed effect"),
        };
        self.complete_archive_effect(claim, update, repo, config, rollback_probe)
            .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn complete_mixed_v10(
        &self,
        claim: &Claim,
        update: &Update,
        (reaction, member, archive): (
            &crate::db::telegram::TursoReactionRepository,
            &crate::db::telegram::TursoMembershipRepository,
            &crate::db::telegram::TursoArchiveRepository,
        ),
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.is_selected_mixed_v10(), "mixed effect requires v10");
        let repo = match &update.kind {
            UpdateKind::Message(_) => EffectRepository::SelectedText(archive),
            UpdateKind::EditedMessage(_) => EffectRepository::SelectedEdit(archive),
            UpdateKind::MessageReaction(_) | UpdateKind::MessageReactionCount(_) => {
                EffectRepository::Reaction(reaction)
            }
            UpdateKind::ChatMember(_) => EffectRepository::Member(member),
            _ => anyhow::bail!("unsupported mixed effect"),
        };
        self.complete_archive_effect(claim, update, repo, config, rollback_probe)
            .await
    }
    #[cfg(all(feature = "search-turso", feature = "voice"))]
    pub(crate) async fn complete_mixed_v11(
        &self,
        claim: &Claim,
        update: &Update,
        (reaction, member, archive): (
            &crate::db::telegram::TursoReactionRepository,
            &crate::db::telegram::TursoMembershipRepository,
            &crate::db::telegram::TursoArchiveRepository,
        ),
        voice: &crate::features::voice::repo::embedded::TursoVoiceRepository,
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(self.supports_v11_archive(), "mixed effect requires v11");
        let repo=match &update.kind {UpdateKind::Message(msg) if crate::db::telegram::TursoArchiveRepository::selected_voice_or_manual_shape_fixture(msg)?=> {if msg.text().is_some() {EffectRepository::SelectedManualVoice(archive,voice)} else {EffectRepository::SelectedVoice(archive)}},UpdateKind::Message(_)=>EffectRepository::SelectedText(archive),UpdateKind::EditedMessage(_)=>EffectRepository::SelectedEdit(archive),UpdateKind::MessageReaction(_)|UpdateKind::MessageReactionCount(_)=>EffectRepository::Reaction(reaction),UpdateKind::ChatMember(_)=>EffectRepository::Member(member),_=>anyhow::bail!("unsupported mixed effect")};
        self.complete_archive_effect(claim, update, repo, config, rollback_probe)
            .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn complete_selected_text(
        &self,
        claim: &Claim,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        ensure!(
            self.is_selected_text_v7() || self.is_selected_text_v8(),
            "selected text requires explicit version"
        );
        self.complete_archive_effect(
            claim,
            update,
            EffectRepository::SelectedText(repo),
            config,
            rollback_probe,
        )
        .await
    }
    #[cfg(feature = "search-turso")]
    pub(crate) async fn complete_selected_text_v8_held(
        &self,
        claim: &Claim,
        update: &Update,
        repo: &crate::db::telegram::TursoArchiveRepository,
        config: &crate::config::Config,
        marker: &std::path::Path,
    ) -> Result<()> {
        ensure!(self.is_selected_text_v8(), "held effect requires v8");
        self.complete_archive_effect_with_hold(
            claim,
            update,
            EffectRepository::SelectedText(repo),
            config,
            false,
            Some(marker),
        )
        .await
    }
    async fn complete_archive_effect(
        &self,
        claim: &Claim,
        update: &Update,
        repo: EffectRepository<'_>,
        config: &crate::config::Config,
        rollback_probe: bool,
    ) -> Result<()> {
        self.complete_archive_effect_with_hold(claim, update, repo, config, rollback_probe, None)
            .await
    }
    async fn complete_archive_effect_with_hold(
        &self,
        claim: &Claim,
        update: &Update,
        repo: EffectRepository<'_>,
        config: &crate::config::Config,
        rollback_probe: bool,
        hold: Option<&std::path::Path>,
    ) -> Result<()> {
        ensure!(
            hold.is_none() || (self.is_selected_text_v8() && !rollback_probe),
            "unqualified synthetic hold"
        );
        let (_, canonical) = self.canonical(update)?;
        ensure!(claim.id == i64::from(update.id.0), "claim update mismatch");
        // Owner delivery -> selected archive/repository -> optional manual voice queue -> inbox -> immediate transaction.
        // Ordinary selected writes never acquire inbox while holding their repository gate.
        let _selected = repo.lock().await;
        let _voice = repo.lock_extra().await;
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        repo.prepare_connection(&conn).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let saved = self.require_open_claim(&tx, claim).await?;
        ensure!(saved == canonical, "conflicting reaction effect payload");
        repo.apply(&tx, update, config).await?;
        if let Some(marker) = hold {
            // Actual repository effects are inside the still-uncommitted
            // transaction. Signal only the private synthetic parent after
            // this point; do not complete/commit or return success.
            ensure!(
                marker.file_name().and_then(|n| n.to_str()) == Some("kill-ready"),
                "invalid fixture hold marker"
            );
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(marker)?;
            file.sync_all()?;
            std::fs::File::open(marker.parent().context("missing fixture marker parent")?)?
                .sync_all()?;
            std::future::pending::<()>().await;
            unreachable!("held synthetic transaction cannot resume");
        }
        if rollback_probe {
            anyhow::bail!("synthetic effect-before-terminal rollback");
        }
        self.finish_claim(&tx, claim).await?;
        tx.commit().await?;
        Ok(())
    }
    /// Synthetic no-effect completion only; not a delivery/effect receipt.
    pub(crate) async fn complete_fixture(&self, claim: &Claim) -> Result<()> {
        ensure!(
            !self.is_effect_contract(),
            "effect receipt cannot use no-effect completion"
        );
        let _guard = self.inbox.gate.lock().await;
        let mut conn = self.connect().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_open_claim(&tx, claim).await?;
        self.finish_claim(&tx, claim).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn require_open_claim(
        &self,
        tx: &Connection,
        claim: &Claim,
    ) -> Result<serde_json::Value> {
        ensure!(
            claim.generation == self.generation && claim.profile == self.profile,
            "stale fixture claim"
        );
        self.verify(tx, self.generation).await?;
        let (r, status, attempts, payload) =
            self.state(tx, claim.id).await?.context("missing marker")?;
        ensure!(
            status == "pending"
                && attempts == claim.attempts
                && r.generation == Some(claim.generation)
                && r.serial == claim.serial
                && r.open == 1,
            "stale fixture completion"
        );
        Ok(payload)
    }
    async fn finish_claim(&self, tx: &Connection, claim: &Claim) -> Result<()> {
        let now = canonical_pg_timestamp(chrono::Utc::now())?;
        ensure!(tx.execute("UPDATE telegram_update_inbox SET status='done',processed_at=?,last_error=NULL WHERE bot_id=? AND update_id=? AND status='pending'",(now.as_str(),self.bot,claim.id)).await?==1,"stale inbox completion");
        ensure!(tx.execute("UPDATE telegram_ingress_receipt SET claim_open=0,phase='applied',completed_at=? WHERE bot_id=? AND update_id=? AND claim_generation=? AND claim_serial=?",(now.as_str(),self.bot,claim.id,claim.generation,claim.serial)).await?==1,"stale marker completion");
        Ok(())
    }
}
