//! Shared exact archive/statistics receipt row state-machine DDL.
//! This literal is not owner authority or a runtime admission path.
pub(crate) const ARCHIVE_STATS_RECEIPT_DDL: &str = "CREATE TABLE telegram_ingress_receipt (
 bot_id INTEGER NOT NULL REFERENCES telegram_ingress_owner(bot_id) ON DELETE RESTRICT,
 update_id INTEGER NOT NULL CHECK(update_id BETWEEN 0 AND 4294967295),
 profile_digest BLOB NOT NULL CHECK(typeof(profile_digest)='blob' AND length(profile_digest)=32),
 route TEXT NOT NULL CHECK(route IN ('message','edited_message','message_reaction','message_reaction_count','chat_member','command_stats')),
 mode TEXT NOT NULL CHECK(mode IN('inbox','stats')),
 scope_chat INTEGER NOT NULL, inbox_bot INTEGER NOT NULL, inbox_update INTEGER NOT NULL,
 poll_target TEXT CHECK(poll_target IS NULL), member_flags INTEGER CHECK(member_flags IS NULL),
 callback_id TEXT CHECK(callback_id IS NULL), reason TEXT CHECK(reason IS NULL),
 first_claimed INTEGER NOT NULL CHECK(first_claimed IN(0,1)),
 claim_generation INTEGER, claim_serial INTEGER NOT NULL CHECK(claim_serial>=0),
 claim_open INTEGER NOT NULL CHECK(claim_open IN(0,1)),
 phase TEXT NOT NULL CHECK(phase IN('admitted','claimed','delegated','applied','dead')),
 admitted_at TEXT NOT NULL, completed_at TEXT,
 PRIMARY KEY(bot_id,update_id),
 FOREIGN KEY(inbox_bot,inbox_update) REFERENCES telegram_update_inbox(bot_id,update_id) ON DELETE RESTRICT,
 CHECK(inbox_bot=bot_id AND inbox_update=update_id),
 CHECK((mode='inbox' AND route<>'command_stats' AND ((phase='admitted' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0 AND completed_at IS NULL)
 OR (phase='claimed' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=1 AND completed_at IS NULL)
 OR (phase='applied' AND first_claimed=1 AND claim_generation IS NOT NULL AND claim_generation>0 AND claim_serial>0 AND claim_open=0 AND completed_at IS NOT NULL)))
 OR (mode='stats' AND route='command_stats' AND first_claimed=0 AND claim_generation IS NULL AND claim_serial=0 AND claim_open=0
 AND ((phase='delegated' AND completed_at IS NULL) OR (phase IN('applied','dead') AND completed_at IS NOT NULL))))
 )";
