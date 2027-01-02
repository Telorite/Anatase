-- Exact verified synthetic source storage reference, not runtime adapter.
-- Immediate self-FK deliberately retained. Existing generic native importer
-- must refuse it; manual-moderation-v1 staged strategy only.
CREATE TABLE manual_moderation_batches (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, actor_user_id INTEGER NOT NULL,
 source_message_id INTEGER NOT NULL CHECK(source_message_id BETWEEN -2147483648 AND 2147483647),
 command TEXT NOT NULL, created_at TEXT NOT NULL, request_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(request_json)),
 status TEXT NOT NULL DEFAULT 'completed' CHECK(status IN ('accepted','prepared','running','completed','unknown')),
 result_text TEXT, processing_lease_expires_at TEXT, updated_at TEXT NOT NULL,
 UNIQUE(chat_id,source_message_id)
);
CREATE INDEX manual_moderation_batches_recovery_idx ON manual_moderation_batches(status,processing_lease_expires_at) WHERE status IN ('accepted','prepared','running','unknown');
CREATE TABLE manual_moderation_actions (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 batch_id INTEGER NOT NULL REFERENCES manual_moderation_batches(id),
 chat_id INTEGER NOT NULL,target_user_id INTEGER NOT NULL,actor_user_id INTEGER NOT NULL,
 "action" TEXT NOT NULL CHECK(action IN ('mute','ban','warn','auto_mute')), reason TEXT,
 status TEXT NOT NULL CHECK(status IN ('pending','processing','applied','failed','unknown','revoked','superseded','expired')),
 created_at TEXT NOT NULL, expires_at TEXT, processing_lease_expires_at TEXT,
 supersedes_action_id INTEGER REFERENCES manual_moderation_actions(id),
 automatic INTEGER NOT NULL DEFAULT 0 CHECK(automatic IN (0,1)),
 CHECK(expires_at IS NULL OR expires_at > created_at)
);
CREATE INDEX manual_moderation_actions_target_idx ON manual_moderation_actions(chat_id,target_user_id,created_at DESC);
CREATE INDEX manual_moderation_active_warns_idx ON manual_moderation_actions(chat_id,target_user_id,expires_at) WHERE "action"='warn' AND status='applied';
CREATE UNIQUE INDEX manual_moderation_one_applied_restriction_idx ON manual_moderation_actions(chat_id,target_user_id) WHERE status='applied' AND "action" IN ('mute','ban','auto_mute');
CREATE UNIQUE INDEX manual_moderation_one_inflight_action_idx ON manual_moderation_actions(chat_id,target_user_id) WHERE status IN ('pending','processing');
CREATE UNIQUE INDEX manual_moderation_one_restriction_per_batch_target_idx ON manual_moderation_actions(batch_id,target_user_id,"action") WHERE "action" IN ('mute','ban','auto_mute');
CREATE UNIQUE INDEX manual_moderation_one_warning_per_batch_target_idx ON manual_moderation_actions(batch_id,target_user_id) WHERE "action"='warn';
CREATE TABLE manual_moderation_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 batch_id INTEGER NOT NULL REFERENCES manual_moderation_batches(id),
 action_id INTEGER REFERENCES manual_moderation_actions(id),
 chat_id INTEGER NOT NULL,target_user_id INTEGER,actor_user_id INTEGER NOT NULL,
 event TEXT NOT NULL CHECK(event IN ('requested','applied','failed','unknown','revoked','superseded','undo_skipped')),
 reason TEXT,details TEXT,created_at TEXT NOT NULL
);
CREATE INDEX manual_moderation_events_target_idx ON manual_moderation_events(chat_id,target_user_id,created_at DESC);
CREATE TABLE manual_moderation_operations (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 batch_id INTEGER NOT NULL REFERENCES manual_moderation_batches(id) ON DELETE CASCADE,
 action_id INTEGER NOT NULL REFERENCES manual_moderation_actions(id) ON DELETE CASCADE,
 chat_id INTEGER NOT NULL,target_user_id INTEGER NOT NULL,actor_user_id INTEGER NOT NULL,
 operation_kind TEXT NOT NULL CHECK(operation_kind IN ('apply','revoke','undo','restore','legacy')),
 status TEXT NOT NULL CHECK(status IN ('pending','processing','succeeded','failed','unknown')),
 lease_expires_at TEXT,details TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(batch_id,action_id,operation_kind)
);
CREATE UNIQUE INDEX manual_moderation_one_inflight_operation_idx ON manual_moderation_operations(chat_id,target_user_id) WHERE status IN ('pending','processing');
CREATE INDEX manual_moderation_operations_recovery_idx ON manual_moderation_operations(batch_id,status,lease_expires_at) WHERE status IN ('pending','processing','unknown');
CREATE TABLE manual_sender_chat_operations (
 id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER NOT NULL,
 command_message_id INTEGER NOT NULL CHECK(command_message_id BETWEEN -2147483648 AND 2147483647),
 sender_chat_id INTEGER NOT NULL CHECK(sender_chat_id < 0 AND sender_chat_id <> chat_id),
 actor_user_id INTEGER NOT NULL CHECK(actor_user_id > 0),
 "action" TEXT NOT NULL CHECK(action IN ('ban','unban')),reason TEXT,
 status TEXT NOT NULL CHECK(status IN ('started','succeeded','unknown','failed')),
 created_at TEXT NOT NULL,completed_at TEXT,reconciled_at TEXT,
 reconciled_by INTEGER CHECK(reconciled_by > 0),
 resolution TEXT CHECK(resolution IN ('applied','not_applied')),
 reconciliation_note TEXT,
 CHECK((reconciled_at IS NULL)=(reconciled_by IS NULL) AND (reconciled_at IS NULL)=(resolution IS NULL) AND (reconciled_at IS NOT NULL OR reconciliation_note IS NULL) AND (reconciled_at IS NULL OR (status='succeeded' AND resolution='applied') OR (status='failed' AND resolution='not_applied'))),
 UNIQUE(chat_id,command_message_id)
);
CREATE INDEX manual_sender_chat_operations_chat_id_sender_chat_id_idx ON manual_sender_chat_operations(chat_id,sender_chat_id);
CREATE INDEX manual_sender_chat_operations_pending_idx ON manual_sender_chat_operations(chat_id,id) WHERE status IN ('started','unknown');
