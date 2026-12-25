CREATE TABLE telegram_reports (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 reporter_user_id INTEGER NOT NULL,reported_user_id INTEGER NOT NULL,reason TEXT NOT NULL DEFAULT '',target_text TEXT,
 target_media TEXT NOT NULL DEFAULT 'text', target_reply_to_message_id INTEGER CHECK(target_reply_to_message_id BETWEEN -2147483648 AND 2147483647),
 target_created_at TEXT NOT NULL,reporter_snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(reporter_snapshot)),
 target_snapshot TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(target_snapshot)),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','sent','partial','failed')),
 resolution TEXT NOT NULL DEFAULT 'pending' CHECK(resolution IN ('pending','accepted','rejected')),
 resolved_by_user_id INTEGER,resolved_at TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 UNIQUE(chat_id,message_id)
);
CREATE TABLE telegram_report_deliveries (
 report_id INTEGER NOT NULL REFERENCES telegram_reports(id) ON DELETE CASCADE,
 admin_user_id INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','sending','sent','unreachable','failed','delivery_unknown','accepted_unaddressable')),
 attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL,lease_expires_at TEXT,telegram_message_id INTEGER CHECK(telegram_message_id BETWEEN -2147483648 AND 2147483647),
 error_kind TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL,
 PRIMARY KEY(report_id,admin_user_id)
);
CREATE INDEX telegram_report_deliveries_claim_idx ON telegram_report_deliveries(status,next_attempt_at,report_id);
CREATE INDEX telegram_reports_reporter_created_idx ON telegram_reports(reporter_user_id,created_at DESC);
CREATE INDEX telegram_reports_status_idx ON telegram_reports(status,created_at DESC);
