-- Exact staged Decision label table draft; no action authority.
CREATE TABLE spam_label_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 telegram_user_id INTEGER NOT NULL, label TEXT NOT NULL CHECK(label IN ('spam','not_spam')),
 subtype TEXT, source TEXT NOT NULL CHECK(source IN ('owner_review','owner_manual','legacy_backfill','system')),
 reason TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(evidence)),
 operator_telegram_user_id INTEGER, created_at TEXT NOT NULL
);
CREATE INDEX spam_label_events_label_idx ON spam_label_events(chat_id,label,subtype,created_at DESC);
CREATE INDEX spam_label_events_subject_idx ON spam_label_events(chat_id,telegram_user_id,created_at DESC,id DESC);
