CREATE TABLE voice_transcription_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 user_id INTEGER, file_id TEXT NOT NULL, file_unique_id TEXT, media_kind TEXT NOT NULL,
 duration_sec INTEGER CHECK(duration_sec IS NULL OR duration_sec BETWEEN -2147483648 AND 2147483647),
 file_size INTEGER, mime_type TEXT, status TEXT NOT NULL DEFAULT 'pending'
 CHECK(status IN ('pending','retry_wait','processing','preview_sending','downloading','transcribing','cleaning','delivering','delivery_unknown','sent','failed','skipped')),
 error TEXT, asr_provider TEXT, asr_model TEXT, asr_request_id TEXT,
 cleanup_provider TEXT, cleanup_model TEXT, raw_transcript TEXT, cleaned_text TEXT, render_mode TEXT,
 chapters_json TEXT CHECK(chapters_json IS NULL OR json_valid(chapters_json)),
 segments_json TEXT CHECK(segments_json IS NULL OR json_valid(segments_json)),
 raw_asr_json TEXT CHECK(raw_asr_json IS NULL OR json_valid(raw_asr_json)),
 final_html TEXT, full_text_file_id TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 progress_message_id INTEGER CHECK(progress_message_id IS NULL OR progress_message_id BETWEEN -2147483648 AND 2147483647),
 asr_alternatives_json TEXT CHECK(asr_alternatives_json IS NULL OR json_valid(asr_alternatives_json)),
 failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count BETWEEN 0 AND 2147483647),
 UNIQUE(chat_id,message_id)
);
CREATE INDEX voice_transcription_jobs_status_idx ON voice_transcription_jobs(status);
CREATE INDEX voice_transcription_jobs_created_at_idx ON voice_transcription_jobs(created_at DESC);
CREATE INDEX voice_transcription_jobs_claim_idx ON voice_transcription_jobs(status,next_attempt_at,lease_expires_at,id);
CREATE INDEX voice_transcription_jobs_delivery_lease_idx ON voice_transcription_jobs(lease_expires_at,id) WHERE status IN ('delivering','preview_sending');
