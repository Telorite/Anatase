-- A historical file ID exists independently of a wire receipt. Do not invent
-- message ID or state when the new columns are added.
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,user_id,file_id,media_kind,status,attempts,progress_message_id,full_text_file_id,created_at,updated_at,next_attempt_at)
VALUES(-1004242,110,7001,'synthetic-v3-legacy-file','voice','sent',1,7110,'old-file-identity','2026-01-02 00:00:00+00','2026-01-02 00:00:01+00','2026-01-02 00:00:00+00');
