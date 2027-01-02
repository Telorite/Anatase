-- Distinct actual SQL states, no real Telegram activity. Preserve exact
-- receipt message/file ID and an active attempt under its existing epoch.
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,user_id,file_id,media_kind,status,attempts,progress_message_id,full_text_delivery_state,full_text_message_id,full_text_file_id,created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at)
VALUES
(-1004242,111,7001,'synthetic-v3-confirmed','voice','sent',1,7111,'confirmed',8111,'confirmed-file-identity','2026-01-02 00:00:00+00','2026-01-02 00:00:01+00','2026-01-02 00:00:00+00',NULL,NULL),
(-1004242,112,7001,'synthetic-v3-rejected','voice','delivery_unknown',1,7112,'rejected',NULL,NULL,'2026-01-02 00:00:00+00','2026-01-02 00:00:01+00','2026-01-02 00:00:00+00',NULL,NULL),
(-1004242,113,7001,'synthetic-v3-unknown','voice','delivery_unknown',1,7113,'unknown',NULL,NULL,'2026-01-02 00:00:00+00','2026-01-02 00:00:01+00','2026-01-02 00:00:00+00',NULL,NULL),
(-1004242,114,7001,'synthetic-v3-sending','audio','delivering',3,7114,'sending',NULL,NULL,'2026-01-02 00:00:00+00','2026-01-02 00:00:01+00','2026-01-02 00:00:00+00','2026-01-02 00:00:01+00','2026-01-02 00:03:00+00');
-- Actual independent PG CHECK witness. Each rejected update is run in a
-- PL/pgSQL subtransaction and rolled back by the exact constraint violation.
DO $$
BEGIN
    BEGIN UPDATE public.voice_transcription_jobs SET full_text_message_id=0 WHERE message_id=111; RAISE EXCEPTION 'expected zero message refusal'; EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN UPDATE public.voice_transcription_jobs SET full_text_file_id=NULL WHERE message_id=111; RAISE EXCEPTION 'expected missing file refusal'; EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN UPDATE public.voice_transcription_jobs SET full_text_message_id=8100 WHERE message_id=110; RAISE EXCEPTION 'expected invented legacy receipt refusal'; EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN UPDATE public.voice_transcription_jobs SET full_text_file_id='not-sent' WHERE message_id=112; RAISE EXCEPTION 'expected rejected receipt refusal'; EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN UPDATE public.voice_transcription_jobs SET status='sent' WHERE message_id=114; RAISE EXCEPTION 'expected terminal sending refusal'; EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN UPDATE public.voice_transcription_jobs SET full_text_delivery_state='invented' WHERE message_id=113; RAISE EXCEPTION 'expected unknown state refusal'; EXCEPTION WHEN check_violation THEN NULL; END;
END $$;
