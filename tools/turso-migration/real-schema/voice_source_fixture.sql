-- No credentials, real files, ASR or outbound sends. Preserve recorded
-- uncertainty and stale/active leases exactly; no synthetic worker execution.
SET timezone='Europe/Helsinki';
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,user_id,file_id,media_kind,status,attempts,failure_count,created_at,updated_at,next_attempt_at,processing_started_at,lease_expires_at,error_kind,error,raw_transcript,segments_json,final_html,progress_message_id)
VALUES
(-1004242,101,7001,'synthetic-pending','voice','pending',0,0,'2026-01-01 02:00:00+02','2026-01-01 02:00:00+02','2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(-1004242,102,7001,'synthetic-processing','audio','processing',2,1,'2026-01-01 02:00:00.123456+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:04:00+02',NULL,NULL,NULL,NULL,NULL,1020),
(-1004242,103,7001,'synthetic-unknown','voice','delivery_unknown',1,0,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02',NULL,NULL,'delivery_unknown','synthetic uncertain send','synthetic transcript','[{"text":"synthetic","start":0}]','<b>synthetic</b>',1030),
(-1004242,104,7001,'synthetic-sent','voice','sent',1,0,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02',NULL,NULL,NULL,NULL,'synthetic transcript','[]','synthetic',1040),
(-1004242,105,7001,'synthetic-delivering-expired','video_note','delivering',3,2,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:02:00+02',NULL,NULL,'synthetic transcript','[]','synthetic',1050),
(-1004242,106,7001,'synthetic-delivering-active','audio','delivering',1,0,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02',NULL,NULL,'synthetic transcript','[]','synthetic',1060),
(-1004242,107,NULL,'synthetic-retry','voice','retry_wait',2,2,'2026-01-01 02:00:00+02','2026-01-01 02:01:00+02','2026-01-01 03:00:00+02',NULL,NULL,'rate_limit','synthetic retry',NULL,NULL,NULL,NULL);
-- A collision and a rolled-back allocation both consume a PG sequence ID.
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,file_id,media_kind) VALUES(-1004242,101,'duplicate','voice') ON CONFLICT DO NOTHING;
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,file_id,media_kind) VALUES(-1004242,108,'deleted','voice');
DELETE FROM public.voice_transcription_jobs WHERE message_id=108;
BEGIN;
INSERT INTO public.voice_transcription_jobs(chat_id,message_id,file_id,media_kind) VALUES(-1004242,109,'rollback','voice');
ROLLBACK;
