-- Retry ordinal must count consecutive recorded failures, not claims:
-- worker crashes/reclaims increment attempts without any failure and
-- previously burned the whole retry budget before the first real error.
-- Backfill in-flight jobs from their claim count as the closest signal.
alter table public.voice_transcription_jobs
    add column if not exists failure_count integer not null default 0;

update public.voice_transcription_jobs
set failure_count = attempts
where status in ('pending', 'retry_wait', 'processing', 'delivering',
                 'downloading', 'transcribing', 'cleaning');
