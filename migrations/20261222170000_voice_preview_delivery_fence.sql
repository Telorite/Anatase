-- Upgrade requires all legacy voice workers stopped. A historical active
-- job without a saved addressable preview might already have sent it.
-- Never infer non-delivery from the absence of the message ID.
alter table public.voice_transcription_jobs
    drop constraint if exists voice_transcription_jobs_status_check;
alter table public.voice_transcription_jobs
    add constraint voice_transcription_jobs_status_check
    check (status in (
        'pending', 'retry_wait', 'processing', 'preview_sending',
        'downloading', 'transcribing', 'cleaning', 'delivering',
        'delivery_unknown', 'sent', 'failed', 'skipped'
    ));
update public.voice_transcription_jobs
set status = 'delivery_unknown',
    error_kind = 'legacy_preview_delivery_unknown',
    error = 'pre-upgrade voice preview delivery cannot be determined',
    processing_started_at = null, lease_expires_at = null, updated_at = now()
where status in ('pending','retry_wait','processing','downloading','transcribing','cleaning','delivering')
  and ((progress_message_id is not null and progress_message_id <= 0)
       or (progress_message_id is null and
           (status <> 'pending' or attempts > 0)));
drop index if exists public.voice_transcription_jobs_delivery_lease_idx;
create index voice_transcription_jobs_delivery_lease_idx
    on public.voice_transcription_jobs (lease_expires_at, id)
    where status in ('delivering','preview_sending');
