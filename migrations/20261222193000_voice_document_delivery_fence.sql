-- Stop all legacy voice workers before applying this version. Old rows are
-- deliberately left NULL: no invented document message id or wire certainty.
alter table public.voice_transcription_jobs
    add column full_text_delivery_state text,
    add column full_text_message_id integer,
    add constraint voice_transcription_jobs_document_receipt_check check (
        (full_text_delivery_state is null and full_text_message_id is null)
        or (full_text_delivery_state is not null and full_text_delivery_state in ('sending','rejected','unknown') and full_text_message_id is null and full_text_file_id is null)
        or (full_text_delivery_state is not null and full_text_delivery_state = 'confirmed' and full_text_message_id is not null and full_text_message_id > 0 and full_text_file_id is not null and length(full_text_file_id) > 0)
    ),
    add constraint voice_transcription_jobs_document_phase_check check (
        full_text_delivery_state is null
        or (full_text_delivery_state = 'sending' and status = 'delivering')
        or (full_text_delivery_state = 'confirmed' and status in ('delivering','sent','delivery_unknown'))
        or (full_text_delivery_state in ('rejected','unknown') and status in ('delivering','delivery_unknown'))
    );
