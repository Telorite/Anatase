-- Additive storage only. Existing rows stay unqualified; no backfill or default.
-- No current caller writes V1 receipts or treats these fields as ACK authority.
alter table public.telegram_update_inbox
    add column admission_version smallint,
    add column source_lineage_id text,
    add column source_epoch bigint,
    add column admitted_owner_generation bigint,
    add column admitted_chat_id bigint,
    add column rule_disposition text,
    add column admitted_rule_revision_id bigint,
    add column rule_disposition_reason text,
    add constraint telegram_update_inbox_provenance_shape check ((
        (admission_version is null
            and source_lineage_id is null and source_epoch is null
            and admitted_owner_generation is null and admitted_chat_id is null
            and rule_disposition is null and admitted_rule_revision_id is null
            and rule_disposition_reason is null)
        or (admission_version = 1
            and source_lineage_id is not null and source_lineage_id <> ''
            and source_epoch > 0 and admitted_owner_generation > 0
            and admitted_chat_id is not null
            and ((rule_disposition = 'pinned' and admitted_rule_revision_id > 0
                    and rule_disposition_reason is null)
                 or (rule_disposition = 'authoritative_disabled'
                    and admitted_rule_revision_id is null
                    and rule_disposition_reason = 'rules_disabled')))
    ) is true);

-- Provenance is insert-only, not a way to promote previously stored legacy data.
-- V1's immutable kind/payload/key/receive clock are distinct from mutable
-- archive progress. Keep existing legacy status/attempt/time operations intact.
-- This is a storage guard only, not owner fencing or cross-table pin authority.
create function public.reject_inbox_receipt_provenance_rewrite()
returns trigger language plpgsql as $$
begin
    if row(old.admission_version, old.source_lineage_id, old.source_epoch,
           old.admitted_owner_generation, old.admitted_chat_id, old.rule_disposition,
           old.admitted_rule_revision_id, old.rule_disposition_reason)
        is distinct from
       row(new.admission_version, new.source_lineage_id, new.source_epoch,
           new.admitted_owner_generation, new.admitted_chat_id, new.rule_disposition,
           new.admitted_rule_revision_id, new.rule_disposition_reason)
       or (old.admission_version is not null and
           row(old.bot_id, old.update_id, old.kind, old.payload, old.received_at)
            is distinct from
           row(new.bot_id, new.update_id, new.kind, new.payload, new.received_at))
    then
        raise exception 'immutable receipt provenance or identity' using
            errcode = '23514', constraint = 'telegram_update_inbox_provenance_immutable';
    end if;
    return new;
end;
$$;

create trigger telegram_update_inbox_provenance_immutable
before update of admission_version, source_lineage_id, source_epoch,
    admitted_owner_generation, admitted_chat_id, rule_disposition,
    admitted_rule_revision_id, rule_disposition_reason,
    bot_id, update_id, kind, payload, received_at
on public.telegram_update_inbox for each row
execute function public.reject_inbox_receipt_provenance_rewrite();
