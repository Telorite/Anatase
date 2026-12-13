alter table public.telegram_poll_inbox add column rejected_at timestamptz;
do $$
begin
    if exists (select from pg_roles where rolname='nedobot_mcp_ro') then
        grant select on mcp_public.telegram_poll_options to nedobot_mcp_ro;
        grant select on mcp_private.telegram_poll_status to nedobot_mcp_ro;
        revoke all on public.telegram_poll_inbox from nedobot_mcp_ro;
    end if;
end $$;
