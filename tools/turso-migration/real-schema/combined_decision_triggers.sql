SELECT coalesce(jsonb_agg(jsonb_build_object(
 'table_name',c.relname,'trigger_name',t.tgname,'function_name',p.proname,
 'tgtype',t.tgtype,'tgenabled',t.tgenabled,
 'update_columns',ARRAY(SELECT a.attname FROM unnest(t.tgattr::smallint[]) WITH ORDINALITY AS cols(attnum,ord)
     JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=cols.attnum ORDER BY cols.ord),
 'function_body',p.prosrc,'trigger_definition',pg_get_triggerdef(t.oid,true),'function_definition',pg_get_functiondef(p.oid)
 ) ORDER BY c.relname,t.tgname),'[]'::jsonb)
FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid
WHERE n.nspname='public' AND NOT t.tgisinternal AND c.relname IN
 ('telegram_messages','spam_label_events','telegram_new_user_profile_audits');
