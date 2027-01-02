-- Run read-only inside the authorized source backup snapshot or an isolated
-- restored backup. No helper schema, capture triggers, ACL or ledger writes.
-- The operator binds this export to the same externally quiesced backup ID.
SELECT jsonb_build_object(
    'format','anatase-source-journals-v1',
    'journals',jsonb_build_object(
       '_sqlx_migrations',coalesce(
          (SELECT jsonb_agg(jsonb_build_object(
             'version',version,'description',description,
             'installed_on',CASE WHEN isfinite(installed_on) AND installed_on >= '0001-01-01 00:00:00+00'::timestamptz AND installed_on < '10000-01-01 00:00:00+00'::timestamptz THEN to_char(installed_on AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') ELSE NULL END,
             'success',success,'checksum_hex',encode(checksum,'hex'),'execution_time',execution_time
          ) ORDER BY version) FROM public._sqlx_migrations),'[]'::jsonb),
       '_anatase_poll_migrations',coalesce(
          (SELECT jsonb_agg(jsonb_build_object(
             'version',version,'description',description,
             'installed_on',CASE WHEN isfinite(installed_on) AND installed_on >= '0001-01-01 00:00:00+00'::timestamptz AND installed_on < '10000-01-01 00:00:00+00'::timestamptz THEN to_char(installed_on AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') ELSE NULL END,
             'success',success,'checksum_hex',encode(checksum,'hex'),'execution_time',execution_time
          ) ORDER BY version) FROM public._anatase_poll_migrations),'[]'::jsonb)
    )
);
