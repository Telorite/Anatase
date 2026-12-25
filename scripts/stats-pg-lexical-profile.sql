-- Synthetic Unicode scalars only. Run against an authorized disposable PG
-- source with the locale to characterize; no application table is accessed.
-- Record PG version/encoding, pg_database provider/locale/version and actual
-- libc/image identity separately. COPY output must be unmodified UTF-8 TSV.
SET statement_timeout = '60s';
COPY (
  SELECT cp, (scalar~'^[[:alnum:]]$')::int, (scalar~'^[[:space:]]$')::int,
         ascii(lower(scalar)), char_length(lower(scalar))
  FROM (SELECT cp,chr(cp) AS scalar FROM generate_series(1,1114111) g(cp)
        WHERE cp NOT BETWEEN 55296 AND 57343) s
  ORDER BY cp
) TO STDOUT WITH (FORMAT text);
